use super::*;
use std::os::unix::fs::DirBuilderExt;
use std::process::Command;

fn git(repo: &Path, args: &[&str]) -> Result<(i32, String)> {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(repo).args(args);
    services::output(&mut cmd, Duration::from_secs(90))
}
pub(super) fn check(layout: &Layout, options: &Options, live: &Live) -> Result<String> {
    let rev = format!(
        "{}^{{commit}}",
        options.commit.as_deref().ok_or("Missing commit")?
    );
    let (code, commit) = git(
        &layout.repo,
        &["rev-parse", "--verify", "--end-of-options", &rev],
    )?;
    let id = commit.trim();
    if code != 0 || !sha(id) {
        return Err(refused(
            "SOURCE_UNKNOWN",
            "could not resolve target revision",
        ));
    }
    let (code, dirty) = git(&layout.repo, &["status", "--porcelain"])?;
    if code != 0 || !dirty.is_empty() {
        return Err(refused(
            "SOURCE_DIRTY",
            "local checkout has uncommitted changes",
        ));
    }
    if git(
        &layout.repo,
        &["merge-base", "--is-ancestor", id, "origin/main"],
    )?
    .0 != 0
    {
        return Err(refused(
            "SOURCE_NOT_ON_MAIN",
            "target is outside origin/main",
        ));
    }
    let versions = live.versions();
    if options.components.iter().all(|kind| versions[kind] == id) {
        return Err(refused(
            "TARGET_ALREADY_LIVE",
            "selected components already name the target",
        ));
    }
    for kind in &options.components {
        let old = versions[kind].as_str().ok_or("Missing live revision")?;
        if !options.allow_non_ancestor
            && old != id
            && git(&layout.repo, &["merge-base", "--is-ancestor", old, id])?.0 != 0
        {
            return Err(refused(
                "LIVE_NOT_IN_TARGET",
                &format!("the target does not contain the deployed {kind} revision"),
            ));
        }
    }
    for name in ["Cargo.toml", "Cargo.lock", "skill/agent-bridge/SKILL.md"] {
        if git(&layout.repo, &["cat-file", "-e", &format!("{id}:{name}")])?.0 != 0 {
            return Err(refused(
                "NATIVE_SOURCE_REQUIRED",
                "target must contain the native Cargo project and skill",
            ));
        }
    }
    Ok(id.into())
}
fn dir(p: &Path) -> Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(p)
        .map_err(err)?;
    priv_dir(p)
}
fn copy_tree(src: &Path, dst: &Path) -> Result<()> {
    let m = fs::symlink_metadata(src).map_err(err)?;
    if m.is_file() {
        fs::copy(src, dst).map_err(err)?;
        fs::set_permissions(
            dst,
            fs::Permissions::from_mode(if m.mode() & 0o111 != 0 { 0o700 } else { 0o600 }),
        )
        .map_err(err)?;
        File::open(dst).and_then(|f| f.sync_all()).map_err(err)
    } else if m.is_dir() {
        dir(dst)?;
        for e in fs::read_dir(src).map_err(err)? {
            let e = e.map_err(err)?;
            copy_tree(&e.path(), &dst.join(e.file_name()))?;
        }
        File::open(dst).and_then(|f| f.sync_all()).map_err(err)
    } else {
        Err("Release artifacts must be regular files or directories".into())
    }
}
fn inventory(root: &Path, folder: &Path, files: &mut BTreeMap<String, String>) -> Result<()> {
    for e in fs::read_dir(folder).map_err(err)? {
        let e = e.map_err(err)?;
        let p = e.path();
        let kind = e.file_type().map_err(err)?;
        if p == root.join("native-release.json") {
            continue;
        }
        if kind.is_dir() {
            priv_dir(&p)?;
            inventory(root, &p, files)?
        } else if kind.is_file() {
            let mut f = private(&p)?;
            let mut digest = Sha256::new();
            io::copy(&mut f, &mut digest).map_err(err)?;
            files.insert(
                path(p.strip_prefix(root).map_err(err)?)?.to_string(),
                format!(
                    "{:03o} {:x}",
                    f.metadata().map_err(err)?.mode() & 0o777,
                    digest.finalize()
                ),
            );
        } else {
            return Err("Unexpected release artifact".into());
        }
    }
    Ok(())
}
const BINARIES: [&str; 4] = [
    "agent-bridge",
    "agent-bridge-mcp",
    "agent-bridge-stop-hook",
    "agent-bridge-agy-hook",
];
fn manifest(root: &Path, id: &str) -> Result<Value> {
    let mut files = BTreeMap::new();
    inventory(root, root, &mut files)?;
    for name in BINARIES {
        let executable = root.join(SKILL).join("bin").join(name);
        if private(&executable)?.metadata().map_err(err)?.mode() & 0o100 == 0 {
            return Err("Missing executable in release".into());
        }
    }
    if !files.contains_key(&format!("{SKILL}/SKILL.md")) {
        return Err("Release skill is missing".into());
    }
    Ok(json!({"version":1,"commit":id,"files":files}))
}
fn verify_release(root: &Path, id: &str) -> Result<()> {
    priv_dir(root)?;
    if read_json(&root.join("native-release.json"))? != manifest(root, id)? {
        return Err(refused(
            "RELEASE_MISMATCH",
            "installed release contents disagree with their recorded digests",
        ));
    }
    Ok(())
}
pub(super) fn build(layout: &Layout, id: &str, kinds: &[&str]) -> Result<()> {
    let mut needed = Vec::new();
    let mut seed = None;
    for kind in kinds {
        let final_path = layout.release(kind, id);
        if final_path.try_exists().map_err(err)? {
            verify_release(&final_path, id)?;
            seed = Some(final_path)
        } else {
            needed.push(final_path)
        }
    }
    if needed.is_empty() {
        return Ok(());
    }
    let scratch = tempfile::Builder::new()
        .prefix("agent-bridge-build-")
        .tempdir()
        .map_err(err)?;
    let root = if let Some(p) = seed {
        p
    } else {
        let checkout = scratch.path().join("source");
        let mut clone = Command::new("git");
        clone
            .args([
                "clone",
                "--quiet",
                "--local",
                "--no-hardlinks",
                "--no-checkout",
                "--",
            ])
            .arg(&layout.repo)
            .arg(&checkout);
        services::success(&mut clone, 120, "clone native release source")?;
        if git(
            &checkout,
            &[
                "-c",
                "advice.detachedHead=false",
                "checkout",
                "--quiet",
                "--detach",
                id,
            ],
        )?
        .0 != 0
        {
            return Err("Cannot check out target commit".into());
        }
        let target_dir = scratch.path().join("target");
        let mut cargo = Command::new("cargo");
        cargo
            .current_dir(&checkout)
            .args(["build", "--release", "--locked", "--bins", "--target-dir"])
            .arg(&target_dir);
        services::success(&mut cargo, 1800, "build locked native binaries")?;
        let contents = scratch.path().join("stage");
        let skill = contents.join(SKILL);
        dir(&skill)?;
        copy_tree(&checkout.join(SKILL), &skill)?;
        let bin = skill.join("bin");
        dir(&bin)?;
        for name in BINARIES.into_iter().chain(["agent-bridge-deploy"]) {
            let executable = target_dir.join("release").join(name);
            if name == "agent-bridge-deploy" && !executable.try_exists().map_err(err)? {
                continue;
            }
            copy_tree(&executable, &bin.join(name))?;
        }
        write_json(
            &contents.join("native-release.json"),
            &manifest(&contents, id)?,
        )?;
        contents
    };
    for final_path in needed {
        let parent = final_path.parent().ok_or("Release directory missing")?;
        dir(parent)?;
        let tmp = tempfile::Builder::new()
            .prefix(".release-")
            .tempdir_in(parent)
            .map_err(err)?;
        let staged = tmp.path().join("stage");
        copy_tree(&root, &staged)?;
        verify_release(&staged, id)?;
        if fs::symlink_metadata(&final_path).is_ok() {
            return Err(refused(
                "RELEASE_MISMATCH",
                "target appeared while building",
            ));
        }
        fs::rename(&staged, &final_path).map_err(err)?;
        File::open(parent).and_then(|f| f.sync_all()).map_err(err)?;
    }
    Ok(())
}
