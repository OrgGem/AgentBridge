use super::*;
#[path = "worktree_cleanup.rs"]
mod cleanup;
pub(crate) use cleanup::{process_cwds, remove_closed, validate_landed_in};
use std::process::{Command, Stdio};
use wait_timeout::ChildExt;

fn command(cmd: &str, args: &[&str], cwd: &Path, timeout: u64) -> Result<String, String> {
    let mut out = tempfile::tempfile().map_err(err)?;
    let mut diagnostic = tempfile::tempfile().map_err(err)?;
    let mut child = Command::new(cmd)
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(out.try_clone().map_err(err)?)
        .stderr(diagnostic.try_clone().map_err(err)?)
        .spawn()
        .map_err(err)?;
    let Some(status) = child
        .wait_timeout(Duration::from_secs(timeout))
        .map_err(err)?
    else {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("{cmd} timed out"));
    };
    use std::io::Seek;
    if !status.success() {
        diagnostic.rewind().map_err(err)?;
        let mut msg = String::new();
        diagnostic
            .take(2048)
            .read_to_string(&mut msg)
            .map_err(err)?;
        return Err(format!(
            "{cmd} {} failed in {}: {}",
            args.join(" "),
            cwd.display(),
            msg.trim()
        ));
    }
    out.rewind().map_err(err)?;
    let mut buf = String::new();
    out.read_to_string(&mut buf).map_err(err)?;
    Ok(buf.trim_end_matches('\n').into())
}
pub(super) fn git(cwd: &Path, args: &[&str]) -> Result<String, String> {
    command("git", args, cwd, 60)
}
fn checkout(path: &Path) -> Result<PathBuf, String> {
    let common = PathBuf::from(git(
        path,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )?);
    if common.file_name().is_none_or(|v| v != ".git") {
        return Err("Bare or unusual repositories are unsupported".into());
    }
    common
        .parent()
        .ok_or("Missing repository parent")?
        .canonicalize()
        .map_err(err)
}
#[derive(clap::Args)]
pub struct Places {
    #[arg(long)]
    workspace: Option<PathBuf>,
    #[arg(long)]
    root: Option<PathBuf>,
}
impl Places {
    fn paths(&self) -> Result<(PathBuf, PathBuf), String> {
        let cwd = std::env::current_dir().map_err(err)?;
        let ws = self
            .workspace
            .clone()
            .or_else(|| std::env::var_os("AGENT_BRIDGE_WORKSPACE").map(PathBuf::from))
            .unwrap_or_else(|| {
                checkout(&cwd)
                    .ok()
                    .and_then(|p| p.parent().map(Path::to_owned))
                    .unwrap_or(cwd)
            });
        let ws = expand(&ws)?.canonicalize().map_err(err)?;
        let root = self
            .root
            .clone()
            .or_else(|| std::env::var_os("AGENT_BRIDGE_WT_ROOT").map(PathBuf::from))
            .unwrap_or_else(|| ws.join(".worktrees"));
        Ok((ws, absolute(&root)?))
    }
}
#[derive(clap::Args)]
pub struct Identity {
    #[arg(long)]
    session: Option<String>,
    #[arg(long,value_parser=["claude","codex","agy"])]
    provider: Option<String>,
}
#[derive(Subcommand)]
pub enum Action {
    New {
        #[command(flatten)]
        places: Places,
        repo: String,
        agent: String,
        issue: String,
        #[arg(long, default_value = "main")]
        base: String,
        #[arg(long)]
        detach: Option<String>,
        #[arg(long)]
        slug: Option<String>,
        #[command(flatten)]
        identity: Identity,
    },
    Adopt {
        path: PathBuf,
        #[arg(long)]
        agent: String,
        #[arg(long)]
        issue: String,
        #[arg(long,default_value="work",value_parser=["work","pin"])]
        purpose: String,
        #[arg(long)]
        force: bool,
        #[command(flatten)]
        identity: Identity,
    },
    /// Inspect owners, local use and landing evidence.
    List(cleanup::Survey),
    /// Preview or apply eligible worktree removals and retained-ref expiry.
    Sweep {
        #[command(flatten)]
        options: cleanup::Survey,
        #[arg(long)]
        apply: bool,
    },
    /// Remove one assessed worktree, retaining its tip when required.
    Remove {
        #[command(flatten)]
        places: Places,
        path: PathBuf,
        #[arg(long)]
        landed_in: Option<String>,
    },
}
fn valid(agent: &str, issue: &str) -> Result<(), String> {
    for (k, v) in [("AGENT", agent), ("ISSUE", issue)] {
        if !super::retro::valid_name(v) {
            return Err(format!("{k} must match [A-Za-z0-9][A-Za-z0-9._-]*"));
        }
    }
    Ok(())
}
fn slugify(s: &str) -> String {
    let mut out = String::new();
    for c in s.bytes() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase() as char)
        } else if !out.is_empty() && !out.ends_with('-') {
            out.push('-')
        }
        if out.len() == 40 {
            break;
        }
    }
    out.trim_end_matches('-').into()
}
fn owner(path: &Path, mut record: Value, id: Identity, replace: bool) -> Result<Value, String> {
    let mut provider = id.provider;
    let mut session = id.session;
    if session.is_none() {
        for (p, key) in [
            ("claude", "CLAUDE_CODE_SESSION_ID"),
            ("codex", "CODEX_THREAD_ID"),
        ] {
            if let Ok(v) = std::env::var(key)
                && !v.is_empty()
            {
                if provider.as_deref().is_none_or(|s| s == p) {
                    provider = Some(p.into());
                    session = Some(v);
                }
                break;
            }
        }
    }
    record["session"] = json!(session);
    record["provider"] = json!(provider);
    record["created"] = json!(now());
    let admin = PathBuf::from(git(path, &["rev-parse", "--absolute-git-dir"])?);
    let target = admin.join("OWNER.json");
    let mut tmp = tempfile::NamedTempFile::new_in(&admin).map_err(err)?;
    serde_json::to_writer_pretty(&mut tmp, &record).map_err(err)?;
    tmp.write_all(b"\n").map_err(err)?;
    tmp.as_file().sync_all().map_err(err)?;
    if replace {
        tmp.persist(&target)
    } else {
        tmp.persist_noclobber(&target)
    }
    .map_err(|e| {
        if e.error.kind() == io::ErrorKind::AlreadyExists {
            format!(
                "{} already has an owner record; pass --force to replace it",
                path.display()
            )
        } else {
            err(e.error)
        }
    })?;
    Ok(record)
}
pub(super) fn run(a: Action) -> Result<i32, String> {
    let result = match a {
        Action::List(o) => return cleanup::survey(o, None),
        Action::Sweep { options, apply } => return cleanup::survey(options, Some(apply)),
        Action::Remove {
            places,
            path,
            landed_in,
        } => return cleanup::remove_one(&places, &path, landed_in.as_deref()),
        Action::New {
            places,
            repo,
            agent,
            issue,
            base,
            detach,
            slug,
            identity,
        } => {
            valid(&agent, &issue)?;
            let (ws, root) = places.paths()?;
            let candidate = expand(Path::new(&repo))?;
            let repo = checkout(&if candidate.is_dir() {
                candidate
            } else {
                ws.join(repo)
            })?;
            let name = repo
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or("Invalid repository name")?;
            let path = root.join(name).join(format!("{agent}-{issue}"));
            if fs::symlink_metadata(&path).is_ok() {
                return Err(format!("{} already exists; not reusing it", path.display()));
            }
            mkdir(path.parent().unwrap())?;
            let folder = path.to_str().ok_or("Invalid worktree path")?;
            let (branch, start, purpose) = if let Some(detach) = detach {
                if detach.starts_with('-') {
                    return Err("Invalid detached ref".into());
                }
                git(
                    &repo,
                    &["worktree", "add", "--detach", "--", folder, &detach],
                )?;
                (None, detach, "pin")
            } else {
                if base.starts_with('-') {
                    return Err("Invalid base ref".into());
                }
                let origin = format!("origin/{base}");
                let start = if git(
                    &repo,
                    &[
                        "rev-parse",
                        "--verify",
                        "--quiet",
                        &format!("{origin}^{{commit}}"),
                    ],
                )
                .is_ok()
                {
                    origin
                } else {
                    base
                };
                let slug = slug.map(|s| slugify(&s)).unwrap_or_else(|| {
                    command(
                        "gh",
                        &["issue", "view", &issue, "--json", "title", "--jq", ".title"],
                        &repo,
                        30,
                    )
                    .ok()
                    .map(|s| slugify(&s))
                    .unwrap_or_default()
                });
                let branch = if slug.is_empty() {
                    format!("{agent}/{issue}")
                } else {
                    format!("{agent}/{issue}-{slug}")
                };
                git(
                    &repo,
                    &[
                        "worktree",
                        "add",
                        "--no-track",
                        "-b",
                        &branch,
                        "--",
                        folder,
                        &start,
                    ],
                )?;
                (Some(branch), start, "work")
            };
            let record = json!({"agent":agent,"issue":issue,"repo":name,"purpose":purpose,"branch":branch,"base":start,"head":git(&path,&["rev-parse","HEAD"])?});
            let record = owner(&path, record, identity, false)?;
            json!({"created":true,"path":path,"branch":branch,"owner":record})
        }
        Action::Adopt {
            path,
            agent,
            issue,
            purpose,
            force,
            identity,
        } => {
            valid(&agent, &issue)?;
            let path = expand(&path)?.canonicalize().map_err(err)?;
            let repo = checkout(&path)?;
            if repo == path {
                return Err("main checkout; only linked worktrees get an owner".into());
            }
            if PathBuf::from(git(&path, &["rev-parse", "--show-toplevel"])?)
                .canonicalize()
                .map_err(err)?
                != path
            {
                return Err("Path is not the top of a worktree".into());
            }
            let branch = git(&path, &["symbolic-ref", "--quiet", "--short", "HEAD"]).ok();
            let record = owner(
                &path,
                json!({"agent":agent,"issue":issue,"purpose":purpose,"repo":repo.file_name().and_then(|s|s.to_str()),"branch":branch,"adopted":true}),
                identity,
                force,
            )?;
            json!({"path":path,"adopted":true,"owner":record})
        }
    };
    output(&result)?;
    Ok(0)
}
