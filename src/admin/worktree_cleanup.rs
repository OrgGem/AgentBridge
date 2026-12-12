use super::*;
use serde_json::Map;
use std::collections::{BTreeMap, BTreeSet};

#[derive(clap::Args)]
pub struct Survey {
    #[command(flatten)]
    places: Places,
    #[arg(long)]
    repo: Option<String>,
    #[arg(long)]
    base: Option<String>,
    #[arg(long, default_value = "claude,codex,agy")]
    providers: String,
    #[arg(long)]
    text: bool,
}
fn strpath(p: &Path) -> Result<&str, String> {
    p.to_str().ok_or("Unsupported non-UTF-8 Git path".into())
}
fn exact_git(repo: &Path, args: &[&str]) -> Result<String, String> {
    let mut argv = vec![
        "GIT_NO_REPLACE_OBJECTS=1",
        "GIT_GRAFT_FILE=/dev/null",
        "GIT_NO_LAZY_FETCH=1",
        "git",
    ];
    argv.extend(args);
    command("env", &argv, repo, 60)
}
fn full_oid(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}
fn entries(repo: &Path) -> Result<Vec<Value>, String> {
    let data = git(repo, &["worktree", "list", "--porcelain", "-z"])?;
    let mut rows = vec![];
    for block in data.split("\0\0").filter(|s| !s.is_empty()) {
        let mut row = Map::new();
        for line in block.split('\0').filter(|s| !s.is_empty()) {
            let (key, v) = line.split_once(' ').unwrap_or((line, ""));
            row.insert(
                if key == "worktree" { "path" } else { key }.into(),
                if v.is_empty() { json!(true) } else { json!(v) },
            );
        }
        if !row["path"].is_string() {
            return Err("Invalid worktree entry".into());
        }
        rows.push(Value::Object(row));
    }
    Ok(rows)
}
fn owner_record(p: &Path) -> Option<Value> {
    let admin = git(p, &["rev-parse", "--absolute-git-dir"]).ok()?;
    read_json(&PathBuf::from(admin).join("OWNER.json"))
        .ok()
        .filter(Value::is_object)
}
fn origin_base(repo: &Path, explicit: Option<&str>) -> Option<(String, String)> {
    let default = git(
        repo,
        &[
            "symbolic-ref",
            "--quiet",
            "--no-recurse",
            "refs/remotes/origin/HEAD",
        ],
    )
    .ok();
    let names = if let Some(s) = explicit {
        vec![format!("refs/remotes/origin/{s}")]
    } else {
        [
            default,
            Some("refs/remotes/origin/main".into()),
            Some("refs/remotes/origin/master".into()),
        ]
        .into_iter()
        .flatten()
        .collect()
    };
    for name in names {
        if !name.starts_with("refs/remotes/origin/") {
            continue;
        }
        let args = [
            "for-each-ref",
            "--format=%(refname)%00%(objectname)%00%(objecttype)%00%(symref)",
            &name,
        ];
        if let Ok(rows) = exact_git(repo, &args) {
            for r in rows.lines() {
                let v: Vec<_> = r.split('\0').collect();
                if v.len() == 4
                    && v[0] == name
                    && full_oid(v[1])
                    && v[2] == "commit"
                    && v[3].is_empty()
                {
                    return Some((name, v[1].into()));
                }
            }
        }
    }
    None
}
fn ancestry(repo: &Path, a: &str, b: &str) -> bool {
    full_oid(a) && full_oid(b) && exact_git(repo, &["merge-base", "--is-ancestor", a, b]).is_ok()
}
fn workspaces(ws: &Path, root: &Path) -> Result<(Vec<PathBuf>, Vec<Value>), String> {
    let mut parents = vec![ws.to_owned()];
    if let Ok(items) = fs::read_dir(root) {
        parents.extend(
            items
                .flatten()
                .filter(|e| e.file_type().is_ok_and(|m| m.is_dir()))
                .map(|e| e.path()),
        )
    }
    let mut grouped: BTreeMap<String, Vec<PathBuf>> = BTreeMap::new();
    for parent in parents {
        let Ok(it) = fs::read_dir(parent) else {
            continue;
        };
        for e in it.flatten() {
            if !e.file_type().is_ok_and(|t| t.is_dir()) || !e.path().join(".git").is_dir() {
                continue;
            }
            let dir = e.path().canonicalize().map_err(err)?;
            let url = git(&dir, &["config", "--get", "remote.origin.url"])
                .ok()
                .filter(|s| !s.is_empty())
                .map(|u| {
                    let u = u
                        .strip_prefix("ssh://git@")
                        .or_else(|| u.strip_prefix("https://"))
                        .or_else(|| u.strip_prefix("http://"))
                        .or_else(|| u.strip_prefix("git@"))
                        .unwrap_or(&u);
                    u.trim_end_matches('/')
                        .trim_end_matches(".git")
                        .replace(':', "/")
                        .to_lowercase()
                })
                .unwrap_or_else(|| format!("local:{}", dir.display()));
            let group = grouped.entry(url).or_default();
            if !group.contains(&dir) {
                group.push(dir);
            }
        }
    }
    let mut repos = vec![];
    let mut clones = vec![];
    for (url, mut group) in grouped {
        group.sort_by_key(|p| {
            let name = p.file_name().unwrap_or_default().to_string_lossy();
            (
                url.rsplit('/').next() != Some(&name.to_lowercase()),
                name.len(),
                p.clone(),
            )
        });
        let main = group.remove(0);
        for other in group {
            clones.push(json!({"path":other,"of":main,"origin":(!url.starts_with("local:")).then_some(&url)}));
        }
        repos.push(main);
    }
    repos.sort();
    clones.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    Ok((repos, clones))
}
pub(crate) fn process_cwds(explicit_codex_close: bool) -> Result<Vec<PathBuf>, String> {
    let rows = open_files(true)?;
    let exempt = if explicit_codex_close {
        let candidates = rows
            .iter()
            .filter_map(|(pid, name, _)| (name == "node_repl").then_some(*pid))
            .collect::<Vec<_>>();
        crate::adapters::desktop_helpers(&candidates)
    } else {
        BTreeSet::new()
    };
    Ok(rows
        .into_iter()
        .filter_map(|(pid, name, p)| (name != "node_repl" || !exempt.contains(&pid)).then_some(p))
        .collect())
}
fn holders() -> Result<Vec<(u32, String, PathBuf)>, String> {
    open_files(false)
}
fn open_files(cwd_only: bool) -> Result<Vec<(u32, String, PathBuf)>, String> {
    // NUL-terminated field output preserves whitespace and newlines in paths.
    let uid = unsafe { libc::getuid() }.to_string();
    let mut args = vec!["-nP", "-w", "-F0pcn"];
    if cwd_only {
        args.extend(["-a", "-d", "cwd", "-u", &uid]);
    }
    let out = command("lsof", &args, &std::env::temp_dir(), 120)?;
    let mut rows = vec![];
    let mut pid = 0;
    let mut name = String::new();
    for item in out.split('\0') {
        let item = item.trim_start_matches('\n');
        if let Some(p) = item.strip_prefix('p') {
            pid = p.parse().map_err(err)?;
            name.clear();
        } else if let Some(s) = item.strip_prefix('c') {
            name = s.into()
        } else if let Some(s) = item.strip_prefix("n/")
            && pid != std::process::id()
        {
            rows.push((
                pid,
                name.clone(),
                PathBuf::from(format!("/{}", s.strip_suffix(" (deleted)").unwrap_or(s))),
            ));
        }
    }
    Ok(rows)
}
struct Evidence {
    sessions: Vec<Value>,
    holders: Vec<(u32, String, PathBuf)>,
    errors: Map<String, Value>,
}
impl Evidence {
    fn collect(providers: &[&str]) -> Result<Self, String> {
        let mut errors = Map::new();
        let mut sessions = vec![];
        for &p in providers {
            if !["claude", "codex", "agy"].contains(&p) {
                return Err(format!("Unknown providers: {p}"));
            }
            let found=crate::sessions::list_for_worktrees(p).and_then(|rows|{
                if rows["more_available"]==true{return Err("Session inventory exceeded the provider limit".into())}
                let list=rows["sessions"].as_array().ok_or("Missing session inventory")?;
                for row in list{
                    if p=="codex" && row["runtime_observed"]==true && row["status"]=="notLoaded" || p=="agy" && row["archived"]==true{continue}
                    let live=row["runtime_observed"]==true;
                    if row["id"].as_str().is_none(){return Err("Missing session identity".into())}
                    sessions.push(json!({"provider":p,"id":row["id"],"cwd":row["cwd"],"state":if live{"alive"}else{"unknown"}}));
                }Ok(())
            });
            if let Err(e) = found {
                errors.insert(p.into(), json!(e));
            }
        }
        let holders = holders().unwrap_or_else(|e| {
            errors.insert("lsof".into(), json!(e));
            vec![]
        });
        Ok(Self {
            sessions,
            holders,
            errors,
        })
    }
}
fn pull_requests(repo: &Path) -> Result<Vec<Value>, String> {
    let out = command(
        "gh",
        &[
            "pr",
            "list",
            "--state",
            "all",
            "--limit",
            "1000",
            "--json",
            "number,state,url,headRefName,headRefOid,mergeCommit,baseRefName,mergedAt",
        ],
        repo,
        60,
    )?;
    serde_json::from_str(&out).map_err(err)
}
fn pr_state<'a>(pulls: &'a [Value], branch: Option<&str>, head: &str) -> Option<&'a Value> {
    let branch = branch?;
    ["OPEN", "MERGED", "CLOSED"].iter().find_map(|s| {
        pulls
            .iter()
            .filter(|r| r["headRefName"] == branch && r["state"] == *s)
            .min_by_key(|r| r["headRefOid"] != head)
    })
}
fn pr_has_head(repo: &Path, pr: &Value, head: &str, base: Option<&str>, fetch: bool) -> bool {
    if pr["state"] != "MERGED"
        || base.is_some_and(|b| pr["baseRefName"].as_str().is_some_and(|p| p != b))
    {
        return false;
    }
    let Some(oid) = pr["headRefOid"].as_str().filter(|v| full_oid(v)) else {
        return false;
    };
    if fetch
        && exact_git(repo, &["cat-file", "-e", &format!("{oid}^{{commit}}")]).is_err()
        && let Some(n) = pr["number"].as_u64()
    {
        let _ = git(
            repo,
            &[
                "fetch",
                "--no-tags",
                "origin",
                &format!("refs/pull/{n}/head"),
            ],
        );
    }
    ancestry(repo, head, oid)
}
fn parse_target(input: &str) -> Result<(Option<u64>, bool), String> {
    let t = input.trim().trim_end_matches('/');
    let bad =
        "--landed-in must be a positive PR number (#N, N, URL) or a commit SHA (7-40 hex chars)";
    if t.is_empty() || t.starts_with('-') || t.chars().any(char::is_whitespace) {
        return Err(bad.into());
    }
    if let Some(s) = t
        .strip_prefix('#')
        .or_else(|| t.rsplit_once("/pull/").map(|(_, n)| n))
    {
        return s
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0)
            .map(|n| (Some(n), false))
            .ok_or_else(|| bad.into());
    }
    let hex = (7..=40).contains(&t.len()) && t.bytes().all(|b| b.is_ascii_hexdigit());
    if t.len() < 40 && t.bytes().all(|b| b.is_ascii_digit()) {
        let positive = t.bytes().any(|c| c != b'0');
        if !positive {
            return Err(bad.into());
        }
        return Ok((t.parse().ok(), hex));
    }
    if hex {
        Ok((None, true))
    } else {
        Err(bad.into())
    }
}
pub(crate) fn validate_landed_in(s: &str) -> Result<(), String> {
    parse_target(s).map(|_| ())
}
fn explicit_landed(
    repo: &Path,
    pulls: &[Value],
    head: &str,
    base: Option<&str>,
    target: &str,
) -> Result<String, String> {
    let target = target.trim().trim_end_matches('/');
    let (number, hex) = parse_target(target)?;
    let mut matches: Vec<_> = pulls
        .iter()
        .filter(|p| number.is_some() && p["number"].as_u64() == number)
        .collect();
    if matches.is_empty() && hex {
        matches = pulls
            .iter()
            .filter(|p| {
                [&p["headRefOid"], &p["mergeCommit"]["oid"]]
                    .iter()
                    .any(|v| {
                        v.as_str()
                            .is_some_and(|s| s.to_lowercase().starts_with(&target.to_lowercase()))
                    })
            })
            .collect()
    }
    if matches.iter().any(|p| p["state"] == "MERGED") {
        matches.retain(|p| p["state"] == "MERGED");
    }
    if matches.len() != 1 {
        return Err("No unique pull request matches --landed-in".into());
    }
    let pr = matches[0];
    if !pr_has_head(repo, pr, head, base, true) {
        return Err("Selected PR does not prove this HEAD landed".into());
    }
    Ok(format!("PR #{} merged containing this HEAD", pr["number"]))
}
// A verbatim patch-id preserves whitespace changes across rebases.
fn patch_id(repo: &Path, base: &str, revision: &str) -> Option<String> {
    use std::io::Seek;
    let fork = exact_git(repo, &["merge-base", base, revision]).ok()?;
    let mut diff = tempfile::tempfile().ok()?;
    let mut child = Command::new("git")
        .args(["diff", "--no-renames", &fork, revision, "--"])
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_GRAFT_FILE", "/dev/null")
        .env("GIT_NO_LAZY_FETCH", "1")
        .current_dir(repo)
        .stdout(diff.try_clone().ok()?)
        .stderr(Stdio::null())
        .stdin(Stdio::null())
        .spawn()
        .ok()?;
    if !finish(&mut child) || diff.metadata().ok()?.len() == 0 {
        return None;
    }
    diff.rewind().ok()?;
    let mut result = tempfile::tempfile().ok()?;
    let mut child = Command::new("git")
        .args(["patch-id", "--verbatim"])
        .current_dir(repo)
        .stdin(diff)
        .stdout(result.try_clone().ok()?)
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    if !finish(&mut child) {
        return None;
    }
    result.rewind().ok()?;
    let mut id = String::new();
    result.take(256).read_to_string(&mut id).ok()?;
    id.split_whitespace()
        .next()
        .filter(|v| full_oid(v))
        .map(str::to_owned)
}
fn finish(child: &mut std::process::Child) -> bool {
    match child.wait_timeout(Duration::from_secs(60)) {
        Ok(Some(s)) => s.success(),
        _ => {
            let _ = child.kill();
            let _ = child.wait();
            false
        }
    }
}
fn fetch_pr(repo: &Path, pr: &Value) -> bool {
    let Some(oid) = pr["headRefOid"].as_str().filter(|s| full_oid(s)) else {
        return false;
    };
    if exact_git(repo, &["cat-file", "-e", &format!("{oid}^{{commit}}")]).is_err() {
        let Some(number) = pr["number"].as_u64().filter(|n| *n > 0) else {
            return false;
        };
        if git(
            repo,
            &[
                "fetch",
                "--no-tags",
                "origin",
                &format!("refs/pull/{number}/head"),
            ],
        )
        .is_err()
        {
            return false;
        }
    }
    exact_git(repo, &["cat-file", "-e", &format!("{oid}^{{commit}}")]).is_ok()
}
fn merged_ancestor<'a>(
    repo: &Path,
    pulls: &'a [Value],
    head: &str,
    base: &str,
    fork: &str,
    branch: Option<&str>,
) -> Option<&'a Value> {
    let mut prs: Vec<_> = pulls
        .iter()
        .filter(|p| {
            p["state"] == "MERGED"
                && p["headRefOid"].as_str().is_some_and(full_oid)
                && branch.is_none_or(|b| p["baseRefName"].as_str().is_none_or(|name| name == b))
        })
        .collect();
    prs.sort_by(|a, b| {
        b["mergedAt"]
            .as_str()
            .cmp(&a["mergedAt"].as_str())
            .then(b["number"].as_u64().cmp(&a["number"].as_u64()))
    });
    let mut seen = BTreeSet::new();
    prs.retain(|p| seen.insert(p["headRefOid"].as_str().unwrap()));
    let mut missing = vec![];
    for p in prs {
        let oid = p["headRefOid"].as_str().unwrap();
        if exact_git(repo, &["cat-file", "-e", &format!("{oid}^{{commit}}")]).is_err() {
            missing.push(p);
        } else if ancestry(repo, head, oid) {
            return Some(p);
        }
    }
    if missing.is_empty() {
        return None;
    }
    let recent = exact_git(repo, &["rev-list", &format!("{fork}..{base}")]).ok()?;
    let recent: BTreeSet<_> = recent.lines().collect();
    let mut fetched = 0;
    for p in missing {
        if let Some(mc) = p["mergeCommit"]["oid"].as_str().filter(|s| full_oid(s))
            && !recent.contains(mc)
            && exact_git(repo, &["cat-file", "-e", &format!("{mc}^{{commit}}")]).is_ok()
        {
            continue;
        }
        if fetched == 20 {
            break;
        }
        fetched += 1;
        if fetch_pr(repo, p) && ancestry(repo, head, p["headRefOid"].as_str().unwrap()) {
            return Some(p);
        }
    }
    None
}
fn landed(
    repo: &Path,
    pulls: &[Value],
    head: &str,
    base: Option<&(String, String)>,
    pr: Option<&Value>,
    target: Option<&str>,
) -> Result<String, String> {
    let branch = base.and_then(|(n, _)| n.strip_prefix("refs/remotes/origin/"));
    if let Some(t) = target {
        return explicit_landed(repo, pulls, head, branch, t);
    }
    if let Some(pr) = pr
        && pr["state"] == "MERGED"
        && pr["headRefOid"] == head
    {
        return Ok(format!("PR #{} merged at this HEAD", pr["number"]));
    }
    let (_, oid) = base.ok_or("no origin base branch to compare with")?;
    if let Some(p) = pr
        && p["state"] == "MERGED"
        && fetch_pr(repo, p)
        && let Some(twin) = p["headRefOid"]
            .as_str()
            .and_then(|revision| patch_id(repo, oid, revision))
        && patch_id(repo, oid, head).as_deref() == Some(twin.as_str())
    {
        return Ok(format!(
            "PR #{} merged a rebase of this HEAD (same patch-id)",
            p["number"]
        ));
    }
    if ancestry(repo, head, oid) {
        return Ok("HEAD reachable from origin base".into());
    }
    let fork = exact_git(repo, &["merge-base", head, oid])?;
    let diff = exact_git(
        repo,
        &["diff", "-z", "--no-renames", "--name-only", &fork, head],
    )?;
    let changed: Vec<_> = diff
        .split('\0')
        .filter(|s| !s.is_empty())
        .map(|s| format!(":(literal){s}"))
        .collect();
    let mut args = vec!["diff", "--quiet", "--no-renames", head, oid, "--"];
    args.extend(changed.iter().map(String::as_str));
    if changed.is_empty() || exact_git(repo, &args).is_ok() {
        return Ok("changed paths equal the origin base".into());
    }
    if let Some(p) = merged_ancestor(repo, pulls, head, oid, &fork, branch) {
        return Ok(format!("PR #{} merged containing this HEAD", p["number"]));
    }
    Err("changed paths differ from the origin base".into())
}
fn inside(path: &Path, dir: &Path) -> bool {
    path.canonicalize()
        .unwrap_or_else(|_| path.to_owned())
        .starts_with(dir)
}
struct Repo<'a> {
    dir: &'a Path,
    root: &'a Path,
    base: Option<(String, String)>,
    pulls: Result<Vec<Value>, String>,
    evidence: &'a Evidence,
}
impl Repo<'_> {
    fn assess(&self, entry: &Value, target: Option<&str>, single: bool) -> Result<Value, String> {
        let path = Path::new(entry["path"].as_str().ok_or("Invalid worktree path")?);
        let head = entry["HEAD"].as_str().unwrap_or("");
        let branch = entry["branch"]
            .as_str()
            .and_then(|r| r.strip_prefix("refs/heads/"));
        let location = if path == self.dir {
            "main"
        } else if inside(path, &self.dir.join(".claude/worktrees"))
            || inside(path, &home()?.join(".codex/worktrees"))
        {
            "harness"
        } else if inside(path, self.root) {
            "root"
        } else {
            "other"
        };
        let mut row = json!({"path":path,"repo":self.dir.file_name().and_then(|s|s.to_str()),"location":location,"branch":branch,
            "detached":entry.get("detached").is_some(),"head":head.get(..12).unwrap_or(head),"action":"keep"});
        if location == "main" || !path.is_dir() {
            row["reasons"] = json!([if location == "main" {
                "main checkout"
            } else {
                "directory is missing"
            }]);
            return Ok(row);
        }
        let mut reasons = vec![];
        if location == "harness" {
            reasons.push("harness-owned location; left to its harness".into())
        }
        if single && location != "root" {
            reasons.push("outside the managed .worktrees root".into())
        }
        if entry.get("locked").is_some() {
            reasons.push("locked".into())
        }
        if inside(&std::env::current_dir().map_err(err)?, path) {
            reasons.push("command cwd is inside the worktree".into())
        }
        row["owner"] = owner_record(path).unwrap_or(Value::Null);
        if row["owner"].is_null() {
            reasons.push("no OWNER.json; adopt it to make it sweepable".into())
        }
        let dirty = git(path, &["status", "--porcelain", "--untracked-files=all"])
            .ok()
            .map(|s| s.lines().count());
        if dirty != Some(0) {
            reasons.push(dirty.map_or("git status failed".into(), |n| {
                format!("dirty: {n} modified or untracked files")
            }))
        }
        row["dirty"] = json!(dirty);
        let pulls = self.pulls.as_ref().ok().map(Vec::as_slice).unwrap_or(&[]);
        let pr = pr_state(pulls, branch, head);
        row["pr"]=pr.map(|p|json!({"state":p["state"].as_str().unwrap_or("").to_lowercase(),"number":p["number"],"url":p["url"],"head":p["headRefOid"]}))
            .unwrap_or_else(||json!({"state":if self.pulls.is_err(){"unknown"}else{"none"}}));
        let landing = landed(self.dir, pulls, head, self.base.as_ref(), pr, target);
        row["landed"] = json!(landing.is_ok());
        let mut retain = single
            && target.is_none()
            && location == "root"
            && branch.is_some()
            && row["owner"]["purpose"] != "pin";
        row["landed_by"] = match landing {
            Ok(v) => json!(v),
            Err(e) => {
                if !retain {
                    reasons.push(format!("not landed: {e}"))
                }
                json!(e)
            }
        };
        retain &= row["landed"] == false;
        if let Some(p) = pr
            && (p["state"] == "OPEN"
                || p["state"] == "CLOSED" && (target.is_none() || row["landed"] == false))
        {
            reasons.push(format!("PR #{} is {}", p["number"], row["pr"]["state"]))
        }
        if self.pulls.is_err() && (branch.is_some() || target.is_some()) {
            reasons.push("PR lookup failed".into())
        }
        let owner_id = row["owner"]["session"].as_str();
        let same_caller = single
            && owner_id.is_some()
            && [
                ("claude", "CLAUDE_CODE_SESSION_ID"),
                ("codex", "CODEX_THREAD_ID"),
            ]
            .into_iter()
            .find_map(|(p, k)| {
                std::env::var(k)
                    .ok()
                    .filter(|s| !s.is_empty())
                    .map(|s| (p, s))
            })
            .is_some_and(|(p, id)| row["owner"]["provider"] == p && owner_id == Some(id.as_str()));
        if !same_caller
            && owner_id.is_some_and(|id| self.evidence.sessions.iter().any(|s| s["id"] == id))
        {
            reasons.push("owner session is alive or possibly alive".into())
        }
        let using: Vec<_> = self
            .evidence
            .sessions
            .iter()
            .filter(|s| {
                s["cwd"]
                    .as_str()
                    .is_some_and(|cwd| inside(Path::new(cwd), path))
            })
            .collect();
        let open: BTreeSet<_> = self
            .evidence
            .holders
            .iter()
            .filter(|(_, _, p)| inside(p, path))
            .map(|(pid, name, _)| (pid, name))
            .collect();
        if !using.is_empty() {
            reasons.push(format!("{} live session cwd inside", using.len()))
        }
        if !open.is_empty() {
            reasons.push(format!("{} processes have files or cwd inside", open.len()))
        }
        for k in self.evidence.errors.keys() {
            reasons.push(if k == "lsof" {
                "open-file check (lsof) failed".into()
            } else {
                format!("{k} session discovery failed")
            });
        }
        if row["detached"] == true
            && !self
                .base
                .as_ref()
                .is_some_and(|(_, oid)| ancestry(self.dir, head, oid))
        {
            reasons.push("detached HEAD is not reachable from the origin base".into())
        }
        let git_dir = git(path, &["rev-parse", "--absolute-git-dir"])
            .ok()
            .map(PathBuf::from);
        row["last_touched"] = json!(
            git_dir
                .and_then(|dir| ["index", "HEAD", "logs/HEAD"]
                    .iter()
                    .filter_map(|p| fs::metadata(dir.join(p)).ok()?.modified().ok())
                    .max())
                .map(|t| chrono::DateTime::<chrono::Utc>::from(t)
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, false))
        );
        row["open_by"] = json!(
            open.into_iter()
                .map(|(pid, cmd)| json!({"pid":pid,"command":cmd}))
                .collect::<Vec<_>>()
        );
        row["in_use_by"] = json!(using);
        row["action"] = json!(if reasons.is_empty() {
            if retain { "retain" } else { "remove" }
        } else {
            "keep"
        });
        row["reasons"] = json!(reasons);
        Ok(row)
    }
}
fn check_entry(repo: &Path, entry: &Value, row: &Value) -> Result<(), String> {
    if !entries(repo)?.contains(entry)
        || owner_record(Path::new(entry["path"].as_str().ok_or("Missing path")?)).as_ref()
            != Some(&row["owner"])
    {
        return Err("worktree registration, HEAD or owner changed".into());
    }
    Ok(())
}
fn direct_refs(repo: &Path, prefix: &str) -> Result<Vec<Vec<String>>, String> {
    exact_git(
        repo,
        &[
            "for-each-ref",
            "--format=%(refname)%00%(objectname)%00%(objecttype)%00%(symref)",
            prefix,
        ],
    )?
    .lines()
    .map(|s| {
        let vals: Vec<_> = s.split('\0').map(str::to_owned).collect();
        if vals.len() != 4 {
            Err("Malformed Git ref list".into())
        } else {
            Ok(vals)
        }
    })
    .collect()
}
// Prepare validates expected OIDs and locks every involved ref. While the locks
// are held, reject symbolic refs (an OID check alone also matches a symref).
fn transaction(repo: &Path, ops: &[(&str, &str, &str)]) -> Result<(), String> {
    use std::os::fd::AsRawFd;
    let mut text = "start\n".to_owned();
    for (op, r, oid) in ops {
        if !full_oid(oid)
            || oid.bytes().all(|b| b == b'0')
            || !["verify", "delete", "create"].contains(op)
            || git(repo, &["check-ref-format", r]).is_err()
        {
            return Err("Invalid ref transaction".into());
        }
        text.push_str(&format!("option no-deref\n{op} {r} {oid}\n"));
    }
    text.push_str("prepare\n");
    let mut child = Command::new("git")
        .args(["update-ref", "--stdin"])
        .current_dir(repo)
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_GRAFT_FILE", "/dev/null")
        .env("GIT_NO_LAZY_FETCH", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(err)?;
    let attempt = (|| -> Result<(), String> {
        let mut input = child.stdin.take().ok_or("Git transaction stdin missing")?;
        let mut out = child
            .stdout
            .take()
            .ok_or("Git transaction stdout missing")?;
        input
            .write_all(text.as_bytes())
            .and_then(|()| input.flush())
            .map_err(err)?;
        let expect = b"start: ok\nprepare: ok\n";
        let mut buf = [0; 22];
        let mut got = 0;
        let end = std::time::Instant::now() + Duration::from_secs(60);
        while got < expect.len() {
            let ms = end
                .saturating_duration_since(std::time::Instant::now())
                .as_millis();
            let mut poll = libc::pollfd {
                fd: out.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            if ms == 0 || unsafe { libc::poll(&mut poll, 1, ms as i32) } <= 0 {
                return Err("Git ref transaction prepare timed out".into());
            }
            let n = out.read(&mut buf[got..]).map_err(err)?;
            if n == 0 {
                return Err("Git ref transaction prepare failed".into());
            }
            got += n;
        }
        if &buf != expect {
            return Err("Git ref transaction prepare not confirmed".into());
        }
        for (_, r, _) in ops {
            // A direct or absent ref must yield 1. Signal/error states are not proof.
            let mut probe = Command::new("git")
                .args(["symbolic-ref", "--quiet", "--no-recurse", r])
                .current_dir(repo)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(err)?;
            let status = probe.wait_timeout(Duration::from_secs(10)).map_err(err)?;
            if status.is_none() {
                let _ = probe.kill();
                let _ = probe.wait();
            }
            if status.and_then(|s| s.code()) != Some(1) {
                return Err(format!("expected a direct ref: {r}"));
            }
        }
        input.write_all(b"commit\n").map_err(err)?;
        drop(input);
        let status = child.wait_timeout(Duration::from_secs(60)).map_err(err)?;
        if !status.is_some_and(|s| s.success()) {
            return Err("Git ref transaction commit failed".into());
        }
        Ok(())
    })();
    if attempt.is_err()
        && child
            .wait_timeout(Duration::from_secs(1))
            .ok()
            .flatten()
            .is_none()
    {
        // EOF on the transaction input asks Git to abort and release its locks.
        let _ = child.kill();
        let _ = child.wait();
    }
    attempt
}
fn remove(repo: &Path, entry: &Value, row: &Value) -> Value {
    let mut result = json!({"removed":false});
    let attempt = (|| -> Result<(), String> {
        let p = Path::new(entry["path"].as_str().ok_or("Missing worktree path")?);
        let head = entry["HEAD"]
            .as_str()
            .filter(|s| full_oid(s))
            .ok_or("Missing worktree HEAD")?;
        let branch = entry["branch"].as_str();
        if branch.is_some_and(|b| !b.starts_with("refs/heads/")) {
            return Err("worktree branch is outside refs/heads".into());
        }
        if !git(p, &["status", "--porcelain", "--untracked-files=all"])?.is_empty() {
            return Err("became dirty".into());
        }
        if holders()?.iter().any(|(_, _, f)| inside(f, p)) {
            return Err("a process opened it".into());
        }
        check_entry(repo, entry, row)?;
        let retained = format!("refs/bridge/closed/{head}");
        let retain = row["action"] == "retain";
        if retain {
            let refs = direct_refs(repo, &retained)?;
            let op = match refs.as_slice() {
                [] => "create",
                [v] if v == &[retained.as_str(), head, "commit", ""] => "verify",
                _ => return Err("retention ref collision".into()),
            };
            transaction(
                repo,
                &[
                    ("verify", branch.ok_or("Missing branch to retain")?, head),
                    (op, &retained, head),
                ],
            )?;
            result["retained_ref"] = json!(retained);
            result["retained_tip"] = json!(head);
            result["retention_reason"] = row["landed_by"].clone();
            check_entry(repo, entry, row)?;
        }
        git(repo, &["worktree", "remove", "--", strpath(p)?])?;
        if let Some(b) = branch {
            let verify = (|| -> Result<(), String> {
                if entries(repo)?.iter().any(|e| e["branch"] == b) {
                    return Err("branch is checked out".into());
                }
                let mut ops = vec![];
                if retain {
                    ops.push(("verify", retained.as_str(), head));
                }
                ops.push(("delete", b, head));
                transaction(repo, &ops)
            })();
            if let Err(e) = verify {
                result["worktree_removed"] = json!(true);
                return Err(format!("worktree removed; branch deletion failed: {e}"));
            }
        }
        result["removed"] = json!(true);
        result["branch_deleted"] = row["branch"].clone();
        Ok(())
    })();
    if let Err(e) = attempt {
        result["reason"] = json!(e)
    }
    result
}
fn retained(
    repo: &Path,
    base: Option<&(String, String)>,
    apply: bool,
) -> Result<Vec<Value>, String> {
    let mut rows = vec![];
    for v in direct_refs(repo, "refs/bridge/closed/")? {
        let refname = &v[0];
        let tip = &v[1];
        let mut row = json!({"repo":repo,"ref":refname,"tip":tip,"base":base.map(|v|&v.0),"base_tip":base.map(|v|&v.1),"action":"keep"});
        if *refname != format!("refs/bridge/closed/{tip}") || v[2] != "commit" || !v[3].is_empty() {
            row["reason"] = json!("not a direct retained tip matching its ref name")
        } else if let Some((base, oid)) = base {
            if ancestry(repo, tip, oid) {
                row["action"] = json!("expire");
                let res = if apply {
                    transaction(repo, &[("verify", base, oid), ("delete", refname, tip)])
                } else {
                    Err("dry run".into())
                };
                row["result"] = match res {
                    Ok(()) => json!({"expired":true}),
                    Err(e) => json!({"expired":false,"reason":e}),
                };
            } else {
                row["reason"] = json!("tip is not reachable from the origin base")
            }
        } else {
            row["reason"] = json!("no configured origin base")
        }
        rows.push(row);
    }
    Ok(rows)
}
pub(super) fn remove_one(
    places: &Places,
    spec: &Path,
    target: Option<&str>,
) -> Result<i32, String> {
    let (_, root) = places.paths()?;
    let p = if !spec.is_absolute()
        && spec.components().count() == 2
        && spec
            .components()
            .all(|v| matches!(v, std::path::Component::Normal(_)))
        && (root.join(spec).exists() || !spec.exists())
    {
        root.join(spec)
    } else {
        expand(spec)?
    };
    if let Some(v) = target {
        validate_landed_in(v)?;
    }
    let result = remove_path(p, &root, target, None);
    output(&result)?;
    Ok(i32::from(result["removed"] != true))
}
pub(crate) fn remove_closed(
    cwd: &Path,
    provider: &str,
    sid: &str,
    landed_in: Option<&str>,
) -> Result<Value, String> {
    if let Some(s) = landed_in {
        validate_landed_in(s)?;
    }
    let ws = std::env::var_os("AGENT_BRIDGE_WORKSPACE")
        .map(PathBuf::from)
        .or_else(|| checkout(cwd).ok()?.parent().map(Path::to_owned));
    let (_, root) = Places {
        workspace: ws,
        root: None,
    }
    .paths()?;
    Ok(remove_path(
        expand(cwd)?,
        &root,
        landed_in,
        Some((provider, sid)),
    ))
}
fn remove_path(
    p: PathBuf,
    root: &Path,
    target: Option<&str>,
    closed: Option<(&str, &str)>,
) -> Value {
    let mut result = json!({"path":p,"branch":null,"removed":false});
    let attempt = (|| -> Result<(), String> {
        let cwd = p.canonicalize().map_err(err)?;
        let path = PathBuf::from(git(&cwd, &["rev-parse", "--show-toplevel"])?)
            .canonicalize()
            .map_err(err)?;
        let dir = checkout(&path)?;
        let entry = entries(&dir)?
            .into_iter()
            .find(|e| e["path"].as_str() == path.to_str())
            .ok_or("path not in a registered worktree")?;
        result["path"] = json!(path);
        result["branch"] = json!(
            entry["branch"]
                .as_str()
                .and_then(|s| s.strip_prefix("refs/heads/"))
        );
        if dir == path {
            return Err("main checkout".into());
        }
        if !inside(&path, root) || path == root {
            return Err("outside the managed .worktrees root".into());
        }
        if inside(&std::env::current_dir().map_err(err)?, &path) {
            return Err("command cwd is inside the worktree".into());
        }
        let mut ev = Evidence::collect(&["claude", "codex", "agy"])?;
        if let Some((provider, sid)) = closed {
            ev.sessions
                .retain(|s| !(s["provider"] == provider && s["id"] == sid));
        }
        let repo = Repo {
            dir: &dir,
            root,
            base: origin_base(&dir, None),
            evidence: &ev,
            pulls: if entry["branch"].is_string() || target.is_some() {
                pull_requests(&dir)
            } else {
                Ok(vec![])
            },
        };
        let row = repo.assess(&entry, target, true)?;
        if row["action"] == "keep" {
            return Err(row["reasons"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join("; "));
        }
        let mut outcome = remove(&dir, &entry, &row);
        outcome
            .as_object_mut()
            .unwrap()
            .shift_remove("branch_deleted");
        result
            .as_object_mut()
            .unwrap()
            .extend(outcome.as_object().unwrap().clone());
        Ok(())
    })();
    if let Err(e) = attempt {
        result["reason"] = json!(e)
    }
    result
}
pub(super) fn survey(o: Survey, apply: Option<bool>) -> Result<i32, String> {
    let (ws, root) = o.places.paths()?;
    let providers: Vec<_> = o.providers.split(',').filter(|p| !p.is_empty()).collect();
    let ev = Evidence::collect(&providers)?;
    let mut errors = ev.errors.clone();
    let (mut repos, mut clones) = workspaces(&ws, &root)?;
    if let Some(f) = o.repo {
        repos.retain(|r| {
            r.file_name().and_then(|s| s.to_str()) == Some(&f) || r.to_str() == Some(&f)
        });
        clones.retain(|c| repos.iter().any(|r| r.to_str() == c["of"].as_str()));
    }
    let mut rows = vec![];
    let mut refs = vec![];
    for dir in repos {
        let observe = (|| -> Result<(), String> {
            let entries = entries(&dir)?;
            let repo = Repo {
                dir: &dir,
                root: &root,
                evidence: &ev,
                base: origin_base(&dir, o.base.as_deref()),
                pulls: if entries.len() > 1 {
                    pull_requests(&dir)
                } else {
                    Ok(vec![])
                },
            };
            for entry in entries {
                let mut row = repo.assess(&entry, None, false)?;
                if let Some(do_apply) = apply
                    && row["action"] == "remove"
                {
                    row["result"] = if do_apply {
                        remove(&dir, &entry, &row)
                    } else {
                        json!({"removed":false,"reason":"dry run"})
                    };
                }
                rows.push(row);
            }
            if let Some(do_apply) = apply {
                refs.extend(retained(&dir, repo.base.as_ref(), do_apply)?);
            }
            Ok(())
        })();
        if let Err(e) = observe {
            errors.insert(format!("repo {}", dir.display()), json!(e));
        }
    }
    let removable = rows.iter().filter(|r| r["action"] == "remove").count();
    let removed = rows
        .iter()
        .filter(|r| r["result"]["removed"] == true)
        .count();
    let expirable = refs.iter().filter(|r| r["action"] == "expire").count();
    let expired = refs
        .iter()
        .filter(|r| r["result"]["expired"] == true)
        .count();
    let mut report = json!({"workspace":ws,"root":root,"providers":providers,"clones":clones,"errors":errors,"worktrees":rows});
    if let Some(apply) = apply {
        report["applied"] = json!(apply);
        report["retained_refs"] = json!(refs);
        report["summary"] = json!({"removable":removable,"removed":removed,"keep":rows.iter().filter(|r|r["location"]!="main").count()-removable,
            "clones":clones.len(),"retention_expirable":expirable,"retention_expired":expired,"retention_keep":refs.len()-expirable});
    }
    if o.text {
        println!("workspace {}  root {}", ws.display(), root.display());
        for (k, v) in errors {
            println!("! {k}: {}", v.as_str().unwrap_or(""));
        }
        for r in rows {
            if apply.is_some() && r["location"] == "main" {
                continue;
            }
            println!(
                "{} {} {} [{}]",
                r["action"].as_str().unwrap_or(""),
                r["location"].as_str().unwrap_or(""),
                r["path"].as_str().unwrap_or(""),
                r["branch"].as_str().unwrap_or("detached")
            );
            for why in r["reasons"].as_array().into_iter().flatten() {
                println!("       - {}", why.as_str().unwrap_or(""));
            }
        }
        if apply.is_some() {
            println!("{}", report["summary"])
        }
    } else {
        output(&report)?
    }
    Ok(i32::from(
        apply == Some(true) && (removed != removable || expired != expirable),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repo_fixture() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        git(path, &["init", "--quiet", "-b", "main"]).unwrap();
        git(
            path,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "--allow-empty",
                "--quiet",
                "-m",
                "initial",
            ],
        )
        .unwrap();
        dir
    }

    #[test]
    fn retained_ref_transaction_refuses_symbolic_or_changed_references() {
        let root = repo_fixture();
        let repo = root.path();
        let head = git(repo, &["rev-parse", "HEAD"]).unwrap();
        let item = format!("refs/bridge/closed/{head}");
        transaction(
            repo,
            &[
                ("verify", "refs/heads/main", &head),
                ("create", &item, &head),
            ],
        )
        .unwrap();
        git(
            repo,
            &["symbolic-ref", "refs/heads/alias", "refs/heads/main"],
        )
        .unwrap();
        assert!(transaction(repo, &[("delete", "refs/heads/alias", &head)]).is_err());
        assert_eq!(git(repo, &["rev-parse", "refs/heads/main"]).unwrap(), head);
        assert!(transaction(repo, &[("delete", &item, &"0".repeat(40))]).is_err());
        transaction(
            repo,
            &[
                ("verify", "refs/heads/main", &head),
                ("delete", &item, &head),
            ],
        )
        .unwrap();
        assert!(git(repo, &["rev-parse", "--verify", &item]).is_err());
    }

    #[test]
    fn retirement_requires_an_owned_and_clean_worktree_with_known_live_use() {
        let root = repo_fixture();
        let repo = root.path();
        let dir = tempfile::tempdir().unwrap();
        let ep = dir.path().join("worker");
        let p = strpath(&ep).unwrap();
        git(
            repo,
            &["worktree", "add", "--quiet", "-b", "work", "--", p, "main"],
        )
        .unwrap();
        let entry = entries(repo)
            .unwrap()
            .into_iter()
            .find(|e| e["path"] == p)
            .unwrap();
        let mut evidence = Evidence {
            sessions: vec![],
            holders: vec![],
            errors: Map::new(),
        };
        let head = git(repo, &["rev-parse", "HEAD"]).unwrap();
        let assess = |ev: &Evidence| {
            Repo {
                dir: repo,
                root: dir.path(),
                base: Some(("refs/remotes/origin/main".into(), head.clone())),
                pulls: Ok(vec![]),
                evidence: ev,
            }
            .assess(&entry, None, false)
            .unwrap()
        };
        assert_eq!(assess(&evidence)["action"], "keep");
        let admin = PathBuf::from(git(&ep, &["rev-parse", "--absolute-git-dir"]).unwrap());
        fs::write(
            admin.join("OWNER.json"),
            br#"{"agent":"runner","issue":"7","purpose":"work","session":"example"}"#,
        )
        .unwrap();
        assert_eq!(assess(&evidence)["action"], "remove");
        fs::write(ep.join("new-file"), "data").unwrap();
        assert_eq!(assess(&evidence)["action"], "keep");
        fs::remove_file(ep.join("new-file")).unwrap();
        evidence.holders.push((123, "fixture".into(), ep.clone()));
        assert_eq!(assess(&evidence)["action"], "keep");
        evidence.holders.clear();
        evidence.errors.insert("codex".into(), json!("unavailable"));
        assert_eq!(assess(&evidence)["action"], "keep");
        evidence.errors.clear();
        evidence
            .sessions
            .push(json!({"id":"example","provider":"claude","state":"alive","cwd":"/tmp"}));
        assert_eq!(assess(&evidence)["action"], "keep");
    }
}
