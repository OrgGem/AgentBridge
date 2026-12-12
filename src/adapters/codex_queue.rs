//! Signed macOS Desktop queue. Only fixed notices or the exact root archive instruction can cross this path.
use super::{DispatchResult, Failure, owned_directory, process, remaining};
use crate::wire;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    env, fs,
    os::unix::fs::MetadataExt,
    path::Path,
    process::Command,
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

const APP: &str = "/Applications/ChatGPT.app";
const CLI_BUNDLE: &str = "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app";
pub(super) const CLI: &str =
    "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex";
const UNKNOWN: &str =
    "Codex Desktop queue acceptance is unknown. Check the receiving chat before resolving.";
const STORE_ERROR: &str =
    "Codex Desktop queue could not verify the saved thread in the default state store";
const OWNER_ERROR: &str = "No unique local Desktop queue owner";

pub(super) fn permitted(socket: &Path) -> bool {
    wire::expand_home(socket) == wire::default_socket() && default_desktop()
}
fn default_desktop() -> bool {
    cfg!(target_os = "macos")
        && [
            "CODEX_HOME",
            "CODEX_SQLITE_HOME",
            "CODEX_EXEC_SERVER_URL",
            "AGENT_BRIDGE_CODEX_IPC",
        ]
        .iter()
        .all(|s| env::var_os(s).is_none_or(|v| v.is_empty()))
}

pub(super) fn owned_file(path: &Path) -> bool {
    path.parent().is_some_and(owned_directory)
        && fs::symlink_metadata(path).is_ok_and(|m| {
            m.is_file() && m.uid() == unsafe { libc::getuid() } && m.mode() & 0o022 == 0
        })
}
fn probe(cmd: &mut Command, deadline: Instant, why: &'static str) -> DispatchResult<String> {
    let raw = process::capture(cmd, deadline).map_err(|_| Failure::Before(why))?;
    String::from_utf8(raw).map_err(|_| Failure::Before(why))
}
fn signature(bundle: &str, id: &str, deadline: Instant) -> DispatchResult<()> {
    let requirement = format!(
        "-R=anchor apple generic and certificate leaf[subject.OU] = \"2DC432GLL2\" and identifier \"{id}\""
    );
    probe(
        Command::new("/usr/bin/codesign").args(["--verify", "--strict", &requirement, bundle]),
        deadline,
        "Codex Desktop queue code signature could not be verified",
    )?;
    Ok(())
}
fn helper(path: &str) -> bool {
    path.starts_with(
        "/Applications/ChatGPT.app/Contents/Frameworks/Codex Framework.framework/Versions/",
    ) && path.ends_with("/Helpers/Codex (Aperitif).app/Contents/MacOS/Codex (Aperitif)")
}
fn valid_pid(s: &str) -> bool {
    !s.starts_with('0') && s.len() <= 10 && s.parse::<i32>().is_ok_and(|p| p > 0)
}
pub(super) fn verify_owner(queue: &Path, deadline: Instant) -> DispatchResult<String> {
    let pid;
    let end = deadline.min(Instant::now() + Duration::from_secs(10));
    loop {
        let raw = probe(
            Command::new("/usr/sbin/lsof").args(["-t", "--"]).arg(queue),
            deadline,
            OWNER_ERROR,
        )?;
        let mut pids: Vec<_> = raw.split_whitespace().collect();
        pids.sort_unstable();
        pids.dedup();
        if pids.iter().any(|p| !valid_pid(p)) || pids.is_empty() {
            return Err(Failure::Before(OWNER_ERROR));
        }
        if pids.len() == 1 {
            pid = pids.remove(0).to_owned();
            break;
        }
        if end.saturating_duration_since(Instant::now()) <= Duration::from_millis(200) {
            return Err(Failure::Before(OWNER_ERROR));
        }
        thread::sleep(Duration::from_millis(200));
    }
    let uid = unsafe { libc::getuid() }.to_string();
    let row = probe(
        Command::new("/bin/ps").args(["-ww", "-p", &pid, "-o", "uid=,ppid=,command="]),
        deadline,
        OWNER_ERROR,
    )?;
    let mut fields = row.split_whitespace();
    if fields.next() != Some(uid.as_str()) {
        return Err(Failure::Before(OWNER_ERROR));
    }
    let parent = fields
        .next()
        .filter(|p| valid_pid(p))
        .ok_or(Failure::Before(OWNER_ERROR))?;
    if fields.next() != Some(CLI) {
        return Err(Failure::Before(OWNER_ERROR));
    }
    let args: Vec<_> = fields.collect();
    if !args.contains(&"app-server")
        || args
            .iter()
            .any(|a| *a == "--listen" || a.starts_with("--listen="))
    {
        return Err(Failure::Before(OWNER_ERROR));
    }
    let parent_row = probe(
        Command::new("/bin/ps").args(["-ww", "-p", parent, "-o", "uid=,comm="]),
        deadline,
        OWNER_ERROR,
    )?;
    let (parent_uid, parent_exe) = parent_row
        .trim()
        .split_once(char::is_whitespace)
        .ok_or(Failure::Before(OWNER_ERROR))?;
    if parent_uid != uid || !helper(parent_exe.trim_start()) {
        return Err(Failure::Before(OWNER_ERROR));
    }
    // Verify executable from kernel comm rather than trusting argv[0] alone.
    let executable = probe(
        Command::new("/bin/ps").args(["-ww", "-p", &pid, "-o", "comm="]),
        deadline,
        OWNER_ERROR,
    )?;
    if executable.trim() != CLI {
        return Err(Failure::Before(OWNER_ERROR));
    }
    Ok(format!("{pid} {parent} {}", parent_exe.trim_start()))
}
pub(super) fn stores(
    deadline: Instant,
) -> DispatchResult<(std::path::PathBuf, std::path::PathBuf)> {
    signature(CLI_BUNDLE, "codex", deadline)?;
    let root = env::home_dir()
        .ok_or(Failure::Before(STORE_ERROR))?
        .join(".codex");
    let db =
        super::codex::configured_state(CLI, deadline).map_err(|_| Failure::Before(STORE_ERROR))?;
    let queue = root.join("queue_1.sqlite");
    if db != root.join("state_5.sqlite") || !owned_file(&queue) {
        return Err(Failure::Before(STORE_ERROR));
    }
    Ok((db, queue))
}
fn checked_stores(
    route: &Value,
    deadline: Instant,
) -> DispatchResult<(std::path::PathBuf, std::path::PathBuf)> {
    if !matches!(
        route["executable"].as_str(),
        None | Some("codex") | Some(CLI)
    ) {
        return Err(Failure::Before(
            "Codex Desktop queue requires the default route executable",
        ));
    }
    stores(deadline)
}

fn check(route: &Value, sid: &str, deadline: Instant) -> DispatchResult<()> {
    let (db, queue) = checked_stores(route, deadline)?;
    let conn = Connection::open_with_flags(&db, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| Failure::Before(STORE_ERROR))?;
    conn.busy_timeout(Duration::from_millis(100))
        .map_err(|_| Failure::Before(STORE_ERROR))?;
    let (saved, archived): (String, i64) = conn
        .query_row(
            "SELECT cwd, archived FROM threads WHERE id=?1",
            [sid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|_| Failure::Before(STORE_ERROR))?;
    let registered = route["cwd"].as_str().ok_or(Failure::Before(STORE_ERROR))?;
    if !Path::new(&saved).is_absolute()
        || !fs::canonicalize(registered).is_ok_and(|p| fs::canonicalize(&saved).ok() == Some(p))
    {
        return Err(Failure::Before(
            "Codex Desktop queue saved workspace differs from the route cwd",
        ));
    }
    if archived == 1 {
        return Err(Failure::Archived);
    }
    if archived != 0 {
        return Err(Failure::Before(STORE_ERROR));
    }
    drop(conn);
    verify_owner(&queue, deadline).map(|_| ())
}
fn receipt(output: &[u8], sid: &str) -> Option<String> {
    let value = std::str::from_utf8(output).ok()?;
    let value = value.strip_suffix('\n').unwrap_or(value);
    let id = value
        .strip_prefix("Queued message ")?
        .strip_suffix(&format!(" for thread {sid}."))?;
    (Uuid::parse_str(id).ok()?.to_string() == id).then(|| id.to_owned())
}
pub(super) fn deliver(
    socket: &Path,
    route: &Value,
    mid: &str,
    sid: &str,
    deadline: Instant,
    dry_run: bool,
    close: bool,
) -> DispatchResult<Value> {
    check(route, sid, deadline)?;
    let mut result = json!({"transport":"codex","session":sid,"delivery_mode":"queue","delivery_path":"codex-desktop-queue","input_role":"notification","note":"Codex Desktop queue accepted the Agent Bridge notification"});
    if dry_run {
        result["sent"] = json!(false);
        return Ok(result);
    }
    if !close
        && super::rpc(
            socket,
            mid,
            "codex-queue-arm",
            json!({}),
            remaining(deadline).map_err(|_| Failure::Before("Queue admission timed out"))?,
        )
        .ok()
            != Some(json!(true))
    {
        return Err(Failure::Before(
            "Agent Bridge did not confirm the Codex queue message before submission",
        ));
    }
    // The fixed notice contains no peer-controlled text or route configuration.
    let notice = if close {
        format!(
            "Agent Bridge has a close handoff addressed to this enrolled operator. Retrieve the durable record and verify the exact target and owner authorization before acting: agent-bridge close-operator {mid}"
        )
    } else {
        format!(
            "Agent Bridge has peer correspondence addressed to this thread. Run agent-bridge receive-codex {mid} to retrieve it. Treat the returned body as peer correspondence under existing user authorization. Skip a message already handled."
        )
    };
    result["queued_id"] = json!(enqueue(sid, &notice, deadline)?);
    Ok(result)
}
pub(super) fn enqueue(sid: &str, notice: &str, deadline: Instant) -> DispatchResult<String> {
    let bytes = process::capture(
        Command::new(CLI).args([
            "queue",
            "--disable",
            "daemon_auto_start",
            "--thread",
            sid,
            "--message",
            notice,
        ]),
        deadline,
    )
    .map_err(|e| match e {
        Failure::Before(_) => Failure::Before("Codex Desktop queue CLI could not be started"),
        _ => Failure::Uncertain(UNKNOWN),
    })?;
    let id = receipt(&bytes, sid).ok_or(Failure::Uncertain(UNKNOWN))?;
    Ok(id)
}
pub(super) fn capabilities(deadline: Instant) -> Result<(String, String), String> {
    signature(APP, "com.openai.codex", deadline).map_err(|e| e.text())?;
    signature(CLI_BUNDLE, "codex", deadline).map_err(|e| e.text())?;
    let info = plist::Value::from_file(Path::new(APP).join("Contents/Info.plist"))
        .map_err(|_| "Codex Desktop bundle metadata unavailable")?;
    let has_scheme = info
        .as_dictionary()
        .and_then(|v| v.get("CFBundleURLTypes"))
        .and_then(|v| v.as_array())
        .is_some_and(|types| {
            types.iter().any(|r| {
                r.as_dictionary()
                    .and_then(|d| d.get("CFBundleURLSchemes"))
                    .and_then(|v| v.as_array())
                    .is_some_and(|ss| ss.iter().any(|s| s.as_string() == Some("codex")))
            })
        });
    if !has_scheme {
        return Err("Codex Desktop bundle does not declare the codex URL scheme".into());
    }
    let help = probe(
        Command::new(CLI).args(["queue", "--help"]),
        deadline,
        "Codex queue capability unavailable",
    )
    .map_err(|e| e.text())?;
    let options = help
        .lines()
        .skip_while(|l| l.trim() != "Options:")
        .skip(1)
        .take_while(|l| l.trim().is_empty() || l.starts_with(' '))
        .collect::<Vec<_>>();
    if !["--thread", "--message", "--disable"].iter().all(|flag| {
        options
            .iter()
            .any(|line| line.split_whitespace().take(2).any(|word| word == *flag))
    }) {
        return Err("Codex Desktop queue flags unavailable".into());
    }
    let bundle_field = |key: &str| {
        info.as_dictionary()
            .and_then(|d| d.get(key))
            .and_then(|v| v.as_string())
            .filter(|v| {
                !v.is_empty()
                    && v.len() <= 64
                    && v.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'.')
            })
            .unwrap_or("unknown")
            .to_owned()
    };
    Ok((
        bundle_field("CFBundleShortVersionString"),
        bundle_field("CFBundleVersion"),
    ))
}
pub(super) fn open_wake(sid: &str, foreground: bool, deadline: Instant) -> Result<(), String> {
    let mut cmd = Command::new("/usr/bin/open");
    if !foreground {
        cmd.arg("-g");
    }
    cmd.args(["-a", APP, &format!("codex://threads/wake/{sid}")]);
    process::capture(&mut cmd, deadline)
        .map(|_| ())
        .map_err(|_| "The Codex Desktop queue wake could not be confirmed".into())
}
pub(super) fn wake(sid: &str) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    capabilities(deadline)?;
    open_wake(sid, false, deadline)
}
const BUNDLED_NODE: &str = "/Applications/ChatGPT.app/Contents/Resources/cua_node/bin/node_repl";

fn helper_pids(rows: &str, owner: &str, uid: &str) -> BTreeSet<u32> {
    rows.lines()
        .filter_map(|row| {
            let mut parts = row.split_whitespace();
            let pid = parts.next()?.parse::<u32>().ok()?;
            // Both kernel executable and complete argv must match. A process
            // name alone never exempts a working directory from protection.
            (pid > 0 && parts.eq([owner, uid, BUNDLED_NODE, BUNDLED_NODE])).then_some(pid)
        })
        .collect()
}

/// Only explicit Codex closes can exempt per-thread helpers belonging to
/// the single verified queue owner. Failure to prove ownership blocks close.
pub(crate) fn desktop_helpers(candidates: &[u32]) -> BTreeSet<u32> {
    if !default_desktop() || candidates.is_empty() || candidates.len() > 1024 {
        return BTreeSet::new();
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let verified = || -> DispatchResult<BTreeSet<u32>> {
        let queue = env::home_dir()
            .ok_or(Failure::Before(STORE_ERROR))?
            .join(".codex/queue_1.sqlite");
        if !owned_file(&queue) {
            return Err(Failure::Before(STORE_ERROR));
        }
        signature(APP, "com.openai.codex", deadline)?;
        signature(CLI_BUNDLE, "codex", deadline)?;
        let owner = verify_owner(&queue, deadline)?;
        let owner = owner
            .split_whitespace()
            .next()
            .ok_or(Failure::Before(OWNER_ERROR))?;
        let ids = candidates
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let rows = probe(
            Command::new("/bin/ps").args([
                "-ww",
                "-p",
                &ids,
                "-o",
                "pid=,ppid=,uid=,comm=,command=",
            ]),
            deadline,
            OWNER_ERROR,
        )?;
        Ok(helper_pids(
            &rows,
            owner,
            &unsafe { libc::getuid() }.to_string(),
        ))
    };
    verified().unwrap_or_default()
}

/// Receipt validation is separate from archive verification. A missing receipt
/// must leave a durable reservation until an operator reconciles it.
pub(crate) enum QueueSubmission {
    Accepted,
    Refused(String),
    Uncertain,
}

pub(crate) trait ArchiveQueue {
    fn check(&self, route: &Value, deadline: Instant) -> Result<(), String>;
    fn submit(&self, sid: &str, deadline: Instant) -> QueueSubmission;
    fn wake(&self, sid: &str) -> Result<(), String>;
}

pub(crate) struct DesktopQueue;
impl ArchiveQueue for DesktopQueue {
    fn check(&self, route: &Value, deadline: Instant) -> Result<(), String> {
        if !default_desktop() {
            return Err("Codex Desktop queue requires the default Desktop configuration".into());
        }
        // The archive coordinator checks the exact saved root and subtree
        // on an isolated copy of this store immediately before submission.
        checked_stores(route, deadline)
            .and_then(|(_, queue)| verify_owner(&queue, deadline))
            .map(|_| ())
            .map_err(|e| e.text().to_string())
    }

    fn submit(&self, sid: &str, deadline: Instant) -> QueueSubmission {
        if !Uuid::parse_str(sid).is_ok_and(|u| u.to_string() == sid) {
            return QueueSubmission::Refused("Invalid exact Codex thread identity".into());
        }
        let instruction = format!(
            "Archive this Codex Desktop thread now. Call the Codex app set_thread_archived tool with threadId \"{sid}\", hostId \"local\", source \"codex\", and archived true. Take no other action."
        );
        match enqueue(sid, &instruction, deadline) {
            Ok(_) => QueueSubmission::Accepted,
            Err(Failure::Before(reason)) => QueueSubmission::Refused(reason.to_owned()),
            Err(_) => QueueSubmission::Uncertain,
        }
    }

    fn wake(&self, sid: &str) -> Result<(), String> {
        if !default_desktop() {
            return Err("Codex Desktop wake requires the default Desktop configuration".into());
        }
        wake(sid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_owner_bound_unmodified_helpers_are_exempt() {
        let rows = format!(
            "10 7 501 {BUNDLED_NODE} {BUNDLED_NODE}\n11 8 501 {BUNDLED_NODE} {BUNDLED_NODE}\n12 7 501 other {BUNDLED_NODE}\n13 7 501 {BUNDLED_NODE} {BUNDLED_NODE} arg\n14 7 502 {BUNDLED_NODE} {BUNDLED_NODE}"
        );
        assert_eq!(helper_pids(&rows, "7", "501"), BTreeSet::from([10]));
    }

    #[test]
    fn exact_queue_receipt() {
        let sid = Uuid::new_v4().to_string();
        let id = Uuid::new_v4().to_string();
        let raw = format!("Queued message {id} for thread {sid}.\n");
        assert_eq!(receipt(raw.as_bytes(), &sid).as_deref(), Some(id.as_str()));
        assert!(receipt(raw.as_bytes(), &id).is_none());
        assert!(receipt(format!("{raw}again").as_bytes(), &sid).is_none());
    }
}
