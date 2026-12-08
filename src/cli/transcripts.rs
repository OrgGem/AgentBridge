//! Claude's owner-local JSONL session transcript and explicitly addressed
//! Desktop/IDE session lifecycle. Session IDs are compared before every write.
use super::lifecycle;
use crate::{adapters, wire};
use fs2::FileExt;
use serde_json::{Value, json};
use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;
use wait_timeout::ChildExt;

fn uid() -> u32 {
    unsafe { libc::getuid() }
}
fn secure_dir(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .is_ok_and(|m| m.is_dir() && m.uid() == uid() && m.mode() & 0o022 == 0)
}
pub(super) fn protected(path: &Path, append: bool) -> Result<File, String> {
    let file = OpenOptions::new()
        .read(true)
        .append(append)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| e.to_string())?;
    let m = file.metadata().map_err(|e| e.to_string())?;
    if !m.is_file() || m.uid() != uid() || m.mode() & 0o022 != 0 {
        return Err("Session file must be an owner-controlled regular file".into());
    }
    Ok(file)
}

fn find(sid: &str) -> Result<PathBuf, String> {
    let sid = Uuid::parse_str(sid).map_err(|_| "Invalid Claude session UUID")?;
    let root = env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .map(|p| wire::expand_home(&p))
        .or_else(|| env::home_dir().map(|p| p.join(".claude")))
        .ok_or("No Claude configuration directory")?
        .join("projects");
    let mut found = None;
    if secure_dir(&root) {
        for entry in fs::read_dir(root).map_err(|e| e.to_string())? {
            let directory = entry.map_err(|e| e.to_string())?.path();
            if !secure_dir(&directory) {
                continue;
            }
            let path = directory.join(format!("{sid}.jsonl"));
            if fs::symlink_metadata(&path).is_ok_and(|m| m.is_file())
                && found.replace(path).is_some()
            {
                return Err(format!("multiple transcripts for {sid}"));
            }
        }
    }
    found.ok_or_else(|| format!("no transcript yet for {sid}"))
}

// Read one line at a time, dropping very large tool-result records without
// loading them into the CLI. Return the last title/model and the file offset.
type TranscriptScan = (Option<(String, u64)>, Option<String>, u64, bool);
fn scan(file: &File, sid: &str) -> Result<TranscriptScan, String> {
    let mut reader = BufReader::new(file);
    let mut pos = 0;
    let mut title = None;
    let mut model = None;
    let mut full = true;
    loop {
        let mut buf = Vec::new();
        let n = reader
            .by_ref()
            .take(4 * 1024 * 1024 + 1)
            .read_until(b'\n', &mut buf)
            .map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        let offset = pos;
        pos += n as u64;
        full = buf.ends_with(b"\n");
        if !full && n > 4 * 1024 * 1024 {
            let consumed = reader.skip_until(b'\n').map_err(|e| e.to_string())?;
            pos += consumed as u64;
            continue;
        }
        if let Ok(entry) = serde_json::from_slice::<Value>(&buf) {
            if entry
                .get("sessionId")
                .is_some_and(|id| !id.is_null() && id != sid)
            {
                continue;
            }
            if entry["type"] == "custom-title"
                && let Some(name) = entry["customTitle"].as_str()
            {
                title = Some((name.into(), offset));
            }
            if entry["type"] == "assistant"
                && let Some(v) = entry["message"]["model"]
                    .as_str()
                    .filter(|s| !s.is_empty() && !s.starts_with('<'))
            {
                model = Some(v.into());
            }
        }
    }
    Ok((title, model, pos, full))
}

pub(super) fn claude_model(route: &Value) -> Result<Value, String> {
    let sid = route["session"].as_str().ok_or("Missing session UUID")?;
    let (_, model, _, _) = scan(&protected(&find(sid)?, false)?, sid)?;
    let host = adapters::claude_live_records()
        .ok()
        .and_then(|r| r.into_iter().find(|v| v["sessionId"] == sid))
        .and_then(|v| v["entrypoint"].as_str().map(str::to_owned))
        .unwrap_or_else(|| "not running".into());
    Ok(match model {
        Some(model) => {
            json!({"session":sid,"host":host,"model":model,"source":"transcript: newest assistant message (the model it last ran on)"})
        }
        None => {
            json!({"session":sid,"host":host,"model":"unknown","reason":"no assistant message yet"})
        }
    })
}

pub(super) fn label(route: &Value, force: bool) -> Value {
    let attempt = || -> Result<Value, String> {
        let sid = route["session"].as_str().ok_or("Missing session UUID")?;
        let name = format!(
            "{}/{}",
            route["project"].as_str().ok_or("Missing project")?,
            route["name"].as_str().ok_or("Missing participant")?
        );
        let path = find(sid)?;
        let mut f = protected(&path, true)?;
        f.try_lock_exclusive()
            .map_err(|_| "Transcript is busy; retry later")?;
        let (current, _, len, whole) = scan(&f, sid)?;
        if !force && let Some((old, at)) = &current {
            if old != &name {
                return Ok(
                    json!({"state":"kept","title":old,"transcript":path,"reason":"session already has a title"}),
                );
            }
            if len.saturating_sub(*at) <= 65536 {
                return Ok(json!({"state":"kept","title":old,"transcript":path}));
            }
        }
        if !whole || f.metadata().map_err(|e| e.to_string())?.len() != len {
            return Ok(
                json!({"state":"skipped","reason":"transcript tail is mid-write; retry later","transcript":path}),
            );
        }
        let mut line =
            serde_json::to_vec(&json!({"type":"custom-title","customTitle":name,"sessionId":sid}))
                .map_err(|e| e.to_string())?;
        line.push(b'\n');
        if f.write(&line).map_err(|e| e.to_string())? != line.len() {
            return Err("Incomplete title record; inspect the transcript".into());
        }
        let prev = current.map(|(title, _)| title);
        let mut result = json!({"state":"written","title":name,"previous":prev,"transcript":path});
        if prev.as_deref() == Some(&name) {
            result["reason"] = json!("refreshed into the transcript tail");
        }
        Ok(result)
    };
    attempt().unwrap_or_else(|reason| json!({"state":"skipped","reason":reason}))
}

pub(super) fn live_record(sid: &str) -> Result<Option<Value>, String> {
    let mut matches = adapters::claude_live_records()?
        .into_iter()
        .filter(|r| r["sessionId"] == sid);
    let record = matches.next();
    if matches.next().is_some() {
        return Err("Multiple live Claude processes claim the registered session".into());
    }
    Ok(record)
}

pub(super) fn stop_peer(
    route: &Value,
    timeout: Duration,
    archive: Option<&super::claude_archive::Target>,
) -> Result<Value, String> {
    let sid = route["session"]
        .as_str()
        .ok_or("Missing Claude session UUID")?;
    let info = adapters::claude_peer_session(sid)?;
    let record = live_record(sid)?.ok_or("Claude session is no longer running")?;
    if let Some(t) = archive {
        t.check_host(&record)?;
    }
    if !matches!(
        record["entrypoint"].as_str(),
        Some("claude-vscode" | "claude-desktop")
    ) {
        return Err("Unsupported Claude host; close the session in its app".into());
    }
    let pid = info["pid"]
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .filter(|n| *n > 1)
        .ok_or("Invalid Claude process ID")?;
    if record["pid"] != pid
        || info["cwd"] != record["cwd"]
        || !matches!((info["cwd"].as_str(),route["cwd"].as_str()),(Some(a),Some(b)) if Path::new(a).canonicalize().ok().is_some_and(|p|Path::new(b).canonicalize().ok()==Some(p)))
    {
        return Err("Claude process or workspace changed during close".into());
    }
    #[cfg(target_os = "linux")]
    let process = {
        use std::os::fd::FromRawFd;
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
        if fd < 0 {
            return Err("Cannot pin the registered Claude process".into());
        }
        unsafe { std::os::fd::OwnedFd::from_raw_fd(fd as i32) }
    };
    adapters::verify_claude_pid(sid, pid)?;
    if live_record(sid)?.as_ref() != Some(&record) {
        return Err("Claude session changed during close".into());
    }
    #[cfg(target_os = "linux")]
    let sent = {
        use std::os::fd::AsRawFd;
        // The descriptor still designates the verified process if the PID is reused.
        unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                process.as_raw_fd(),
                libc::SIGTERM,
                std::ptr::null::<libc::siginfo_t>(),
                0u32,
            )
        }
    };
    #[cfg(not(target_os = "linux"))]
    let sent = unsafe { libc::kill(pid, libc::SIGTERM) };
    if sent != 0 {
        return Err(io::Error::last_os_error().to_string());
    }
    let until = Instant::now() + timeout;
    loop {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let mut poll = libc::pollfd {
                fd: process.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let rc = unsafe { libc::poll(&mut poll, 1, 0) };
            if rc > 0 && poll.revents & libc::POLLIN != 0 {
                break;
            }
            if rc < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                return Err("Cannot confirm Claude process exit".into());
            }
        }
        #[cfg(not(target_os = "linux"))]
        if unsafe { libc::kill(pid, 0) } != 0
            && io::Error::last_os_error().kind() != io::ErrorKind::PermissionDenied
        {
            break;
        }
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(format!(
                "Claude session {sid} (pid {pid}) is still running after SIGTERM"
            ));
        }
        thread::sleep(left.min(Duration::from_millis(200)));
    }
    Ok(
        json!({"closed":true,"method":"terminate","host":record["entrypoint"],"pid":pid,"resumable":true,"archived":false}),
    )
}

pub(super) struct DesktopSession {
    pub(super) host: String,
    pub(super) paths: std::collections::BTreeSet<PathBuf>,
    archived: bool,
    scheduled: bool,
    cwds: std::collections::BTreeSet<PathBuf>,
}
pub(super) fn desktop_root() -> Result<PathBuf, String> {
    env::var_os("CLAUDE_DESKTOP_SESSIONS_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .map(|p| wire::expand_home(&p))
        .or_else(|| {
            env::home_dir()
                .map(|p| p.join("Library/Application Support/Claude/claude-code-sessions"))
        })
        .ok_or_else(|| "Home directory unavailable".into())
}

pub(super) fn desktop_session(sid: &str) -> Result<Option<DesktopSession>, String> {
    desktop_session_at(sid, &desktop_root()?)
}
pub(super) fn desktop_session_at(
    sid: &str,
    directory: &Path,
) -> Result<Option<DesktopSession>, String> {
    let mut dirs = vec![directory.to_owned()];
    let mut matched: Option<DesktopSession> = None;
    while let Some(dir) = dirs.pop() {
        if !secure_dir(&dir) {
            continue;
        }
        for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let ty = entry.file_type().map_err(|e| e.to_string())?;
            if ty.is_dir() {
                dirs.push(entry.path());
                continue;
            }
            let name = entry.file_name();
            let Some(host) = name
                .to_str()
                .and_then(|s| s.strip_suffix(".json"))
                .filter(|s| {
                    s.strip_prefix("local_").is_some_and(|id| {
                        !id.is_empty() && id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
                    })
                })
            else {
                continue;
            };
            if !ty.is_file() {
                continue;
            }
            let mut file = protected(&entry.path(), false)?;
            let mut prefix = Vec::new();
            Read::by_ref(&mut file)
                .take(16384)
                .read_to_end(&mut prefix)
                .map_err(|e| e.to_string())?;
            if !prefix.windows(sid.len()).any(|part| part == sid.as_bytes()) {
                continue;
            }
            if file.metadata().map_err(|e| e.to_string())?.len() > 16 * 1024 * 1024 {
                return Err("Claude Desktop metadata exceeds limit".into());
            }
            file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
            let data: Value = serde_json::from_reader(file.take(16 * 1024 * 1024 + 1))
                .map_err(|_| "Invalid Claude Desktop metadata")?;
            if data["cliSessionId"] != sid || data["sessionId"] != host {
                continue;
            }
            let archived = data["isArchived"] == true;
            let scheduled = data["scheduledTaskId"]
                .as_str()
                .is_some_and(|s| !s.is_empty());
            let session = matched.get_or_insert_with(|| DesktopSession {
                host: host.into(),
                paths: Default::default(),
                archived: false,
                scheduled: false,
                cwds: Default::default(),
            });
            if session.host != host {
                return Err("Multiple Claude Desktop sessions claim the same CLI session".into());
            }
            session.paths.insert(entry.path());
            session.archived |= archived;
            session.scheduled |= scheduled;
            if let Some(cwd) = data["cwd"].as_str().filter(|p| Path::new(p).is_absolute()) {
                session.cwds.insert(PathBuf::from(cwd));
            }
        }
    }
    Ok(matched)
}

impl DesktopSession {
    pub(super) fn has_workspace(&self, route: &Value) -> bool {
        let Some(cwd) = route["cwd"]
            .as_str()
            .and_then(|s| Path::new(s).canonicalize().ok())
            .filter(|p| p.is_dir())
        else {
            return false;
        };
        self.cwds.len() == 1
            && self
                .cwds
                .iter()
                .next()
                .and_then(|p| p.canonicalize().ok())
                .as_ref()
                == Some(&cwd)
    }
}

pub(crate) fn claude_wake_eligible(route: &Value) -> Result<bool, String> {
    if !cfg!(target_os = "macos") || route["transport"] != "claude-peer" {
        return Ok(false);
    }
    let sid = route["session"].as_str().ok_or("Missing session UUID")?;
    if !Uuid::parse_str(sid).is_ok_and(|s| s.to_string() == sid) || live_record(sid)?.is_some() {
        return Ok(false);
    }
    Ok(desktop_session(sid)?
        .is_some_and(|saved| !saved.archived && !saved.scheduled && saved.has_workspace(route)))
}

pub(super) fn wake(socket: &Path, project: &str, name: &str, timeout: f64) -> Result<i32, String> {
    let budget = lifecycle::seconds(timeout, 600)?;
    let route = lifecycle::route(socket, project, name)?;
    let out = wake_route(&route, budget)?;
    wire::output(&out)?;
    Ok(i32::from(!matches!(
        out["state"].as_str(),
        Some("already-live" | "woken")
    )))
}

pub fn wake_route(route: &Value, budget: Duration) -> Result<Value, String> {
    if budget.is_zero() || budget > Duration::from_secs(600) {
        return Err("Wake timeout must be between 0 and 600 seconds".into());
    }
    let start = Instant::now();
    let mut out = json!({"name":route["name"],"project":route["project"],"transport":route["transport"],"session":route["session"],"host":null});
    let (state, code, reason) = if route["transport"] != "claude-peer" {
        (
            "unsupported",
            "unsupported_transport",
            "Wake covers claude-peer routes only",
        )
    } else {
        let sid = route["session"].as_str().ok_or("Missing session UUID")?;
        if adapters::claude_peer_session(sid).is_ok() {
            (
                "already-live",
                "already_live",
                "the session inbox is running",
            )
        } else if live_record(sid)?.is_some() {
            (
                "unsupported",
                "inbox_off",
                "the live session has no reachable peer inbox",
            )
        } else if let Some(saved) = desktop_session(sid)? {
            let host = &saved.host;
            out["host"] = json!("claude-desktop");
            out["desktop_session"] = json!(host);
            if saved.archived {
                (
                    "unsupported",
                    "archived",
                    "the Claude Desktop session is archived; unarchive it first",
                )
            } else if saved.scheduled {
                (
                    "unsupported",
                    "scheduled_task",
                    "the session belongs to a scheduled task with its peer inbox off",
                )
            } else if !saved.has_workspace(route) {
                (
                    "unsupported",
                    "workspace_mismatch",
                    "the saved workspace does not match the registration",
                )
            } else if !cfg!(target_os = "macos") {
                (
                    "unsupported",
                    "opener_failed",
                    "Claude Desktop wake requires macOS",
                )
            } else {
                let url = format!("claude://claude.ai/epitaxy/{host}");
                let mut opener = Command::new("/usr/bin/open")
                    .args(["-g", &url])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .map_err(|e| e.to_string())?;
                out["url"] = json!(url);
                match opener
                    .wait_timeout(
                        budget
                            .saturating_sub(start.elapsed())
                            .min(Duration::from_secs(5)),
                    )
                    .map_err(|e| e.to_string())?
                {
                    None => {
                        let _ = opener.kill();
                        let _ = opener.wait();
                        ("uncertain", "opener_error", "the Desktop opener timed out")
                    }
                    Some(status) if !status.success() => (
                        "failed",
                        "opener_failed",
                        "the Desktop opener refused the link",
                    ),
                    Some(_) => loop {
                        if let Some(record) = live_record(sid)? {
                            if record["hostSessionId"] != host.as_str()
                                || record["entrypoint"] != "claude-desktop"
                            {
                                break (
                                    "uncertain",
                                    "host_mismatch",
                                    "a different host resumed the session",
                                );
                            }
                            if adapters::claude_peer_session(sid).is_ok() {
                                break ("woken", "woken", "the Desktop session inbox is running");
                            }
                        }
                        let left = budget.saturating_sub(start.elapsed());
                        if left.is_zero() {
                            break (
                                "uncertain",
                                "inbox_timeout",
                                "the session inbox did not appear before the deadline",
                            );
                        }
                        thread::sleep(left.min(Duration::from_millis(250)));
                    },
                }
            }
        } else {
            (
                "unsupported",
                "no_desktop_session",
                "no Claude Desktop session maps to this CLI session",
            )
        }
    };
    out["state"] = json!(state);
    out["code"] = json!(code);
    out["reason"] = json!(reason);
    Ok(out)
}

pub(crate) fn saved_claude_peer_cwd(sid: &str) -> Result<Option<PathBuf>, String> {
    let sid = Uuid::parse_str(sid)
        .map_err(|_| "Invalid Claude session ID")?
        .to_string();
    match desktop_session(&sid)? {
        Some(s) if !s.archived && s.cwds.len() == 1 => {
            let cwd = s
                .cwds
                .into_iter()
                .next()
                .unwrap()
                .canonicalize()
                .map_err(|e| e.to_string())?;
            Ok(cwd.is_dir().then_some(cwd))
        }
        _ => Ok(None),
    }
}
