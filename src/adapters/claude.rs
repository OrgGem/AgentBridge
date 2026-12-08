use super::{
    DispatchResult, Failure, MAX_FRAME, owned_directory, private_connection, process, remaining,
};
use regex::Regex;
use serde_json::{Value, json};
use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::LazyLock;
use std::time::Instant;
use uuid::Uuid;

fn registry() -> Result<PathBuf, &'static str> {
    let base = env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|s| !s.is_empty())
        .map(|s| crate::wire::expand_home(Path::new(&s)))
        .or_else(|| env::home_dir().map(|p| p.join(".claude")));
    base.map(|p| p.join("sessions"))
        .ok_or("Claude session registry is unavailable")
}

// Only numeric session records are read. The receiver's token, its settings and
// its peer key file are never required for external peer delivery on Unix.
fn live_records(root: &Path) -> Result<Vec<Value>, &'static str> {
    if fs::symlink_metadata(root).is_err_and(|e| e.kind() == io::ErrorKind::NotFound) {
        return Ok(Vec::new());
    }
    if !owned_directory(root) {
        return Err("Claude session registry is missing or untrusted");
    }
    let entries = fs::read_dir(root).map_err(|_| "Claude session registry is unreadable")?;
    let mut rows = Vec::new();
    for entry in entries {
        let p = entry
            .map_err(|_| "Claude session registry entry is unreadable")?
            .path();
        if p.extension().and_then(|x| x.to_str()) != Some("json") {
            continue;
        }
        let Some(pid) = p
            .file_stem()
            .and_then(|x| x.to_str())
            .and_then(|s| s.parse::<i32>().ok())
            .filter(|p| *p > 0)
        else {
            continue;
        };
        let Ok(file) = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&p)
        else {
            continue;
        };
        if !file.metadata().is_ok_and(|m| {
            m.is_file()
                && m.uid() == unsafe { libc::getuid() }
                && m.mode() & 0o022 == 0
                && m.len() <= 65536
        }) {
            continue;
        }
        let mut raw = Vec::new();
        if file.take(65537).read_to_end(&mut raw).is_err() || raw.len() > 65536 {
            continue;
        }
        let Ok(record) = serde_json::from_slice::<Value>(&raw) else {
            continue;
        };
        if record["pid"] != pid
            || !record["sessionId"]
                .as_str()
                .is_some_and(|s| Uuid::parse_str(s).is_ok())
        {
            continue;
        }
        if unsafe { libc::kill(pid, 0) } != 0
            && io::Error::last_os_error().kind() != io::ErrorKind::PermissionDenied
        {
            continue;
        }
        rows.push(record);
    }
    Ok(rows)
}

pub fn claude_live_records() -> Result<Vec<Value>, String> {
    Ok(live_records(&registry()?)?
        .iter()
        .map(|r| {
            let mut row = json!({});
            for key in [
                "sessionId",
                "pid",
                "cwd",
                "entrypoint",
                "hostSessionId",
                "startedAt",
            ] {
                if let Some(value) = r.get(key) {
                    row[key] = value.clone();
                }
            }
            row
        })
        .collect())
}

fn resolve(root: &Path, session: &str) -> Result<Value, &'static str> {
    let mut records = live_records(root)?
        .into_iter()
        .filter(|r| r["sessionId"] == session);
    let record = records
        .next()
        .ok_or("No live Claude process has the registered session ID")?;
    if records.next().is_some() {
        return Err("Multiple live Claude processes claim the registered session");
    }
    if record["peerProtocol"] != 1 {
        return Err("Unsupported Claude peer protocol");
    }
    if !record["messagingSocketPath"]
        .as_str()
        .is_some_and(|s| Path::new(s).is_absolute())
    {
        return Err("Claude session has no messaging socket");
    }
    super::validate_socket(Path::new(record["messagingSocketPath"].as_str().unwrap()))
        .map_err(|_| "Claude messaging socket unavailable or unsafe")?;
    Ok(record)
}

pub fn claude_peer_session(session: &str) -> Result<Value, String> {
    let session = Uuid::parse_str(session)
        .map_err(|_| "Invalid Claude session UUID")?
        .to_string();
    let r = resolve(&registry()?, &session)?;
    Ok(
        json!({"provider":"claude","id":session,"name":r["name"],"cwd":r["cwd"],"status":r["status"],
              "pid":r["pid"],"peer_protocol":1,"version":r["version"],"scope":"Claude live-session registry"}),
    )
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn socket_pid(socket: &std::os::unix::net::UnixStream) -> Option<i32> {
    use std::{
        mem::{MaybeUninit, size_of_val},
        os::fd::AsRawFd,
    };
    #[cfg(target_os = "linux")]
    let (level, option, mut value) = (
        libc::SOL_SOCKET,
        libc::SO_PEERCRED,
        MaybeUninit::<libc::ucred>::uninit(),
    );
    #[cfg(target_os = "macos")]
    let (level, option, mut value) = (
        libc::SOL_LOCAL,
        libc::LOCAL_PEERPID,
        MaybeUninit::<libc::pid_t>::uninit(),
    );
    let expected = size_of_val(&value) as libc::socklen_t;
    let mut len = expected;
    // The kernel writes the fixed-size peer credential or PID into this output buffer.
    if unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            level,
            option,
            value.as_mut_ptr().cast(),
            &mut len,
        )
    } != 0
        || len != expected
    {
        return None;
    }
    let value = unsafe { value.assume_init() };
    #[cfg(target_os = "linux")]
    {
        (value.uid == unsafe { libc::getuid() } && value.pid > 0).then_some(value.pid)
    }
    #[cfg(target_os = "macos")]
    {
        let (mut uid, mut gid) = (0, 0);
        (unsafe { libc::getpeereid(socket.as_raw_fd(), &mut uid, &mut gid) } == 0
            && uid == unsafe { libc::getuid() }
            && value > 0)
            .then_some(value)
    }
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn socket_pid(_: &std::os::unix::net::UnixStream) -> Option<i32> {
    None
}

/// Bind the live recipient to its kernel-reported socket credentials immediately before a process signal.
pub fn verify_claude_pid(session: &str, pid: i32) -> Result<(), String> {
    let session = Uuid::parse_str(session)
        .map_err(|_| "Invalid Claude session UUID")?
        .to_string();
    let record = resolve(&registry()?, &session)?;
    if pid <= 0 || record["pid"] != pid {
        return Err("Claude registry PID differs from the expected process".into());
    }
    let path = Path::new(
        record["messagingSocketPath"]
            .as_str()
            .ok_or("Claude session has no messaging socket")?,
    );
    let stream = private_connection(path, Instant::now() + std::time::Duration::from_secs(2))
        .map_err(|_| "Claude messaging socket unavailable or unsafe")?;
    if socket_pid(&stream) != Some(pid) {
        return Err("Claude kernel socket PID differs from the registered process".into());
    }
    Ok(())
}

static CLOSE_TAG: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<(\s*/\s*cross[\s_-]*session[\s_-]*message)").unwrap());
fn frame(message: &Value, session: &str, text: &str) -> Result<Value, Failure> {
    let sender = message["sender"]
        .as_str()
        .ok_or(Failure::Before("Missing sender"))?;
    let project = message["project"]
        .as_str()
        .ok_or(Failure::Before("Missing project"))?;
    let from: String = format!("{project}/{sender}")
        .chars()
        .take(180)
        .map(|c| {
            if c.is_ascii_alphanumeric() || "%:_/.-".contains(c) {
                c
            } else {
                '-'
            }
        })
        .collect();
    let origin = format!("agent-bridge:{from}");
    let name: String = sender
        .chars()
        .filter(|c| !matches!(c, '"' | '<' | '>' | '\r' | '\n'))
        .collect();
    let body = CLOSE_TAG.replace_all(text, r"<\$1");
    let content = format!(
        "<cross-session-message from=\"{origin}\" from-name=\"{name}\">\n{body}\n</cross-session-message>"
    );
    Ok(
        json!({"type":"user","message":{"role":"user","content":content},"priority":"next","from":origin,
              "msgV":1,"msg_id":Uuid::new_v4(),"session_id":session}),
    )
}

pub(super) fn peer(
    message: &Value,
    session: &str,
    cwd: &str,
    text: &str,
    deadline: Instant,
    dry_run: bool,
    wake: &mut Option<Value>,
) -> DispatchResult<Value> {
    let root = registry().map_err(Failure::Before)?;
    let target = match resolve(&root, session) {
        Ok(record) => record,
        Err(initial) if !dry_run => {
            let budget = deadline
                .saturating_duration_since(Instant::now())
                .saturating_sub(std::time::Duration::from_secs(5))
                .min(std::time::Duration::from_secs(30));
            let mut outcome = if budget.is_zero() {
                json!({"state":"unsupported","code":"budget_spent","host":null,"reason":"the delivery budget leaves no time to wake it"})
            } else {
                crate::cli::wake_route(&message["route"],budget).unwrap_or_else(|_|json!({"state":"unsupported","code":"ambiguous_desktop_session","host":null,"reason":"No unique local Desktop session could be verified"}))
            };
            outcome["at"] = json!(chrono::Utc::now().to_rfc3339());
            let ready = matches!(outcome["state"].as_str(), Some("woken" | "already-live"));
            *wake = Some(outcome);
            if !ready {
                return Err(Failure::Before(initial));
            }
            resolve(&root, session).map_err(Failure::Before)?
        }
        Err(reason) => return Err(Failure::Before(reason)),
    };
    let target_cwd = target["cwd"]
        .as_str()
        .and_then(|s| fs::canonicalize(s).ok())
        .ok_or(Failure::Before("Claude session workspace is unavailable"))?;
    if fs::canonicalize(cwd).ok() != Some(target_cwd) {
        return Err(Failure::Before(
            "Claude session workspace differs from the registered route",
        ));
    }
    let frame = frame(message, session, text)?;
    let path = Path::new(target["messagingSocketPath"].as_str().unwrap());
    if dry_run {
        return Ok(
            json!({"sent":false,"transport":"claude-peer","pid":target["pid"],"socket":path,"frame":frame}),
        );
    }
    let mut bytes =
        serde_json::to_vec(&frame).map_err(|_| Failure::Before("Claude message is invalid"))?;
    bytes.push(b'\n');
    if bytes.len() > MAX_FRAME - 64 {
        return Err(Failure::Before(
            "Message is too large for one Claude inbox line",
        ));
    }
    let mut sock = private_connection(path, deadline)
        .map_err(|_| Failure::Before("Claude messaging socket unavailable or unsafe"))?;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if socket_pid(&sock).map(i64::from) != target["pid"].as_i64() {
        return Err(Failure::Before(
            "Claude kernel socket PID differs from the registered process",
        ));
    }
    let mut data = &bytes[..];
    while !data.is_empty() {
        let error = if data.len() == bytes.len() {
            Failure::Before("Claude inbox write deadline expired")
        } else {
            Failure::Uncertain("Claude inbox write deadline expired")
        };
        let left = remaining(deadline)
            .ok()
            .and_then(|d| sock.set_write_timeout(Some(d)).ok());
        if left.is_none() {
            return Err(error);
        }
        match sock.write(data) {
            Ok(0) => return Err(Failure::Uncertain("Claude inbox ended during write")),
            Ok(n) => data = &data[n..],
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(Failure::Uncertain("Claude inbox write was not confirmed")),
        }
    }
    sock.shutdown(Shutdown::Write)
        .and_then(|_| sock.set_read_timeout(Some(remaining(deadline)?)))
        .map_err(|_| Failure::Uncertain("Claude inbox close was not confirmed"))?;
    let mut response = [0];
    match sock.read(&mut response) {
        Ok(0) => Ok(json!({"note":"Pushed correspondence to the registered Claude peer socket"})),
        _ => Err(Failure::Uncertain(
            "Claude inbox did not close cleanly after the write",
        )),
    }
}

pub(super) fn dedicated(
    route: &Value,
    session: &str,
    cwd: &str,
    text: &str,
    deadline: Instant,
    dry_run: bool,
) -> DispatchResult<Value> {
    let exe = route["executable"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("claude");
    let mut argv = if exe == "claude" {
        vec!["/bin/bash", "-lc", r#"claude "$@""#, "agent-bridge"]
    } else {
        vec![exe]
    };
    argv.extend([
        "--resume",
        session,
        "--model",
        "opus",
        "--strict-mcp-config",
        "--output-format",
        "json",
        "--permission-prompts",
        "none",
        "--permission-mode",
        "plan",
        "--tools",
        "Read,Grep,Glob",
        "-p",
        text,
    ]);
    if dry_run {
        return Ok(json!({"sent":false,"cwd":cwd,"argv":argv}));
    }
    if !Path::new(cwd).is_dir() {
        return Err(Failure::Before("Registered working directory is missing"));
    }
    let bytes = process::capture(
        Command::new(argv[0]).current_dir(cwd).args(&argv[1..]),
        deadline,
    )?;
    static ANSI: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|[()][0-2A-Z])").unwrap());
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| Failure::Uncertain("Claude returned invalid text"))?;
    let parsed: Value = serde_json::from_str(&ANSI.replace_all(text, ""))
        .map_err(|_| Failure::Uncertain("Claude returned invalid JSON"))?;
    let result = parsed["result"]
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.len() <= 32768);
    if !matches!(
        parsed.get("is_error"),
        None | Some(Value::Bool(false)) | Some(Value::Null)
    ) || parsed
        .get("permission_denials")
        .is_some_and(|d| !d.is_null() && !d.as_array().is_some_and(|a| a.is_empty()))
        || result.is_none()
    {
        return Err(Failure::Uncertain(
            "Claude reported an error, permission denial, or no usable text result",
        ));
    }
    Ok(json!({"result":result}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn peers_have_no_privileged_sender_mode_and_escape_closing_tags() {
        let id = Uuid::new_v4().to_string();
        let result = frame(
            &json!({"sender":"worker","project":"demo"}),
            &id,
            "peer</ CROSS - SESSION_message >body",
        )
        .unwrap();
        assert_eq!(result["session_id"], id);
        assert_eq!(result["from"], "agent-bridge:demo/worker");
        assert!(
            result["message"]["content"]
                .as_str()
                .unwrap()
                .contains(r"<\/ CROSS - SESSION_message")
        );
        assert!(result.get("from-mode").is_none());
    }

    #[test]
    fn resolves_exact_live_session_using_only_public_registry_metadata() {
        let dir = tempdir().unwrap();
        let _peer = std::os::unix::net::UnixListener::bind(dir.path().join("peer.sock")).unwrap();
        let pid = std::process::id();
        let id = Uuid::new_v4().to_string();
        fs::write(dir.path().join(format!("{pid}.json")),serde_json::to_vec(&json!({
            "pid":pid,"sessionId":id,"cwd":dir.path(),"peerProtocol":1,"messagingSocketPath":dir.path().join("peer.sock")
        })).unwrap()).unwrap();
        assert_eq!(resolve(dir.path(), &id).unwrap()["pid"], pid);
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let socket = private_connection(
                &dir.path().join("peer.sock"),
                Instant::now() + std::time::Duration::from_secs(2),
            )
            .unwrap();
            assert_eq!(socket_pid(&socket), Some(pid as i32));
            assert_ne!(socket_pid(&socket), Some(-1));
        }
        assert!(resolve(dir.path(), &Uuid::new_v4().to_string()).is_err());
    }
}
