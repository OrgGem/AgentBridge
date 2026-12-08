//! One explicit Codex creation, followed by read-only checks in the saved
//! store and exact Desktop owner. No creator defaults change user permissions.
use super::codex::{confirm_owner, desktop_preflight, endpoint, verify_catalog};
use super::{codex_queue, codex_queue_open, process, remaining};
use crate::sessions::codex::Client;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    fs,
    path::Path,
    process::Command,
    thread,
    time::{Duration, Instant},
};

fn row(thread: &Value) -> Result<Value, String> {
    let sid = super::uuid_field(thread, "id")?;
    Ok(
        json!({"provider":"codex","id":sid,"name":thread["name"],"cwd":thread["cwd"],
        "status":"unknown","reported_status":thread["status"].get("type").unwrap_or(&Value::Null),
        "runtime_observed":false,"source":thread["source"],"updated_at":thread["updatedAt"],
        "observed_at":chrono::Utc::now().to_rfc3339(),"scope":"saved-metadata"}),
    )
}

fn matches(
    c: &mut Client,
    cwd: &Path,
    title: &str,
    deadline: Instant,
) -> Result<Vec<Value>, String> {
    let mut q = json!({"limit":100,"sortKey":"updated_at","useStateDbOnly":true,"cwd":cwd});
    let mut cursors = HashSet::new();
    let mut ids = HashSet::new();
    let mut found = vec![];
    loop {
        let page = c.call_until("thread/list", q.clone(), deadline)?;
        for item in page["data"]
            .as_array()
            .ok_or("Codex duplicate check returned no saved thread list")?
        {
            if !item.is_object() {
                return Err("Codex duplicate check returned invalid metadata".into());
            }
            if item["name"] == title {
                let path = item["cwd"]
                    .as_str()
                    .ok_or("Matching title has no saved workspace")?;
                if fs::canonicalize(path).is_ok_and(|p| p == cwd) {
                    let r = row(item)?;
                    if ids.insert(r["id"].as_str().unwrap().to_string()) {
                        found.push(r);
                    }
                }
            }
        }
        match page.get("nextCursor") {
            None | Some(Value::Null) => return Ok(found),
            Some(Value::String(s))
                if !s.is_empty() && cursors.len() < 10000 && cursors.insert(s.clone()) =>
            {
                q["cursor"] = json!(s)
            }
            _ => return Err("Codex duplicate check returned an invalid cursor".into()),
        }
    }
}
fn exact(thread: &Value, sid: &str, cwd: &Path, title: Option<&str>) -> Result<(), String> {
    if thread["id"] != sid || thread["ephemeral"] != false {
        return Err("Codex returned a different or ephemeral thread".into());
    }
    if !thread["cwd"]
        .as_str()
        .and_then(|p| fs::canonicalize(p).ok())
        .is_some_and(|p| p == cwd)
    {
        return Err("Codex thread workspace differs from requested workspace".into());
    }
    if title.is_some_and(|t| thread["name"] != t) {
        return Err("Codex thread title differs from requested title".into());
    }
    Ok(())
}
fn verify_saved(
    exe: &str,
    sid: &str,
    cwd: &Path,
    title: Option<&str>,
    deadline: Instant,
) -> Result<Value, String> {
    let mut reader = Client::start_until(exe, false, false, deadline)?;
    let stored = reader.call_until(
        "thread/read",
        json!({"threadId":sid,"includeTurns":false}),
        deadline,
    )?;
    exact(&stored["thread"], sid, cwd, title)?;
    row(&stored["thread"])
}

pub fn open_codex(
    cwd: &Path,
    title: Option<&str>,
    model: &str,
    timeout: Duration,
    force_new: bool,
) -> Value {
    open_codex_with_options(cwd, title, model, timeout, force_new, false, false)
}

pub fn open_codex_with_options(
    cwd: &Path,
    title: Option<&str>,
    model: &str,
    timeout: Duration,
    force_new: bool,
    foreground: bool,
    workspace_only: bool,
) -> Value {
    open(
        cwd,
        title,
        model,
        timeout,
        force_new,
        OpenMode {
            foreground,
            workspace_only,
        },
        None,
    )
}

#[derive(Default)]
struct OpenMode {
    foreground: bool,
    workspace_only: bool,
}

struct Host<'a> {
    executable: &'a str,
    socket: &'a Path,
    opener: &'a Path,
}

fn open(
    cwd: &Path,
    title: Option<&str>,
    model: &str,
    timeout: Duration,
    force_new: bool,
    mode: OpenMode,
    injected: Option<Host<'_>>,
) -> Value {
    let mut result = json!({"created":false,"adopted":false,"registered":false,"uncertain":false,"stage":"preflight",
        "error":null,"registration_error":null,"owner":null,"url":null,"model":model,"adoption_mode":null,"existing_sessions":[],
        "session":{"provider":"codex","id":null,"name":title,"cwd":cwd,"status":"unknown","reported_status":"unknown","runtime_observed":false,"scope":"saved-metadata"}});
    let run = (|| -> Result<(), String> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .filter(|_| !timeout.is_zero() && timeout <= Duration::from_secs(3600))
            .ok_or("Timeout must be between 0 and 3600 seconds")?;
        let cwd = fs::canonicalize(crate::wire::expand_home(cwd))
            .map_err(|_| "Workspace directory does not exist")?;
        if !cwd.is_dir() {
            return Err("Workspace directory does not exist".into());
        }
        if model.trim().is_empty() || title.is_some_and(|t| t.trim().is_empty()) {
            return Err("Model and title must be nonempty".into());
        }
        let path = endpoint();
        let host = match injected {
            Some(h) => h,
            None if cfg!(target_os = "macos") && Path::new("/usr/bin/open").is_file() => Host {
                executable: super::codex::provider_executable(),
                socket: path.as_deref().ok_or("Codex Desktop IPC unavailable")?,
                opener: Path::new("/usr/bin/open"),
            },
            None => return Err("Opening a Codex thread in Desktop requires macOS".into()),
        };
        let desktop_queue = match desktop_preflight(host.socket, deadline) {
            Ok(()) => None,
            Err(e)
                if matches!(
                    e.as_str(),
                    "Codex Desktop IPC socket is missing. Message was not delivered."
                        | "Codex Desktop IPC socket has no listening server. Message was not delivered."
                ) && codex_queue::permitted(&crate::wire::default_socket()) =>
            {
                Some(codex_queue_open::prepare(deadline)?)
            }
            Err(e) => return Err(e),
        };
        let exe = if desktop_queue.is_some() {
            codex_queue::CLI
        } else {
            host.executable
        };
        let mut creator = Client::start_until(exe, false, true, deadline)?;
        if let Some(title) = title.filter(|_| !force_new) {
            result["stage"] = json!("duplicate");
            let found = matches(&mut creator, &cwd, title, deadline)?;
            if !found.is_empty() {
                if found.len() == 1 {
                    result["session"] = found[0].clone();
                    result["url"] = json!(format!(
                        "codex://threads/{}",
                        found[0]["id"].as_str().unwrap()
                    ));
                }
                result["existing_sessions"] = json!(found);
                return Err("Saved Codex thread(s) already match title and workspace; inspect their IDs or pass --new intentionally".into());
            }
        }
        result["stage"] = json!("preflight");
        verify_catalog(&mut creator, model, deadline)?;
        if remaining(deadline).is_err() {
            return Err("Timed out before creating the Codex session".into());
        }
        result["stage"] = json!("create");
        result["uncertain"] = json!(true);
        let created = creator.call_until(
            "thread/start",
            json!({"cwd":cwd,"ephemeral":false,
            "allowProviderModelFallback":false,"model":model}),
            deadline,
        )?;
        let thread = &created["thread"];
        let sid = super::uuid_field(thread, "id")?;
        result["created"] = json!(true);
        result["session"]["id"] = json!(sid);
        let url = format!("codex://threads/{sid}");
        result["url"] = json!(url);
        exact(thread, &sid, &cwd, None)?;
        result["creator_settings"] = super::codex::permission_summary(&created, "sandbox");
        if created["model"] != model {
            return Err("Codex creator substituted the requested model".into());
        }
        if let Some(title) = title {
            result["stage"] = json!("title");
            creator.call_until(
                "thread/name/set",
                json!({"threadId":sid,"name":title}),
                deadline,
            )?;
        }
        if (title.is_none() || desktop_queue.is_some()) && thread["historyMode"] == "paginated" {
            result["stage"] = json!("persistence");
            // A later fresh-process read supplies independent persistence proof.
            let _ = creator.call_until(
                "thread/read",
                json!({"threadId":sid,"includeTurns":true}),
                deadline,
            );
        }
        drop(creator);
        result["stage"] = json!("persistence");
        result["session"] = verify_saved(exe, &sid, &cwd, title, deadline)?;
        result["stage"] = json!("adoption");
        if let Some(queue) = desktop_queue {
            result["adoption_mode"] = json!("desktop-queue");
            result["desktop_app_version"] = json!(queue.version);
            result["desktop_app_build"] = json!(queue.build);
            let profile = codex_queue_open::creation_profile(
                &result["creator_settings"],
                mode.workspace_only,
            )?;
            let proof = queue.adopt(&sid, &cwd, model, profile, mode.foreground, deadline)?;
            result["wake_turn_id"] = proof["turn_id"].clone();
            result["permission_settings"] = proof["permission_settings"].clone();
            result["permission_settings_source"] = json!("Desktop wake turn context");
            result["adopted"] = json!(true);
        } else {
            let mut opener = Command::new(host.opener);
            if !mode.foreground {
                opener.arg("-g");
            }
            process::capture(opener.arg(&url), deadline)
                .map_err(|_| "The exact Codex Desktop link was not confirmed")?;
            loop {
                let left = remaining(deadline)
                    .map_err(|_| "Exact Codex Desktop owner did not appear before the deadline")?;
                let probe = Instant::now() + left.min(Duration::from_secs(2));
                match confirm_owner(host.socket, &sid, probe) {
                    Ok((owner, configured, permissions)) => {
                        result["permission_settings"] = permissions;
                        result["permission_settings_source"] =
                            json!("Desktop owner next-turn settings");
                        result["adopted"] = json!(true);
                        result["owner"] = json!(owner);
                        result["adoption_mode"] = json!("desktop-ipc");
                        if configured != model {
                            return Err("Desktop owner did not confirm the requested model".into());
                        }
                        break;
                    }
                    Err(_) => thread::sleep(left.min(Duration::from_millis(200))),
                }
            }
        }
        result["stage"] = json!("verification");
        result["session"] = verify_saved(exe, &sid, &cwd, title, deadline)?;
        result["stage"] = json!("complete");
        result["uncertain"] = json!(false);
        Ok(())
    })();
    if let Err(e) = run {
        result["error"] = json!(e);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        os::unix::{fs::PermissionsExt, net::UnixListener},
    };
    use tempfile::tempdir;

    #[test]
    fn fake_open_is_verified_and_duplicate_is_rejected_before_creation() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ipc.sock");
        let listener = UnixListener::bind(&path).unwrap();
        // First run verifies the endpoint then the exact new owner; the second
        // run only verifies the endpoint before detecting the duplicate.
        let desktop = thread::spawn(move || {
            for _ in 0..3 {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(4)))
                    .unwrap();
                loop {
                    let mut prefix = [0u8; 4];
                    if socket.read_exact(&mut prefix).is_err() {
                        break;
                    }
                    let mut bytes = vec![0; u32::from_le_bytes(prefix) as usize];
                    socket.read_exact(&mut bytes).unwrap();
                    let msg: Value = serde_json::from_slice(&bytes).unwrap();
                    let method = msg["method"].as_str().unwrap();
                    if method == "thread-stream-following-changed" {
                        if msg["params"]["following"] == true {
                            let sid = &msg["params"]["conversationId"];
                            let event = json!({"type":"broadcast","method":"thread-stream-state-changed","version":13,"sourceClientId":"owner","targetClientIds":[msg["sourceClientId"]],"params":{"hostId":"local","conversationId":sid,"change":{"type":"snapshot","conversationState":{"id":sid,"latestThreadSettings":{"approvalPolicy":"on-request","sandboxPolicy":{"type":"workspaceWrite"},"sensitive":"private"}}}}});
                            let data = serde_json::to_vec(&event).unwrap();
                            socket
                                .write_all(&(data.len() as u32).to_le_bytes())
                                .unwrap();
                            socket.write_all(&data).unwrap();
                        }
                        continue;
                    }
                    let result = match method {
                        "initialize" => json!({"clientId":"client"}),
                        "thread-owner-discovery" => json!({"supportsUntrustedAppInput":true}),
                        "thread-follower-read-model-settings" => {
                            json!({"settings":{"model":"demo-model","resumeState":"resumed"}})
                        }
                        _ => panic!("Unexpected owner mutation"),
                    };
                    let out=serde_json::to_vec(&json!({"type":"response","requestId":msg["requestId"],"resultType":"success","method":method,"handledByClientId":"owner","result":result})).unwrap();
                    socket.write_all(&(out.len() as u32).to_le_bytes()).unwrap();
                    socket.write_all(&out).unwrap();
                }
            }
        });
        let cli = dir.path().join("codex");
        let logs = dir.path().join("calls");
        // A stub of the official app-server records how the creator is called.
        fs::write(
            &cli,
            r#"#!/usr/bin/env python3
import json,sys,uuid
from pathlib import Path
base=Path(__file__).parent
store=base/'thread'
for line in sys.stdin:
    msg=json.loads(line)
    if 'id' not in msg:continue
    m,p=msg['method'],msg.get('params',{})
    with (base/'calls').open('a') as f: print(json.dumps(msg),file=f)
    if m=='initialize':result={}
    elif m=='thread/list':result={'data':[json.loads(store.read_text())] if store.exists() else []}
    elif m=='model/list':result={'data':[{'model':'demo-model'}]}
    elif m=='thread/start':
        t={'id':str(uuid.uuid4()),'ephemeral':False,'cwd':p['cwd']}
        store.write_text(json.dumps(t))
        result={'thread':t,'model':'demo-model'}
    elif m=='thread/name/set':
        t=json.loads(store.read_text());t['name']=p['name'];store.write_text(json.dumps(t))
        result={}
    elif m=='thread/read':result={'thread':json.loads(store.read_text())}
    else:raise ValueError(m)
    print(json.dumps({'id':msg['id'],'result':result}),flush=True)
"#,
        )
        .unwrap();
        fs::set_permissions(&cli, fs::Permissions::from_mode(0o700)).unwrap();
        let run = || {
            open(
                dir.path(),
                Some("demo"),
                "demo-model",
                Duration::from_secs(4),
                false,
                OpenMode::default(),
                Some(Host {
                    executable: cli.to_str().unwrap(),
                    socket: &path,
                    opener: Path::new("/bin/true"),
                }),
            )
        };
        let first = run();
        assert!(first["error"].is_null(), "{first}");
        assert_eq!(first["permission_settings"]["approvalPolicy"], "on-request");
        assert!(first["permission_settings"].get("sensitive").is_none());
        assert_eq!(first["created"], true);
        assert_eq!(first["adopted"], true);
        let second = run();
        assert_eq!(second["stage"], "duplicate");
        assert_eq!(second["created"], false);
        assert_eq!(first["session"]["id"], second["session"]["id"]);
        let start: Vec<Value> = fs::read_to_string(logs)
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str::<Value>(s).unwrap())
            .filter(|v| v["method"] == "thread/start")
            .collect();
        assert_eq!(start.len(), 1);
        assert!(start[0]["params"].get("permissions").is_none());
        assert!(start[0]["params"].get("approvalPolicy").is_none());
        desktop.join().unwrap();
    }
}
