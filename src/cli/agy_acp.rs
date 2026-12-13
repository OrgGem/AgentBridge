//! Live model control on an editor's Antigravity ACP v1 connection.
//! https://antigravity.google/docs/ide/extensions/acp/#models-thinking-level-and-modes
//! https://agentclientprotocol.com/protocol/v1/session-config-options
//! Only the editor opens sessions. We retain workspace and selector metadata in
//! memory, forward editor traffic unchanged and never synthesize prompts.
use super::models::banned;
use crate::{admin, broker, wire};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    os::unix::{fs::MetadataExt, net::UnixStream},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::mpsc::{self, SyncSender},
    thread,
    time::Duration,
};
use uuid::Uuid;

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    project: String,
    #[arg(long)]
    name: String,
    #[arg(long, default_value = "agy")]
    executable: PathBuf,
    /// Additional agy acp flags after --.
    #[arg(last = true)]
    flags: Vec<String>,
}

fn endpoint(socket: &Path, project: &str, name: &str) -> Result<PathBuf, String> {
    let socket = std::path::absolute(socket).map_err(|e| e.to_string())?;
    let dir = socket.parent().ok_or("Missing broker socket directory")?;
    let info = fs::symlink_metadata(dir).map_err(|e| e.to_string())?;
    if !info.is_dir() || info.uid() != unsafe { libc::getuid() } || info.mode() & 0o077 != 0 {
        return Err("ACP control requires an owner-private broker socket directory".into());
    }
    let key = json!([socket.file_name().and_then(|s| s.to_str()), project, name]);
    let hash = hex::encode(Sha256::digest(key.to_string()));
    Ok(dir.join(format!("acp-{}.sock", &hash[..20])))
}

pub(super) fn model(
    socket: &Path,
    route: &Value,
    target: Option<&str>,
    timeout: Duration,
    policy: &Value,
) -> Result<Value, (String, bool)> {
    let Some((project, name)) = route["project"].as_str().zip(route["name"].as_str()) else {
        return Err(("Missing Antigravity route".into(), false));
    };
    let path = endpoint(socket, project, name).map_err(|e| (e, false))?;
    let expires = wire::monotonic().map_err(|e| (e, false))? + timeout.as_secs_f64();
    let req = json!({"route":route,"target":target,"expires":expires,"deny":policy["deny"]["agy"]});
    let result = match wire::request_detailed(&path, &req, timeout) {
        Ok(r) => r,
        Err(wire::Error::Connect(_)) => {
            let note = "No live agy-acp connection for this route. Use agent-bridge agy-acp in an ACP editor. App and IDE conversations use their own model picker.";
            return Err((note.into(), false));
        }
        Err(_) => {
            let note =
                "Lost the Antigravity ACP response. Read the model again before taking action.";
            return Err((note.into(), target.is_some()));
        }
    };
    if let Some(error) = result["error"].as_str() {
        return Err((error.into(), result["uncertain"] == true));
    }
    if result["session"] != route["session"] || !result["model"].is_string() {
        return Err(("Invalid Antigravity ACP response".into(), target.is_some()));
    }
    Ok(result)
}

fn reply(mut stream: UnixStream, result: Value) {
    let _ = writeln!(stream, "{}", json!({"result":result}));
}

fn refuse(stream: UnixStream, message: &str, uncertain: bool) {
    reply(stream, json!({"error":message,"uncertain":uncertain}));
}

enum Event {
    Editor(Vec<u8>),
    Agent(Vec<u8>),
    Control(UnixStream, Value),
    End,
}

fn pump(reader: impl Read + Send + 'static, frame: fn(Vec<u8>) -> Event, tx: SyncSender<Event>) {
    thread::spawn(move || {
        let mut r = BufReader::new(reader);
        loop {
            // Allow large editor attachments while keeping the queue bounded.
            let mut line = Vec::new();
            if r.by_ref()
                .take(64 * 1024 * 1024)
                .read_until(b'\n', &mut line)
                .is_err()
                || !line.ends_with(b"\n")
            {
                break;
            }
            if tx.send(frame(line)).is_err() {
                return;
            }
        }
        let _ = tx.send(Event::End);
    });
}

fn listener(socket: &Path, args: &Args, tx: SyncSender<Event>) -> Result<impl Drop, String> {
    let path = endpoint(socket, &args.project, &args.name)?;
    let lock = broker::lock_file(
        &path.with_extension("lock"),
        "Route already connected to an ACP editor",
    )?;
    let (incoming, guard) = broker::bind(&path)?;
    incoming.set_nonblocking(false).map_err(|e| e.to_string())?;
    let socket = socket.to_owned();
    let (project, name) = (args.project.clone(), args.name.clone());
    thread::spawn(move || {
        let _lock = lock;
        for mut stream in incoming.incoming().flatten() {
            let bound = Some(Duration::from_secs(1));
            if stream.set_read_timeout(bound).is_err() || stream.set_write_timeout(bound).is_err() {
                continue;
            }
            let mut bytes = Vec::new();
            if BufReader::new(&mut stream)
                .take(wire::MAX_FRAME as u64)
                .read_until(b'\n', &mut bytes)
                .is_err()
            {
                continue;
            }
            let Ok(mut req) = serde_json::from_slice::<Value>(&bytes) else {
                continue;
            };
            let route = &req["route"];
            let registered = wire::request(
                &socket,
                &json!({"op":"routes","project":project}),
                Duration::from_secs(2),
            );
            if route["project"] != project
                || route["name"] != name
                || route["transport"] != "agy"
                || !registered.is_ok_and(|rows| {
                    rows.as_array().is_some_and(|a| {
                        a.iter().any(|r| {
                            ["project", "name", "transport", "session", "cwd"]
                                .iter()
                                .all(|k| r[k] == route[k])
                        })
                    })
                })
            {
                refuse(stream, "Antigravity route is missing or has changed", false);
                continue;
            }
            if !req["target"].is_null() {
                let Ok(policy) =
                    admin::state(&socket, None).and_then(|dir| admin::policy::load(&dir))
                else {
                    refuse(stream, "Could not read the owner model policy", false);
                    continue;
                };
                req["policy"] = policy;
            }
            if tx.send(Event::Control(stream, req)).is_err() {
                break;
            }
        }
    });
    Ok(guard)
}

struct Selector {
    current: String,
    choices: Vec<(String, String)>,
}

impl Selector {
    fn from_options(options: &Value) -> Option<Self> {
        let mut matches = options.as_array()?.iter().filter(|o| o["id"] == "model");
        let model = matches.next()?;
        if matches.next().is_some() || model["type"] != "select" {
            return None;
        }
        let text = |v: &Value| {
            v.as_str()
                .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
                .map(str::to_owned)
        };
        let current = text(&model["currentValue"])?;
        let mut choices = Vec::new();
        for group in model["options"].as_array()? {
            let items = if group.get("group").is_some() {
                group["options"].as_array()?.as_slice()
            } else {
                std::slice::from_ref(group)
            };
            for item in items {
                choices.push((text(&item["value"])?, text(&item["name"])?));
            }
        }
        let ids: HashSet<_> = choices.iter().map(|(id, _)| id).collect();
        if ids.len() != choices.len() || !ids.contains(&current) {
            return None;
        }
        Some(Self { current, choices })
    }

    fn result(&self, sid: &str, previous: Option<&str>) -> Value {
        let label = self
            .choices
            .iter()
            .find(|(v, _)| v == &self.current)
            .map(|(_, label)| label);
        let mut r = json!({"provider":"agy","session":sid,"model":self.current,"label":label,"source":"Antigravity ACP model selector"});
        if let Some(old) = previous {
            r["previous_model"] = json!(old);
            r["changed"] = json!(old != self.current);
            r["applies"] = json!("active ACP session");
        }
        r
    }
}

struct Session {
    cwd: PathBuf,
    selector: Option<Selector>,
}

struct Change {
    id: String,
    session: String,
    target: String,
    old: String,
    stream: UnixStream,
}

#[derive(Default)]
struct Relay {
    sessions: HashMap<String, Session>,
    // Only track ACP request IDs and the metadata needed to bind responses.
    requests: HashMap<String, (String, String, Option<PathBuf>)>,
    pending: Option<Change>,
}
impl Relay {
    fn editor(&mut self, m: &Value) {
        let Some(method) = m["method"].as_str() else {
            return;
        };
        let sid = m["params"]["sessionId"].as_str().unwrap_or("");
        match method {
            "session/close" | "session/delete" => {
                self.sessions.remove(sid);
                return;
            }
            "session/load" | "session/resume" => {
                self.sessions.remove(sid);
            }
            "session/new"
            | "session/fork"
            | "session/prompt"
            | "session/set_config_option"
            | "session/set_model"
            | "session/set_mode" => {}
            _ => return,
        }
        let cwd = m["params"]["cwd"]
            .as_str()
            .map(Path::new)
            .filter(|p| p.is_absolute())
            .and_then(|p| p.canonicalize().ok());
        if !m["id"].is_null() {
            self.requests.insert(
                m["id"].to_string(),
                (method.to_owned(), sid.to_owned(), cwd),
            );
        }
    }

    // Only the response to our private request is consumed. Notify the editor
    // using the complete returned selector set, including dependent options.
    fn agent(&mut self, m: &Value) -> Option<Value> {
        if m["method"] == "session/update"
            && m["params"]["update"]["sessionUpdate"] == "config_option_update"
            && let Some(s) = m["params"]["sessionId"]
                .as_str()
                .and_then(|sid| self.sessions.get_mut(sid))
        {
            s.selector = Selector::from_options(&m["params"]["update"]["configOptions"]);
        }
        if !m["method"].is_null() || m["id"].is_null() {
            return None;
        }
        let result = &m["result"];
        let opts = &result["configOptions"];
        if self.pending.as_ref().is_some_and(|c| m["id"] == c.id) {
            let change = self.pending.take().unwrap();
            let sid = change.session;
            if m["error"].is_object() && result.is_null() {
                refuse(
                    change.stream,
                    "Antigravity rejected the model change",
                    false,
                );
                return Some(Value::Null);
            }
            let Some(s) = self.sessions.get_mut(&sid) else {
                refuse(
                    change.stream,
                    "Session closed before the change could be verified",
                    true,
                );
                return Some(Value::Null);
            };
            if result.get("sessionId").is_some_and(|v| v != &sid) {
                s.selector = None;
                refuse(
                    change.stream,
                    "The ACP response referred to a different session",
                    true,
                );
                return Some(Value::Null);
            }
            s.selector = Selector::from_options(opts);
            if let Some(sel) = &s.selector
                && sel.current == change.target
            {
                reply(change.stream, sel.result(&sid, Some(&change.old)));
            } else {
                refuse(
                    change.stream,
                    "The ACP response did not confirm the requested model",
                    true,
                );
            }
            return Some(if s.selector.is_some() {
                json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"config_option_update","configOptions":opts}}})
            } else {
                Value::Null
            });
        }
        if let Some((method, sid, cwd)) = self.requests.remove(&m["id"].to_string())
            && result.is_object()
        {
            match method.as_str() {
                "session/new" | "session/load" | "session/resume" | "session/fork" => {
                    let actual = result["sessionId"].as_str().unwrap_or(&sid);
                    if matches!(method.as_str(), "session/load" | "session/resume") && actual != sid
                    {
                        return None;
                    }
                    if method == "session/fork" && actual == sid {
                        return None;
                    }
                    if let Some(cwd) = cwd
                        && Uuid::parse_str(actual).is_ok_and(|id| id.to_string() == actual)
                    {
                        self.sessions.insert(
                            actual.to_owned(),
                            Session {
                                cwd,
                                selector: Selector::from_options(opts),
                            },
                        );
                    }
                }
                "session/set_model" | "session/set_config_option" | "session/set_mode" => {
                    if let Some(s) = self.sessions.get_mut(&sid)
                        && (method != "session/set_mode" || opts.is_array())
                    {
                        s.selector = Selector::from_options(opts);
                    }
                }
                _ => {}
            }
        }
        None
    }

    fn control(&mut self, stream: UnixStream, req: Value) -> Option<Value> {
        let sid = req["route"]["session"].as_str().unwrap_or("");
        let Some(s) = self
            .sessions
            .get(sid)
            .filter(|s| s.cwd.to_str() == req["route"]["cwd"].as_str())
        else {
            refuse(
                stream,
                "This ACP editor has no matching session and workspace",
                false,
            );
            return None;
        };
        let Some(selector) = &s.selector else {
            refuse(
                stream,
                "The ACP session has no verified model selector",
                false,
            );
            return None;
        };
        if self.pending.is_some()
            || self.requests.values().any(|(method, id, _)| {
                id == sid && (method != "session/prompt" || !req["target"].is_null())
            })
        {
            refuse(
                stream,
                "The ACP session has a pending turn or configuration change",
                false,
            );
            return None;
        }
        let Some(target) = req["target"].as_str() else {
            reply(stream, selector.result(sid, None));
            return None;
        };
        let mut matches = selector
            .choices
            .iter()
            .filter(|(v, n)| v == target || n.eq_ignore_ascii_case(target));
        let Some((id, label)) = matches.next() else {
            refuse(stream, "Unknown model for this ACP session", false);
            return None;
        };
        if matches.next().is_some() {
            refuse(stream, "Ambiguous ACP model label", false);
            return None;
        }
        let policy = json!({"deny":{"agy":req["deny"]}});
        if [id, label]
            .iter()
            .any(|v| banned(&policy, "agy", v) || banned(&req["policy"], "agy", v))
        {
            refuse(
                stream,
                "The requested ACP model is on the agy denylist",
                false,
            );
            return None;
        }
        if id == &selector.current {
            reply(stream, selector.result(sid, Some(id)));
            return None;
        }
        if !wire::monotonic().is_ok_and(|now| req["expires"].as_f64().is_some_and(|t| t > now)) {
            refuse(stream, "ACP model request expired before dispatch", false);
            return None;
        }
        let rpc_id = format!("agent-bridge-{}", Uuid::new_v4());
        let message = json!({"jsonrpc":"2.0","id":rpc_id,"method":"session/set_config_option","params":{"sessionId":sid,"configId":"model","value":id}});
        self.pending = Some(Change {
            id: rpc_id,
            session: sid.into(),
            target: id.clone(),
            old: selector.current.clone(),
            stream,
        });
        Some(message)
    }
}

pub(super) fn run(socket: &Path, args: Args) -> Result<i32, String> {
    let (tx, rx) = mpsc::sync_channel(4);
    let _guard = listener(socket, &args, tx.clone())?;
    let mut child = Command::new(&args.executable)
        .arg("acp")
        .args(&args.flags)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    let mut input = child.stdin.take().unwrap();
    pump(io::stdin(), Event::Editor, tx.clone());
    pump(child.stdout.take().unwrap(), Event::Agent, tx);
    let mut relay = Relay::default();
    let mut out = io::stdout().lock();
    let work = (|| -> io::Result<()> {
        for event in rx {
            match event {
                Event::Editor(line) => {
                    if let Ok(m) = serde_json::from_slice(&line) {
                        relay.editor(&m);
                    }
                    input.write_all(&line)?;
                }
                Event::Agent(line) => {
                    match serde_json::from_slice(&line)
                        .ok()
                        .and_then(|m| relay.agent(&m))
                    {
                        None => out.write_all(&line)?,
                        Some(v) if !v.is_null() => writeln!(out, "{v}")?,
                        _ => {}
                    }
                    out.flush()?;
                }
                Event::Control(stream, req) => {
                    if let Some(rpc) = relay.control(stream, req) {
                        writeln!(input, "{rpc}")?;
                    }
                }
                Event::End => break,
            }
        }
        Ok(())
    })();
    drop(input);
    use wait_timeout::ChildExt;
    if child
        .wait_timeout(Duration::from_secs(2))
        .map_err(|e| e.to_string())?
        .is_none()
    {
        let _ = child.kill();
    }
    let status = child.wait().map_err(|e| e.to_string())?;
    work.map_err(|e| e.to_string())?;
    Ok(status.code().unwrap_or(1))
}
