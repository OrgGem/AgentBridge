//! Opt-in MCP 2026 stdio. The reader observes cancellation even during a slow tool call.
use super::{CONTRACT, Inbox, MAX_BODY, VERSIONS, dispatch, error};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{self, BufRead, Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, mpsc};
use std::{thread, time::Duration};

const PROTOCOL: &str = "2026-07-28";
const VERSION: &str = "io.modelcontextprotocol/protocolVersion";
const CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const INFO: &str = "io.modelcontextprotocol/clientInfo";
const CAPACITY: usize = 16;

pub(super) fn enabled(request: &Value, engine: Option<&Inbox>) -> bool {
    engine.is_some_and(|e| e.config["mcp_2026_enabled"] == true)
        && request["jsonrpc"] == "2.0"
        && request.get("id").is_some()
        && (request["method"] == "server/discover"
            || request["params"]["_meta"].get(VERSION).is_some())
}

pub(super) fn validate(request: &Value) -> Option<Value> {
    let meta = &request["params"]["_meta"];
    let id = &request["id"];
    if !meta.is_object() {
        return Some(error(id, -32602, "Modern requests require metadata"));
    }
    if !meta[VERSION].is_string() {
        return Some(error(
            id,
            -32602,
            "Modern requests require a protocol version",
        ));
    }
    if meta[VERSION] != PROTOCOL {
        let mut out = error(id, -32022, "Unsupported protocol version");
        out["error"]["data"] = json!({"supported":[PROTOCOL],"requested":meta[VERSION]});
        return Some(out);
    }
    if !meta[CAPABILITIES].is_object() {
        return Some(error(
            id,
            -32602,
            "Modern requests require client capabilities",
        ));
    }
    if meta
        .get(INFO)
        .is_some_and(|v| !v["name"].is_string() || !v["version"].is_string())
    {
        return Some(error(id, -32602, "Invalid client information"));
    }
    if meta
        .get("progressToken")
        .is_some_and(|v| !v.is_number() && !v.is_string())
    {
        return Some(error(id, -32602, "Invalid progress token"));
    }
    if !valid_id(id) {
        return Some(error(&Value::Null, -32600, "Invalid request identifier"));
    }
    None
}

fn valid_id(value: &Value) -> bool {
    value.is_string() || value.is_i64() || value.is_u64()
}

pub(super) fn discover() -> Value {
    let versions: Vec<_> = std::iter::once(PROTOCOL).chain(VERSIONS).collect();
    json!({"supportedVersions":versions,"capabilities":{"tools":{"listChanged":false}}})
}
pub(super) fn decorate(result: &mut Value, method: &str) {
    result["resultType"] = json!("complete");
    result["_meta"] =
        json!({"io.modelcontextprotocol/serverInfo":{"name":"agent-bridge","version":CONTRACT}});
    if matches!(method, "server/discover" | "tools/list") {
        result["ttlMs"] = json!(0);
        result["cacheScope"] = json!("private");
    }
}
fn write_frame(writer: &Mutex<impl Write>, response: Value) -> Result<(), String> {
    let mut out = writer.lock().map_err(|_| "MCP output unavailable")?;
    serde_json::to_writer(&mut *out, &response).map_err(|e| e.to_string())?;
    out.write_all(b"\n")
        .and_then(|_| out.flush())
        .map_err(|e| e.to_string())
}

pub(super) fn serve(engine: Inbox, path: PathBuf) -> Result<(), String> {
    run(
        engine,
        path,
        io::stdin().lock(),
        io::stdout(),
        Duration::from_secs(15),
    )
}

fn run(
    engine: Inbox,
    path: PathBuf,
    mut input: impl BufRead,
    output: impl Write + Send + 'static,
    shutdown: Duration,
) -> Result<(), String> {
    let output = Arc::new(Mutex::new(output));
    let handler_output = Arc::clone(&output);
    let emit = |data| write_frame(&output, data);
    let (lifetime, finished) = mpsc::channel::<()>();
    let audit = engine.events.clone();
    let states: Arc<Mutex<BTreeMap<String, bool>>> = Arc::default();
    let pending = Arc::clone(&states);
    let (tx, rx) = mpsc::sync_channel::<(String, Value)>(CAPACITY);
    let worker = thread::Builder::new()
        .name("mcp-stdio-handler".into())
        .spawn(move || -> Result<(), String> {
            let _lifetime = lifetime;
            for (key, message) in rx {
                {
                    let mut map = pending.lock().map_err(|_| "MCP handler unavailable")?;
                    if map.get(&key) == Some(&true) {
                        map.remove(&key);
                        continue;
                    }
                }
                let response = dispatch(&message, &path, Some(&engine));
                if let (Some(e), Some(r)) = (&engine.events, &response) {
                    e.audit_response(&message, r);
                }
                let mut map = pending.lock().map_err(|_| "MCP handler unavailable")?;
                if map.remove(&key) == Some(false)
                    && let Some(response) = response
                {
                    write_frame(&handler_output, response)?
                }
            }
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    let reader = (|| -> Result<(), String> {
        let mut frame = Vec::new();
        loop {
            frame.clear();
            let n = (&mut input)
                .take((MAX_BODY + 1) as u64)
                .read_until(b'\n', &mut frame)
                .map_err(|e| e.to_string())?;
            if n == 0 {
                return Ok(());
            }
            if n > MAX_BODY {
                if frame.last() != Some(&b'\n') {
                    input.skip_until(b'\n').map_err(|e| e.to_string())?;
                }
                emit(error(&Value::Null, -32600, "MCP frame exceeds capacity"))?;
                continue;
            }
            if frame.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let msg: Value = match serde_json::from_slice(&frame) {
                Ok(v) => v,
                Err(_) => {
                    emit(error(&Value::Null, -32700, "Parse error"))?;
                    continue;
                }
            };
            if msg["jsonrpc"] != "2.0" {
                emit(error(
                    &Value::Null,
                    -32600,
                    "Invalid Request: one JSON-RPC 2.0 object; batches are not supported",
                ))?;
                continue;
            }
            if msg.get("id").is_none() {
                if msg["method"] == "notifications/cancelled"
                    && let Some(id) = msg["params"].get("requestId").filter(|v| valid_id(v))
                    && let Some(cancelled) = states
                        .lock()
                        .map_err(|_| "MCP handler unavailable")?
                        .get_mut(&id.to_string())
                {
                    *cancelled = true;
                }
                if let Some(e) = &audit {
                    e.audit_request(&msg);
                    e.invalid_request(msg["method"].as_str().unwrap_or_default());
                }
                continue;
            }
            if let Some(e) = &audit {
                e.audit_request(&msg);
            }
            let id = &msg["id"];
            let key = id.to_string();
            let mut map = states.lock().map_err(|_| "MCP handler unavailable")?;
            if !valid_id(id) || map.contains_key(&key) {
                let response = error(
                    &Value::Null,
                    -32600,
                    "Invalid or duplicate in-flight request identifier",
                );
                if let Some(e) = &audit {
                    e.audit_response(&msg, &response);
                }
                emit(response)?;
                continue;
            }
            if map.len() >= CAPACITY {
                let response = error(id, -32603, "MCP request capacity reached");
                if let Some(e) = &audit {
                    e.audit_response(&msg, &response);
                }
                emit(response)?;
                continue;
            }
            map.insert(key.clone(), false);
            tx.try_send((key, msg))
                .map_err(|_| "MCP handler unavailable")?;
        }
    })();
    drop(tx);
    if finished.recv_timeout(shutdown) == Err(mpsc::RecvTimeoutError::Timeout) {
        return Err("MCP handler shutdown is still pending".into());
    }
    let output = worker.join().map_err(|_| "MCP handler terminated")?;
    reader.and(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufReader;
    use std::net::Shutdown;
    use std::os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    };
    use std::path::Path;

    fn engine(root: &Path, broker: PathBuf) -> Inbox {
        let path = root.join("config");
        std::fs::write(&path, json!({"principal":"fixture","tunnel_id":"fixture","writes_enabled":true,
            "scopes":["bridge:read","bridge:session:create","bridge:message:send"], "state_dir":root.join("ledger"),
            "mcp_2026_enabled":true, "workspaces":{"demo":{"cwd":root,"root":root,"ide":"vscode","project":"demo"}}}).to_string()).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        Inbox::open(&path, broker).unwrap()
    }

    fn held_status(
        broker: &Path,
    ) -> (mpsc::Receiver<()>, mpsc::Sender<()>, thread::JoinHandle<()>) {
        let listener = UnixListener::bind(broker).unwrap();
        let (entered, active) = mpsc::channel();
        let (finish, gate) = mpsc::channel();
        let backend = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut line = String::new();
            BufReader::new(&s).read_line(&mut line).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&line).unwrap(),
                json!({"op":"ping"})
            );
            entered.send(()).unwrap();
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
            writeln!(s, "{}", json!({"result":{"instance":"fixture"}})).unwrap();
        });
        (active, finish, backend)
    }

    fn request(id: u32, method: &str, mut params: Value) -> Value {
        params["_meta"] = json!({VERSION:PROTOCOL,CAPABILITIES:{}});
        json!({"id":id,"jsonrpc":"2.0","method":method,"params":params})
    }

    #[test]
    fn cancellation_suppresses_active_response_skips_queued_write_and_preserves_capacity() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().canonicalize().unwrap();
        let path = dir.join("broker.sock");
        let facade = engine(&dir, path.clone());
        let (active, finish, backend) = held_status(&path);
        let (mut source, reader) = UnixStream::pair().unwrap();
        let (out, result) = UnixStream::pair().unwrap();
        result
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let handler = thread::spawn(move || {
            run(
                facade,
                path,
                BufReader::new(reader),
                out,
                Duration::from_secs(5),
            )
        });
        let mut lines = BufReader::new(result)
            .lines()
            .map(|r| serde_json::from_str::<Value>(&r.unwrap()).unwrap());
        writeln!(
            source,
            "{}",
            request(1, "tools/call", json!({"name":"bridge_status"}))
        )
        .unwrap();
        active.recv_timeout(Duration::from_secs(5)).unwrap();
        writeln!(source,"{}",request(2,"tools/call",json!({"name":"bridge_session_create","arguments":{"workspace_alias":"demo","idempotency_key":"cancelled-fixture-1234"}}))).unwrap();
        for id in 3..=16 {
            writeln!(source, "{}", request(id, "ping", json!({}))).unwrap();
        }
        for id in 1..=2 {
            writeln!(source,"{}",json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":id}})).unwrap();
        }
        for id in [2, 17] {
            writeln!(source, "{}", request(id, "ping", json!({}))).unwrap();
        }
        let duplicate = lines.next().unwrap();
        let overflow = lines.next().unwrap();
        assert_eq!(
            (duplicate["id"].clone(), duplicate["error"]["code"].clone()),
            (Value::Null, json!(-32600))
        );
        assert_eq!(
            (overflow["id"].clone(), overflow["error"]["code"].clone()),
            (json!(17), json!(-32603))
        );
        finish.send(()).unwrap();
        source.shutdown(Shutdown::Write).unwrap();
        let replies: Vec<_> = lines
            .map(|v| {
                assert_eq!(v["result"]["resultType"], "complete");
                v["id"].as_u64().unwrap()
            })
            .collect();
        assert_eq!(replies, (3..=16).collect::<Vec<_>>());
        backend.join().unwrap();
        handler.join().unwrap().unwrap();
        let db = rusqlite::Connection::open(dir.join("ledger/ledger.sqlite3")).unwrap();
        let count: i64 = db
            .query_row("SELECT count(*) FROM operations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn shutdown_timeout_retains_ledger_lock_until_the_active_handler_exits() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().canonicalize().unwrap();
        let broker = dir.join("broker.sock");
        let facade = engine(&dir, broker.clone());
        let (active, finish, backend) = held_status(&broker);
        let (mut source, reader) = UnixStream::pair().unwrap();
        let (out, result) = UnixStream::pair().unwrap();
        let path = broker.clone();
        let handler = thread::spawn(move || {
            run(
                facade,
                path,
                BufReader::new(reader),
                out,
                Duration::from_millis(15),
            )
        });
        writeln!(
            source,
            "{}",
            request(1, "tools/call", json!({"name":"bridge_status"}))
        )
        .unwrap();
        active.recv_timeout(Duration::from_secs(5)).unwrap();
        source.shutdown(Shutdown::Write).unwrap();
        assert!(handler.join().unwrap().unwrap_err().contains("shutdown"));
        assert!(Inbox::open(&dir.join("config"), broker.clone()).is_err());
        finish.send(()).unwrap();
        backend.join().unwrap();
        let _ = BufReader::new(result)
            .lines()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(Inbox::open(&dir.join("config"), broker).is_ok());
    }
}
