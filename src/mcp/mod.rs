//! Agent Bridge's local MCP endpoint. The HTTP transport exposes only connectivity.
mod events;
mod http;
mod modern;
mod private;
use private::Inbox;

use chrono::{SecondsFormat, Utc};
use clap::Parser;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::{self, BufRead, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

const VERSIONS: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];
const MAX_BODY: usize = 1024 * 1024;
const CONTRACT: &str = "0.1.0";
static TOOLS: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str::<Value>(include_str!(
        "../../skill/agent-bridge/scripts/mcp_tools.json"
    ))
    .expect("embedded tool catalog")["tools"]
        .take()
});
static PHASE1_TOOLS: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str::<Value>(include_str!(
        "../../skill/agent-bridge/scripts/mcp_phase1_tools.json"
    ))
    .expect("embedded private catalog")["tools"]
        .take()
});
static BASE_TOOLS: LazyLock<Value> = LazyLock::new(|| {
    Value::Array(
        PHASE1_TOOLS
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| !is_inbox_tool(t["name"].as_str().unwrap()))
            .cloned()
            .collect(),
    )
});
fn is_inbox_tool(name: &str) -> bool {
    matches!(
        name,
        "bridge_inbox_list" | "bridge_message_get" | "bridge_message_ack" | "bridge_message_reply"
    )
}
fn catalog(inbox: Option<&Inbox>) -> &'static Value {
    match inbox {
        Some(i) if i.config["inbox_enabled"] == true => &PHASE1_TOOLS,
        Some(_) => &BASE_TOOLS,
        None => &TOOLS,
    }
}
static SCHEMA_REVISION: LazyLock<String> = LazyLock::new(|| {
    let mut ordered = TOOLS.clone();
    ordered.sort_all_objects();
    revision(ordered.to_string().as_bytes())
});
static RUNTIME_REVISION: LazyLock<String> = LazyLock::new(|| {
    let mut hash = Sha256::new();
    hash.update(include_bytes!("mod.rs"));
    hash.update(include_bytes!("http.rs"));
    hash.update(include_bytes!("modern.rs"));
    for bytes in [
        include_bytes!("events/mod.rs").as_slice(),
        include_bytes!("events/watch.rs"),
        include_bytes!("events/audit.rs"),
        include_bytes!("events/store.rs"),
        include_bytes!("events/backend.rs"),
    ] {
        hash.update(bytes)
    }
    hash.update(include_bytes!("private.rs"));
    hash.update(include_bytes!("private/worker.rs"));
    hash.update(include_bytes!("private/discovery.rs"));
    hash.update(include_bytes!("private/agy_models.rs"));
    format!("sha256:{:.16}", format!("{:x}", hash.finalize()))
});

fn revision(bytes: &[u8]) -> String {
    format!("sha256:{:.16}", format!("{:x}", Sha256::digest(bytes)))
}

#[derive(Parser)]
#[command(
    name = "agent-bridge-mcp",
    about = "Agent Bridge MCP over stdio or loopback HTTP"
)]
struct Args {
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Listen on 127.0.0.1:PORT instead of stdio.
    #[arg(long, value_name = "PORT")]
    http: Option<u16>,
    /// Allow this exact Origin in addition to the listener's loopback origins.
    #[arg(long, value_name = "ORIGIN")]
    allow_origin: Vec<String>,
    /// Private, single-owner stdio configuration.
    #[arg(long, conflicts_with = "http")]
    phase1_config: Option<PathBuf>,
    #[arg(
        long,
        requires = "phase1_config",
        conflicts_with = "recover_message_send"
    )]
    recover_registration: Option<String>,
    #[arg(long, requires = "phase1_config")]
    recover_message_send: Option<String>,
}

pub fn run(args: &[String]) -> Result<(), String> {
    let args = match Args::try_parse_from(
        std::iter::once("agent-bridge-mcp").chain(args.iter().map(String::as_str)),
    ) {
        Ok(parsed) => parsed,
        Err(help) if help.exit_code() == 0 => return help.print().map_err(|e| e.to_string()),
        Err(error) => return Err(error.to_string()),
    };
    let path = args.socket.unwrap_or_else(crate::wire::default_socket);
    if let Some(port) = args.http {
        http::serve(path, port, args.allow_origin)
    } else {
        let inbox = args
            .phase1_config
            .as_ref()
            .map(|p| Inbox::open(p, path.clone()))
            .transpose()?;
        if let Some(id) = args
            .recover_registration
            .as_ref()
            .or(args.recover_message_send.as_ref())
        {
            let engine = inbox
                .as_ref()
                .ok_or("Recovery requires approved private configuration")?;
            let data = engine
                .recover(id, args.recover_registration.is_some())
                .map_err(str::to_owned)?;
            return crate::wire::output(&json!({"ok":true,"data":data}));
        }
        let _events = if let Some(events) = inbox.as_ref().and_then(|i| i.events.as_ref()) {
            Some(events.start(inbox.as_ref().unwrap())?)
        } else {
            None
        };
        let _worker = inbox.as_ref().map(Inbox::start_worker).transpose()?;
        if inbox
            .as_ref()
            .is_some_and(|e| e.config["mcp_2026_enabled"] == true)
        {
            return modern::serve(inbox.unwrap(), path);
        }
        stdio(
            &path,
            inbox.as_ref(),
            io::stdin().lock(),
            io::stdout().lock(),
        )
        .map_err(|e| e.to_string())
    }
}

fn daemon_status(path: &Path) -> &'static str {
    match crate::wire::request_detailed(path, &json!({"op":"ping"}), Duration::from_secs(2)) {
        Err(crate::wire::Error::Connect(_)) => "unreachable",
        Ok(result) if result["instance"].as_str().is_some_and(|id| !id.is_empty()) => "ready",
        _ => "degraded",
    }
}

fn status(path: &Path) -> Value {
    json!({
        "contract_version": CONTRACT,
        "runtime_revision": &*RUNTIME_REVISION,
        "tool_schema_revision": &*SCHEMA_REVISION,
        "supported_agent_types": [],
        "server_time": Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
        "phase": "connectivity_only",
        "daemon_status": daemon_status(path),
        "writes_enabled": false,
        "enabled_tools": ["bridge_status"],
        "allowed_workspace_aliases": [],
        "capabilities": {
            "dedicated_claude_sessions": false, "asynchronous_operations": false,
            "durable_idempotency": false
        },
        "limits": {"max_message_bytes": 32768, "max_wait_ms": 5000,
            "max_result_page_chars": 16000, "operation_retention_hours": 168,
            "idempotency_retention_hours": 720}
    })
}

fn error(id: &Value, code: i32, message: impl AsRef<str>) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message.as_ref()}})
}

fn tool_result(payload: Value) -> Value {
    json!({"content":[{"type":"text","text":payload.to_string()}],
        "isError":payload["ok"] != true,"structuredContent":payload})
}

fn valid_args(args: &Value, schema: &Value) -> bool {
    let Some(args) = args.as_object() else {
        return false;
    };
    if !schema["required"].as_array().is_some_and(|required| {
        required
            .iter()
            .all(|name| name.as_str().is_some_and(|key| args.contains_key(key)))
    }) {
        return false;
    }
    args.iter().all(|(name, value)| {
        let Some(rule) = schema["properties"].get(name) else {
            return false;
        };
        if rule["type"] == "integer" {
            return value.as_u64().is_some_and(|n| {
                n >= rule["minimum"].as_u64().unwrap_or(0)
                    && n <= rule["maximum"].as_u64().unwrap_or(u64::MAX)
            });
        }
        let Some(s) = value.as_str() else {
            return false;
        };
        let len = s.chars().count() as u64;
        if let Some(choices) = rule["enum"].as_array()
            && !choices.contains(value)
        {
            return false;
        }
        if let Some(pat) = rule["pattern"].as_str()
            && !regex::Regex::new(pat).is_ok_and(|re| re.is_match(s))
        {
            return false;
        }
        len >= rule["minLength"].as_u64().unwrap_or(0)
            && len <= rule["maxLength"].as_u64().unwrap_or(u64::MAX)
            && (name != "message" || (s.len() <= 32768 && !s.trim().is_empty()))
            && (name != "idempotency_key"
                || s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'))
    })
}

fn handle(request: &Value, path: &Path, inbox: Option<&Inbox>) -> Option<Value> {
    let events = inbox.and_then(|i| i.events.as_ref());
    if let Some(e) = events {
        e.audit_request(request);
    }
    let reply = dispatch(request, path, inbox);
    if let (Some(e), Some(r)) = (events, &reply) {
        e.audit_response(request, r);
    }
    reply
}

fn dispatch(request: &Value, path: &Path, inbox: Option<&Inbox>) -> Option<Value> {
    if request["jsonrpc"] != "2.0" {
        return Some(error(
            &Value::Null,
            -32600,
            "Invalid Request: one JSON-RPC 2.0 object; batches are not supported",
        ));
    }
    let method = request.get("method")?;
    let Some(id) = request.get("id") else {
        if let Some(e) = inbox.and_then(|i| i.events.as_ref()) {
            e.invalid_request(method.as_str().unwrap_or_default());
        }
        return None;
    };
    let params = &request["params"];
    let Some(method) = method.as_str() else {
        return Some(error(id, -32600, "Invalid Request"));
    };
    if !params.is_null() && !params.is_object() {
        if let Some(e) = inbox.and_then(|i| i.events.as_ref()) {
            e.invalid_request(method);
        }
        return Some(error(id, -32600, "Invalid Request"));
    }
    let modern = modern::enabled(request, inbox);
    if modern && let Some(error) = modern::validate(request) {
        return Some(error);
    }
    let events = inbox.and_then(|i| i.events.as_ref());
    let mut capabilities = json!({"tools":{"listChanged":false}});
    if events.is_some() {
        capabilities["events"] = json!({});
        capabilities["extensions"] = json!({"io.modelcontextprotocol/events":{}});
    }
    let mut result = match method {
        "server/discover" if modern => {
            if params
                .as_object()
                .is_none_or(|p| p.len() != 1 || !p.contains_key("_meta"))
            {
                return Some(error(id, -32602, "Invalid discovery parameters"));
            }
            let mut d = modern::discover();
            d["capabilities"] = capabilities;
            d
        }
        "initialize" if !modern => {
            let asked = params["protocolVersion"].as_str().unwrap_or_default();
            json!({"protocolVersion":if VERSIONS.contains(&asked) {asked} else {VERSIONS[0]},
                "capabilities":capabilities,
                "serverInfo":{"name":"agent-bridge","version":CONTRACT}})
        }
        "ping" => json!({}),
        m if m.starts_with("events/") && events.is_some() => {
            match events.unwrap().call(inbox.unwrap(), m, params) {
                Ok(v) => v,
                Err(e) => {
                    let mut r = error(id, e.code, e.reason);
                    r["error"]["data"] = json!({"reason":e.reason});
                    return Some(r);
                }
            }
        }
        "tools/list" => json!({"tools":catalog(inbox)}),
        "tools/call" => {
            let name = params["name"].as_str().unwrap_or("None");
            let tools = catalog(inbox);
            let Some(tool) = tools.as_array().unwrap().iter().find(|t| t["name"] == name) else {
                return Some(error(id, -32602, format!("Unknown tool: {name}")));
            };
            let empty = json!({});
            let args = params
                .get("arguments")
                .filter(|v| !v.is_null())
                .unwrap_or(&empty);
            if !valid_args(args, &tool["inputSchema"]) {
                tool_result(json!({"ok":false,"error":{"code":"INVALID_ARGUMENT",
                    "message":if name=="bridge_status" {"bridge_status takes no arguments"} else {"Invalid argument"},"retryable":false}}))
            } else if name == "bridge_status" {
                let mut data = status(path);
                if let Some(inbox) = inbox {
                    data["phase"] = json!("enabled");
                    data["writes_enabled"] = json!(true);
                    data["supported_agent_types"] = json!(["claude", "agy", "codex"]);
                    data["capabilities"] = json!({"dedicated_claude_sessions":true,"asynchronous_operations":true,"durable_idempotency":true});
                    if let Some(e) = events {
                        data["capabilities"]["events"] = json!(true);
                        data["events"] = e.health();
                    }
                    let mut sorted = tools.clone();
                    sorted.sort_all_objects();
                    data["tool_schema_revision"] = json!(revision(sorted.to_string().as_bytes()));
                    data["enabled_tools"] = json!(
                        tools
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|t| &t["name"])
                            .collect::<Vec<_>>()
                    );
                    data["allowed_workspace_aliases"] = json!(inbox.aliases());
                }
                tool_result(json!({"ok":true,"data":data}))
            } else {
                let inbox = inbox.expect("private tool from private catalog");
                match inbox.call(name, args) {
                    Ok(data) => tool_result(json!({"ok":true,"data":data})),
                    Err(code) => {
                        let mut error = json!({"code":code,"message":code.replace('_'," ").to_lowercase(),"retryable":false});
                        if code == "BROKER_RESTARTED" {
                            let lost = crate::wire::request(
                                path,
                                &json!({"op":"ping"}),
                                Duration::from_secs(2),
                            )
                            .ok()
                            .and_then(|r| r["correspondence_lost"].as_bool())
                            .unwrap_or(true);
                            error["correspondence_lost"] = json!(lost);
                        }
                        tool_result(json!({"ok":false,"error":error}))
                    }
                }
            }
        }
        _ => return Some(error(id, -32601, format!("Method not found: {method}"))),
    };
    if modern {
        modern::decorate(&mut result, method);
    }
    Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
}

fn stdio(
    path: &Path,
    inbox: Option<&Inbox>,
    mut input: impl BufRead,
    mut output: impl Write,
) -> io::Result<()> {
    let mut frame = Vec::new();
    loop {
        frame.clear();
        let count = (&mut input)
            .take((MAX_BODY + 1) as u64)
            .read_until(b'\n', &mut frame)?;
        if count == 0 {
            return Ok(());
        }
        let response = if count > MAX_BODY {
            if frame.last() != Some(&b'\n') {
                input.skip_until(b'\n')?;
            }
            Some(error(&Value::Null, -32600, "MCP frame exceeds capacity"))
        } else if frame.iter().all(u8::is_ascii_whitespace) {
            None
        } else {
            match serde_json::from_slice(&frame) {
                Ok(message) => handle(&message, path, inbox),
                Err(_) => Some(error(&Value::Null, -32700, "Parse error")),
            }
        };
        if let Some(response) = response {
            serde_json::to_writer(&mut output, &response)?;
            output.write_all(b"\n")?;
            output.flush()?;
        }
    }
}

#[cfg(test)]
mod tests;
