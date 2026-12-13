//! Antigravity invokes this command at PreInvocation and optionally Stop.
use agent_bridge::{adapters::agy_notice, wire};
use clap::Parser;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

#[derive(Parser)]
#[command(about = "Offer peer correspondence to an explicitly registered Antigravity session")]
struct Args {
    #[arg(long,default_value_os_t=wire::default_socket())]
    socket: PathBuf,
    #[arg(long)]
    project: String,
    #[arg(
        long,
        required_unless_present = "by_session",
        conflicts_with = "by_session"
    )]
    name: Option<String>,
    /// Resolve a single registered route by conversation UUID and workspace.
    #[arg(long)]
    by_session: bool,
    /// Allow a single guarded Stop continuation on a fully idle header timeout.
    #[arg(long)]
    continue_on_timeout: bool,
}
fn canonical_uuid(s: &str) -> bool {
    Uuid::parse_str(s).is_ok_and(|id| id.to_string() == s)
}
fn stop(socket: &Path, mut request: Value, event: &Value, enabled: bool) -> Result<Value, String> {
    // https://antigravity.google/docs/hooks/#stop
    let kind = match event["terminationReason"].as_str() {
        Some("ERROR")
            if event["error"]
                .as_str()
                .is_some_and(|e| e.contains("http2: timeout awaiting response headers")) =>
        {
            "provider_header_timeout"
        }
        Some("ERROR") => "terminal_error",
        Some("NO_TOOL_CALL") => "completed",
        _ => "stopped",
    };
    request["op"] = json!("agy-hook-stop");
    request["kind"] = json!(kind);
    request["idle"] = event["fullyIdle"].clone();
    request["execution"] = event["executionNum"].clone();
    request["active"] = event["continuationActive"].clone();
    request["allow_continue"] = json!(enabled);
    let proposal = wire::request(socket, &request, Duration::from_secs(2))?;
    if !enabled
        || kind != "provider_header_timeout"
        || event["fullyIdle"] != true
        || event["executionNum"] != 0
        || event["continuationActive"] != false
        || !proposal["id"].as_str().is_some_and(canonical_uuid)
        || !proposal["token"].as_str().is_some_and(canonical_uuid)
    {
        return Ok(json!({}));
    }
    let delay = proposal["delay"]
        .as_u64()
        .filter(|v| (1..=20).contains(v))
        .ok_or("Invalid continuation delay")?;
    std::thread::sleep(Duration::from_secs(delay));
    request["op"] = json!("agy-hook-reserve");
    request["id"] = proposal["id"].clone();
    request["token"] = proposal["token"].clone();
    let result = wire::request(socket, &request, Duration::from_secs(2))?;
    Ok(if result["decision"] == "continue" {
        json!({"decision":"continue","reason":"Continue the interrupted turn after a provider timeout. Check completed work first. Do not repeat actions with an unknown outcome."})
    } else {
        json!({})
    })
}

fn run(a: &Args) -> Result<(), String> {
    let mut input = vec![];
    let limit = 1024 * 1024;
    io::stdin()
        .take(limit + 1)
        .read_to_end(&mut input)
        .map_err(|e| e.to_string())?;
    if input.len() > limit as usize {
        return Err("Hook event exceeds size limit".into());
    }
    let event: Value = serde_json::from_slice(&input).map_err(|e| e.to_string())?;
    if !matches!(
        event["hookEventName"].as_str(),
        Some("PreInvocation" | "Stop")
    ) {
        return wire::output(&json!({}));
    }
    let session = event["conversationId"]
        .as_str()
        .filter(|s| canonical_uuid(s))
        .ok_or("Invalid session ID")?;
    let mut workspaces: Vec<_> = event["workspacePaths"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .take(127)
        .collect();
    if let Some(cwd) = event["cwd"].as_str() {
        workspaces.push(cwd);
    }
    let workspaces: Vec<_> = workspaces
        .into_iter()
        .map(Path::new)
        .filter(|p| p.is_absolute())
        .filter_map(|p| p.canonicalize().ok())
        .collect();
    let socket = std::path::absolute(wire::expand_home(&a.socket)).map_err(|e| e.to_string())?;
    // Reject unusable socket paths before the broker can reserve any mail.
    if socket
        .to_str()
        .is_none_or(|s| s.chars().any(char::is_control))
    {
        return Err("Invalid socket path".into());
    }
    let digest = event["lastUserInput"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| hex::encode(Sha256::digest(s.as_bytes())));
    let mut request = json!({"project":a.project,"name":a.name,"by_session":a.by_session,"session":session,
        "workspaces":workspaces,"input_digest":digest});
    if event["hookEventName"] == "Stop" {
        let reply =
            stop(&socket, request, &event, a.continue_on_timeout).unwrap_or_else(|_| json!({}));
        return wire::output(&reply);
    }
    request["op"] = json!("agy-hook-next");
    request["model"] = event["modelName"].clone();
    request["steps"] = event["initialNumSteps"].clone();
    request["invocation"] = event["invocationNum"].clone();
    let offer = wire::request(&socket, &request, Duration::from_secs(2));
    let Ok(offer) = offer else {
        return wire::output(&json!({}));
    };
    if offer.is_null() {
        return wire::output(&json!({}));
    }
    let id = offer["id"]
        .as_str()
        .filter(|s| canonical_uuid(s))
        .ok_or("Invalid offer ID")?;
    if offer["session"] != session {
        return Err("Mismatched offer".into());
    }
    // The hook contributes a fixed locally configured notice. Only tool output contains peer data.
    let text = agy_notice(&socket, id, session)?;
    let notice = json!({"injectSteps":[{"systemMessage":{"systemMessage":text,"metadata":{"source":"agent-bridge"}}}]});
    let mut out = io::stdout().lock();
    let written = writeln!(out, "{notice}").and_then(|()| out.flush()).is_ok();
    let status = if written { "submitted" } else { "uncertain" };
    wire::request(
        &socket,
        &json!({"op":"finish","id":id,"state":status,"note":"Antigravity PreInvocation hook notice"}),
        Duration::from_secs(2),
    )?;
    Ok(())
}

fn main() {
    // A failed local broker or closed pipe must never stop the provider's own invocation.
    let _ = run(&Args::parse());
}
