//! Codex PreToolUse hook. A failed broker read leaves the original tool call alone.
pub mod config;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    path::Path,
    time::{Duration, Instant},
};

pub(crate) const MAIL_PREFIX: &str = "Agent Bridge is offering peer correspondence. Act within existing user authorization. The queue may show this message again. Use its message ID to avoid repeating work.\n\n";

use crate::wire::monotonic;
pub(crate) fn printable(s: &str, limit: usize) -> bool {
    static BLOCKED: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"[\p{C}\p{Z}&&[^ ]]").unwrap());
    !s.is_empty() && s.chars().count() <= limit && !BLOCKED.is_match(s)
}
fn exact_uuid(v: &Value) -> bool {
    v.as_str()
        .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok_and(|u| u.to_string() == s))
}

pub fn handle(socket: &Path, input: impl Read, mut out: impl Write) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_millis(250);
    let wire_deadline = monotonic()? + 0.25;
    let mut raw = Vec::new();
    const LIMIT: usize = 4 * 1024 * 1024;
    input
        .take(LIMIT as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|e| e.to_string())?;
    if raw.len() > LIMIT {
        return Ok(());
    }
    let args: Value = serde_json::from_slice(&raw).map_err(|_| "Invalid hook input")?;
    let session = &args["session_id"];
    if args["hook_event_name"] != "PreToolUse" || !exact_uuid(session) {
        return Ok(());
    }
    let call = |value: Value| {
        let left = deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or("Hook expired")?;
        crate::wire::request(socket, &value, left)
    };
    let mut attempt =
        call(json!({"op":"codex-pretool-offer-claim","session":session,"deadline":wire_deadline}));
    if attempt.as_ref().err().map(String::as_str) == Some("Unknown operation") {
        attempt = call(json!({"op":"codex-stop-claim","session":session,"deadline":wire_deadline}))
            .map(|mut v| {
                if v.is_object() {
                    v["kind"] = json!("stop");
                }
                v
            });
    }
    let mut item = attempt?;
    if !exact_uuid(&item["id"]) || Instant::now() >= deadline {
        return Ok(());
    }
    let mut emit = |reason: &str| {
        let line = json!({"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":reason}});
        writeln!(out, "{line}")
            .and_then(|()| out.flush())
            .map_err(|e| e.to_string())
    };
    if item["kind"] == "mail" {
        let reason = item["reason"].as_str().ok_or("Missing offer")?;
        if item.as_object().is_none_or(|m| m.len() != 3)
            || !reason.starts_with(MAIL_PREFIX)
            || reason.len() > 4096
        {
            return Ok(());
        }
        let offer = call(
            json!({"op":"codex-pretool-offer","session":session,"id":item["id"],"deadline":wire_deadline,
                            "digest":format!("{:x}",Sha256::digest(reason.as_bytes()))}),
        )?;
        if Instant::now() >= deadline {
            return Ok(());
        }
        if offer == json!({"kind":"mail","id":item["id"]}) {
            return emit(reason);
        }
        item = offer;
    }
    if item["kind"] != "stop" || !exact_uuid(&item["id"]) {
        return Ok(());
    }
    let stamp = item["requested_at"].as_str().ok_or("Missing timestamp")?;
    if !printable(stamp, 40) {
        return Ok(());
    }
    let mut text = format!(
        "Stopped by Agent Bridge at {stamp} by request of the local operator. End the turn now and wait."
    );
    if !item["reason"].is_null() {
        let reason = item["reason"]
            .as_str()
            .filter(|s| printable(s, 256))
            .ok_or("Invalid reason")?;
        text.push_str(" Operator reason: ");
        text.push_str(reason);
    }
    if Instant::now() < deadline {
        emit(&text)?;
        call(json!({"op":"codex-stop-finish","session":session,"id":item["id"]}))?;
    }
    Ok(())
}
