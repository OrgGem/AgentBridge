//! Owner-private fixed-schema metadata for receipt diagnostics.
use super::{EventError, store};
use chrono::{SecondsFormat, Utc};
use serde_json::{Value, json};
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
const METHODS: &[&str] = &[
    "initialize",
    "notifications/initialized",
    "notifications/cancelled",
    "server/discover",
    "resources/list",
    "prompts/list",
    "ping",
    "tools/list",
    "tools/call",
    "events/list",
    "events/subscribe",
    "events/unsubscribe",
];
const TOOLS: &[&str] = &[
    "bridge_status",
    "bridge_sessions_list",
    "bridge_models_list",
    "bridge_session_create",
    "bridge_message_send",
    "bridge_operation_get",
    "bridge_inbox_list",
    "bridge_message_get",
    "bridge_message_ack",
    "bridge_message_reply",
];
const PROTOCOLS: &[&str] = &[
    "2024-11-05",
    "2025-03-26",
    "2025-06-18",
    "2025-11-25",
    "2026-07-28",
];
const CODES: &[i32] = &[-32700, -32600, -32601, -32602, -32603, -32015, -32022];
const STAGES: &[&str] = &[
    "received",
    "authorize",
    "validate",
    "resolve_routes",
    "verify_callback",
    "start_watchers",
    "reserve_key_reference",
    "store_signing_key",
    "persist_subscription",
    "persist_unsubscribe",
    "cleanup_keys",
    "complete",
];
const REASONS: &[&str] = &[
    "events_disabled",
    "invalid_request",
    "invalid_event",
    "invalid_arguments",
    "invalid_delivery",
    "invalid_callback_url",
    "invalid_signing_secret",
    "replay_unavailable",
    "invalid_lifetime",
    "subscription_capacity",
    "non_public_callback",
    "response_too_large",
    "callback_failed",
    "challenge_failed",
    "keychain_unavailable",
    "inbox_watch_unavailable",
    "inbox_route_changed",
    "owner_or_route_unavailable",
    "storage_failed",
    "event_operation_failed",
];
fn allowed(s: &Value, names: &[&'static str]) -> &'static str {
    names.iter().copied().find(|k| s == *k).unwrap_or("other")
}
fn protocol(v: &Value) -> &'static str {
    if v.is_null() {
        "absent"
    } else {
        allowed(v, PROTOCOLS)
    }
}
fn base(message: &Value) -> Option<Value> {
    let method = allowed(message.get("method")?, METHODS);
    let mut row = json!({"method":method});
    if method == "tools/call" {
        row["tool"] = json!(allowed(&message["params"]["name"], TOOLS))
    }
    Some(row)
}
pub(crate) struct Audit {
    root: PathBuf,
    limit: u64,
    failures: Mutex<u64>,
}
impl Audit {
    pub(super) fn new(root: &Path) -> Self {
        Self {
            root: root.to_owned(),
            limit: 1024 * 1024,
            failures: Mutex::new(0),
        }
    }
    fn write(&self, kind: &str, mut row: Value) {
        row["type"] = json!(kind);
        row["at"] = json!(Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true));
        let mut failures = self.failures.lock().unwrap_or_else(|p| p.into_inner());
        if self.append(&row).is_err() {
            *failures = failures.saturating_add(1);
        }
    }
    fn append(&self, row: &Value) -> io::Result<()> {
        let mut bytes = serde_json::to_vec(row)?;
        bytes.push(b'\n');
        let len = bytes.len() as u64;
        if len > self.limit {
            return Err(io::Error::other("Audit record exceeds capacity"));
        }
        let dir = store::directory(&self.root)?;
        let path = self.root.join("events-audit.jsonl");
        let mut opt = OpenOptions::new();
        opt.append(true)
            .create(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let mut file = opt.open(&path)?;
        let meta = file.metadata()?;
        if !store::private(&meta) || meta.len() > self.limit {
            return Err(io::Error::other("Private bounded audit file required"));
        }
        if meta.len() + len > self.limit {
            drop(file);
            let previous = self.root.join("events-audit.jsonl.1");
            match fs::symlink_metadata(&previous) {
                Ok(m) if !store::private(&m) => {
                    return Err(io::Error::other("Private rotation file required"));
                }
                Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                _ => (),
            }
            fs::rename(&path, &previous)?;
            file = opt.create_new(true).open(&path)?;
        }
        file.write_all(&bytes)?;
        file.sync_all()?;
        dir.sync_all()
    }
    pub(crate) fn request(&self, message: &Value) {
        let Some(mut row) = base(message) else { return };
        let params = &message["params"];
        let p = if row["method"] == "initialize" {
            &params["protocolVersion"]
        } else {
            &params["_meta"]["io.modelcontextprotocol/protocolVersion"]
        };
        row["requested_protocol"] = json!(protocol(p));
        self.write("mcp_request", row);
    }
    pub(crate) fn response(&self, message: &Value, response: &Value) {
        let Some(mut row) = base(message) else { return };
        if !response.is_object() {
            return;
        }
        let fail = response["error"].is_object();
        row["outcome"] = json!(if fail { "error" } else { "result" });
        row["error_code"] = json!(
            response["error"]["code"]
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .filter(|n| CODES.contains(n))
        );
        if !fail && row["method"] == "initialize" {
            row["negotiated_protocol"] = json!(protocol(&response["result"]["protocolVersion"]));
        }
        self.write("mcp_response", row)
    }
    pub(super) fn observed(&self, correlated: bool) {
        self.write("broker_message_observed", json!({"correlated":correlated}))
    }
    pub(super) fn outcome(&self, method: &str, stage: &str, failure: Option<&EventError>) {
        let code = failure
            .map(|e| e.code)
            .filter(|n| [-32600, -32601, -32602, -32603, -32015].contains(n));
        let reason = failure.map(|e| e.reason).filter(|s| REASONS.contains(s));
        self.write("event_request_outcome",json!({"method":if ["events/list","events/subscribe","events/unsubscribe"].contains(&method){method}else{"other"},
            "stage":if STAGES.contains(&stage){stage}else{"received"},"outcome":if failure.is_some(){"failed"}else{"accepted"},"code":code,"reason":reason}));
    }
    pub(super) fn health(&self) -> Value {
        let fails = *self.failures.lock().unwrap_or_else(|p| p.into_inner());
        json!({"audit_write_failures":fails,"audit_last_error":(fails>0).then_some("audit_write_failed")})
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    #[test]
    fn normalizes_untrusted_metadata_and_rotates_bounded_files() {
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let mut a = Audit::new(dir.path());
        a.limit = 365;
        let msg = json!({"method":"tools/call","params":{"name":"private-name","arguments":{"token":"private-secret"},"_meta":{"io.modelcontextprotocol/protocolVersion":"private-version"}}});
        for _ in 0..12 {
            a.request(&msg);
            a.response(
                &msg,
                &json!({"error":{"code":12345,"message":"private-error"}}),
            );
        }
        assert_eq!(a.health()["audit_write_failures"], 0);
        for e in fs::read_dir(dir.path()).unwrap().flatten() {
            let text = fs::read_to_string(e.path()).unwrap();
            assert!(!text.contains("private-"));
            assert!(text.len() <= 365);
            for line in text.lines() {
                let v: Value = serde_json::from_str(line).unwrap();
                assert_eq!(v["tool"], "other");
            }
        }
    }
}
