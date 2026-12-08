use super::correspondence::independent_parent;
use super::routes::endpoint_key;
use super::*;
use sha2::{Digest, Sha256};

const PAGE: usize = 128 * 1024;
pub(crate) fn python_json(v: &Value, ascii: bool) -> String {
    // Match json.dumps separators for the persisted byte count and reply key.
    let compact = v.to_string();
    let mut out = String::with_capacity(compact.len());
    let mut quoted = false;
    let mut escaped = false;
    for c in compact.chars() {
        if ascii && (c as u32) >= 127 {
            for unit in c.encode_utf16(&mut [0; 2]) {
                out.push_str(&format!("\\u{unit:04x}"));
            }
            continue;
        }
        out.push(c);
        if quoted {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                quoted = false;
            }
        } else if c == '"' {
            quoted = true;
        } else if c == ':' || c == ',' {
            out.push(' ');
        }
    }
    out
}
fn metadata(m: &Value, slot: &Value) -> Value {
    let body = m["body"].as_str().unwrap_or("");
    let fields = &["project", "name", "transport", "channel", "generation"];
    json!({"id":m["id"],"agent_session_id":slot,"created_at":m["created"],"project":m["project"],"sender":select(&m["return_route"],fields),"recipient":select(&m["route"],fields),"provenance":"broker_route","reply_to":null,"state":m["state"],"acknowledged":!m["acknowledged_at"].is_null(),"acknowledged_at":m["acknowledged_at"],"body_chars":body.chars().count(),"body_bytes":body.len(),"body_sha256":format!("{:x}",Sha256::digest(body.as_bytes()))})
}
fn index(v: &Value, key: &str, default: usize, min: usize, max: usize) -> Result<usize> {
    match v.get(key) {
        None => Ok(default),
        Some(value) => value
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| (*n >= min) && (*n <= max))
            .ok_or("INVALID_ARGUMENT".into()),
    }
}
impl State {
    fn independent(&self, m: &Value) -> bool {
        m.get("close_request").is_none()
            && (m["reply_to"].is_null()
                || m["independent_reply"] == true
                || m["reply_to"]
                    .as_str()
                    .and_then(|s| self.message(s).ok())
                    .is_some_and(independent_parent))
    }
    pub(super) fn remote_inbox(&mut self, op: &str, a: &Value) -> Result<Value> {
        if !a["instance"].is_null() && a["instance"] != self.instance {
            return Err("BROKER_RESTARTED".into());
        }
        if op == "inbox_reply" && a["instance"].is_null() {
            return Err("INVALID_ARGUMENT".into());
        }
        let owner = a["owner"]
            .as_str()
            .filter(|s| s.len() == 64)
            .ok_or("INVALID_ARGUMENT")?;
        let context = a["context"]
            .as_str()
            .filter(|s| s.len() == 64)
            .ok_or("INVALID_ARGUMENT")?;
        let routes = a["routes"]
            .as_array()
            .filter(|v| v.len() <= 64)
            .ok_or("INVALID_ARGUMENT")?;
        let mut selected = Vec::new();
        let mut uninitialized = Vec::new();
        for entry in routes {
            let r = &entry["route"];
            let p = req(r, "project")?;
            let n = req(r, "name")?;
            let slot = entry["slot"].as_str().ok_or("INVALID_ARGUMENT")?;
            let current = endpoint_key(&self.routes.endpoints, p, n);
            if op == "inbox_list"
                && a["uninitialized_pins"]
                    .as_array()
                    .is_some_and(|ss| ss.iter().any(|v| v == slot))
                && current.is_none()
                && !self.routes.initialized.contains(&(p.into(), n.into()))
            {
                uninitialized.push(slot);
                continue;
            }
            if current.is_none_or(|v| !same(v, r, ROUTE_KEYS)) {
                return Err("ROUTE_CHANGED".into());
            }
            selected.push((r, &entry["slot"]));
        }
        let slot_for = |m: &Value| {
            selected
                .iter()
                .rev()
                .find(|(r, _)| same(r, &m["route"], ROUTE_KEYS))
                .map(|(_, s)| *s)
        };
        let current = seconds();
        self.mail
            .snapshots
            .retain(|_, s| s["expires"].as_f64().is_some_and(|e| e > current));
        self.mail
            .receipts
            .retain(|r| r[1]["expires"].as_f64().is_some_and(|e| e > current));
        if op == "inbox_list" {
            let limit = index(a, "limit", 20, 1, 100)?;
            let offset = index(a, "offset", 0, 0, usize::MAX)?;
            let (id, snap) = if let Some(id) = a["snapshot"].as_str().filter(|s| !s.is_empty()) {
                let s = self.mail.snapshots.get(id).ok_or("CURSOR_EXPIRED")?;
                if s["owner"] != owner || s["context"] != context {
                    return Err("NOT_FOUND".into());
                }
                (id.to_owned(), s.clone())
            } else {
                if offset != 0 {
                    return Err("INVALID_ARGUMENT".into());
                }
                let mut items: Vec<_> = self
                    .mail
                    .messages
                    .values()
                    .filter(|m| !terminal(m) && self.independent(m))
                    .filter_map(|m| slot_for(m).map(|s| metadata(m, s)))
                    .collect();
                items.sort_by(|a, b| {
                    (a["created_at"].as_str(), a["id"].as_str())
                        .cmp(&(b["created_at"].as_str(), b["id"].as_str()))
                });
                let size = items
                    .iter()
                    .map(|i| python_json(i, false).len())
                    .sum::<usize>()
                    + 2
                    + items.len().saturating_sub(1) * 2;
                if size > 4 * 1024 * 1024 {
                    return Err("CAPACITY_EXCEEDED".into());
                }
                if items.iter().any(|i| python_json(i, false).len() > PAGE / 2) {
                    return Err("INBOX_ITEM_TOO_LARGE".into());
                }
                (
                    uuid(),
                    json!({"owner":owner,"context":context,"items":items,"expires":current+3600.,"bytes":size}),
                )
            };
            let items = snap["items"].as_array().ok_or("INVALID_ARGUMENT")?;
            if offset > items.len() {
                return Err("INVALID_ARGUMENT".into());
            }
            let mut page = Vec::new();
            let mut bytes = 2;
            for item in items.iter().skip(offset).take(limit) {
                let size = python_json(item, false).len() + if page.is_empty() { 0 } else { 2 };
                if bytes + size > PAGE {
                    break;
                }
                bytes += size;
                page.push(item);
            }
            let end = offset + page.len();
            let more = end < items.len();
            if more && !self.mail.snapshots.contains_key(&id) {
                let saved = self
                    .mail
                    .snapshots
                    .values()
                    .filter_map(|s| s["bytes"].as_u64())
                    .sum::<u64>();
                if self.mail.snapshots.len() >= 16
                    || saved + snap["bytes"].as_u64().unwrap_or(0) > 16 * 1024 * 1024
                {
                    return Err("CAPACITY_EXCEEDED".into());
                }
                self.mail.snapshots.insert(id.clone(), snap.clone());
            }
            return Ok(
                json!({"messages":page,"snapshot":id,"offset":end,"has_more":more,"expires":snap["expires"],"uninitialized_agent_session_ids":uninitialized,"broker_instance":self.instance}),
            );
        }
        let id = req(a, "id")?;
        let receipt_key = json!([owner, context, id]);
        if op == "inbox_ack"
            && let Some(r) = self.mail.receipts.iter().find(|r| r[0] == receipt_key)
        {
            return Ok(r[1]["result"].clone());
        }
        let m = self.mail.messages.get(id).ok_or("MESSAGE_UNAVAILABLE")?;
        let slot = slot_for(m)
            .filter(|_| self.independent(m))
            .ok_or("NOT_FOUND")?;
        if m["body_expired"] == true {
            return Err("MESSAGE_BODY_EXPIRED".into());
        }
        if op == "inbox_get" {
            let mut out = metadata(m, slot);
            let body = req(m, "body")?;
            let length = body.chars().count();
            let start = index(a, "offset", 0, 0, length)?;
            let count = index(a, "max_chars", 8000, 1, 16000)?;
            let end = (start + count).min(length);
            out["body"] = json!(body.chars().skip(start).take(count).collect::<String>());
            out["offset"] = json!(start);
            out["end"] = json!(end);
            out["has_more"] = json!(end < length);
            out["broker_instance"] = json!(self.instance);
            if python_json(&json!({"result":out,"instance":self.instance}), false).len() + 1 > PAGE
            {
                return Err("INBOX_ITEM_TOO_LARGE".into());
            }
            return Ok(out);
        }
        if op == "inbox_reply"
            && (m.get("provider_retry").is_some()
                || self.mail.keys.iter().any(|(k, r)| {
                    r[1] == id
                        && (k.starts_with("provider_failure")
                            || k.starts_with("provider_retry")
                            || k.starts_with("codex_turn_error:"))
                }))
        {
            return Err("NOT_FOUND".into());
        }
        if matches!(m["state"].as_str(), Some("dispatching" | "uncertain")) {
            return Err("DELIVERY_UNKNOWN".into());
        }
        if op == "inbox_reply" {
            let transport = m["return_route"]["transport"].as_str();
            if !matches!(
                transport,
                Some("realtime" | "codex" | "claude-peer" | "agy")
            ) {
                return Err("UNSUPPORTED_TRANSPORT".into());
            }
            if transport != Some("realtime") && m["return_route"]["session"].is_null() {
                return Err("NOT_FOUND".into());
            }
            let key = a["key"]
                .as_str()
                .filter(|s| !s.trim().is_empty() && s.chars().count() <= 256)
                .ok_or("INVALID_ARGUMENT")?;
            let body = a["body"]
                .as_str()
                .filter(|s| !s.trim().is_empty() && s.len() <= 32768)
                .ok_or("INVALID_ARGUMENT")?;
            let digest = Sha256::digest(python_json(&json!([owner, key]), true).as_bytes());
            let downstream = format!("agent-bridge-inbox-reply:{digest:x}");
            let replayed = self.mail.keys.contains_key(&downstream);
            let message = self
                .post(&json!({"body":body,"key":downstream}), Some(id), true)
                .map_err(|e| match e.as_str() {
                    "Idempotency key already used with different content" => {
                        "IDEMPOTENCY_CONFLICT".into()
                    }
                    "Codex route is closing" => "ROUTE_CHANGED".into(),
                    e if e.starts_with("Active-message limit reached") || e == CAPACITY => {
                        "CAPACITY_EXCEEDED".into()
                    }
                    _ => e,
                })?;
            return Ok(json!({"message":message,"replayed":replayed}));
        }
        if terminal(m) {
            return Err("ACK_EXPIRED".into());
        }
        if self.mail.receipts.len() >= 8192 {
            return Err("CAPACITY_EXCEEDED".into());
        }
        let response = json!({"id":id,"acknowledged":true,"acknowledged_at":now(),"broker_instance":self.instance,"reconcile_until":current+3600.});
        self.mail
            .receipts
            .push(json!([receipt_key,{"result":response,"expires":current+3600.}]));
        self.message_mut(id)?["acknowledged_at"] = response["acknowledged_at"].clone();
        self.status(
            id,
            "done",
            json!("Explicit MCP inbox acknowledgement"),
            None,
            None,
        )?;
        Ok(response)
    }
}

/// Validate owner-private metadata from the previous epoch before revoking its
/// cursors. A malformed metadata section follows the ordinary checkpoint loss path.
pub(super) fn validate_saved(receipts: &Value, snapshots: &Value) -> Result<()> {
    let receipts = receipts
        .as_array()
        .filter(|r| r.len() <= 8192)
        .ok_or("Invalid inbox receipts")?;
    let snapshots = snapshots
        .as_object()
        .filter(|s| s.len() <= 16)
        .ok_or("Invalid inbox snapshots")?;
    for row in receipts {
        let key = row[0]
            .as_array()
            .filter(|k| k.len() == 3)
            .ok_or("Invalid receipt binding")?;
        let r = &row[1];
        let result = &r["result"];
        if row.as_array().is_none_or(|v| v.len() != 2)
            || !key[0].as_str().is_some_and(|s| s.len() == 64)
            || !key[1].as_str().is_some_and(|s| s.len() == 64)
            || !key[2].as_str().is_some_and(exact_uuid)
            || !result["broker_instance"].as_str().is_some_and(exact_uuid)
            || key[2] != result["id"]
            || result["acknowledged"] != true
            || !result["acknowledged_at"].is_string()
            || result["reconcile_until"] != r["expires"]
            || !r["expires"].as_f64().is_some_and(|x| x > 0.)
            || python_json(r, false).len() + 1 > 1024
        {
            return Err("Invalid receipt".into());
        }
    }
    let mut total = 0;
    for s in snapshots.values() {
        let valid_binding = s["owner"].as_str().is_some_and(|s| s.len() == 64)
            && s["context"].as_str().is_some_and(|s| s.len() == 64)
            && s["expires"].as_f64().is_some_and(|t| t > 0.);
        let size = python_json(&s["items"], false).len();
        if !s["items"].is_array()
            || !valid_binding
            || s["bytes"].as_u64() != Some(size as u64)
            || size > 4 * 1024 * 1024
        {
            return Err("Invalid snapshot binding or size".into());
        }
        for item in s["items"].as_array().ok_or("Invalid snapshot items")? {
            for k in [
                "id",
                "agent_session_id",
                "created_at",
                "project",
                "sender",
                "recipient",
                "provenance",
                "reply_to",
                "state",
                "acknowledged",
                "acknowledged_at",
                "body_chars",
                "body_bytes",
                "body_sha256",
            ] {
                if item.get(k).is_none() {
                    return Err("Invalid snapshot item".into());
                }
            }
        }
        total += size;
    }
    if total > 16 * 1024 * 1024 {
        return Err("Invalid inbox snapshot byte count".into());
    }
    Ok(())
}
