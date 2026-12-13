use super::*;
use sha2::{Digest, Sha256};

const RECEIVED_EARLY: &str = "Codex retrieved the message before queue settlement";
pub(super) fn intent(a: &Value, parent: Option<&str>) -> Value {
    let mut v = select(
        a,
        &[
            "project",
            "sender",
            "recipient",
            "channel",
            "sender_channel",
            "body",
            "key",
        ],
    );
    v["reply_to"] = json!(parent);
    if a["one_way"] == true {
        v["one_way"] = json!(true);
    }
    if !a["reply_deadline_seconds"].is_null() {
        v["reply_deadline_seconds"] = a["reply_deadline_seconds"].clone();
    }
    v
}
pub(super) fn fingerprint(v: &Value) -> String {
    let mut normal = select(
        v,
        &[
            "project",
            "sender",
            "recipient",
            "channel",
            "sender_channel",
            "body",
            "key",
            "reply_to",
            "reply_deadline_seconds",
        ],
    );
    normal["one_way"] = json!(v["one_way"] == true);
    normal.sort_all_objects();
    let mut encoded = String::from("{");
    for (index, (key, field)) in normal.as_object().unwrap().iter().enumerate() {
        if index > 0 {
            encoded.push(',');
        }
        encoded.push('"');
        encoded.push_str(key);
        encoded.push_str("\":");
        if key == "reply_deadline_seconds"
            && field.is_f64()
            && let Some(n) = field.as_f64()
            && n > 0.
            && n < 1e-4
        {
            // Python's json.dumps uses a signed, at-least-two-digit exponent.
            let scientific = format!("{n:e}");
            let (mantissa, exp) = scientific.split_once('e').unwrap();
            let exponent: i32 = exp.parse().unwrap();
            encoded.push_str(&format!("{mantissa}e{exponent:+03}"));
        } else {
            encoded.push_str(&field.to_string());
        }
    }
    encoded.push('}');
    format!("{:x}", Sha256::digest(encoded.as_bytes()))
}
fn matches_intent(stored: &Value, incoming: &Value) -> bool {
    stored["fingerprint"].as_str().map_or_else(
        || fingerprint(stored) == fingerprint(incoming),
        |fp| fp == fingerprint(incoming),
    )
}
pub(super) fn independent_parent(p: &Value) -> bool {
    if !p["reply_to"].is_null() {
        return true;
    }
    if let Some(b) = p["mcp_operation_send"].as_bool() {
        return !b;
    }
    let r = &p["return_route"];
    let legacy = r["name"]
        .as_str()
        .and_then(|s| s.strip_prefix("mcp-"))
        .is_some_and(|s| {
            matches!(s.len(), 16 | 32)
                && s.bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        });
    !(r["transport"] == "realtime" && r["session"].is_null() && legacy)
}
impl State {
    pub(super) fn lookup(&self, op: &str, a: &Value) -> Result<Value> {
        if op == "lookup-message-key" {
            let k = req(a, "key")?;
            if k.trim().is_empty() || k.chars().count() > 256 {
                return Err("Provide an idempotency key of at most 256 characters".into());
            }
            let m = self
                .mail
                .keys
                .get(k)
                .and_then(|r| r[1].as_str())
                .and_then(|id| self.message(id).ok())
                .map(|m| select(m, &["id", "route", "body", "state"]));
            return Ok(json!({"instance":self.instance,"message":m}));
        }
        let mut id = req(a, "id")?;
        if !a["post"].is_null() {
            let post = &a["post"];
            let expected = intent(
                post,
                if post["op"] == "reply" {
                    post["id"].as_str()
                } else {
                    None
                },
            );
            let entry = self
                .mail
                .keys
                .get(req(post, "key")?)
                .filter(|v| matches_intent(&v[0], &expected));
            let Some(entry) = entry else {
                return Ok(json!({"id":id,"state":"unknown"}));
            };
            id = entry[1].as_str().ok_or("Invalid idempotency binding")?;
        }
        Ok(select(self.message(id)?, &["id", "state"]))
    }
    pub(super) fn post(
        &mut self,
        a: &Value,
        parent: Option<&str>,
        inbox_reply: bool,
    ) -> Result<Value> {
        self.post_addressed(a, parent, inbox_reply, None, None)
    }
    pub(super) fn post_addressed(
        &mut self,
        a: &Value,
        parent: Option<&str>,
        inbox_reply: bool,
        close_request: Option<&Value>,
        closing_origin: Option<&Value>,
    ) -> Result<Value> {
        let body = req(a, "body")?;
        if body.trim().is_empty() || body.len() > 32768 {
            return Err("Message must contain 1–32768 UTF-8 bytes".into());
        }
        let key = req(a, "key")?;
        if key.trim().is_empty() || key.chars().count() > 256 {
            return Err("Provide an idempotency key of at most 256 characters".into());
        }
        for (prefix, reason) in [
            ("agent-bridge-close:", "close handoffs"),
            ("agent-bridge-inbox-reply:", "MCP inbox replies"),
            ("codex_turn_error:", "Codex error notices"),
        ] {
            if key.starts_with(prefix)
                && !(inbox_reply && prefix == "agent-bridge-inbox-reply:")
                && !(close_request.is_some() && prefix == "agent-bridge-close:")
            {
                return Err(format!("Idempotency key prefix is reserved for {reason}"));
            }
        }
        let one_way = a
            .get("one_way")
            .map(|v| v.as_bool().ok_or("one_way must be boolean"))
            .transpose()?
            .unwrap_or(false);
        let deadline = if a["reply_deadline_seconds"].is_null() {
            None
        } else {
            Some(
                a["reply_deadline_seconds"]
                    .as_f64()
                    .filter(|v| *v > 0. && *v <= 604800.)
                    .ok_or("Reply deadline must be positive and at most 604800 seconds")?,
            )
        };
        if one_way && (deadline.is_some() || parent.is_some()) {
            return Err("One-way intent cannot include a reply deadline or be a reply".into());
        }
        let mcp = a
            .get("mcp_operation_send")
            .map(|v| v.as_bool().ok_or("Invalid MCP operation send"))
            .transpose()?
            .unwrap_or(false);
        if mcp && parent.is_some() {
            return Err("Invalid MCP operation send".into());
        }
        let intended = intent(a, parent);
        if let Some(k) = self.mail.keys.get(key) {
            if !matches_intent(&k[0], &intended) {
                return Err("Idempotency key already used with different content".into());
            }
            let m = self.message(k[1].as_str().ok_or("Invalid idempotency binding")?)?;
            return Ok(self.post_result(m, a));
        }
        let (route, origin, conversation, independent) = if let Some(id) = parent {
            let p = self.message(id)?;
            if p.get("close_request").is_some() {
                return Err("Codex close handoffs use native archive verification".into());
            }
            self.require_open(&p["route"])?;
            self.require_open(&p["return_route"])?;
            (
                p["return_route"].clone(),
                p["route"].clone(),
                p["conversation"].clone(),
                independent_parent(p),
            )
        } else {
            let p = req(a, "project")?;
            let dest = self.route(p, a["recipient"].as_str(), a["channel"].as_str())?;
            let from = if let Some(origin) = closing_origin {
                origin.clone()
            } else {
                self.route(p, a["sender"].as_str(), a["sender_channel"].as_str())?
            };
            if same(&from, &dest, ROUTE_KEYS) {
                return Err("Sender and recipient addresses must differ".into());
            }
            (dest, from, json!(uuid()), false)
        };
        let id = a
            .get("message_id")
            .map(|v| {
                v.as_str()
                    .filter(|s| uuid4(s))
                    .map(str::to_owned)
                    .ok_or("Invalid or already used message ID")
            })
            .transpose()?
            .unwrap_or_else(uuid);
        if self.message(&id).is_ok() {
            return Err("Invalid or already used message ID".into());
        }
        self.make_room(parent)?;
        let mut m = json!({"id":id,"conversation":conversation,"project":route["project"],"sender":origin["name"],"recipient":route["name"],"route":route,"return_route":origin,"channel":route["channel"],"sender_channel":origin["channel"],"body":body,"reply_to":parent,"state":"pending","created":now(),"events":[],"note":null});
        if let Some(handoff) = close_request {
            m["close_request"] = handoff.clone();
        } else if closing_origin.is_none() && pushed(&route) {
            m["auto_delivery"] = json!("ready");
        }
        if parent.is_none() {
            m["mcp_operation_send"] = json!(mcp);
        }
        if independent {
            m["independent_reply"] = json!(true);
        }
        if one_way {
            m["one_way"] = json!(true);
        }
        if let Some(d) = deadline {
            m["reply_deadline_at"] = json!(seconds() + d);
        }
        self.mail.messages.insert(id.clone(), m);
        self.mail.keys.insert(key.into(), json!([intended, id]));
        self.publish("message", &id)?;
        if let Some(p) = parent {
            self.message_mut(p)?["last_reply_at"] = json!(seconds());
            self.status(p, "answered", json!(id), None, None)?;
        }
        Ok(self.post_result(self.message(&id)?, a))
    }
    fn post_result(&self, m: &Value, a: &Value) -> Value {
        let mut out = public(m.clone());
        if a["warn_unwatched"] == true {
            let route = &m["route"];
            if route["transport"] == "realtime"
                && route["session"].is_null()
                && self.subscriber_count(route) == 0
            {
                out["warning"] = json!(format!(
                    "no watcher attached to {}/{}; the recipient will not be woken until one subscribes",
                    route["project"].as_str().unwrap_or(""),
                    route["name"].as_str().unwrap_or("")
                ));
            }
            let cutoff = seconds() - 3600.;
            let rows: Vec<_> = self
                .mail
                .messages
                .values()
                .rev()
                .filter(|v| {
                    v["id"] != m["id"]
                        && same(&v["return_route"], &m["return_route"], ROUTE_KEYS)
                        && pushed(&v["route"])
                        && matches!(v["state"].as_str(), Some("pending" | "uncertain"))
                        && timestamp(&v["dispatch_started_at"])
                            .or_else(|| timestamp(&v["created"]))
                            .is_some_and(|t| t <= cutoff)
                })
                .take(20)
                .map(|v| select(v, &["id", "state"]))
                .collect();
            if !rows.is_empty() {
                out["stale_deliveries"] = json!(rows);
            }
        }
        out
    }
    pub(super) fn blocker(&self, r: &Value) -> Option<(Value, String)> {
        let m = self.mail.messages.values().find(|m| {
            matches!(m["state"].as_str(), Some("uncertain" | "dispatching"))
                && same(r, &m["route"], &["transport", "session"])
        })?;
        let mut note = format!("pending behind {}", m["id"].as_str()?);
        if let Some(t) = m["dispatch_started_at"].as_str() {
            note.push_str(" since ");
            note.push_str(t);
        }
        Some((
            json!({"id":m["id"],"state":m["state"],"since":m["dispatch_started_at"]}),
            note,
        ))
    }
    pub(super) fn add_blocker(&self, m: &mut Value) {
        if m["state"] == "pending"
            && let Some((b, n)) = self.blocker(&m["route"])
        {
            m["blocked_by"] = b;
            m["note"] = json!(n);
        }
    }
    pub(super) fn status(
        &mut self,
        id: &str,
        state: &str,
        note: Value,
        event: Option<&str>,
        reason: Option<&str>,
    ) -> Result<Value> {
        let m = self.message_mut(id)?;
        if state != "pending" || m["state"] != "pending" {
            remove(m, "auto_delivery");
        }
        m["state"] = json!(state);
        m["note"] = note.clone();
        remove(m, "reason");
        let mut entry = json!({"state":state,"note":note,"at":now()});
        if let Some(e) = event {
            entry["event"] = json!(e);
        }
        if let Some(r) = reason {
            entry["reason"] = json!(r);
            m["reason"] = json!(r);
        }
        if matches!(state, "answered" | "done") && m["completed_at"].is_null() {
            m["completed_at"] = json!(seconds());
        }
        if (state == "received" || (state == "submitted" && pushed(&m["route"])))
            && m["delivered_at"].is_null()
        {
            m["delivered_at"] = json!(seconds());
        }
        if state == "pending" {
            remove(m, "delivered_at");
            remove(m, "codex_turn_id");
            if m["codex_queue_read"] == "ready" {
                remove(m, "codex_queue_read");
            }
        }
        if state == "dispatching" {
            m["dispatch_started_at"] = entry["at"].clone();
        } else {
            remove(m, "dispatch_claim");
            remove(m, "dispatch_claim_deadline");
            if state != "uncertain" {
                remove(m, "dispatch_started_at");
            }
        }
        if m["body_expired"] == true {
            m["events"] = json!([]);
            m["note"] = Value::Null;
        }
        let events = m["events"]
            .as_array_mut()
            .ok_or("Invalid message event list")?;
        events.push(entry);
        if events.len() > 100 {
            events.remove(0);
        }
        let result = public(m.clone());
        self.publish("status", id)?;
        Ok(result)
    }
    pub(super) fn expire(&mut self, at: f64) -> Result<Value> {
        let ids: Vec<_> = self
            .mail
            .messages
            .iter()
            .filter(|(_, m)| {
                m["state"] == "dispatching"
                    && timestamp(&m["dispatch_started_at"]).is_some_and(|t| at - t > 600.)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in &ids {
            if self.message(id)?["codex_queue_read"] == "retrieved" {
                self.status(id, "received", json!(RECEIVED_EARLY), None, None)?;
            } else {
                self.status(id,"uncertain",json!("Dispatch outcome was not reported within 600 s; check the receiving session before resolving"),Some("push_failed"),None)?;
            }
        }
        Ok(json!({"expired":ids.len()}))
    }
    pub(super) fn mutate_message(&mut self, op: &str, a: &Value) -> Result<Value> {
        let id = req(a, "id")?;
        let m = self.message(id)?;
        if m["body_expired"] == true {
            return Err(
                "Message body expired; only lookup and correlated replies remain available".into(),
            );
        }
        let note = a["note"].clone();
        if !note.is_null() && !note.is_string() {
            return Err("Note must be a string".into());
        }
        match op {
            "note-pending" => {
                if note.as_str().is_none_or(|s| s.trim().is_empty()) {
                    return Err("A pending note requires an explanation".into());
                }
                let noted = m["state"] == "pending";
                if noted {
                    self.status(id, "pending", note, None, None)?;
                }
                Ok(json!({"noted":noted}))
            }
            "claim" | "claim-guarded" | "release-claim" => self.claim(op, id, a),
            "finish" => self.finish(id, a),
            _ => {
                if matches!(m["state"].as_str(), Some("done" | "answered")) {
                    return Err("Message is already complete".into());
                }
                if m.get("close_request").is_some() {
                    return Err("Codex close handoffs use native archive verification".into());
                }
                if op != "resolve"
                    && matches!(m["state"].as_str(), Some("dispatching" | "uncertain"))
                {
                    return Err("Resolve delivery outcome first".into());
                }
                let mut state = match op {
                    "ack" => "received",
                    "progress" => "in_progress",
                    _ => {
                        let s = req(a, "state")?;
                        if !matches!(s, "pending" | "submitted" | "done")
                            || note.as_str().is_none_or(|n| n.trim().is_empty())
                        {
                            return Err(
                                "Recovery requires a supported state and explanation".into()
                            );
                        }
                        s
                    }
                };
                if state == "pending" && m["codex_queue_accepted"] == true {
                    return Err("Codex Desktop already accepted this notification; it cannot be redelivered".into());
                }
                if state == "pending" && m["codex_queue_read"] == "retrieved" {
                    return Err(
                        "Codex already retrieved the message; it cannot be redelivered".into(),
                    );
                }
                if state != "done" {
                    self.require_open(&m["route"])?;
                    self.require_open(&m["return_route"])?;
                    if m["reason"] == "archived" {
                        return Err("Archived delivery is terminal".into());
                    }
                }
                if state == "submitted" && m["codex_queue_read"] == "retrieved" {
                    state = "received";
                }
                self.status(id, state, note, None, None)
            }
        }
    }
    fn claim(&mut self, op: &str, id: &str, a: &Value) -> Result<Value> {
        let m = self.message(id)?;
        let now = crate::wire::monotonic()?;
        let mut token = None;
        let mut deadline = 0.;
        if op != "claim" {
            let t = req(a, "claim_token")?;
            if !uuid4(t) {
                return Err("Invalid delivery claim token".into());
            }
            token = Some(t);
            deadline = a["admit_until"]
                .as_f64()
                .filter(|t| *t > 0. && *t <= now + 10.)
                .ok_or("Invalid delivery claim admission deadline")?;
        }
        if op == "release-claim" {
            if now < deadline {
                return Err("Delivery claim admission is still open".into());
            }
            let released = m["state"] == "dispatching"
                && m["dispatch_claim"].as_str() == token
                && m["dispatch_claim_deadline"] == a["admit_until"];
            if released {
                let rearm = m["auto_delivery"] == "claiming";
                self.status(id,"pending",json!("Claude claim response was lost. The claim was released before any peer write."),Some("push_failed"),None)?;
                if rearm {
                    self.message_mut(id)?["auto_delivery"] = json!("ready");
                }
            }
            return Ok(json!({"released":released}));
        }
        if !a["auto_delivery_instance"].is_null()
            && (a["auto_delivery_instance"] != self.instance || !self.auto_eligible(m, seconds()))
        {
            return Err("Automatic delivery is no longer eligible".into());
        }
        if expired(m, seconds()) {
            return Err("Request reply deadline expired; delivery is not retried".into());
        }
        if m["state"] != "pending" {
            return Err("Only pending messages may be delivered".into());
        }
        if m["codex_error_notice"] == "attempted" {
            return Err("Codex error notice already had its one delivery attempt".into());
        }
        if !m["codex_error_notice"].is_null()
            && (!self.current_route_is(&m["route"]) || !self.current_route_is(&m["return_route"]))
        {
            return Err("Codex error notice route changed".into());
        }
        self.require_open(&m["route"])?;
        self.require_open(&m["return_route"])?;
        if let Some(handoff) = m.get("close_request") {
            if a["close_id"] != handoff["close_id"] {
                return Err("A close handoff cannot be delivered manually".into());
            }
            self.verify_operator(m)?;
        }
        if self.mail.messages.values().any(|other| {
            other["provider_retry"]["status"] == "reserved"
                && same(
                    &other["return_route"],
                    &m["route"],
                    &["transport", "session"],
                )
        }) {
            return Err("Recipient has a reserved provider continuation".into());
        }
        if let Some((_, note)) = self.blocker(&m["route"]) {
            return Err(format!(
                "Recipient has an active or uncertain delivery. Message {id} {note}"
            ));
        }
        if token.is_some() && now >= deadline {
            return Err("Delivery claim admission expired".into());
        }
        let rearm = token.is_some()
            && a["auto_delivery_instance"].is_null()
            && m["auto_delivery"] == "ready";
        if m["codex_error_notice"] == "new" {
            self.message_mut(id)?["codex_error_notice"] = json!("attempted");
        }
        let result = self.status(id, "dispatching", Value::Null, None, None)?;
        let m = self.message_mut(id)?;
        if rearm {
            m["auto_delivery"] = json!("claiming");
        }
        if let Some(t) = token {
            m["dispatch_claim"] = json!(t);
            m["dispatch_claim_deadline"] = json!(deadline);
            Ok(json!({"dispatch_claim":t}))
        } else if a["guarded"] == true {
            let t = uuid();
            m["dispatch_claim"] = json!(t);
            Ok(json!({"dispatch_claim":t}))
        } else {
            Ok(result)
        }
    }
    fn finish(&mut self, id: &str, a: &Value) -> Result<Value> {
        let m = self.message(id)?;
        let state = req(a, "state")?;
        let read = m["codex_queue_read"] == "retrieved";
        if a["codex_queue_accepted"] == true {
            if m["route"]["transport"] != "codex" || state != "submitted" {
                return Err("Queue acceptance requires a submitted Codex notification".into());
            }
            if m["codex_queue_accepted"] == true {
                return Ok(public(m.clone()));
            }
            match m["state"].as_str() {
                Some("dispatching") => {
                    if !m["dispatch_claim"].is_null() {
                        return Err("Delivery claim changed. Inspect the current state.".into());
                    }
                    self.message_mut(id)?["codex_queue_accepted"] = json!(true);
                    self.status(id, "submitted", a["note"].clone(), Some("pushed"), None)?;
                    if read {
                        self.status(id, "received", Value::Null, None, None)?;
                    }
                }
                Some("received" | "in_progress" | "answered" | "done") => {
                    self.message_mut(id)?["codex_queue_accepted"] = json!(true)
                }
                _ => return Ok(public(m.clone())),
            }
            let mut out = public(self.message(id)?.clone());
            out["queue_wake_reserved"] = json!(true);
            return Ok(out);
        }
        if !matches!(
            m["state"].as_str(),
            Some("dispatching" | "pending" | "uncertain")
        ) {
            return Ok(public(m.clone()));
        }
        if a["expect_dispatch_claim"] != m["dispatch_claim"] {
            return Err("Delivery claim changed. Inspect the current state.".into());
        }
        if m["state"] != "dispatching" {
            return Ok(public(m.clone()));
        }
        if !matches!(state, "pending" | "submitted" | "failed" | "uncertain") {
            return Err("Invalid delivery result".into());
        }
        let event = a["event"].as_str();
        if !a["event"].is_null() && !matches!(event, Some("pushed" | "push_failed")) {
            return Err("Invalid delivery event".into());
        }
        if state == "pending"
            && (event != Some("push_failed")
                || a["note"].as_str().is_none_or(|n| n.trim().is_empty()))
        {
            return Err("Returning to pending requires a push_failed event and reason".into());
        }
        let reason = a["reason"].as_str();
        if !a["reason"].is_null()
            && (reason != Some("archived")
                || state != "failed"
                || m["route"]["transport"] != "codex")
        {
            return Err("Invalid delivery reason".into());
        }
        if read {
            return self.status(id, "received", json!(RECEIVED_EARLY), None, None);
        }
        if !a["codex_turn_id"].is_null() {
            let turn = req(a, "codex_turn_id")?;
            if m["route"]["transport"] != "codex"
                || state != "submitted"
                || event != Some("pushed")
                || !valid_turn_id(turn)
            {
                return Err("Invalid accepted Codex turn ID".into());
            }
            self.message_mut(id)?["codex_turn_id"] = json!(turn);
        }
        let message = self.message_mut(id)?;
        if message["route"]["transport"] == "claude-peer" && !a["wake"].is_null() {
            let mut wakes = super::evidence::restore_wakes(&message["wakes"]);
            if let Some(record) = super::evidence::wake(&a["wake"], wakes.len() as u64 + 1) {
                wakes.push(record);
                if wakes.len() > 10 {
                    wakes.remove(0);
                }
                message["wakes"] = json!(wakes);
            }
        }
        self.status(id, state, a["note"].clone(), event, reason)
    }
    pub(super) fn codex_queue(&mut self, op: &str, a: &Value) -> Result<Value> {
        let id = req(a, "id")?;
        if op == "codex-queue-arm" {
            let m = self.message(id)?;
            if m["route"]["transport"] != "codex"
                || m.get("close_request").is_some()
                || m["state"] != "dispatching"
                || self.dropped(&m["route"])
            {
                return Err("Codex queue message is no longer eligible for submission".into());
            }
            self.require_open(&m["route"])?;
            if m["codex_queue_read"].is_null() {
                self.message_mut(id)?["codex_queue_read"] = json!("ready");
            }
            return Ok(json!(true));
        }
        const NO_MATCH: &str = "No correspondence matches this Codex thread and message ID.";
        let sid = a["session"]
            .as_str()
            .filter(|s| exact_uuid(s))
            .ok_or(NO_MATCH)?;
        if !exact_uuid(id) {
            return Err(NO_MATCH.into());
        }
        let Ok(m) = self.message(id) else {
            return Ok(json!({"legacy":true}));
        };
        if m["codex_queue_read"].is_null() {
            return Ok(json!({"legacy":true}));
        }
        if m["route"]["transport"] != "codex"
            || m["route"]["session"] != sid
            || self.dropped(&m["route"])
        {
            return Err(NO_MATCH.into());
        }
        if m["body_expired"] == true {
            return Ok(json!({"legacy":true}));
        }
        match m["state"].as_str() {
            Some("answered" | "done") => return Ok(json!({"already_handled":true})),
            Some("dispatching" | "uncertain" | "received" | "in_progress" | "submitted") => {}
            _ => return Ok(json!({"legacy":true})),
        }
        if m["codex_queue_read"] == "retrieved" {
            return Ok(json!({"already_retrieved":true}));
        }
        let now = crate::wire::monotonic()?;
        if !a["deadline"]
            .as_f64()
            .is_some_and(|t| t > now && t <= now + 10.)
        {
            return Err("Codex queued read expired before admission".into());
        }
        self.require_open(&m["route"])?;
        let marked = m["state"] == "submitted";
        self.message_mut(id)?["codex_queue_read"] = json!("retrieved");
        if marked {
            self.status(
                id,
                "received",
                json!("Codex received the message from the queue notice"),
                None,
                None,
            )?;
        }
        Ok(json!({"message":public(self.message(id)?.clone()),"marked_received":marked}))
    }
}
pub(super) fn valid_turn_id(t: &str) -> bool {
    t.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && t.len() <= 256
        && t.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

impl State {
    pub(super) fn current_route_is(&self, pin: &Value) -> bool {
        self.route(
            pin["project"].as_str().unwrap_or(""),
            pin["name"].as_str(),
            pin["channel"].as_str(),
        )
        .is_ok_and(|r| same(&r, pin, ROUTE_KEYS) && r["executable"] == pin["executable"])
    }
    fn auto_eligible(&self, m: &Value, current: f64) -> bool {
        m["state"] == "pending"
            && m["auto_delivery"] == "ready"
            && pushed(&m["route"])
            && (m["route"]["transport"] != "agy" || m["route"]["channel"].is_null())
            && m["body_expired"] != true
            && m["codex_hook_offer_recorded"] != true
            && m["delivered_at"].is_null()
            && m.get("close_request").is_none()
            && m["codex_error_notice"] != "attempted"
            && timestamp(&m["created"]).is_some_and(|t| (60.0..3600.0).contains(&(current - t)))
            && m["reply_deadline_at"].as_f64().is_none_or(|t| current < t)
            && self.current_route_is(&m["route"])
            && self.current_route_is(&m["return_route"])
    }
    pub(super) fn auto_candidate(&self, sidecar_enabled: bool) -> Option<Value> {
        let current = seconds();
        let blocked: HashSet<_> = self
            .mail
            .messages
            .values()
            .flat_map(|m| {
                let delivery = matches!(m["state"].as_str(), Some("dispatching" | "uncertain"))
                    .then_some(&m["route"]);
                let retry =
                    (m["provider_retry"]["status"] == "reserved").then_some(&m["return_route"]);
                delivery
                    .into_iter()
                    .chain(retry)
                    .map(|r| (r["transport"].as_str(), r["session"].as_str()))
            })
            .collect();
        self.mail
            .messages
            .values()
            .find(|m| {
                !blocked.contains(&(
                    m["route"]["transport"].as_str(),
                    m["route"]["session"].as_str(),
                )) && self.auto_eligible(m, current)
                    // Hook-only mail must not starve later push candidates.
                    && (m["route"]["transport"] != "agy"
                        || (sidecar_enabled && self.agy_enrolled(&m["route"])))
            })
            .cloned()
            .map(public)
    }
}
