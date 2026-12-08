//! Durable provider failure receipts. Reserving a continuation never writes to
//! a provider. The provider worker owns its independent, live pre-write checks.
use super::routes::endpoint_key;
use super::*;
use sha2::{Digest, Sha256};

const DETECTED: &str = "provider_failure_detected";
const RETRY: &str = "provider_retry";
const EXHAUSTED: &str = "provider_retry_exhausted";
const UNSAFE: &str = "provider_retry_unsafe";
const UNCERTAIN: &str = "provider_retry_uncertain";
const CHANGED: &str = "intervening_input_or_route_changed";
pub(super) fn key(event: &str, identity: &Value) -> String {
    format!(
        "{event}:{:x}",
        Sha256::digest(python_json(identity, true).as_bytes())
    )
}
pub(super) fn json_body(mut value: Value) -> String {
    value.sort_all_objects();
    python_json(&value, true)
}
fn valid_kind(kind: &Value) -> bool {
    kind.as_str().is_some_and(|s| {
        s.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            && s.len() <= 128
            && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
    })
}
fn valid_correlation(v: &Value) -> bool {
    v.as_str().is_some_and(|s| {
        !s.is_empty() && s.chars().count() <= 256 && !s.chars().any(char::is_whitespace)
    })
}
impl State {
    pub(super) fn provider_ids(&self) -> HashSet<&str> {
        self.mail
            .keys
            .iter()
            .filter(|(k, _)| {
                k.split_once(':').is_some_and(|(e, _)| {
                    matches!(
                        e,
                        DETECTED | RETRY | EXHAUSTED | UNSAFE | UNCERTAIN | "codex_turn_error"
                    )
                })
            })
            .filter_map(|(_, row)| row[1].as_str())
            .collect()
    }
    fn last_sender_message(&self, route: &Value) -> Option<&Value> {
        let ignore = self.provider_ids();
        self.mail
            .messages
            .iter()
            .rev()
            .find(|(id, m)| {
                !ignore.contains(id.as_str())
                    && same(
                        &m["route"],
                        route,
                        &[
                            "project",
                            "name",
                            "transport",
                            "session",
                            "cwd",
                            "executable",
                        ],
                    )
            })
            .map(|(_, m)| m)
    }
    pub(super) fn notice(
        &mut self,
        origin: &Value,
        dest: &Value,
        body: &str,
        dedup: &str,
        conversation: Option<&str>,
        protect: Option<&str>,
    ) -> Result<Value> {
        if let Some(k) = self.mail.keys.get(dedup) {
            return self.message(k[1].as_str().ok_or(NO_MESSAGE)?).cloned();
        }
        self.make_room(protect)?;
        let id = uuid();
        let cid = conversation.map(str::to_owned).unwrap_or_else(uuid);
        let mut m = json!({"id":id,"conversation":cid,"project":dest["project"],"sender":origin["name"],"recipient":dest["name"],"route":dest,"return_route":origin,"channel":dest["channel"],"sender_channel":origin["channel"],"body":body,"reply_to":null,"state":"pending","created":now(),"events":[],"note":null});
        let mut intent = select(
            &m,
            &[
                "project",
                "sender",
                "recipient",
                "channel",
                "sender_channel",
                "body",
                "reply_to",
            ],
        );
        if dedup.starts_with("codex_turn_error:") {
            m["one_way"] = json!(true);
            intent["one_way"] = json!(true);
            m["codex_error_notice"] = json!("new");
        }
        intent["key"] = json!(dedup);
        self.mail.keys.insert(dedup.into(), json!([intent, id]));
        self.mail.messages.insert(id.clone(), m);
        let (event, _) = dedup.split_once(':').ok_or("Invalid provider notice key")?;
        self.status(&id, "pending", Value::Null, Some(event), None)
    }
    pub(super) fn provider_failure(&mut self, a: &Value) -> Result<Value> {
        let origin = &a["expected_route"];
        self.require_open(origin)?;
        let source = self.last_sender_message(origin);
        let source_id = source.map(|m| m["id"].clone()).unwrap_or_default();
        let transport = req(origin, "transport")?;
        if endpoint_key(
            &self.routes.endpoints,
            req(origin, "project")?,
            req(origin, "name")?,
        ) != Some(origin)
            || !matches!(transport, "codex" | "agy")
            || source_id != a["source_message_id"]
        {
            return Err("Provider observation route or task changed".into());
        }
        let dest = source
            .map(|m| m["return_route"].clone())
            .unwrap_or_else(|| origin.clone());
        let f = &a["failure"];
        let turn = &f["turn_id"];
        let kind = f["kind"]
            .as_str()
            .ok_or("Invalid normalized provider failure")?;
        let allowed = if transport == "codex" {
            matches!(
                kind,
                "responseStreamConnectionFailed"
                    | "responseStreamDisconnected"
                    | "responseTooManyFailedAttempts"
                    | "internalServerError"
                    | "httpConnectionFailed"
            )
        } else {
            matches!(
                kind,
                "provider_header_timeout" | "response_header_timeout" | "terminal_error"
            )
        };
        let valid_fields = f.as_object().is_some_and(|o| {
            o.len() == if transport == "codex" { 3 } else { 4 }
                && ["kind", "failed_at", "turn_id"]
                    .iter()
                    .all(|k| o.contains_key(*k))
        });
        if !allowed || !valid_fields || !valid_correlation(turn) {
            return Err("Invalid normalized provider failure".into());
        }
        if !f["failed_at"].is_null()
            && (timestamp(&f["failed_at"]).is_none()
                || f["failed_at"].as_str().is_none_or(|s| s.len() > 40))
        {
            return Err("Invalid provider failure time".into());
        }
        let mut identity = vec![
            origin["project"].clone(),
            origin["name"].clone(),
            origin["session"].clone(),
            turn.clone(),
        ];
        let dest_key: Vec<_> = ROUTE_KEYS.iter().map(|k| dest[*k].clone()).collect();
        let mut body = json!({"event":DETECTED,"provider":transport,"kind":kind,"failed_at":f["failed_at"],"failure_time_source":if f["failed_at"].is_null(){"unavailable"}else if transport=="codex"{"turn_duration"}else{"step_metadata"},"observed_at":now(),"turn_id":turn,"source_message_id":source_id});
        if transport == "agy" {
            if !turn
                .as_str()
                .and_then(|s| s.strip_prefix("agy:"))
                .is_some_and(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()))
                || !f["error_id"].as_str().is_some_and(|s| {
                    !s.is_empty() && s.chars().count() <= 128 && !s.chars().any(char::is_whitespace)
                })
            {
                return Err("Invalid provider failure correlation".into());
            }
            identity.push(f["error_id"].clone());
            body["error_id"] = f["error_id"].clone();
        } else {
            let old = key("codex_turn_error", &json!([origin["session"], turn]));
            if let Some(k) = self.mail.keys.get(&old) {
                let notice = self.message(k[1].as_str().ok_or(NO_MESSAGE)?)?;
                let previous: Value =
                    serde_json::from_str(req(notice, "body")?).map_err(|_| CHANGED)?;
                let code = previous["codex_error_info"].as_str().or_else(|| {
                    previous["codex_error_info"]
                        .as_object()?
                        .keys()
                        .next()
                        .map(String::as_str)
                });
                if same(
                    &notice["return_route"],
                    origin,
                    &[
                        "project",
                        "name",
                        "transport",
                        "session",
                        "cwd",
                        "executable",
                    ],
                ) && previous["source_message_id"] == source_id
                    && previous["turn_id"] == *turn
                    && code.is_some_and(|s| s.replace('_', "").eq_ignore_ascii_case(kind))
                {
                    return Ok(public(notice.clone()));
                }
                return Err(CHANGED.into());
            }
        }
        identity.push(json!(dest_key));
        self.notice(
            origin,
            &dest,
            &json_body(body),
            &key(DETECTED, &json!(identity)),
            None,
            source_id.as_str(),
        )
    }
    fn retry_event(
        &mut self,
        notice: &Value,
        c: &Value,
        event: &str,
        kind: &Value,
        attempt: Option<u64>,
    ) -> Result<Value> {
        if !valid_kind(kind) || !valid_correlation(&c["turn_id"]) {
            return Err("Invalid normalized provider continuation".into());
        }
        let body = json_body(
            json!({"event":event,"provider":notice["return_route"]["transport"],"kind":kind,"failed_at":c["failed_at"],"correlation":c["turn_id"],"attempt":attempt,"cap":if attempt.is_some(){c["cap"].clone()}else{Value::Null}}),
        );
        let identity = json!([
            notice["id"],
            event,
            c["turn_id"],
            c["reservation_id"],
            attempt
        ]);
        let m = self.notice(
            &notice["return_route"],
            &notice["route"],
            &body,
            &key(event, &identity),
            notice["conversation"].as_str(),
            notice["id"].as_str(),
        )?;
        Ok(m["id"].clone())
    }
    pub(super) fn retry(&mut self, a: &Value, live_admission: bool) -> Result<Value> {
        let id = req(a, "id")?;
        let notice = self.message(id)?.clone();
        let route = &notice["return_route"];
        let provider = req(route, "transport")?;
        let action = req(a, "action")?;
        let at = a
            .get("at")
            .map(|v| v.as_f64().filter(|n| *n >= 0.).ok_or("Invalid retry clock"))
            .transpose()?
            .unwrap_or_else(seconds);
        let mut c = notice["provider_retry"].clone();
        let attempts = c["attempts"].as_u64().unwrap_or(0);
        let cap = c["cap"].as_u64().unwrap_or(0);
        let matches_source = |s: &Self, source: &Value| -> bool {
            endpoint_key(
                &s.routes.endpoints,
                route["project"].as_str().unwrap_or(""),
                route["name"].as_str().unwrap_or(""),
            ) == Some(route)
                && s.last_sender_message(route)
                    .map(|m| &m["id"])
                    .unwrap_or(&Value::Null)
                    == source
        };
        match action {
            "arm" => {
                if !c.is_null() {
                    return Ok(public(notice));
                }
                let mut body: Value = serde_json::from_str(req(&notice, "body")?)
                    .map_err(|_| "Invalid provider notice")?;
                if body["event"] == "codex_turn_error" {
                    let live = &a["live_failure"];
                    let code = body["codex_error_info"].as_str().or_else(|| {
                        body["codex_error_info"]
                            .as_object()?
                            .keys()
                            .next()
                            .map(String::as_str)
                    });
                    let kind = live["kind"].as_str().unwrap_or("");
                    if !live_admission
                        || body["turn_id"] != live["turn_id"]
                        || !matches_source(self, &body["source_message_id"])
                        || !matches!(
                            kind,
                            "responseStreamConnectionFailed"
                                | "responseStreamDisconnected"
                                | "responseTooManyFailedAttempts"
                                | "internalServerError"
                                | "httpConnectionFailed"
                        )
                        || !code.is_some_and(|s| s.replace('_', "").eq_ignore_ascii_case(kind))
                    {
                        return Err("rollout_notice_has_no_matching_live_failure".into());
                    }
                    body["event"] = json!(DETECTED);
                    body["turn_id"] = live["turn_id"].clone();
                    body["kind"] = live["kind"].clone();
                    body["failed_at"] = live["failed_at"].clone();
                }
                if body["event"] != DETECTED
                    || body["provider"] != provider
                    || !matches!(provider, "codex" | "agy")
                    || !matches_source(self, &body["source_message_id"])
                {
                    return Err(CHANGED.into());
                }
                let delay = a["backoff"]
                    .get(0)
                    .and_then(Value::as_u64)
                    .ok_or("Invalid provider retry backoff")?;
                c = json!({"version":1,"status":"waiting","attempts":0,"backoff":a["backoff"],"cap":a["cap"],"turn_id":body["turn_id"],"fingerprint":a["fingerprint"],"kind":body["kind"],"failed_at":body["failed_at"],"source_message_id":body["source_message_id"],"next_at":at+delay as f64,"reservation_id":null,"event_id":null});
            }
            _ if c.is_null() => return Err("Provider notice has no retry state".into()),
            "wait" => {
                let f = &a["failure"];
                if c["status"] != "accepted"
                    || ((provider == "codex") != (f["turn_id"] == c["turn_id"]))
                {
                    return Err("newer_turn_or_changed_reservation".into());
                }
                for k in ["turn_id", "kind", "failed_at"] {
                    c[k] = f[k].clone();
                }
                c["fingerprint"] = a["fingerprint"].clone();
                c["reservation_id"] = Value::Null;
                if attempts >= cap {
                    c["status"] = json!("exhausted");
                    c["next_at"] = Value::Null;
                    c["event_id"] =
                        self.retry_event(&notice, &c, EXHAUSTED, &c["kind"], Some(attempts))?;
                } else {
                    let backoff = c["backoff"]
                        .as_array()
                        .filter(|v| !v.is_empty())
                        .ok_or("Invalid retry backoff")?;
                    let delay = backoff[(attempts as usize).min(backoff.len() - 1)]
                        .as_u64()
                        .ok_or("Invalid retry backoff")?;
                    c["status"] = json!("waiting");
                    c["next_at"] = json!(at + delay as f64);
                }
            }
            "reserve" => {
                let provider_ids = self.provider_ids();
                let busy = self.mail.messages.iter().any(|(i, m)| {
                    !provider_ids.contains(i.as_str())
                        && matches!(
                            m["state"].as_str(),
                            Some("pending" | "dispatching" | "uncertain")
                        )
                        && same(&m["route"], route, &["transport", "session"])
                });
                if c["status"] != "waiting"
                    || c["next_at"].as_f64().is_none_or(|n| n > at)
                    || attempts >= cap
                    || a["fingerprint"] != c["fingerprint"]
                    || !matches_source(self, &c["source_message_id"])
                    || busy
                {
                    return Err(CHANGED.into());
                }
                c["status"] = json!("reserved");
                c["next_at"] = Value::Null;
                c["reservation_id"] = json!(uuid());
                c["event_id"] =
                    self.retry_event(&notice, &c, RETRY, &c["kind"], Some(attempts + 1))?;
            }
            "finish" => {
                if a["reservation_id"] != c["reservation_id"] {
                    return Err("reservation_changed".into());
                }
                if c["status"] != "reserved" {
                    return Ok(public(notice));
                }
                if a["outcome"] != "accepted" {
                    return Err("Invalid retry completion outcome".into());
                }
                let t = &a["turn_id"];
                if !valid_correlation(t) || ((provider == "agy") != (t == &c["turn_id"])) {
                    return Err("Invalid accepted continuation turn".into());
                }
                c["status"] = json!("accepted");
                c["attempts"] = json!(attempts.checked_add(1).ok_or("Invalid attempts")?);
                c["turn_id"] = t.clone();
            }
            "stop" => {
                let event = req(a, "event")?;
                if !matches!(event, UNSAFE | UNCERTAIN) {
                    return Err("Invalid terminal retry event".into());
                }
                if matches!(
                    c["status"].as_str(),
                    Some("unsafe" | "uncertain" | "exhausted" | "recovered")
                ) {
                    return Ok(public(notice));
                }
                c["status"] = json!(if event == UNCERTAIN {
                    "uncertain"
                } else {
                    "unsafe"
                });
                c["next_at"] = Value::Null;
                c["event_id"] = self.retry_event(&notice, &c, event, &a["kind"], None)?;
            }
            "reset" => {
                if c["status"] == "recovered" {
                    return Ok(public(notice));
                }
                c["status"] = json!("recovered");
                c["attempts"] = json!(0);
                c["turn_id"] = a["turn_id"].clone();
                c["next_at"] = Value::Null;
                c["reservation_id"] = Value::Null;
            }
            _ => return Err("Unknown provider retry action".into()),
        }
        super::evidence::validate_retry(&c)?;
        self.message_mut(id)?["provider_retry"] = c;
        self.publish("status", id)?;
        Ok(public(self.message(id)?.clone()))
    }
}

impl State {
    pub(super) fn observe_routes(&self, provider: &str) -> Vec<Value> {
        self.routes
            .endpoints
            .iter()
            .filter(|r| r["transport"] == provider && self.require_open(r).is_ok())
            .cloned()
            .collect()
    }
    pub(super) fn last_sender_id(&self, r: &Value) -> Option<String> {
        self.last_sender_message(r)
            .and_then(|m| m["id"].as_str())
            .map(str::to_owned)
    }
    pub(super) fn retry_notice(&self, r: &Value) -> Option<Value> {
        self.mail
            .messages
            .values()
            .rev()
            .find(|m| {
                !m["provider_retry"].is_null()
                    && same(&m["return_route"], r, &["transport", "session"])
            })
            .cloned()
    }
    pub(super) fn is_lost(&self) -> bool {
        self.lost
    }
    /// Only an internal live observer can corroborate a rollout notice.
    pub(super) fn live_retry_arm(&mut self, a: &Value) -> Result<Value> {
        if a["action"] != "arm" {
            return Err("Expected retry arm".into());
        }
        let saved = self.mail.clone();
        let result = self.retry(a, true).and_then(|r| {
            if self.mail != saved {
                self.save_mail()?;
            }
            Ok(r)
        });
        if result.is_err() {
            self.mail = saved;
            self.pending.clear();
        } else {
            self.commit_events();
        }
        result
    }
}
