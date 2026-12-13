//! Broker state is accessed under the server's mutex. A mutating request commits
//! its private checkpoint before readers or subscribers can observe the change.
mod agy_archive;
mod agy_hook;
mod archive;
mod checkpoint;
mod close;
mod correspondence;
mod evidence;
mod failures;
mod inbox;
mod loss;
mod restore;
mod retention;
mod routes;
mod server;
mod stops;
mod turn_errors;
pub(crate) use inbox::python_json;
pub(crate) use retention::offline_retention;
pub use server::serve;
pub(crate) use server::{bind, lock_file};

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::time::Instant;
use uuid::Uuid;

type Result<T> = std::result::Result<T, String>;
type Records = Map<String, Value>;
const NO_MESSAGE: &str = "Unknown message; broker may have restarted";
const CAPACITY: &str = "In-memory message limit reached: no evictable terminal messages; pending or protected work is retained";
const ROUTE_KEYS: &[&str] = &[
    "project",
    "name",
    "transport",
    "session",
    "cwd",
    "channel",
    "generation",
];

fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, false)
}
fn seconds() -> f64 {
    Utc::now().timestamp_micros() as f64 / 1e6
}
fn timestamp(v: &Value) -> Option<f64> {
    DateTime::parse_from_rfc3339(v.as_str()?)
        .ok()
        .map(|dt| dt.timestamp_micros() as f64 / 1e6)
}
fn uuid() -> String {
    Uuid::new_v4().to_string()
}
fn exact_uuid(s: &str) -> bool {
    Uuid::parse_str(s).is_ok_and(|u| u.to_string() == s)
}
fn uuid4(s: &str) -> bool {
    exact_uuid(s) && Uuid::parse_str(s).is_ok_and(|u| u.get_version_num() == 4)
}
fn req<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str()
        .ok_or_else(|| format!("Expected a string for {k}"))
}
fn ident(s: &str) -> Result<&str> {
    if s.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
    {
        Ok(s)
    } else {
        Err("Use a lowercase identifier".into())
    }
}
fn same(a: &Value, b: &Value, fields: &[&str]) -> bool {
    fields.iter().all(|k| a[*k] == b[*k])
}
fn select(v: &Value, fields: &[&str]) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|k| (k.to_string(), v[*k].clone()))
            .collect(),
    )
}
fn remove(v: &mut Value, key: &str) {
    if let Some(obj) = v.as_object_mut() {
        obj.shift_remove(key);
    }
}
fn terminal(m: &Value) -> bool {
    matches!(m["state"].as_str(), Some("answered" | "failed" | "done"))
}
fn pushed(route: &Value) -> bool {
    matches!(
        route["transport"].as_str(),
        Some("codex" | "agy" | "claude-peer")
    )
}
fn expired(m: &Value, current: f64) -> bool {
    m["reply_deadline_at"].as_f64().is_some_and(|deadline| {
        current >= deadline && !m["completed_at"].as_f64().is_some_and(|t| t <= deadline)
    })
}
fn public(mut m: Value) -> Value {
    for key in ["dispatch_claim", "dispatch_claim_deadline", "auto_delivery"] {
        remove(&mut m, key);
    }
    if let Some(deadline) = m["reply_deadline_at"].as_f64() {
        let state = m["state"].as_str().unwrap_or("");
        let expired = expired(&m, seconds());
        let late = state == "answered"
            && m["last_reply_at"]
                .as_f64()
                .or_else(|| m["completed_at"].as_f64())
                .is_some_and(|t| t > deadline);
        m["request_status"] = json!(if expired {
            "expired"
        } else {
            match state {
                "answered" => "answered",
                "done" => "completed",
                _ => "open",
            }
        });
        m["late_reply"] = json!(late);
    }
    m
}

#[derive(Clone, Default, PartialEq)]
struct Routes {
    endpoints: Vec<Value>,
    channels: Vec<Value>,
    initialized: HashSet<(String, String)>,
}
#[derive(Clone, Default, PartialEq)]
struct Mail {
    messages: Records,
    compact: Records,
    keys: Records,
    snapshots: Records,
    receipts: Vec<Value>,
}

pub(super) struct State {
    pub(super) instance: String,
    pub(super) sequence: u64,
    pub(super) archived_ids: HashSet<String>,
    pub(super) events: VecDeque<std::sync::Arc<Value>>,
    pub(super) waiters: HashMap<String, usize>,
    pub(super) subscribers: Vec<Value>,
    stops: stops::Stops,
    agy_hooks: agy_hook::Hooks,
    agy_archives: HashMap<String, (String, Instant)>,
    route_epoch: u64,
    diagnostics: HashMap<(String, String), turn_errors::Observation>,
    directory: PathBuf,
    max: usize,
    ttl: bool,
    prepare: bool,
    routes: Routes,
    mail: Mail,
    pending: Vec<Value>,
    checkpoint_last: Option<f64>,
    checkpoint_max: f64,
    checkpoint_bytes: usize,
    lost: bool,
}

impl State {
    pub(super) fn load(dir: &Path, max_messages: usize, ttl: bool, prepare: bool) -> Result<Self> {
        if max_messages == 0 || (ttl && max_messages > 2048) || ttl && prepare {
            return Err("Invalid retention settings".into());
        }
        let routes = checkpoint::load_routes(dir)?;
        let mail = checkpoint::load_mail(dir, max_messages)?;
        let mut state = Self {
            stops: Default::default(),
            agy_hooks: Default::default(),
            agy_archives: Default::default(),
            route_epoch: 0,
            diagnostics: HashMap::new(),
            instance: uuid(),
            sequence: 0,
            archived_ids: HashSet::new(),
            events: VecDeque::new(),
            waiters: HashMap::new(),
            subscribers: Vec::new(),
            directory: dir.into(),
            max: max_messages,
            ttl,
            prepare,
            routes,
            mail,
            pending: Vec::new(),
            checkpoint_last: None,
            checkpoint_max: 0.,
            checkpoint_bytes: 0,
            lost: dir.join("correspondence-lost.json").exists(),
        };
        for m in state.mail.messages.values_mut() {
            if m["state"] == "dispatching" {
                if m["codex_queue_read"] == "retrieved" {
                    m["state"] = json!("received");
                    m["delivered_at"] = json!(seconds());
                    remove(m, "dispatch_started_at");
                } else {
                    m["state"] = json!("uncertain");
                    m["note"] = json!("Broker restarted during delivery; resolve explicitly");
                }
            }
        }
        if ttl || prepare {
            state.sweep(None)?;
        }
        if !ttl {
            let dropped = state.trim_legacy(max_messages, None, true)?;
            if !dropped.is_empty() {
                loss::record_loss(
                    dir,
                    max_messages,
                    "message retention limit reduced; oldest unguarded terminal messages evicted",
                    dropped,
                )?;
                state.lost = true;
            }
        }
        if state.mail.messages.len() > max_messages {
            eprintln!(
                "{}",
                inbox::python_json(
                    &json!({"correspondence_over_limit":"correspondence.json","kept":state.mail.messages.len(),"limit":max_messages}),
                    false
                )
            );
        }
        state.save_mail()?;
        Ok(state)
    }
    fn save_mail(&mut self) -> Result<()> {
        let start = Instant::now();
        let cpu = checkpoint::thread_seconds();
        let mut stages = checkpoint::SaveStages::default();
        let result = checkpoint::save_mail(&self.directory, &self.mail, self.max, &mut stages);
        if let Ok(size) = &result {
            self.checkpoint_bytes = *size;
        }
        let elapsed = start.elapsed().as_secs_f64();
        self.checkpoint_last = Some(elapsed);
        self.checkpoint_max = self.checkpoint_max.max(elapsed);
        if elapsed > 1. {
            eprintln!(
                "{}",
                json!({
                    "event":"checkpoint_save_slow", "timestamp":now(), "duration_seconds":elapsed,
                    "thread_cpu_seconds":(checkpoint::thread_seconds()-cpu).max(0.),
                    "bytes":self.checkpoint_bytes,"retained_count":self.mail.messages.len(),
                    "outcome":if result.is_ok() {"saved"} else {"failed"},"stages_seconds":stages
                })
            );
        }
        result.map(|_| ())
    }
    fn message(&self, id: &str) -> Result<&Value> {
        self.mail
            .messages
            .get(id)
            .or_else(|| self.mail.compact.get(id))
            .ok_or_else(|| NO_MESSAGE.into())
    }
    fn message_mut(&mut self, id: &str) -> Result<&mut Value> {
        self.mail
            .messages
            .get_mut(id)
            .or_else(|| self.mail.compact.get_mut(id))
            .ok_or_else(|| NO_MESSAGE.into())
    }
    pub(super) fn replies(&self, id: &str) -> Result<Vec<Value>> {
        self.message(id)?;
        Ok(self
            .mail
            .messages
            .values()
            .filter(|m| m["reply_to"] == id)
            .cloned()
            .map(public)
            .collect())
    }
    fn publish(&mut self, event: &str, id: &str) -> Result<()> {
        self.pending
            .push(json!({"type":event,"message":public(self.message(id)?.clone())}));
        Ok(())
    }
    fn commit_events(&mut self) {
        for mut event in self.pending.drain(..) {
            self.sequence += 1;
            event["seq"] = json!(self.sequence);
            event["instance"] = json!(self.instance);
            if self.events.len() == 1024 {
                self.events.pop_front();
            }
            self.events.push_back(std::sync::Arc::new(event));
        }
    }
    fn ping(&self) -> Value {
        let current = seconds();
        let mut pending = Vec::new();
        let mut dispatching = Vec::new();
        let mut uncertain = 0;
        for m in self.mail.messages.values() {
            match m["state"].as_str() {
                Some("pending") if pushed(&m["route"]) => pending.push(timestamp(&m["created"])),
                Some("dispatching") => dispatching.push(timestamp(&m["dispatch_started_at"])),
                Some("uncertain") => uncertain += 1,
                _ => {}
            }
        }
        let oldest = |stamps: &[Option<f64>]| {
            stamps
                .iter()
                .flatten()
                .map(|t| (current - t).max(0.) as u64)
                .max()
        };
        json!({"instance":self.instance,"build":crate::BUILD_ID,"messages":self.mail.messages.len(),"subscribers":self.subscribers.len(),"correspondence_lost":self.lost,"correspondence_over_limit":self.mail.messages.len()>self.max,"retention_ttl_enabled":self.ttl,"retention_prepare_enabled":self.prepare,"retention_protocol":1,"compact_receipts":self.mail.compact.len(),"checkpoint_last_save_seconds":self.checkpoint_last,"checkpoint_max_save_seconds":self.checkpoint_max,"checkpoint_bytes":self.checkpoint_bytes,"max_messages":self.max,"closing_routes":self.routes.endpoints.iter().filter(|v|!v["closing"].is_null()).count(),"attention":{"pending_over_hour":pending.iter().flatten().filter(|t|current-**t>3600.).count(),"oldest_pending_seconds":oldest(&pending),"dispatching":dispatching.len(),"oldest_dispatching_seconds":oldest(&dispatching),"uncertain":uncertain}})
    }
    pub(super) fn action(&mut self, a: &Value) -> Result<Value> {
        let op = req(a, "op")?;
        match op {
            "agy-hook-sessions" | "agy-hook-status" | "agy-hook-next" | "agy-hook-read"
            | "agy-hook-stop" | "agy-hook-reserve" => {
                return self.agy_hook_action(op, a);
            }
            "codex-pretool-offer-claim" | "codex-pretool-offer" => return self.pretool(op, a),
            "codex-stop" | "codex-stop-claim" | "codex-stop-finish" => {
                return self.stop_action(op, a);
            }
            "agy-archive-reserve" | "agy-archive-check" | "agy-archive-release" => {
                return self.agy_archive_guard(op, a);
            }
            "ping" => return Ok(self.ping()),
            "routes" | "channels" | "inbox" => return self.list(op, a),
            "show" => {
                let mut m = public(self.message(req(a, "id")?)?.clone());
                self.show_turn_error(&mut m);
                self.add_blocker(&mut m);
                return Ok(m);
            }
            "conversation" => {
                let cid = &self.message(req(a, "id")?)?["conversation"];
                return Ok(Value::Array(
                    self.mail
                        .messages
                        .values()
                        .chain(self.mail.compact.values())
                        .filter(|m| m["conversation"] == *cid)
                        .cloned()
                        .map(public)
                        .collect(),
                ));
            }
            "lookup-message-key" | "delivery-state" => return self.lookup(op, a),
            "retention-plan" => return self.plan_counts(),
            "inbox_list" | "inbox_get" => return self.remote_inbox(op, a),
            "close-operator-status" => return self.operator_status(a),
            "close-prepare" => return self.prepare_close(a),
            "register"
            | "channel-bind"
            | "channel-close"
            | "unregister"
            | "unregister-if-current"
            | "unregister-archived" => {
                let saved = self.routes.clone();
                let result = self.update_route(op, a).and_then(|v| {
                    if self.routes != saved {
                        checkpoint::save_routes(&self.directory, &self.routes)?;
                        self.route_epoch = self.route_epoch.wrapping_add(1);
                        self.diagnostics.retain(|(p, n), _| {
                            routes::endpoint_key(&saved.endpoints, p, n)
                                == routes::endpoint_key(&self.routes.endpoints, p, n)
                        });
                    }
                    Ok(v)
                });
                if result.is_err() {
                    self.routes = saved;
                }
                return result.and_then(|route| {
                    if op == "register" && route["transport"] == "claude-peer" {
                        self.readdress(route)
                    } else {
                        Ok(route)
                    }
                });
            }
            _ => {}
        }
        let saved = self.mail.clone();
        let mut archived = HashSet::new();
        let result = match op {
            "send-if-current" => {
                let pin = &a["expected_recipient"];
                if !a["channel"].is_null()
                    || req(a, "recipient")? != req(pin, "name")?
                    || req(a, "project")? != req(pin, "project")?
                    || self.route(req(a, "project")?, Some(req(a, "recipient")?), None)? != *pin
                {
                    return Err("Expected recipient route changed; no message was posted".into());
                }
                self.post(a, None, false)
            }
            "send" | "send-with-retention" | "reply" => self.post(
                a,
                if op == "reply" {
                    Some(req(a, "id")?)
                } else {
                    None
                },
                false,
            ),
            "ack" | "progress" | "claim" | "claim-guarded" | "release-claim" | "resolve"
            | "finish" | "note-pending" => self.mutate_message(op, a),
            "codex-queue-arm" | "codex-queue-read" => self.codex_queue(op, a),
            "inbox_ack" | "inbox_reply" => self.remote_inbox(op, a),
            "close-dispatch" => self.dispatch_close(a),
            "close-operator" => self.claim_close(a),
            "provider-failure" => self.provider_failure(a),
            "provider-retry" => self.retry(a, false),
            "archive-correspondence" => self.archive(a, &mut archived),
            "dispatch-expire" => self.expire(seconds()),
            "retention-sweep" => self.sweep(None).map(|changed| json!({"changed":changed})),
            _ => return Err("Unknown operation".into()),
        }
        .and_then(|v| {
            if self.mail != saved {
                self.save_mail()?;
            }
            Ok(v)
        });
        if result.is_ok() {
            if !archived.is_empty() {
                self.events.retain(|e| {
                    e["message"]["id"]
                        .as_str()
                        .is_none_or(|id| !archived.contains(id))
                });
                self.archived_ids.extend(archived);
            }
            self.commit_events();
        } else {
            self.mail = saved;
            self.pending.clear();
        }
        result
    }
    pub(super) fn tick(&mut self) -> Result<()> {
        let current = seconds();
        if self.mail.messages.values().any(|m| {
            m["state"] == "dispatching"
                && timestamp(&m["dispatch_started_at"]).is_some_and(|t| current - t >= 600.)
        }) {
            self.action(&json!({"op":"dispatch-expire","at":current}))?;
        }
        if self.ttl || self.prepare {
            self.action(&json!({"op":"retention-sweep"}))?;
        }
        Ok(())
    }
}

pub(crate) fn validate_snapshot_route(route: &Value, pinned: bool, endpoint: bool) -> Result<()> {
    checkpoint::validate_route(route, pinned, endpoint)
}

#[cfg(test)]
mod state_tests;
