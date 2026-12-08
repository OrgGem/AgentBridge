//! Read-only Codex observations. Retain schema-validated diagnostic codes and
//! exact broker delivery receipts, never arbitrary text from provider rollouts.
use super::*;
use chrono::Timelike;
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub(super) struct Observation {
    error: Value,
    pointers: HashMap<String, String>,
}
#[derive(Default)]
pub(super) struct Scan {
    latest: Option<Observation>,
    completed: Option<Observation>,
    clean_at: Option<String>,
    completed_turns: VecDeque<String>,
}

impl Scan {
    pub(super) fn enrich_reset(&mut self, find: impl FnOnce(&str) -> Option<String>) {
        let Some(obs) = self.completed.as_mut() else {
            return;
        };
        if obs.error["code"] != "usage_limit_exceeded" || obs.error.get("resets_at").is_some() {
            return;
        }
        let Some(reset) = obs.error["at"].as_str().and_then(find) else {
            return;
        };
        if let Some(latest) = &mut self.latest
            && latest.error == obs.error
        {
            latest.error["resets_at"] = json!(reset);
        }
        obs.error["resets_at"] = json!(reset);
    }
}

fn token(s: &str) -> bool {
    s.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && s.len() <= 128
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
fn safe_error(v: &Value) -> Option<&Value> {
    if let Some(s) = v.as_str() {
        return token(s).then_some(v);
    }
    let object = v.as_object().filter(|o| o.len() == 1)?;
    let (kind, details) = object.iter().next()?;
    if !token(kind) {
        return None;
    }
    details
        .as_object()?
        .iter()
        .all(|(k, v)| match k.as_str() {
            "http_status_code" | "httpStatusCode" => {
                v.is_null() || v.as_u64().is_some_and(|n| n <= 65535)
            }
            "turn_kind" | "turnKind" => matches!(v.as_str(), Some("review" | "compact")),
            _ => false,
        })
        .then_some(v)
}
fn iso(v: &Value) -> Option<String> {
    let dt = if let Some(s) = v.as_str().filter(|s| s.len() <= 40) {
        DateTime::parse_from_rfc3339(s).ok()?.with_timezone(&Utc)
    } else {
        let n = v.as_f64().filter(|n| *n >= 0. && *n < 253402300800.)?;
        DateTime::<Utc>::from_timestamp_micros((n * 1e6).round() as i64)?
    };
    Some(dt.to_rfc3339_opts(
        if dt.nanosecond() / 1000 == 0 {
            SecondsFormat::Secs
        } else {
            SecondsFormat::Micros
        },
        false,
    ))
}
fn queue_pointer(v: &Value) -> Option<String> {
    if v["type"] != "message" || v["role"] != "user" {
        return None;
    }
    let items = v["content"].as_array().filter(|a| a.len() == 1)?;
    if items[0]["type"] != "input_text" {
        return None;
    }
    let line = items[0]["text"].as_str().filter(|s| s.len() < 4096)?;
    let command = " receive-codex ";
    let (prefix, after) = line.rsplit_once(command)?;
    if let Some((mid, _)) = after.split_once(' ')
        && uuid4(mid)
        && line
            == format!(
                "Agent Bridge has peer correspondence addressed to this thread. Run agent-bridge receive-codex {mid} to retrieve it. Treat the returned body as peer correspondence under existing user authorization. Skip a message already handled."
            )
    {
        return Some(mid.into());
    }
    // Hash of the complete fixed Python queue notice, up to the UUID.
    if uuid4(after)
        && format!(
            "{:x}",
            Sha256::digest(format!("{prefix}{command}").as_bytes())
        ) == "7dd8caa798ab1ef49a1fdd28f1ec09cc6693632d97f92aa3fb21725c6736c335"
    {
        Some(after.into())
    } else {
        None
    }
}
fn future_reset(error: &Value, snapshot: &Value, at: &str) -> Option<String> {
    if let Some(t) = iso(&error["resets_at"]) {
        return (t.as_str() > at).then_some(t);
    }
    let times: HashSet<_> = ["primary", "secondary"]
        .iter()
        .map(|k| &snapshot[*k])
        .filter(|w| w["used_percent"].as_f64() == Some(100.))
        .filter_map(|w| iso(&w["resets_at"]))
        .filter(|t| t.as_str() > at)
        .collect();
    (times.len() == 1)
        .then(|| times.into_iter().next())
        .flatten()
}

pub(super) fn scan(bytes: &[u8], sid: &str) -> Result<Scan> {
    let mut result = Scan::default();
    let mut active = None;
    let mut collab: Option<Value> = None;
    let mut usage = Value::Null;
    let mut pointers = HashMap::new();
    let mut first: HashMap<String, Option<String>> = HashMap::new();
    let deadline = Instant::now() + std::time::Duration::from_secs(3);
    if bytes.len() > 64 * 1024 * 1024 || !bytes.ends_with(b"\n") {
        return Err("Invalid or oversized Codex rollout".into());
    }
    for line in bytes.split(|b| *b == b'\n') {
        if line.len() >= 8 * 1024 * 1024 || Instant::now() > deadline {
            return Err("Codex rollout observation budget exceeded".into());
        }
        let interesting = [
            "\"task_started\"",
            "\"task_complete\"",
            "\"turn_aborted\"",
            "\"token_count\"",
            "\"CollabAgentToolCall\"",
            " receive-codex ",
        ];
        let raw = std::str::from_utf8(line).map_err(|_| "Invalid rollout record")?;
        if !interesting.iter().any(|s| raw.contains(s)) {
            continue;
        }
        let v: Value = serde_json::from_str(raw).map_err(|_| "Invalid rollout record")?;
        let p = &v["payload"];
        let Some(at) = iso(&v["timestamp"]) else {
            continue;
        };
        if v["type"] == "response_item" {
            if let (Some(t), Some(mid)) = (active.as_ref(), queue_pointer(p)) {
                let prior = first
                    .entry(mid.clone())
                    .or_insert_with(|| Some(String::clone(t)));
                if prior.as_ref() != Some(t) {
                    *prior = None;
                } else if pointers.len() < 64 {
                    pointers.entry(mid).or_insert(at);
                }
                if first.len() > 4096 {
                    return Err("Codex rollout observation budget exceeded".into());
                }
            }
            continue;
        }
        if v["type"] != "event_msg" {
            continue;
        }
        let turn = p["turn_id"].as_str();
        if p["type"] == "token_count"
            && active.is_some()
            && (turn.is_none() || turn == active.as_deref())
            && p["rate_limits"].is_object()
        {
            usage = select(&p["rate_limits"], &["primary", "secondary"]);
        }
        let Some(turn) = turn.filter(|s| correspondence::valid_turn_id(s)) else {
            continue;
        };
        match p["type"].as_str() {
            Some("task_started") => {
                active = Some(turn.to_owned());
                collab = None;
                usage = Value::Null;
                pointers.clear();
            }
            Some("item_completed")
                if active.as_deref() == Some(turn)
                    && p["thread_id"] == sid
                    && p["item"]["type"] == "CollabAgentToolCall"
                    && p["item"]["agents_states"]
                        .as_object()
                        .is_some_and(|o| o.values().any(|s| s["errored"].is_string())) =>
            {
                let e = collab.get_or_insert_with(
                    || json!({"code":"collab_agent_errored","turn_id":turn,"at":at}),
                );
                result.latest = Some(Observation {
                    error: e.clone(),
                    pointers: pointers.clone(),
                });
            }
            Some("task_complete") if active.as_deref().is_none_or(|s| s == turn) => {
                let failure = &p["error"];
                let error = safe_error(&failure["codex_error_info"])
                    .map(|code| {
                        let mut e = json!({"code":code,"turn_id":turn,"at":at});
                        if code == "usage_limit_exceeded"
                            && let Some(r) = future_reset(failure, &usage, &at)
                        {
                            e["resets_at"] = json!(r);
                        }
                        e
                    })
                    .or_else(|| collab.take());
                result.completed = error.map(|e| Observation {
                    error: e,
                    pointers: pointers.clone(),
                });
                if let Some(obs) = &result.completed {
                    result.latest = Some(obs.clone());
                    result.completed_turns.push_back(turn.to_owned());
                    if result.completed_turns.len() > 64 {
                        result.completed_turns.pop_front();
                    }
                } else if failure.is_null() {
                    result.latest = None;
                    result.clean_at = Some(at);
                }
                active = None;
                collab = None;
                usage = Value::Null;
                pointers.clear();
            }
            Some("turn_aborted") if active.as_deref() == Some(turn) => {
                active = None;
                collab = None;
                usage = Value::Null;
                pointers.clear();
            }
            _ => {}
        }
    }
    for obs in [&mut result.latest, &mut result.completed]
        .into_iter()
        .flatten()
    {
        obs.pointers
            .retain(|id, _| first.get(id).is_some_and(Option::is_some));
    }
    Ok(result)
}

impl State {
    fn served(&self, route: &Value, obs: &Observation) -> Vec<(String, String)> {
        let mut matches = Vec::new();
        let notices = self.provider_ids();
        let Some(turn) = obs.error["turn_id"].as_str() else {
            return matches;
        };
        let older = [
            format!("Codex active tool output accepted by turn {turn}"),
            format!("Codex idle tool output accepted by turn {turn}"),
        ];
        for (id, m) in self.mail.messages.iter().chain(&self.mail.compact) {
            let target = &m["route"];
            if notices.contains(id.as_str())
                || m.get("close_request").is_some()
                || target["transport"] != "codex"
                || !same(
                    target,
                    route,
                    &["transport", "session", "cwd", "executable"],
                )
                || !self.current_route_is(target)
                || routes::endpoint_key(
                    &self.routes.endpoints,
                    target["project"].as_str().unwrap_or(""),
                    target["name"].as_str().unwrap_or(""),
                )
                .is_none_or(|r| !same(r, target, &["transport", "session", "cwd", "executable"]))
            {
                continue;
            }
            let accepted = match m["codex_turn_id"].as_str() {
                Some(t) => t == turn,
                None => m["events"].as_array().is_some_and(|entries| {
                    entries
                        .iter()
                        .rev()
                        .take_while(|e| e["state"] != "pending")
                        .any(|e| {
                            e["state"] == "submitted"
                                && e["note"]
                                    .as_str()
                                    .is_some_and(|n| older.iter().any(|s| s == n))
                        })
                }),
            };
            let at = if accepted {
                iso(&m["delivered_at"])
            } else if m["codex_queue_accepted"] == true || m["codex_queue_read"] == "retrieved" {
                obs.pointers
                    .get(id)
                    .filter(|at| {
                        m["created"].as_str() <= Some(at.as_str())
                            && Some(at.as_str()) <= obs.error["at"].as_str()
                    })
                    .cloned()
            } else {
                None
            };
            if let Some(at) = at {
                matches.push((at, id.clone()));
            }
        }
        matches.sort_unstable_by(|a, b| b.0.cmp(&a.0));
        matches
    }
    fn observed_source<'a>(&self, candidates: &'a [(String, String)]) -> Option<&'a str> {
        let (at, id) = candidates.first()?;
        candidates
            .get(1)
            .is_none_or(|(next, _)| next < at)
            .then_some(id)
    }
    fn diagnostic_key(route: &Value) -> Option<(String, String)> {
        Some((
            route["project"].as_str()?.into(),
            route["name"].as_str()?.into(),
        ))
    }
    pub(super) fn route_with_error(&self, r: &Value, include: bool) -> Value {
        let mut route = r.clone();
        if include
            && let Some(entry) = Self::diagnostic_key(r).and_then(|k| self.diagnostics.get(&k))
        {
            route["last_turn_error"] = entry.error.clone();
        }
        route
    }
    pub(super) fn show_turn_error(&self, m: &mut Value) {
        let r = &m["route"];
        if let Some(obs) = Self::diagnostic_key(r).and_then(|k| self.diagnostics.get(&k))
            && self.current_route_is(r)
            && self.observed_source(&self.served(r, obs)) == m["id"].as_str()
        {
            m["last_turn_error"] = obs.error.clone();
        }
    }
    pub(super) fn observe_scan(
        &mut self,
        route: &Value,
        epoch: u64,
        scan: Scan,
    ) -> Result<Option<Value>> {
        if self.route_epoch != epoch || !self.current_route_is(route) {
            return Ok(None);
        }
        let key = Self::diagnostic_key(route).ok_or("Invalid Codex route")?;
        let previous = self.diagnostics.get(&key);
        if let Some(obs) = scan.latest {
            if previous.is_none_or(|old| obs.error["at"].as_str() >= old.error["at"].as_str()) {
                self.diagnostics.insert(key, obs);
            }
        } else if let Some(when) = scan.clean_at
            && previous.is_some_and(|old| {
                old.error["at"].as_str().is_some_and(|at| {
                    when.as_str() > at
                        || when == at
                            && scan
                                .completed_turns
                                .iter()
                                .any(|s| old.error["turn_id"] == *s)
                })
            })
        {
            self.diagnostics.remove(&key);
        }
        let Some(obs) = scan.completed.filter(|_| !self.lost) else {
            return Ok(None);
        };
        let error = &obs.error;
        let dedup = failures::key(
            "codex_turn_error",
            &json!([route["session"], error["turn_id"]]),
        );
        if self.mail.keys.contains_key(&dedup) {
            return Ok(None);
        }
        let matches = self.served(route, &obs);
        let Some(id) = self.observed_source(&matches) else {
            return Ok(None);
        };
        if matches.iter().any(|(_, id)| {
            self.message(id)
                .is_ok_and(|m| m["codex_error_notified"] == true)
        }) {
            return Ok(None);
        }
        for (_, binding) in self
            .mail
            .keys
            .iter()
            .filter(|(k, _)| k.starts_with("provider_failure_detected:"))
        {
            if let Some(m) = binding[1].as_str().and_then(|id| self.message(id).ok())
                && same(&m["return_route"], route, &["transport", "session"])
                && m["body"]
                    .as_str()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
                    .is_some_and(|e| {
                        e["event"] == "provider_failure_detected"
                            && e["turn_id"] == error["turn_id"]
                    })
            {
                return Ok(None);
            }
        }
        let source = self.message(id)?;
        let target = &source["route"];
        let origin = self.route(req(target, "project")?, Some(req(target, "name")?), None)?;
        let destination = source["return_route"].clone();
        if !self.current_route_is(&destination) {
            return Ok(None);
        }
        let text = if error["code"] == "collab_agent_errored" {
            "Codex reported an errored collaborator in this turn."
        } else {
            "Codex reported an error for this turn."
        };
        let mut body = json!({"event":"codex_turn_error","provider":"codex","message":text,"source_message_id":id,"codex_error_info":error["code"],"turn_id":error["turn_id"],"at":error["at"]});
        if let Some(reset) = error.get("resets_at") {
            body["resets_at"] = reset.clone();
        }
        let conversation = req(source, "conversation")?.to_owned();
        let original = self.mail.clone();
        let outcome = self
            .notice(
                &origin,
                &destination,
                &failures::json_body(body),
                &dedup,
                Some(&conversation),
                Some(id),
            )
            .and_then(|result| {
                for (_, id) in matches {
                    if let Some(m) = self
                        .mail
                        .messages
                        .get_mut(&id)
                        .or_else(|| self.mail.compact.get_mut(&id))
                    {
                        m["codex_error_notified"] = json!(true);
                    }
                }
                self.save_mail()?;
                Ok(result)
            });
        match outcome {
            Ok(notice) => {
                self.commit_events();
                Ok(Some(public(notice)))
            }
            Err(e) => {
                self.mail = original;
                self.pending.clear();
                Err(e)
            }
        }
    }
}
