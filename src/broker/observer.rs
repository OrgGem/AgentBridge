//! Poll snapshots from the owner of each explicitly registered, open Codex route.
//! Only a terminal failure observed twice can reach the durable continuation reservation.
use super::{Result, Shared};
use crate::adapters;
use chrono::{SecondsFormat, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

pub(super) struct Policy {
    pub(super) backoff: Vec<u64>,
    pub(super) cap: u32,
}
impl Policy {
    pub(super) fn parse(raw: Option<&str>, cap: Option<u32>) -> Result<Self> {
        let cap = cap.unwrap_or(3);
        if cap == 0 {
            return Err("Retry cap must be an integer >= 1".into());
        }
        let backoff = raw
            .unwrap_or("15,30,60")
            .split(',')
            .map(|v| {
                v.trim()
                    .parse::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or("Retry backoff must be a nonempty tuple of positive integers")
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(Self { backoff, cap })
    }
}
fn transient(info: &Value) -> Option<&str> {
    const TRANSIENT: [&str; 4] = [
        "responseStreamConnectionFailed",
        "responseStreamDisconnected",
        "responseTooManyFailedAttempts",
        "internalServerError",
    ];
    if let Some(k) = info.as_str() {
        return TRANSIENT.contains(&k).then_some(k);
    }
    let entries = info.as_object().filter(|m| m.len() == 1)?;
    let (k, v) = entries.iter().next()?;
    if !v.is_object() || !(TRANSIENT.contains(&k.as_str()) || k == "httpConnectionFailed") {
        return None;
    }
    let code = &v["httpStatusCode"];
    (code.is_null()
        || code
            .as_u64()
            .is_some_and(|n| matches!(n, 408 | 429 | 500..=599)))
    .then_some(k)
}
fn latest(s: &Value) -> Option<&Value> {
    let history = &s["turnHistory"];
    if history["kind"] == "canonical" {
        let history = &history["history"];
        let mut tails = history["islands"]
            .as_array()?
            .iter()
            .filter(|i| i["newerBoundary"]["status"] == "exhausted");
        let tail = tails.next()?;
        if tails.next().is_some() {
            return None;
        }
        let key = tail["entries"].as_array()?.last()?["value"].as_str()?;
        return history["entitiesByKey"].get(key);
    }
    if s["resumeState"] == "resumed" {
        s["turns"].as_array()?.last()
    } else {
        None
    }
}
fn failure(snapshot: &Value) -> Option<Value> {
    let turn = latest(snapshot)?;
    let id = turn["turnId"].as_str().filter(|s| {
        !s.is_empty() && s.chars().count() <= 256 && !s.chars().any(char::is_whitespace)
    })?;
    if turn["status"] != "failed" || snapshot["threadRuntimeStatus"]["type"] != "idle" {
        return None;
    }
    let error = turn["items"]
        .as_array()?
        .iter()
        .rev()
        .find(|i| i["type"] == "error")?;
    if error["willRetry"] != false {
        return None;
    }
    let kind = transient(&error["errorInfo"])?;
    if Some(kind) != transient(&turn["error"]["codexErrorInfo"]) {
        return None;
    }
    let at = turn["turnStartedAtMs"]
        .as_f64()
        .zip(turn["durationMs"].as_f64())
        .filter(|(a, b)| *a >= 0. && *b >= 0.)
        .map(|(a, b)| (a + b) * 1000.)
        .filter(|t| *t <= 253402300799000000.)
        .and_then(|us| chrono::DateTime::from_timestamp_micros(us.round() as i64))
        .map(|t| {
            t.to_rfc3339_opts(
                if t.timestamp_subsec_micros() == 0 {
                    SecondsFormat::Secs
                } else {
                    SecondsFormat::Micros
                },
                false,
            )
        });
    Some(json!({"kind":kind,"failed_at":at,"turn_id":id}))
}
fn fingerprint(s: &Value) -> String {
    let mut doc = json!({"turn":latest(s),"requests":s["requests"],"latestTurnStartMessageId":s["latestTurnStartMessageId"],"queuedMessages":s["queuedMessages"],"unconfirmedTurnSubmissions":s["unconfirmedTurnSubmissions"]});
    doc.sort_all_objects();
    let mut hash = Sha256::new();
    for c in doc.to_string().chars() {
        if c as u32 >= 127 {
            for unit in c.encode_utf16(&mut [0; 2]) {
                hash.update(format!("\\u{unit:04x}"));
            }
        } else {
            hash.update([c as u8]);
        }
    }
    hex::encode(hash.finalize())
}
fn refusal(s: &Value, turn_id: &str, digest: &str) -> Option<&'static str> {
    let turn = match latest(s) {
        Some(t) if t["turnId"] == turn_id => t,
        _ => return Some("newer_turn_or_missing_history"),
    };
    if failure(s).is_none() {
        return Some("native_retry_or_nonterminal_turn");
    }
    if !s["requests"].as_array().is_some_and(Vec::is_empty)
        || ["unconfirmedTurnSubmissions", "queuedMessages"]
            .iter()
            .any(|k| !s[*k].is_null() && !s[*k].as_array().is_some_and(Vec::is_empty))
    {
        return Some("pending_input_or_native_retry");
    }
    if turn["itemsPagination"]["hasLoadedOldest"] == false {
        return Some("incomplete_tool_history");
    }
    let Some(items) = turn["items"].as_array() else {
        return Some("incomplete_tool_history");
    };
    let completed: HashSet<&str> = turn["completedItemIds"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let call_id = |i: &Value| {
        i["call_id"]
            .as_str()
            .or_else(|| i["callId"].as_str())
            .map(str::to_owned)
    };
    let outputs: HashSet<_> = items
        .iter()
        .filter(|i| {
            matches!(
                i["type"].as_str(),
                Some(
                    "function_call_output"
                        | "custom_tool_call_output"
                        | "functionCallOutput"
                        | "customToolCallOutput"
                )
            )
        })
        .filter_map(call_id)
        .collect();
    for item in items {
        match item["type"].as_str() {
            Some(
                "error"
                | "agentMessage"
                | "userMessage"
                | "reasoning"
                | "plan"
                | "todo-list"
                | "modelChanged"
                | "modelRerouted"
                | "contextCompaction"
                | "functionCallOutput"
                | "customToolCallOutput"
                | "function_call_output"
                | "custom_tool_call_output",
            ) => continue,
            Some("function_call" | "custom_tool_call") => {
                if call_id(item).is_none_or(|id| id.is_empty() || !outputs.contains(&id)) {
                    return Some("started_without_output");
                }
            }
            _ => {
                if !item["id"].as_str().is_some_and(|id| completed.contains(id))
                    && !matches!(
                        item["status"].as_str(),
                        Some("completed" | "failed" | "declined" | "cancelled")
                    )
                {
                    return Some("started_without_output");
                }
            }
        }
    }
    (fingerprint(s) != digest).then_some("intervening_input_or_changed_turn")
}
fn now() -> f64 {
    Utc::now().timestamp_micros() as f64 / 1e6
}
fn change(shared: &Shared, id: &Value, step: &str, mut fields: Value) -> Result<Value> {
    fields["op"] = json!("provider-retry");
    fields["id"] = id.clone();
    fields["action"] = json!(step);
    fields["at"] = json!(now());
    shared.with_state(|s| s.action(&fields))
}
fn halt(shared: &Shared, id: &Value, uncertain: bool, kind: &str) -> Result<()> {
    change(shared,id,"stop",json!({"event":if uncertain{"provider_retry_uncertain"}else{"provider_retry_unsafe"},"kind":kind})).map(drop)
}
fn observe(
    shared: &Shared,
    route: &Value,
    policy: &Policy,
    owners: &mut HashMap<String, String>,
) -> Result<()> {
    let (notice, source) = shared.with_state(|s| {
        if s.route(
            route["project"].as_str().ok_or("Missing project")?,
            route["name"].as_str(),
            None,
        )? != *route
        {
            return Err("Route changed".into());
        }
        Ok((s.retry_notice(route), s.last_sender_id(route)))
    })?;
    if let Some(n) = &notice
        && n["provider_retry"]["status"] == "reserved"
    {
        return halt(
            shared,
            &n["id"],
            true,
            "broker_restarted_during_reservation",
        );
    }
    let (owner, snapshot) = adapters::codex_observation(route)?;
    if let (Some(n), Some(turn)) = (&notice, latest(&snapshot))
        && let Some(current) = turn["turnId"].as_str().filter(|s| !s.is_empty())
        && matches!(turn["status"].as_str(), Some("completed" | "interrupted"))
    {
        let body: Value = serde_json::from_str(n["body"].as_str().ok_or("No retained notice")?)
            .map_err(|_| "No retained notice")?;
        if body["turn_id"] != current {
            return change(shared, &n["id"], "reset", json!({"turn_id":current})).map(drop);
        }
    }
    let failed = match failure(&snapshot) {
        Some(f) => f,
        None => {
            if let Some(n) = &notice
                && n["provider_retry"]["status"] == "waiting"
            {
                halt(shared, &n["id"], false, "native_retry_or_changed_turn")?;
            }
            return Ok(());
        }
    };
    let detected=shared.with_state(|s|s.action(&json!({"op":"provider-failure","expected_route":route,"source_message_id":source,"failure":failed})))?;
    let digest = fingerprint(&snapshot);
    let mut notice = if let Some(n) = notice
        && n["provider_retry"]["status"] != "recovered"
    {
        n
    } else {
        shared.with_state(|s|s.live_retry_arm(&json!({"op":"provider-retry","id":detected["id"],"action":"arm","at":now(),"fingerprint":digest,"backoff":policy.backoff,"cap":policy.cap,"live_failure":failed})))?
    };
    let id = notice["id"].clone();
    if shared.lock()?.state.is_lost() {
        return halt(shared, &id, true, "correspondence_checkpoint_lost");
    }
    if notice["provider_retry"]["status"] == "accepted" {
        if failed["turn_id"] != notice["provider_retry"]["turn_id"] {
            return halt(shared, &id, false, "newer_turn");
        }
        notice = change(
            shared,
            &id,
            "wait",
            json!({"failure":failed,"fingerprint":digest}),
        )?;
    }
    let c = &notice["provider_retry"];
    if c["status"] != "waiting" {
        return Ok(());
    }
    let pinned = owners
        .entry(id.as_str().ok_or("Invalid notice id")?.into())
        .or_insert(owner.clone());
    if *pinned != owner {
        return halt(shared, &id, false, "desktop_owner_changed");
    }
    let turn = c["turn_id"].as_str().ok_or("Invalid turn id")?;
    let digest = c["fingerprint"]
        .as_str()
        .ok_or("Invalid turn fingerprint")?;
    if let Some(reason) = refusal(&snapshot, turn, digest) {
        return halt(shared, &id, false, reason);
    }
    if c["next_at"].as_f64().is_none_or(|at| now() < at) {
        return Ok(());
    }
    let mut reservation = None;
    let mut rejected = None;
    let result = adapters::codex_resume(route, pinned, |fresh| {
        if let Some(reason) = refusal(fresh, turn, digest) {
            rejected = Some(reason);
            return Err(reason.into());
        }
        let record = change(shared, &id, "reserve", json!({"fingerprint":digest}))
            .inspect_err(|_| rejected = Some("intervening_input_or_route_changed"))?;
        reservation = record["provider_retry"]["reservation_id"]
            .as_str()
            .map(str::to_owned);
        if reservation.is_none() {
            return Err("Reservation unavailable".into());
        }
        Ok(())
    });
    match result {
        Ok(new_turn) if !new_turn.is_empty() && new_turn != turn => change(
            shared,
            &id,
            "finish",
            json!({"reservation_id":reservation,"outcome":"accepted","turn_id":new_turn}),
        )
        .map(drop),
        Ok(_) | Err((_, true)) => halt(shared, &id, true, "delivery_outcome_unknown"),
        Err((_, false)) => halt(
            shared,
            &id,
            false,
            rejected.unwrap_or("continuation_prewrite_failed"),
        ),
    }
}
pub(super) fn run(shared: Arc<Shared>, interval: Duration, policy: Policy) -> Result<()> {
    let mut owners: HashMap<String, String> = HashMap::new();
    while !shared.stopping_after(interval)? {
        let routes = shared.with_state(|s| {
            owners.retain(|id, _| s.message(id).is_ok());
            Ok(s.observe_routes("codex"))
        })?;
        for r in routes {
            if shared.lock()?.stopping {
                return Ok(());
            }
            let _ = super::rollout::observe(&shared, &r);
            let _ = observe(&shared, &r, &policy, &mut owners);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn terminal_failure_and_tool_quiescence_must_agree() {
        let data: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/codex-provider-failure.json"
        ))
        .unwrap();
        let snapshot = &data;
        let f = failure(snapshot).unwrap();
        assert_eq!(f["kind"], "responseStreamDisconnected");
        let mut s = snapshot.clone();
        s["requests"] = json!([]);
        s["latestTurnStartMessageId"] = json!("fixture-input");
        s["turnHistory"]["history"]["entitiesByKey"]["turn-key"]["completedItemIds"] = json!([]);
        assert_eq!(
            fingerprint(&s),
            "af3b860eb7945cacdf0dabd031e7b2cc04a759b540857e20eb8c1a890ed5a6a1"
        );
        let turn = f["turn_id"].as_str().unwrap();
        assert_eq!(refusal(&s, turn, &fingerprint(&s)), None);
        s["requests"] = json!([{}]);
        assert_eq!(
            refusal(&s, turn, &fingerprint(&s)),
            Some("pending_input_or_native_retry")
        );
    }
}
