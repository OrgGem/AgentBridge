use super::*;
use chrono::DateTime;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};

const DAY: f64 = 86400.0;
const LOOKUP: f64 = 7.0 * DAY;
const COMPACT_LIMIT: usize = 8192;
const BYTE_LIMIT: usize = 16384;

#[derive(clap::Args)]
#[group(id = "retention-mode", required = false, multiple = true)]
pub struct Args {
    #[arg(long, required_unless_present = "live", conflicts_with = "live")]
    dry_run: bool,
    #[arg(long)]
    live: bool,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 2048)]
    max_messages: usize,
}
pub(super) fn run(socket: &Path, o: Args) -> Result<Value, String> {
    if o.live {
        return rpc(socket, json!({"op":"retention-plan"}));
    }
    if !(1..=2048).contains(&o.max_messages) {
        return Err("TTL active-message limit must be 1..2048".into());
    }
    crate::broker::offline_retention(&state(socket, o.state_dir)?, o.max_messages)
}
fn stamp(v: &Value) -> Option<f64> {
    Some(
        DateTime::parse_from_rfc3339(v.as_str()?)
            .ok()?
            .timestamp_micros() as f64
            / 1e6,
    )
}
fn positive(v: &Value) -> Option<f64> {
    v.as_f64().filter(|n| *n > 0.0)
}
fn terminal(m: &Value) -> bool {
    matches!(m["state"].as_str(), Some("done" | "answered" | "failed"))
}
fn episode(m: &Value) -> bool {
    m["provider_retry"]["status"]
        .as_str()
        .is_some_and(|s| s != "recovered")
}
fn field<'a>(m: &'a Value, k: &str) -> Result<&'a str, String> {
    m[k].as_str().ok_or_else(|| format!("Invalid message {k}"))
}
pub fn compact_message(message: &Value, current: f64, anchor: f64) -> Result<Value, String> {
    let body = field(message, "body")?;
    let mut result = message.as_object().ok_or("Invalid message")?.clone();
    for k in [
        "body",
        "note",
        "events",
        "dispatch_claim",
        "dispatch_claim_deadline",
    ] {
        result.remove(k);
    }
    let mut result = Value::Object(result);
    result["body"] = json!("");
    result["body_expired"] = json!(true);
    result["body_sha256"] = json!(format!("{:x}", Sha256::digest(body.as_bytes())));
    result["body_chars"] = json!(body.chars().count());
    result["body_bytes"] = json!(body.len());
    result["compacted_at"] = json!(current);
    result["body_ttl_anchor_at"] = json!(anchor);
    result["lookup_expires_at"] = json!(current + LOOKUP);
    result["note"] = Value::Null;
    result["events"] = json!([]);
    Ok(result)
}
// Python checkpoints use a space after every comma and colon.
fn separator_spaces(v: &Value) -> usize {
    match v {
        Value::Object(map) => {
            map.len()
                + map.len().saturating_sub(1)
                + map.values().map(separator_spaces).sum::<usize>()
        }
        Value::Array(a) => {
            a.len().saturating_sub(1) + a.iter().map(separator_spaces).sum::<usize>()
        }
        _ => 0,
    }
}
pub fn plan(
    messages: &[Value],
    compact: &[Value],
    waiters: &HashSet<String>,
    current: f64,
    limit: usize,
    parent: Option<&str>,
) -> Result<Value, String> {
    let mut by_id = HashMap::new();
    let mut children: HashMap<&str, Vec<&Value>> = HashMap::new();
    for m in messages {
        let id = field(m, "id")?;
        by_id.insert(id, m);
        if let Some(p) = m["reply_to"].as_str() {
            children.entry(p).or_default().push(m);
        }
    }
    let sources: HashSet<_> = messages
        .iter()
        .chain(compact)
        .filter(|m| episode(m))
        .filter_map(|m| m["provider_retry"]["source_message_id"].as_str())
        .collect();
    let mut reasons = BTreeMap::<&str, usize>::new();
    let mut remove = Vec::new();
    let mut adopt = BTreeMap::new();
    let mut candidates = Vec::new();
    for m in messages {
        let id = field(m, "id")?;
        let state = field(m, "state")?;
        let ancestors = m["reply_to"].as_str();
        let waiting = Some(id) == parent || waiters.contains(id);
        let descendants = children.get(id).map(Vec::as_slice).unwrap_or(&[]);
        if matches!(state, "submitted" | "received")
            && stamp(&m["created"]).is_some_and(|t| current - t >= DAY)
        {
            if waiting || ancestors.is_some_and(|p| waiters.contains(p)) {
                *reasons.entry("active_wait_or_reply").or_default() += 1
            } else if episode(m) || sources.contains(id) {
                *reasons.entry("provider_episode").or_default() += 1
            } else {
                remove.push(id);
            }
            continue;
        }
        let one_way = m["one_way"] == true
            && (state == "received"
                || state == "submitted"
                    && matches!(
                        m["route"]["transport"].as_str(),
                        Some("codex" | "claude-peer" | "agy")
                    ));
        let delivered = positive(&m["delivered_at"]);
        let deadline = m["reply_deadline_at"].as_f64();
        let expired = matches!(state, "submitted" | "received")
            && delivered.is_some()
            && deadline.is_some_and(|t| t <= current);
        let reason = if waiting {
            Some("active_wait_or_reply")
        } else if matches!(
            state,
            "pending" | "dispatching" | "uncertain" | "in_progress"
        ) {
            Some("active_or_uncertain")
        } else if episode(m) {
            Some("provider_episode")
        } else if descendants
            .iter()
            .any(|d| !terminal(d) || d["id"].as_str().is_some_and(|i| waiters.contains(i)))
        {
            Some("reply_observation")
        } else if ancestors.is_some_and(|p| {
            by_id
                .get(p)
                .is_some_and(|a| !terminal(a) || waiters.contains(p))
        }) {
            Some("ancestor_active")
        } else if !matches!(state, "done" | "answered") && !one_way && !expired {
            Some("no_completion_evidence")
        } else {
            None
        };
        if let Some(reason) = reason {
            *reasons.entry(reason).or_default() += 1;
            continue;
        }
        let anchor = if matches!(state, "done" | "answered") {
            positive(&m["completed_at"])
        } else if expired {
            deadline.zip(delivered).map(|(d, t)| d.max(t))
        } else {
            delivered
        };
        let anchor = anchor.unwrap_or_else(|| {
            let reply = descendants
                .iter()
                .filter_map(|m| stamp(&m["created"]))
                .min_by(f64::total_cmp);
            let initial = match state {
                "answered" => reply,
                "done" => stamp(&m["acknowledged_at"]),
                _ => None,
            };
            let chosen = initial
                .or_else(|| positive(&m["retention_adopted_at"]))
                .unwrap_or(current);
            if m.get("retention_adopted_at").is_none() {
                adopt.insert(id, chosen);
            }
            chosen
        });
        if current - anchor < DAY {
            *reasons.entry("body_ttl").or_default() += 1;
            continue;
        }
        let record = compact_message(m, current, anchor)?;
        let bytes = serde_json::to_vec(&record).map_err(err)?.len() + separator_spaces(&record) + 1;
        if bytes > BYTE_LIMIT {
            *reasons.entry("compact_record_too_large").or_default() += 1;
            continue;
        }
        candidates.push((id, anchor));
    }
    let mut drop_ids = Vec::new();
    for m in compact {
        let id = field(m, "id")?;
        if m["lookup_expires_at"]
            .as_f64()
            .is_some_and(|t| t <= current)
            && !waiters.contains(id)
            && parent != Some(id)
            && !children.contains_key(id)
        {
            drop_ids.push(id);
        }
    }
    let slots = (COMPACT_LIMIT + drop_ids.len()).saturating_sub(compact.len());
    if candidates.len() > slots {
        reasons.insert("compact_capacity", candidates.len() - slots);
        candidates.truncate(slots);
    }
    let kept = messages.len() - candidates.len() - remove.len();
    let selected: Vec<_> = candidates.iter().map(|(id, _)| *id).collect();
    let anchors: BTreeMap<_, _> = candidates.iter().copied().collect();
    let counts = json!({"active_messages":messages.len(),"compact_receipts":compact.len(),"would_compact":selected.len(),
        "would_forget":drop_ids.len(),"would_remove":remove.len(),"legacy_adoptions":adopt.len(),"protected":reasons,
        "free_slots_after":limit.saturating_sub(kept),"admission_blocked":kept>=limit,"body_ttl_seconds":86400,
        "lookup_ttl_seconds":604800,"compact_limit":COMPACT_LIMIT,"compact_record_bytes_limit":BYTE_LIMIT});
    Ok(
        json!({"adopt":adopt,"compact":selected,"drop":drop_ids,"remove":remove,"counts":counts,"anchors":anchors}),
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn protected_wait_and_old_delivery() {
        let old =
            json!({"id":"a","state":"received","body":"x","created":"2025-01-01T00:00:00+00:00"});
        let pending = json!({"id":"b","state":"pending","body":"y","reply_to":"a"});
        let args = [old, pending];
        let now = 2_000_000_000.0;
        let result = plan(&args, &[], &HashSet::new(), now, 2, None).unwrap();
        assert_eq!(result["remove"], json!(["a"]));
        let held = plan(&args, &[], &HashSet::from(["a".into()]), now, 2, None).unwrap();
        assert_eq!(held["counts"]["admission_blocked"], true);
    }
}
