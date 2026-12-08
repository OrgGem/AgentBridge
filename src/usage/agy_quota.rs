//! The vendor CLI supports `agy usage --json` from v1.5.22.
//! https://antigravity.google/docs/cli/commands/usage/
use super::{store::utc, *};
use crate::sessions::process::Reader;
use std::collections::{BTreeMap, BTreeSet};
pub(super) const SOURCE: &str = "antigravity cli usage --json";
fn normalized_id(id: &str, window: Option<&str>) -> String {
    let id = if id == "3p" {
        "partner".into()
    } else if let Some(t) = id.strip_prefix("3p-") {
        format!("partner-{t}")
    } else {
        id.into()
    };
    match (id.as_str(), window) {
        ("gemini" | "partner", Some(w @ ("5h" | "weekly"))) => format!("{id}-{w}"),
        _ => id,
    }
}
fn extract(payload: &Value, depth: usize, out: &mut Vec<(String, Value)>) {
    if depth > 8 {
        return;
    }
    if let Some(value) = payload.as_str() {
        if let Ok(v) = serde_json::from_str::<Value>(value) {
            extract(&v, depth + 1, out);
        }
        return;
    }
    if let Some(array) = payload.as_array() {
        for bucket in array {
            extract(bucket, depth + 1, out);
        }
        return;
    }
    if let Some(id) = payload["bucketId"]
        .as_str()
        .or_else(|| payload["bucket_id"].as_str())
    {
        out.push((id.into(), payload.clone()));
        return;
    }
    if let Some(map) = payload["quota"].as_object() {
        out.extend(map.iter().map(|(id, v)| (id.clone(), v.clone())));
        return;
    }
    for field in [
        "groups",
        "buckets",
        "quotaSummary",
        "quota_summary",
        "response",
        "result",
    ] {
        if let Some(v) = payload.get(field) {
            extract(v, depth + 1, out);
        }
    }
}
fn record(id: &str, used: Option<f64>, mins: Option<u64>, reset: Option<f64>, now: f64) -> Value {
    json!({"observed_at":utc(now),"provider":"agy","limit_id":id,"slot":"primary","used_percent":used,"window_mins":mins,"resets_at":reset.map(utc),"allowed":null,"reset_credits":null,"source":SOURCE,"status":if reset.is_some_and(|t|t<=now){"stale"}else{"ok"},"reason":null})
}
fn normalize(payload: &Value, now: f64) -> Result<Vec<Value>> {
    let mut inputs = vec![];
    extract(payload, 0, &mut inputs);
    let mut buckets = BTreeMap::new();
    let mut five_hour = BTreeSet::new();
    let mut known = false;
    for (raw_id, b) in inputs {
        let id = normalized_id(raw_id.trim(), b["window"].as_str());
        if id.is_empty() || id.len() > 256 {
            continue;
        }
        let mins = if id.ends_with("-weekly") || b["window"] == "weekly" {
            Some(10080)
        } else if id.ends_with("-5h") || b["window"] == "5h" {
            Some(300)
        } else {
            b["windowDurationMins"].as_u64()
        };
        let fraction = b["remainingFraction"]
            .as_f64()
            .or_else(|| b["remaining_fraction"].as_f64())
            .filter(|v| (0.0..=1.0).contains(v));
        if fraction.is_none() && mins != Some(10080) {
            continue;
        }
        let ts = b
            .get("resetTime")
            .or_else(|| b.get("reset_time"))
            .filter(|v| !v.is_null());
        let reset = ts
            .map(|s| time(s).ok_or("Antigravity returned invalid quota reset time"))
            .transpose()?;
        if mins == Some(300)
            && let Some(family) = id
                .split('-')
                .next()
                .filter(|id| matches!(*id, "gemini" | "partner"))
        {
            five_hour.insert(family.to_owned());
        }
        known |= fraction.is_some();
        let used = fraction.map(|n| ((1. - n) * 1e6).round() / 1e4);
        buckets.insert(id.clone(), record(&id, used, mins, reset, now));
    }
    if !known {
        return Err("No percentage quota windows found in Antigravity usage response".into());
    }
    for family in five_hour {
        let id = format!("{family}-weekly");
        buckets
            .entry(id.clone())
            .or_insert_with(|| record(&id, None, Some(10080), None, now));
    }
    let mut rows: Vec<_> = buckets.into_values().collect();
    let order = ["gemini-weekly", "gemini-5h", "partner-weekly", "partner-5h"];
    rows.sort_by_key(|row| {
        order
            .iter()
            .position(|id| row["limit_id"] == *id)
            .unwrap_or(99)
    });
    Ok(rows)
}
pub(super) fn read(now: f64) -> Result<Vec<Value>> {
    let raw = Reader::spawn("agy", &["usage", "--json"], false)?.finish(Duration::from_secs(10))?;
    let value: Value =
        serde_json::from_slice(&raw).map_err(|_| "Antigravity usage returned invalid JSON")?;
    normalize(&value, now)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn percentages_from_public_shapes_are_normalized_missing_weekly_stays_unknown() {
        let camel = json!({"response":{"groups":[{"buckets":[{"bucketId":"3p-5h","remainingFraction":0.8}]}]}});
        let snake = json!({"quota":{"3p-5h":{"remaining_fraction":0.8}}});
        for v in [camel, snake] {
            let rows = normalize(&v, 0.).unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0]["limit_id"], "partner-weekly");
            assert!(rows[0]["used_percent"].is_null());
            assert_eq!(rows[1]["used_percent"], 20.0);
        }
        assert!(normalize(&json!({"quota":{"example":{"remaining_amount":20}}}), 0.).is_err());
    }
}
