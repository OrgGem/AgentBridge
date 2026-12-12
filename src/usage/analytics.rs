use super::{
    store::{CLAUDE_REPORT, selected, utc},
    *,
};
use std::collections::{BTreeMap, HashSet};
fn stamp(v: &Value, k: &str) -> f64 {
    time(&v[k]).unwrap_or(0.)
}
fn reset(before: &Value, after: &Value) -> bool {
    let old = before["used_percent"].as_f64().unwrap_or(0.);
    let new = after["used_percent"].as_f64().unwrap_or(0.);
    let a = time(&before["resets_at"]);
    let b = time(&after["resets_at"]);
    let moved = match (a, b) {
        (Some(a), Some(b)) => (b - a).abs() > 60.,
        _ => a != b,
    };
    if before["provider"] == "agy" {
        return old != 0. && new < old && moved;
    }
    new < old || (moved && !(before["provider"] == "claude" && old == 0. && a.is_none()))
}
pub(super) fn merge_events(mut saved: Vec<Value>, records: &[Value], provider: &str) -> Vec<Value> {
    let mut groups = BTreeMap::new();
    for r in records
        .iter()
        .filter(|r| r["status"] != "failed" && r["used_percent"].is_number())
    {
        groups
            .entry((text(&r["limit_id"]), text(&r["slot"]), text(&r["account"])))
            .or_insert_with(Vec::new)
            .push(r);
    }
    for items in groups.values_mut() {
        items.sort_by(|a, b| stamp(a, "observed_at").total_cmp(&stamp(b, "observed_at")));
        for pair in items.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            if !reset(a, b) {
                continue;
            }
            let kind = match time(&a["resets_at"]) {
                Some(t) if t - stamp(b, "observed_at") > 900. => "early",
                Some(_) => "scheduled",
                None => "unknown",
            };
            saved.push(json!({"provider":provider,"limit_id":a["limit_id"],"slot":a["slot"],"kind":kind,"source":"observed","window_start":a["observed_at"],"window_end":b["observed_at"],"used_before":a["used_percent"],"used_after":b["used_percent"],"resets_at_before":a["resets_at"],"resets_at_after":b["resets_at"],"note":null}));
        }
    }
    let mut keys = HashSet::new();
    saved.retain(|e|{if provider=="agy"{let a=json!({"provider":"agy","used_percent":e["used_before"],"resets_at":e["resets_at_before"]});let b=json!({"used_percent":e["used_after"],"resets_at":e["resets_at_after"]});if !e["used_after"].is_number()|| !reset(&a,&b){return false;}}keys.insert(selected(e,&["source","limit_id","slot","window_start","window_end"]).to_string())});
    saved.sort_by(|a, b| {
        (text(&a["window_end"]), text(&a["window_start"]))
            .cmp(&(text(&b["window_end"]), text(&b["window_start"])))
    });
    saved
}
fn mid(e: &Value) -> f64 {
    (stamp(e, "window_start") + stamp(e, "window_end")) / 2.
}
fn width(e: &Value) -> f64 {
    stamp(e, "window_end") - stamp(e, "window_start")
}
fn intervals(events: &[Value]) -> Vec<f64> {
    let mut rows: Vec<_> = events.iter().filter(|e| e["kind"] == "early").collect();
    rows.sort_by(|a, b| mid(a).total_cmp(&mid(b)));
    rows.windows(2)
        .filter(|p| p.iter().all(|e| width(e) <= 10800.))
        .map(|p| (mid(p[1]) - mid(p[0])) / 3600.)
        .collect()
}
fn estimate(o: &[Value], a: &[Value], now: f64) -> Value {
    let obs = intervals(o);
    let ann = intervals(a);
    let counts = json!({"observed":obs.len(),"announcement":ann.len()});
    let (source, mut values) = if obs.len() >= 3 {
        ("observed", obs)
    } else if ann.len() >= 3 {
        ("announcement", ann)
    } else {
        return json!({"state":"too_few","counts":counts});
    };
    let last = o
        .iter()
        .chain(a)
        .filter(|e| e["kind"] == "early")
        .max_by(|a, b| mid(a).total_cmp(&mid(b)))
        .unwrap();
    let n = values.len();
    if width(last) > 10800. {
        return json!({"state":"no_anchor","counts":counts,"source":source,"n":n});
    }
    values.sort_by(f64::total_cmp);
    let median = (values[n / 2] + values[(n - 1) / 2]) / 2.;
    let (min, max) = (values[0], values[n - 1]);
    let anchor = mid(last);
    let centre = anchor + 3600. * median;
    let high = anchor + 3600. * max;
    json!({"state":if now>high{"lapsed"}else if now>centre{"overdue"}else{"ahead"},"counts":counts,"source":source,"n":n,"mean_hours":values.iter().sum::<f64>()/n as f64,"median_hours":median,"min_hours":min,"max_hours":max,"anchor":utc(anchor),"anchor_source":last["source"],"centre":utc(centre),"low":utc(anchor+3600.*min),"high":utc(high)})
}
fn periods(items: &[&Value], cutoff: f64) -> (Value, Vec<Value>) {
    let window: Vec<_> = items
        .iter()
        .copied()
        .filter(|r| stamp(r, "observed_at") >= cutoff && r["used_percent"].is_number())
        .collect();
    let mut start = 0;
    let mut resets = vec![];
    for (i, pair) in window.windows(2).enumerate() {
        let (a, b) = (pair[0], pair[1]);
        if reset(a, b) {
            start = i + 1;
            resets.push(json!({"after":a["observed_at"],"before":b["observed_at"],"used_before":a["used_percent"],"used_after":b["used_percent"],"resets_at_before":a["resets_at"],"resets_at_after":b["resets_at"]}));
        }
    }
    let period = &window[start..];
    let rate = match period {
        [first, .., last] => {
            let hours = (stamp(last, "observed_at") - stamp(first, "observed_at")) / 3600.;
            if hours > 0. {
                json!({"percent_per_hour":(last["used_percent"].as_f64().unwrap()-first["used_percent"].as_f64().unwrap())/hours,"hours":hours,"samples":period.len()})
            } else {
                Value::Null
            }
        }
        _ => Value::Null,
    };
    (rate, resets)
}
fn risk(row: &Value, rate: &Value, now: f64) -> Value {
    if row["used_percent"].as_f64().is_some_and(|n| n >= 100.) || row["allowed"] == false {
        return json!({"state":"exhausted","reason":"usage is at the limit"});
    }
    let unknown = |v: String| json!({"state":"unknown","reason":v});
    if row["freshness"] != "fresh" {
        return unknown(format!("latest sample is {}", text(&row["freshness"])));
    }
    let Some((avail, due)) = row["remaining_percent"]
        .as_f64()
        .zip(time(&row["resets_at"]))
    else {
        return unknown("remaining or resets_at missing".into());
    };
    let Some(burn) = rate["percent_per_hour"].as_f64() else {
        return unknown("fewer than 2 samples in the last 3h".into());
    };
    if due <= now {
        return unknown("reset is due; waiting for a new sample".into());
    }
    if burn > 0. {
        let empty = now + avail * 3600. / burn;
        if empty < due {
            return json!({"state":"at_risk","burn_per_hour":burn,"empty_at":utc(empty)});
        }
    }
    json!({"state":"holds","burn_per_hour":burn})
}
pub(super) fn buckets(
    records: &[Value],
    events: &[Value],
    ann: &[Value],
    now: f64,
    since: f64,
) -> Vec<Value> {
    let mut groups = BTreeMap::new();
    let mut failures = vec![];
    for r in records {
        if r["status"] == "failed" {
            failures.push(r);
        } else {
            groups
                .entry((text(&r["limit_id"]), text(&r["slot"])))
                .or_insert_with(Vec::new)
                .push(r);
        }
    }
    let mut result = vec![];
    for ((id, slot), mut items) in groups {
        let account = &items.last().unwrap()["account"];
        items.retain(|r| &r["account"] == account);
        items.sort_by(|a, b| stamp(a, "observed_at").total_cmp(&stamp(b, "observed_at")));
        let last = items.last().unwrap();
        let age = now - stamp(last, "observed_at");
        let failed = failures.iter().any(|f| {
            stamp(f, "observed_at") > stamp(last, "observed_at")
                && (f["limit_id"] == id || f["limit_id"].is_null() && id != "session")
        });
        let mut row = selected(
            last,
            &[
                "provider",
                "limit_id",
                "slot",
                "used_percent",
                "window_mins",
                "resets_at",
                "allowed",
                "reset_credits",
                "observed_at",
            ],
        );
        row["remaining_percent"] = json!(last["used_percent"].as_f64().map(|x| (100. - x).max(0.)));
        row["age_seconds"] = json!(age);
        row["freshness"] = json!(if failed {
            "failed"
        } else if age > 5400. || last["status"] == "stale" {
            "stale"
        } else {
            "fresh"
        });
        let (rate, resets) = periods(&items, now - since);
        row["rate"] = rate;
        row["resets"] = json!(resets);
        let observed: Vec<_> = events
            .iter()
            .filter(|e| e["limit_id"] == id && e["slot"] == slot)
            .cloned()
            .collect();
        let guess = estimate(&observed, ann, now);
        let official = time(&row["resets_at"]);
        let estimated = time(&guess["centre"]).filter(|t| {
            matches!(guess["state"].as_str(), Some("ahead" | "overdue"))
                && official.is_none_or(|o| *t < o)
        });
        row["spend_horizon"] = if estimated.is_some() {
            guess["centre"].clone()
        } else {
            row["resets_at"].clone()
        };
        row["stop_risk_horizon"] = row["resets_at"].clone();
        row["spend_basis"] = if estimated.is_some() {
            json!("estimate")
        } else if official.is_some() {
            json!("official")
        } else {
            Value::Null
        };
        row["early_reset"] = guess;
        row["events"] = json!(observed);
        row["risk"] = if row["provider"] == "agy"
            && !id.ends_with("-weekly")
            && row["window_mins"] != 10080
        {
            Value::Null
        } else {
            risk(&row, &periods(&items, now - 10800.).0, now)
        };
        result.push(row);
    }
    let order = [
        "gemini-weekly",
        "gemini-5h",
        "partner-weekly",
        "partner-5h",
        "gemini",
        "partner",
    ];
    result.sort_by_key(|row| {
        order
            .iter()
            .position(|id| row["limit_id"] == *id)
            .unwrap_or(99)
    });
    result
}
pub(super) fn latest_claude_report(records: &[Value]) -> Option<&Value> {
    records
        .iter()
        .filter(|r| {
            (r["source"] == CLAUDE_REPORT || r["source"] == statusline::SOURCE)
                && r["status"] != "failed"
        })
        .max_by(|a, b| text(&a["observed_at"]).cmp(text(&b["observed_at"])))
}
pub(super) fn claude_current(rows: &mut Vec<Value>, records: &[Value], now: f64) -> Option<Value> {
    let newest = latest_claude_report(records)?;
    let mut hidden = vec![];
    rows.retain_mut(|row| {
        let latest = records.iter().rev().find(|r| {
            r["status"] != "failed" && r["limit_id"] == row["limit_id"] && r["slot"] == row["slot"]
        });
        if latest.is_some_and(|r| r["account"] == newest["account"]) {
            row["current"] = true.into();
            true
        } else {
            hidden.push(selected(row, &["limit_id", "slot"]));
            false
        }
    });
    rows.sort_by_key(|r| r["limit_id"] != "session");
    let age = now - stamp(newest, "observed_at");
    Some(
        json!({"observed_at":newest["observed_at"],"age_seconds":age,"fresh":age<=3600.,"hidden":hidden}),
    )
}
fn headroom(row: Option<&Value>, now: f64, window: &str) -> Result<f64> {
    let row = row.ok_or_else(|| format!("{window} reading missing"))?;
    if row["freshness"] != "fresh" {
        return Err(format!("{window} reading {}", text(&row["freshness"])));
    }
    let (left, due) = row["remaining_percent"]
        .as_f64()
        .zip(time(&row["resets_at"]))
        .ok_or_else(|| format!("{window} remaining quota or reset time missing"))?;
    if due <= now {
        return Err(format!("{window} reset due; waiting for a new reading"));
    }
    let mins = row["window_mins"]
        .as_f64()
        .filter(|m| *m > 0.)
        .ok_or_else(|| format!("{window} length missing or invalid"))?;
    Ok(left - (due - now) * 100. / (mins * 60.))
}
pub(super) fn recommend(rows: &[Value], now: f64) -> Value {
    let mut ranked = vec![];
    for pool in ["claude", "codex", "agy"] {
        let poolrows = rows
            .iter()
            .filter(|r| r["provider"] == pool && (pool != "claude" || r["current"] == true));
        let mut matches = poolrows.clone();
        let weekly = matches.find(|r| match pool {
            "codex" => r["limit_id"] == "codex" && r["window_mins"] == 10080,
            "agy" => r["limit_id"] == "gemini-weekly" && r["slot"] == "primary",
            _ => r["limit_id"] == "session" && r["slot"] == "secondary",
        });
        let short = poolrows.clone().find(|r| match pool {
            "agy" => r["limit_id"] == "gemini-5h" && r["slot"] == "primary",
            "claude" => r["limit_id"] == "session" && r["slot"] == "primary",
            _ => false,
        });
        let w = headroom(weekly, now, "weekly");
        let s = if pool == "codex" {
            Ok(None)
        } else {
            headroom(short, now, "short window").map(Some)
        };
        let mut v = json!({"pool":pool,"state":"unknown","score":null,"weekly":w.as_ref().ok(),"short":s.as_ref().ok().and_then(|f|*f),"remaining_percent":weekly.map(|r|&r["remaining_percent"]),"resets_at":weekly.map(|r|&r["resets_at"]),"reason":null});
        match (w, s) {
            (Err(e), _) => v["reason"] = json!(e),
            (Ok(_), _)
                if weekly.is_some_and(|r| {
                    r["remaining_percent"].as_f64() == Some(0.) || r["allowed"] == false
                }) =>
            {
                v["state"] = json!("excluded");
                v["reason"] = json!("weekly quota exhausted");
            }
            (_, Err(e)) => v["reason"] = json!(e),
            _ if short
                .is_some_and(|r| r["remaining_percent"].as_f64().is_some_and(|n| n < 10.)) =>
            {
                v["state"] = json!("excluded");
                v["reason"] = json!(format!(
                    "short window below 10% until {}",
                    text(&short.unwrap()["resets_at"])
                ));
            }
            (Ok(w), Ok(s)) => {
                v["state"] = json!("eligible");
                v["score"] = json!(s.map_or(w, |v| v.min(w)));
            }
        }
        ranked.push(v);
    }
    ranked.sort_by(|a, b| {
        b["score"]
            .as_f64()
            .unwrap_or(f64::NEG_INFINITY)
            .total_cmp(&a["score"].as_f64().unwrap_or(f64::NEG_INFINITY))
            .then_with(|| text(&a["pool"]).cmp(text(&b["pool"])))
    });
    json!({"pool":ranked.first().filter(|r|r["state"]=="eligible").map(|r|&r["pool"]),"ranking":ranked})
}

#[cfg(test)]
mod tests {
    use super::*;
    fn reading(at: f64, used: f64, due: f64) -> Value {
        json!({"provider":"codex","limit_id":"codex","slot":"primary","used_percent":used,"allowed":true,"resets_at":utc(due),"window_mins":10080,"observed_at":utc(at),"status":"ok"})
    }
    #[test]
    fn reset_excludes_old_burn_and_due_window_drives_risk() {
        let now = 16000.;
        let records = vec![
            reading(7000., 91., 50000.),
            reading(11000., 10., 90000.),
            reading(14600., 30., 90000.),
        ];
        let events = merge_events(vec![], &records, "codex");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["kind"], "early");
        let rows = buckets(&records, &events, &[], now, 21600.);
        let row = &rows[0];
        assert_eq!(row["rate"]["percent_per_hour"], 20.0);
        assert_eq!(row["risk"]["state"], "at_risk");
        assert_eq!(row["risk"]["empty_at"], utc(now + 3.5 * 3600.));
        assert_eq!(row["early_reset"]["state"], "too_few");
    }
    #[test]
    fn different_accounts_never_combine_burn() {
        let mut a = reading(100., 80., 2000.);
        a["account"] = json!("first");
        let mut b = reading(200., 5., 2000.);
        b["account"] = json!("second");
        let rows = buckets(&[a, b], &[], &[], 250., 3600.);
        assert!(rows[0]["rate"].is_null());
        assert_eq!(rows[0]["remaining_percent"], 95.);
    }
}
