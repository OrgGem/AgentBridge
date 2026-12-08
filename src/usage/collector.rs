//! Collect subscription readings without starting provider sessions or model turns.
use super::{
    store::{self, utc},
    *,
};
use crate::sessions::codex::Client;
use sha2::{Digest, Sha256};
use std::{fs, time::Instant};
const CODEX: &str = "codex app-server account/rateLimits/read";
const CLAUDE: &str = "claude desktop history + claude code usage";
fn failure(provider: &str, surface: Option<&str>, reason: &str, now: f64) -> Value {
    let mut record = json!({"observed_at":utc(now),"provider":provider,"limit_id":surface,"slot":null,"used_percent":null,"window_mins":null,"resets_at":null,"allowed":null,"reset_credits":null,"source":match provider{"codex"=>CODEX,"agy"=>super::agy_quota::SOURCE,_=>CLAUDE},"status":"failed","reason":reason});
    if provider == "claude" {
        record["account"] = Value::Null;
    }
    record
}
fn codex(exe: &str, now: f64) -> Result<Vec<Value>> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let result = Client::start_until(exe, false, false, deadline)?.call_until(
        "account/rateLimits/read",
        json!({}),
        deadline,
    )?;
    let mut buckets: Vec<_> = match result["rateLimitsByLimitId"]
        .as_object()
        .filter(|o| !o.is_empty())
    {
        Some(obj) => obj.iter().map(|(id, b)| (id.as_str(), b)).collect(),
        None => {
            let b = &result["rateLimits"];
            vec![(
                b["limitId"]
                    .as_str()
                    .ok_or("rate limit response has no buckets")?,
                b,
            )]
        }
    };
    buckets.sort_by_key(|(id, _)| *id);
    let mut records = vec![];
    for (id, b) in buckets {
        if !b.is_object() {
            return Err("rate limit bucket is not an object".into());
        }
        for slot in ["primary", "secondary"] {
            let w = &b[slot];
            if w.is_null() {
                continue;
            }
            if !w.is_object() {
                return Err("rate limit window is not an object".into());
            }
            let reset = w["resetsAt"].as_f64();
            records.push(json!({"observed_at":utc(now),"provider":"codex","limit_id":id,"slot":slot,"used_percent":w["usedPercent"].as_f64(),"window_mins":w["windowDurationMins"].as_u64(),"resets_at":reset.map(utc),"allowed":result["ordinaryUsageAllowed"].as_bool(),"reset_credits":result["rateLimitResetCredits"]["availableCount"].as_f64(),"source":CODEX,"status":if reset.is_some_and(|t|t<=now){"stale"}else{"ok"},"reason":null}));
        }
    }
    if records.is_empty() {
        return Err("rate limit response has no windows".into());
    }
    Ok(records)
}
fn hashed(value: &Value) -> Option<String> {
    value.as_str().filter(|s| !s.is_empty()).map(|v| {
        hex::encode(Sha256::digest(
            format!("agent-bridge usage account v1\0{v}").as_bytes(),
        ))[..16]
            .to_owned()
    })
}
struct Reading {
    epoch: f64,
    surface: &'static str,
    source: &'static str,
    account: Option<String>,
}
impl Reading {
    fn row(&self, slot: &str, mins: u32, used: f64, reset: Option<f64>, blocked: bool) -> Value {
        json!({"observed_at":utc(self.epoch),"provider":"claude","limit_id":self.surface,"slot":slot,"used_percent":used,"window_mins":mins,"resets_at":reset.map(utc),"allowed":blocked.then_some(false),"reset_credits":null,"source":self.source,"status":if reset.is_some_and(|v|v<=self.epoch){"stale"}else{"ok"},"reason":null,"account":self.account})
    }
}
fn desktop(now: f64) -> Result<Vec<Value>> {
    let path = wire::expand_home(Path::new(
        "~/Library/Application Support/Claude/plan-usage-history.json",
    ));
    let raw = fs::read(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            "desktop history not found"
        } else {
            "desktop history unreadable"
        }
    })?;
    let data: Value = serde_json::from_slice(&raw).map_err(|_| "desktop history unreadable")?;
    let mut samples: Vec<_> = data["samples"]
        .as_array()
        .ok_or("desktop history has no samples")?
        .iter()
        .filter(|r| r["t"].is_number() && r["u"].is_object())
        .collect();
    samples.sort_by(|a, b| {
        a["t"]
            .as_f64()
            .unwrap()
            .total_cmp(&b["t"].as_f64().unwrap())
    });
    let org = &samples.last().ok_or("desktop history is empty")?["org"];
    let mut rows = vec![];
    for sample in samples {
        let t = sample["t"].as_f64().unwrap() / 1e3;
        if &sample["org"] != org || t < now - 10800. || t > now + 300. {
            continue;
        }
        let reading = Reading {
            epoch: t,
            surface: "desktop",
            source: "claude desktop plan-usage-history.json",
            account: hashed(org),
        };
        for (key, slot, mins) in [("fh", "primary", 300), ("sd", "secondary", 10080)] {
            if let Some(used) = sample["u"][key].as_f64() {
                rows.push(reading.row(slot, mins, used, None, false));
            }
        }
    }
    if rows.is_empty() {
        return Err("no recent desktop sample".into());
    }
    Ok(rows)
}
fn cached_ide() -> Result<Vec<Value>> {
    let path = home("CLAUDE_CONFIG_DIR", "~").join(".claude.json");
    let raw = fs::read(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            "claude code config not found"
        } else {
            "invalid claude code config"
        }
    })?;
    let config: Value = serde_json::from_slice(&raw).map_err(|_| "invalid claude code config")?;
    let cache = &config["cachedUsageUtilization"];
    let login = &config["oauthAccount"]["accountUuid"];
    if !login.is_string() || &cache["accountUuid"] != login {
        return Err("no usage cache for the Claude Code login".into());
    }
    let observed = cache["fetchedAtMs"]
        .as_f64()
        .ok_or("no usage cache for the Claude Code login")?
        / 1e3;
    let u = &cache["utilization"];
    if !u.is_object() {
        return Err("claude code usage has no utilization".into());
    }
    let reading = Reading {
        epoch: observed,
        surface: "ide",
        source: "claude code ~/.claude.json cache",
        account: hashed(login),
    };
    let mut rows = vec![];
    for (key, slot, mins) in [
        ("five_hour", "primary", 300),
        ("seven_day", "secondary", 10080),
    ] {
        let b = &u[key];
        if let Some(used) = b["utilization"].as_f64() {
            rows.push(reading.row(
                slot,
                mins,
                used,
                time(&b["resets_at"]),
                !text(&b["locked_reason"]).is_empty(),
            ));
        }
    }
    if let Some(limits) = u["limits"].as_array() {
        for limit in limits {
            if limit["kind"] == "weekly_scoped"
                && let (Some(model), Some(used)) = (
                    limit["scope"]["model"]["display_name"].as_str(),
                    limit["percent"].as_f64(),
                )
            {
                rows.push(reading.row(
                    &format!("weekly:{model}"),
                    10080,
                    used,
                    time(&limit["resets_at"]),
                    false,
                ));
            }
        }
    }
    if rows.is_empty() {
        return Err("claude code usage has no windows".into());
    }
    Ok(rows)
}
fn claude(now: f64) -> Vec<Value> {
    let mut rows = vec![];
    let mut errors = vec![];
    for (surface, result) in [("desktop", desktop(now)), ("ide", cached_ide())] {
        match result {
            Ok(mut list) => rows.append(&mut list),
            Err(e) => errors.push((surface, e)),
        }
    }
    if rows.is_empty() {
        return vec![failure(
            "claude",
            None,
            &errors
                .iter()
                .map(|(surface, e)| format!("{surface}: {e}"))
                .collect::<Vec<_>>()
                .join("; "),
            now,
        )];
    }
    rows.extend(
        errors
            .into_iter()
            .map(|(surface, e)| failure("claude", Some(surface), &e, now)),
    );
    rows
}
pub(crate) fn sample(provider: &str, dir: &Path, exe: &str) -> Result<bool> {
    let now = chrono::Utc::now().timestamp_micros() as f64 / 1e6;
    let observations = match provider {
        "codex" => codex(exe, now),
        "agy" => super::agy_quota::read(now),
        "claude" => Ok(claude(now)),
        _ => return Err("Unknown provider".into()),
    };
    let records = observations.unwrap_or_else(|error| {
        let reason = if error.contains("timed out") {
            "timeout"
        } else if error.contains("No such file") {
            "executable not found"
        } else {
            "invalid or failed response"
        };
        vec![failure(provider, None, reason, now)]
    });
    let success = records.first().is_some_and(|r| r["status"] != "failed");
    store::append(dir, provider, &records, now)?;
    Ok(success)
}
