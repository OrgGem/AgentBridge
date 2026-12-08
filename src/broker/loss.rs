//! Only malformed data from a safely opened regular file goes to quarantine.
//! Transient I/O failures and unsupported future versions keep the original file intact.
use super::checkpoint::{decode, limits, read_bytes, write};
use super::*;
use std::fs;
const PAYLOAD: &str = "correspondence.json";
const LEDGER: &str = "correspondence-lost.json";
const IDENTITY: &[&str] = &["id", "sender", "recipient", "created"];
fn identity(raw: &Value) -> Result<Value> {
    if IDENTITY
        .iter()
        .any(|k| raw.get(*k).is_none_or(|v| !v.is_null() && !v.is_string()))
    {
        return Err("Invalid correspondence identity".into());
    }
    Ok(select(raw, IDENTITY))
}
fn quarantine(dir: &Path, file: &str, stem: &str) -> Result<String> {
    let mut name = format!("{stem}.json");
    while fs::symlink_metadata(dir.join(&name)).is_ok() {
        name = format!("{stem}-{}.json", uuid());
    }
    fs::rename(dir.join(file), dir.join(&name))
        .and_then(|_| fs::File::open(dir)?.sync_all())
        .map_err(|e| e.to_string())?;
    Ok(name)
}
fn report(file: &str, reason: &str, lost: Vec<Value>, unknown: bool) -> Value {
    json!({"file":file,"reason":reason,"lost":lost,"unknown_identities":unknown,"detected_at":Utc::now().timestamp_nanos_opt().unwrap_or(0)})
}
fn report_row(v: &Value) -> Result<Value> {
    if !v["file"].is_string()
        || !v["reason"].is_string()
        || !v["detected_at"].is_i64()
        || !v["unknown_identities"].is_boolean()
    {
        return Err("Invalid loss history".into());
    }
    let lost = v["lost"]
        .as_array()
        .ok_or("Invalid loss identities")?
        .iter()
        .map(identity)
        .collect::<Result<Vec<_>>>()?;
    Ok(
        json!({"file":v["file"],"reason":v["reason"],"detected_at":v["detected_at"],"unknown_identities":v["unknown_identities"],"lost":lost}),
    )
}
fn history(dir: &Path, max: usize) -> Result<Vec<Value>> {
    let limit = limits(max.max(2048));
    let path = dir.join(LEDGER);
    let Some(bytes) = read_bytes(&path, limit)? else {
        return Ok(vec![]);
    };
    let rows = (|| -> Result<Vec<Value>> {
        let v: Value = serde_json::from_slice(&bytes).map_err(|_| "Corrupt ledger")?;
        let mut rows = Vec::new();
        if let Some(previous) = v.get("previous") {
            for r in previous.as_array().ok_or("Invalid ledger history")? {
                rows.push(report_row(r)?);
            }
        }
        rows.push(report_row(&v)?);
        Ok(rows)
    })();
    if let Ok(rows) = rows {
        return Ok(rows);
    }
    let name = quarantine(dir, LEDGER, "correspondence-lost-corrupt")?;
    let mut r = report(
        LEDGER,
        "Malformed loss ledger; previous history quarantined",
        vec![],
        true,
    );
    let flat = r.clone();
    r["previous"] = json!([]);
    write(&path, &r, limit)?;
    eprintln!(
        "{}",
        json!({"correspondence_drop":LEDGER,"reason":r["reason"],"quarantine":name,"lost_ids":[],"unknown_identities":true})
    );
    Ok(vec![flat])
}
pub(super) fn record_loss(dir: &Path, max: usize, reason: &str, lost: Vec<Value>) -> Result<()> {
    let previous = history(dir, max)?;
    let unknown = lost.iter().any(|m| m["id"].is_null());
    let ids: Vec<_> = lost.iter().map(|r| r["id"].clone()).collect();
    let mut r = report(PAYLOAD, reason, lost, unknown);
    r["previous"] = json!(previous);
    write(&dir.join(LEDGER), &r, limits(max.max(2048)))?;
    eprintln!(
        "{}",
        json!({"correspondence_drop":PAYLOAD,"reason":reason,"lost_ids":ids})
    );
    Ok(())
}
pub(super) fn restore(dir: &Path, max: usize) -> Result<Mail> {
    history(dir, max)?;
    let limit = limits(max.max(2048));
    let path = dir.join(PAYLOAD);
    let bytes = read_bytes(&path, limit)?;
    let reason = if let Some(b) = &bytes {
        match serde_json::from_slice::<Value>(b) {
            Ok(v) => {
                if v["version"].as_u64().is_some_and(|n| n > 2) {
                    return Err("Unsupported correspondence version".into());
                }
                match decode(&v) {
                    Ok((m, _)) => return Ok(m),
                    Err(_) => "invalid checkpoint records; entire checkpoint dropped",
                }
            }
            Err(_) => "checkpoint corrupt",
        }
    } else if !dir.join("correspondence-index.json").exists() {
        return Ok(Mail::default());
    } else {
        "checkpoint missing"
    };
    let lost = super::checkpoint::read(&dir.join("correspondence-index.json"), limit)
        .ok()
        .flatten()
        .and_then(|v| {
            v["messages"]
                .as_array()?
                .iter()
                .map(identity)
                .collect::<Result<Vec<_>>>()
                .ok()
        })
        .unwrap_or_else(|| vec![json!({"id":null,"sender":null,"recipient":null,"created":null})]);
    record_loss(dir, max, reason, lost)?;
    if bytes.is_some() {
        quarantine(dir, PAYLOAD, "correspondence-corrupt")?;
    }
    Ok(Mail::default())
}
