use super::*;
use fs2::FileExt;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
};
pub(super) const SAMPLE: &[&str] = &[
    "observed_at",
    "provider",
    "limit_id",
    "slot",
    "used_percent",
    "window_mins",
    "resets_at",
    "allowed",
    "reset_credits",
    "source",
    "status",
    "reason",
];
pub(super) const EVENT: &[&str] = &[
    "provider",
    "limit_id",
    "slot",
    "kind",
    "source",
    "window_start",
    "window_end",
    "used_before",
    "used_after",
    "resets_at_before",
    "resets_at_after",
    "note",
];
const ANN: &[&str] = &["at", "source", "note"];
pub(super) const CLAUDE_REPORT: &str = "claude desktop get_usage (session report)";
pub(super) fn selected(item: &Value, fields: &[&str]) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|key| (key.to_string(), item[*key].clone()))
            .collect(),
    )
}
pub(super) fn utc(s: f64) -> Value {
    let Some(t) = chrono::DateTime::from_timestamp_micros((s * 1e6).round() as i64) else {
        return Value::Null;
    };
    let fmt = if t.timestamp_subsec_micros() == 0 {
        chrono::SecondsFormat::Secs
    } else {
        chrono::SecondsFormat::Micros
    };
    json!(t.to_rfc3339_opts(fmt, false))
}
pub(super) fn load(path: &Path, provider: &str, fields: &[&str], key: &str) -> Result<Vec<Value>> {
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(e.to_string()),
    };
    let meta = file.metadata().map_err(|e| e.to_string())?;
    if !meta.is_file() || meta.uid() != unsafe { libc::getuid() } || meta.mode() & 0o077 != 0 {
        return Err("Usage history must be an owner-private regular file".into());
    }
    let mut records = vec![];
    for line in BufReader::new(file).lines() {
        let line = line.map_err(|e| e.to_string())?;
        let Some(item) = serde_json::from_str::<Value>(&line)
            .ok()
            .filter(|r| r.is_object() && time(&r[key]).is_some())
        else {
            eprintln!(
                "{}",
                json!({"usage_drop":provider,"reason":"invalid history line"})
            );
            continue;
        };
        let mut row = selected(&item, fields);
        if provider == "claude" && fields == SAMPLE {
            row["account"] = item["account"].clone();
        }
        records.push(row);
    }
    Ok(records)
}
fn lock(dir: &Path) -> Result<File> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(|e| e.to_string())?;
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(dir)
        .map_err(|e| e.to_string())?;
    let m = f.metadata().map_err(|e| e.to_string())?;
    if m.uid() != unsafe { libc::getuid() } || m.mode() & 0o077 != 0 {
        return Err("Usage state directory must be owner-private (0700)".into());
    }
    FileExt::lock_exclusive(&f).map_err(|e| e.to_string())?;
    Ok(f)
}
fn save(path: &Path, rows: &[Value], key: &str, now: f64, days: f64, cap: usize) -> Result<()> {
    let mut bytes = 0;
    let mut lines = std::collections::VecDeque::new();
    for r in rows
        .iter()
        .filter(|r| time(&r[key]).is_some_and(|t| t >= now - days * 86400.))
    {
        let line = format!("{r}\n");
        bytes += line.len();
        lines.push_back(line);
        while bytes > cap {
            bytes -= lines.pop_front().unwrap().len();
        }
    }
    let mut tmp = tempfile::NamedTempFile::new_in(path.parent().ok_or("Missing parent directory")?)
        .map_err(|e| e.to_string())?;
    for line in lines {
        tmp.write_all(line.as_bytes()).map_err(|e| e.to_string())?;
    }
    tmp.as_file().sync_all().map_err(|e| e.to_string())?;
    tmp.persist(path).map_err(|e| e.to_string())?;
    Ok(())
}
pub(super) fn announcements(dir: &Path) -> Result<Vec<Value>> {
    let rows = load(&dir.join("codex-announcements.jsonl"), "codex", ANN, "at")?;
    Ok(rows.iter().map(|r|json!({"provider":"codex","limit_id":null,"slot":null,"kind":"early","source":"announcement","window_start":r["at"],"window_end":r["at"],"used_before":null,"used_after":null,"resets_at_before":null,"resets_at_after":null,"note":r["note"]})).collect())
}
pub(super) fn seed(dir: &Path, input: &Path, now: f64) -> Result<Value> {
    let content = fs::read_to_string(wire::expand_home(input)).map_err(|e| e.to_string())?;
    let mut added = Vec::new();
    for (n, line) in content
        .lines()
        .enumerate()
        .filter(|(_, s)| !s.trim().is_empty())
    {
        let row: Value = serde_json::from_str(line)
            .map_err(|_| format!("announcement line {}: needs an ISO 8601 \"at\"", n + 1))?;
        let at = time(&row["at"]).ok_or_else(|| {
            format!(
                "announcement line {}: \"at\" needs an ISO 8601 time with a UTC offset",
                n + 1
            )
        })?;
        if row.get("source").is_some_and(|s| s != "announcement") {
            return Err(format!(
                "announcement line {}: source must be \"announcement\"",
                n + 1
            ));
        }
        added.push(json!({"at":utc(at),"source":"announcement","note":row["note"].as_str()}));
    }
    let _lock = lock(dir)?;
    let path = dir.join("codex-announcements.jsonl");
    let mut rows = load(&path, "codex", ANN, "at")?;
    let mut seen: HashSet<String> = rows.iter().map(|r| text(&r["at"]).to_owned()).collect();
    added.retain(|r| seen.insert(text(&r["at"]).into()));
    let kept = added.len();
    if kept > 0 {
        rows.append(&mut added);
        rows.sort_by(|a, b| text(&a["at"]).cmp(text(&b["at"])));
        save(&path, &rows, "at", now, 365., 1024 * 1024)?;
    }
    Ok(json!({"added":kept,"total":load(&path,"codex",ANN,"at")?.len(),"path":path}))
}
pub(super) fn report_account(option: &str, session: Option<&str>) -> Result<String> {
    let caller = std::env::var("CLAUDE_CODE_SESSION_ID").unwrap_or_default();
    if caller.is_empty() {
        return Err(format!(
            "{option} is accepted only from a Claude Code session (CLAUDE_CODE_SESSION_ID unset)"
        ));
    }
    if session.is_some_and(|id| id != caller) {
        return Err("Claude Code statusLine belongs to a different session".into());
    }
    let account = ["CLAUDE_CODE_ACCOUNT_UUID", "CLAUDE_CODE_ORGANIZATION_UUID"]
        .iter()
        .find_map(|k| std::env::var(k).ok().filter(|s| !s.is_empty()))
        .ok_or(
            "the session environment names no Claude organization or account; nothing recorded",
        )?;
    let key = hex::encode(Sha256::digest(
        format!("agent-bridge usage account v1\0{account}").as_bytes(),
    ));
    Ok(key[..16].to_owned())
}
pub(super) fn report(dir: &Path, file: &Path, now: f64) -> Result<Value> {
    let account = report_account("--report-claude", None)?;
    let mut source = String::new();
    if file == Path::new("-") {
        std::io::stdin()
            .read_to_string(&mut source)
            .map_err(|e| e.to_string())?;
    } else {
        source = fs::read_to_string(file).map_err(|e| e.to_string())?;
    }
    let report: Value =
        serde_json::from_str(&source).map_err(|_| "--report-claude takes a JSON get_usage plan")?;
    let plan = report
        .get("plan")
        .filter(|p| p.is_object())
        .unwrap_or(&report);
    if plan["status"] != "ok" {
        return Err("get_usage status is not \"ok\"; nothing recorded".into());
    }
    let mut new = vec![];
    let mut seen = HashSet::new();
    for (i, w) in plan["windows"]
        .as_array()
        .ok_or("get_usage plan has no windows list")?
        .iter()
        .enumerate()
    {
        let label = w["label"]
            .as_str()
            .ok_or_else(|| format!("window {i} has no label"))?;
        let (slot, mins) = match label {
            "5-hour limit" => ("primary".to_string(), 300),
            "Weekly · all models" => ("secondary".into(), 10080),
            l => match l
                .strip_prefix("Weekly · ")
                .filter(|v| !v.is_empty() && v.trim() == *v)
            {
                Some(name) => (format!("weekly:{name}"), 10080),
                None => continue,
            },
        };
        if !seen.insert(slot.clone()) {
            return Err(format!("window {i}: label repeats an earlier window"));
        }
        let used = w["percentUsed"]
            .as_f64()
            .filter(|v| (0.0..=100.).contains(v))
            .ok_or_else(|| format!("window {i}: percentUsed must be a number from 0 to 100"))?;
        let reset = if w["resetsAt"].is_null() {
            None
        } else {
            Some(
                time(&w["resetsAt"])
                    .ok_or_else(|| format!("window {i}: resetsAt must be an ISO 8601 time"))?,
            )
        };
        new.push(json!({"observed_at":utc(now),"provider":"claude","limit_id":"session","slot":slot,"used_percent":used,"window_mins":mins,"resets_at":reset.map(utc),"allowed":null,"reset_credits":null,"source":CLAUDE_REPORT,"status":if reset.is_some_and(|r|r<=now){"stale"}else{"ok"},"reason":null,"account":account}));
    }
    if new.is_empty() {
        return Err("get_usage plan has no known window".into());
    }
    let _lock = lock(dir)?;
    let path = dir.join("claude.jsonl");
    let mut rows = load(&path, "claude", SAMPLE, "observed_at")?;
    rows.extend(new.iter().cloned());
    save(&path, &rows, "observed_at", now, 30., 5 * 1024 * 1024)?;
    let eventpath = dir.join("claude-events.jsonl");
    let mut events = load(&eventpath, "claude", EVENT, "window_end")?;
    let old = events.len();
    events = super::analytics::merge_events(events, &rows, "claude");
    if old != events.len() {
        save(&eventpath, &events, "window_end", now, 365., 1024 * 1024)?;
    }
    Ok(
        json!({"recorded":new.len(),"observed_at":utc(now),"source":CLAUDE_REPORT,"windows":new.iter().map(|r|selected(r,&["limit_id","slot","used_percent","resets_at"])).collect::<Vec<_>>()}),
    )
}

pub(super) fn append(dir: &Path, provider: &str, new: &[Value], now: f64) -> Result<()> {
    let _lock = lock(dir)?;
    let path = dir.join(format!("{provider}.jsonl"));
    let mut records = load(&path, provider, SAMPLE, "observed_at")?;
    let old = records.len();
    let mut switches = std::collections::HashMap::new();
    if provider == "claude" {
        // A statusLine event may contain just one window. Its last sample can
        // predate a switch to another account reported on a different window.
        let latest = super::analytics::latest_claude_report(&records);
        for row in new {
            let bucket = (text(&row["limit_id"]), text(&row["slot"]));
            let prev = records
                .iter()
                .rev()
                .find(|r| r["limit_id"] == row["limit_id"] && r["slot"] == row["slot"]);
            if prev.is_some_and(|p| p["account"] != row["account"])
                || (row["source"] == statusline::SOURCE
                    && latest.is_some_and(|p| p["account"] != row["account"]))
            {
                let t = time(&row["observed_at"]).ok_or("Invalid observation time")?;
                let entry = switches.entry(bucket).or_insert(t);
                *entry = entry.max(t);
            }
        }
    }
    for row in new {
        let previous = records.iter().rev().find(|r| {
            ["limit_id", "slot", "account"]
                .iter()
                .all(|k| r[*k] == row[*k])
        });
        let t = time(&row["observed_at"]).ok_or("Invalid observation time")?;
        let switch = switches.get(&(text(&row["limit_id"]), text(&row["slot"]))) == Some(&t);
        if let Some(prev) = previous
            && !switch
        {
            let older = time(&prev["observed_at"]).ok_or("Invalid historical time")?;
            if provider == "claude" && t <= older {
                continue;
            }
            let a = time(&row["resets_at"]);
            let b = time(&prev["resets_at"]);
            let same = if let Some((a, b)) = a.zip(b) {
                (a - b).abs() <= 60.
            } else {
                a == b
            };
            if same
                && [
                    "used_percent",
                    "window_mins",
                    "allowed",
                    "reset_credits",
                    "status",
                ]
                .iter()
                .all(|k| row[*k] == prev[*k])
                && row["source"] != CLAUDE_REPORT
                && now - older < 3600.
            {
                continue;
            }
        }
        records.push(row.clone());
    }
    if records.len() != old
        || records
            .iter()
            .any(|r| time(&r["observed_at"]).is_some_and(|t| t < now - 30. * 86400.))
    {
        save(&path, &records, "observed_at", now, 30., 5 * 1024 * 1024)?;
        let file = dir.join(format!("{provider}-events.jsonl"));
        let events = load(&file, provider, EVENT, "window_end")?;
        let count = events.len();
        let events = super::analytics::merge_events(events, &records, provider);
        if count != events.len() {
            save(&file, &events, "window_end", now, 365., 1024 * 1024)?;
        }
    }
    Ok(())
}
