//! Checkpoints use the same field sets as the Python broker. Only durable
//! correspondence is written; live events, claim tokens and diagnostics are private to the process.
use super::*;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use tempfile::NamedTempFile;

const ROUTE_MAX: usize = 4 * 1024 * 1024;
const MSG_FIELDS: &[&str] = &[
    "id",
    "conversation",
    "project",
    "sender",
    "recipient",
    "channel",
    "sender_channel",
    "body",
    "reply_to",
    "state",
    "created",
    "route",
    "return_route",
];
const MSG_OPTIONAL: &[&str] = &[
    "mcp_operation_send",
    "independent_reply",
    "auto_delivery",
    "reason",
    "codex_queue_accepted",
    "codex_queue_read",
    "codex_hook_offer_recorded",
    "codex_turn_id",
    "codex_error_notified",
    "codex_error_notice",
    "close_request",
    "dispatch_started_at",
    "acknowledged_at",
    "delivered_at",
    "completed_at",
    "retention_adopted_at",
    "reply_deadline_at",
    "last_reply_at",
    "one_way",
    "body_expired",
    "compacted_at",
    "lookup_expires_at",
    "body_ttl_anchor_at",
    "body_sha256",
    "body_chars",
    "body_bytes",
    "provider_retry",
    "wakes",
];
const ROUTE_FIELDS: &[&str] = &[
    "project",
    "name",
    "transport",
    "cwd",
    "session",
    "executable",
];
const CLOSE_FIELDS: &[&str] = &[
    "closing",
    "closing_native_scope",
    "closing_self_archive",
    "closing_self_archive_enqueued",
    "closing_reviewed_descendants",
    "closing_cascade_deferred",
    "closing_self_archive_requeued",
];
const CHANNEL_FIELDS: &[&str] = &[
    "project",
    "name",
    "owner",
    "description",
    "generation",
    "active",
    "route",
];
const INTENT_FIELDS: &[&str] = &[
    "project",
    "sender",
    "recipient",
    "channel",
    "sender_channel",
    "body",
    "key",
    "reply_to",
];

pub(super) fn secure_directory(path: &Path) -> Result<()> {
    let m = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    if m.is_dir() && m.uid() == unsafe { libc::getuid() } && m.mode() & 0o077 == 0 {
        Ok(())
    } else {
        Err("Routing state directory must be owner-private (0700)".into())
    }
}
pub(super) fn read_bytes(path: &Path, limit: usize) -> Result<Option<Vec<u8>>> {
    let f = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    let m = f.metadata().map_err(|e| e.to_string())?;
    if !m.is_file()
        || m.uid() != unsafe { libc::getuid() }
        || m.mode() & 0o077 != 0
        || m.len() > limit as u64
    {
        return Err(
            "Checkpoint must be an owner-private regular file within its size limit".into(),
        );
    }
    let mut bytes = Vec::new();
    f.take(limit.saturating_add(1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() > limit {
        return Err("Checkpoint exceeds size limit".into());
    }
    Ok(Some(bytes))
}
pub(super) fn read(path: &Path, limit: usize) -> Result<Option<Value>> {
    let Some(bytes) = read_bytes(path, limit)? else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| "Invalid checkpoint; refusing to overwrite it".into())
}
#[derive(Default, serde::Serialize)]
pub(super) struct SaveStages {
    validation_serialize: f64,
    manifest: WriteStages,
    payload: WriteStages,
}

#[derive(Default, serde::Serialize)]
struct WriteStages {
    write: f64,
    fsync: f64,
    fullfsync: f64,
    rename: f64,
    directory_sync: f64,
}

fn timed<T>(elapsed: &mut f64, work: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = work();
    *elapsed += start.elapsed().as_secs_f64();
    result
}

pub(super) fn thread_seconds() -> f64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts is writable and clock_gettime never retains its address.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) } == 0 {
        ts.tv_sec as f64 + ts.tv_nsec as f64 * 1e-9
    } else {
        0.
    }
}

fn encoded(v: &Value, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(v).map_err(|e| e.to_string())?;
    bytes.push(b'\n');
    if bytes.len() > limit {
        return Err("Checkpoint exceeds size limit".into());
    }
    Ok(bytes)
}
pub(super) fn write(path: &Path, v: &Value, limit: usize) -> Result<usize> {
    durable_write(path, &encoded(v, limit)?, &mut WriteStages::default())
}
fn durable_write(path: &Path, bytes: &[u8], stages: &mut WriteStages) -> Result<usize> {
    let dir = path.parent().ok_or("Missing state directory")?;
    let mut tmp = NamedTempFile::new_in(dir).map_err(|e| e.to_string())?;
    timed(&mut stages.write, || tmp.write_all(bytes)).map_err(|e| e.to_string())?;
    timed(&mut stages.fsync, || tmp.as_file().sync_all()).map_err(|e| e.to_string())?;
    timed(&mut stages.rename, || tmp.persist(path)).map_err(|e| e.error.to_string())?;
    timed(&mut stages.directory_sync, || {
        File::open(dir).and_then(|f| f.sync_all())
    })
    .map_err(|e| e.to_string())?;
    Ok(bytes.len())
}
fn keys(v: &Value, required: &[&str], allowed: &[&str]) -> Result<()> {
    if !v.as_object().is_some_and(|o| {
        required.iter().all(|k| o.contains_key(*k))
            && o.keys()
                .all(|k| required.contains(&k.as_str()) || allowed.contains(&k.as_str()))
    }) {
        return Err("Invalid or unsupported checkpoint record; refusing to overwrite it".into());
    }
    Ok(())
}
pub(super) fn validate_route(r: &Value, pinned: bool, endpoint: bool) -> Result<()> {
    let allowed = if pinned {
        &["channel", "generation"][..]
    } else if endpoint {
        CLOSE_FIELDS
    } else {
        &[]
    };
    keys(r, ROUTE_FIELDS, allowed)?;
    for k in ["project", "name"] {
        ident(req(r, k)?)?;
    }
    if !matches!(
        r["transport"].as_str(),
        Some("realtime" | "codex" | "agy" | "claude" | "claude-peer")
    ) || !Path::new(req(r, "cwd")?).is_absolute()
        || !r["executable"].is_null() && !r["executable"].is_string()
        || !(r["transport"] == "realtime" && r["session"].is_null()
            || r["session"].as_str().is_some_and(exact_uuid))
    {
        return Err("Invalid checkpoint route".into());
    }
    if pinned {
        ident(req(r, "channel")?)?;
        if r["generation"].as_u64().unwrap_or(0) < 1 {
            return Err("Invalid pinned generation".into());
        }
    }
    if let Some(c) = r.get("closing")
        && (!c.as_str().is_some_and(exact_uuid) || r["transport"] != "codex")
    {
        return Err("Invalid Codex close guard".into());
    }
    let closing = r.get("closing").is_some();
    if CLOSE_FIELDS[1..].iter().any(|k| r.get(*k).is_some()) && !closing {
        return Err("Invalid Codex close guard".into());
    }
    Ok(())
}
pub(super) fn load_routes(dir: &Path) -> Result<Routes> {
    secure_directory(dir)?;
    let mut saved = Routes::default();
    let Some(v) = read(&dir.join("routes.json"), ROUTE_MAX)? else {
        return Ok(saved);
    };
    if !v["version"].as_u64().is_some_and(|n| (1..=7).contains(&n)) {
        return Err("Unsupported routing snapshot".into());
    }
    let mut dropped = false;
    let mut verified = HashMap::new();
    for kind in ["endpoint", "channel"] {
        let field = if kind == "endpoint" {
            "endpoints"
        } else {
            "channels"
        };
        let mut seen = HashSet::new();
        for (i, item) in v[field]
            .as_array()
            .ok_or("Invalid routing snapshot")?
            .iter()
            .enumerate()
        {
            let closing = kind == "endpoint" && CLOSE_FIELDS.iter().any(|k| item.get(*k).is_some());
            let normalized = (|| -> Result<()> {
                let route = if kind == "endpoint" {
                    validate_route(item, false, true)?;
                    super::evidence::validate_guards(item, v["version"].as_u64().unwrap_or(0))?;
                    item
                } else {
                    keys(item, CHANNEL_FIELDS, &[])?;
                    let r = &item["route"];
                    validate_route(r, true, false)?;
                    let generation = item["generation"]
                        .as_u64()
                        .ok_or("Invalid channel generation")?;
                    if !item["active"].is_boolean()
                        || item["description"]
                            .as_str()
                            .is_none_or(|s| s.trim().is_empty())
                        || r["project"] != item["project"]
                        || r["channel"] != item["name"]
                        || r["name"] != item["owner"]
                        || r["generation"].as_u64().unwrap_or(0) > generation
                        || item["active"] == true && r["generation"] != generation
                    {
                        return Err("Invalid channel record".into());
                    }
                    r
                };
                let key = (
                    req(item, "project")?.to_owned(),
                    req(item, "name")?.to_owned(),
                );
                if !seen.insert(key.clone()) {
                    return Err("Duplicate routing key".into());
                }
                if !closing {
                    let identity = select(route, ROUTE_FIELDS).to_string();
                    let verification = verified
                        .entry(identity)
                        .or_insert_with(|| super::restore::verify(route));
                    match verification {
                        Ok(Some(note)) => eprintln!(
                            "{}",
                            json!({"routing_retain":kind,"index":i,"project":key.0,"name":key.1,"reason":note})
                        ),
                        Ok(None) => {}
                        Err(e) => return Err(e.clone()),
                    }
                }
                if kind == "endpoint" {
                    saved.initialized.insert(key);
                    saved.endpoints.push(item.clone());
                } else {
                    saved.channels.push(item.clone());
                }
                Ok(())
            })();
            if let Err(reason) = normalized {
                if closing {
                    return Err("Invalid closing endpoint; refusing to discard its guard".into());
                }
                dropped = true;
                eprintln!("{}", json!({"routing_drop":kind,"index":i,"reason":reason}));
            }
        }
    }
    if dropped {
        save_routes(dir, &saved)?;
    }
    Ok(saved)
}
// Unlike startup restore, this preflight must never repair or drop a route.
pub(super) fn confirm_routes(dir: &Path, live: &Routes) -> Result<()> {
    secure_directory(dir)?;
    match read(&dir.join("routes.json"), ROUTE_MAX)? {
        Some(v)
            if v["version"].as_u64().is_some_and(|n| (1..=7).contains(&n))
                && v["endpoints"].as_array() == Some(&live.endpoints)
                && v["channels"].as_array() == Some(&live.channels) =>
        {
            Ok(())
        }
        // A new broker creates the lock before the first route is written.
        None if live == &Routes::default() && dir.join("routes.lock").is_file() => Ok(()),
        _ => Err("Routing snapshot is missing or differs from live routes".into()),
    }
}

pub(super) fn save_routes(dir: &Path, r: &Routes) -> Result<()> {
    let version = r
        .endpoints
        .iter()
        .flat_map(|e| {
            CLOSE_FIELDS
                .iter()
                .enumerate()
                .filter_map(|(idx, k)| e.get(*k).map(|_| [2, 3, 4, 5, 6, 6, 7][idx]))
        })
        .max()
        .unwrap_or(1);
    write(
        &dir.join("routes.json"),
        &json!({"version":version,"endpoints":r.endpoints,"channels":r.channels}),
        ROUTE_MAX,
    )?;
    Ok(())
}

fn persisted(m: &Value) -> Result<Value> {
    let mut result = select(m, MSG_FIELDS);
    for k in MSG_OPTIONAL {
        if let Some(v) = m.get(*k)
            && (*k != "auto_delivery" || *v == "ready" && m["state"] == "pending")
        {
            result[*k] = v.clone();
        }
    }
    if result.get("wakes").is_some() {
        let valid = super::evidence::restore_wakes(&result["wakes"]);
        if valid.is_empty() {
            remove(&mut result, "wakes");
        } else {
            result["wakes"] = json!(valid);
        }
    }
    result["note"] = Value::Null;
    result["events"] = json!([]);
    Ok(result)
}
pub(super) fn limits(max: usize) -> usize {
    max.saturating_mul(1 << 20)
        .saturating_add((16 + 8 + 128) << 20)
}
fn encode_mail(mail: &Mail, max: usize) -> Result<(Vec<u8>, Vec<u8>)> {
    let rows = mail
        .messages
        .values()
        .map(persisted)
        .collect::<Result<Vec<_>>>()?;
    let compact = mail
        .compact
        .values()
        .map(persisted)
        .collect::<Result<Vec<_>>>()?;
    let idx: Vec<_> = rows
        .iter()
        .map(|m| select(m, &["id", "sender", "recipient", "created"]))
        .collect();
    let keys: Vec<_> = mail
        .keys
        .iter()
        .map(|(k, v)| json!([k, v[0], v[1]]))
        .collect();
    let extended = !compact.is_empty()
        || rows
            .iter()
            .any(|m| m.get("one_way").is_some() || m.get("reply_deadline_at").is_some())
        || keys.iter().any(|r| {
            r[1].as_object()
                .is_none_or(|obj| obj.len() != INTENT_FIELDS.len())
        });
    let v = json!({"version":if extended{2}else{1},"messages":rows,"compact":compact,"keys":keys,"receipts":mail.receipts,"snapshots":mail.snapshots});
    let limit = limits(max.max(rows.len()));
    Ok((
        encoded(&json!({"version":1,"messages":idx}), limit)?,
        encoded(&v, limit)?,
    ))
}
pub(super) fn save_mail(
    dir: &Path,
    mail: &Mail,
    max: usize,
    stages: &mut SaveStages,
) -> Result<usize> {
    let (manifest, payload) = timed(&mut stages.validation_serialize, || encode_mail(mail, max))?;
    let path = dir.join("correspondence.json");
    let index = dir.join("correspondence-index.json");
    if path.exists() {
        durable_write(&index, &manifest, &mut stages.manifest)?;
        durable_write(&path, &payload, &mut stages.payload)
    } else {
        let n = durable_write(&path, &payload, &mut stages.payload)?;
        durable_write(&index, &manifest, &mut stages.manifest)?;
        Ok(n)
    }
}
pub(super) fn load_mail(dir: &Path, max: usize) -> Result<Mail> {
    super::loss::restore(dir, max)
}
pub(super) fn read_mail(dir: &Path, max: usize) -> Result<Option<(Mail, u64)>> {
    let Some(v) = read(&dir.join("correspondence.json"), limits(max.max(2048)))? else {
        return Ok(None);
    };
    decode(&v).map(Some)
}
pub(super) fn decode(v: &Value) -> Result<(Mail, u64)> {
    let version = v["version"]
        .as_u64()
        .filter(|i| matches!(i, 1 | 2))
        .ok_or("Unsupported correspondence version")?;
    if !v["receipts"].is_array() || !v["snapshots"].is_object() {
        return Err("Invalid correspondence checkpoint".into());
    }
    super::inbox::validate_saved(&v["receipts"], &v["snapshots"])?;
    // Old instance-bound receipts and signed cursors cannot address this broker.
    let mut mail = Mail::default();
    let mut known = HashSet::new();
    for field in ["messages", "compact"] {
        let empty = Vec::new();
        let list = if field == "compact" && v.get(field).is_none() {
            &empty
        } else {
            v[field].as_array().ok_or("Invalid correspondence list")?
        };
        if field == "compact" && (list.len() > 8192 || version == 1 && !list.is_empty()) {
            return Err("Invalid compact correspondence".into());
        }
        for m in list {
            super::evidence::validate_message(m, field == "compact")?;
            if !MSG_FIELDS.iter().all(|k| m.get(*k).is_some()) {
                return Err("Missing message fields".into());
            }
            let body = req(m, "body")?;
            let id = req(m, "id")?;
            if !known.insert(id.to_owned())
                || !exact_uuid(id)
                || !exact_uuid(req(m, "conversation")?)
                || !m["reply_to"].is_null() && !m["reply_to"].as_str().is_some_and(exact_uuid)
                || !matches!(
                    m["state"].as_str(),
                    Some(
                        "pending"
                            | "dispatching"
                            | "submitted"
                            | "received"
                            | "in_progress"
                            | "uncertain"
                            | "done"
                            | "answered"
                            | "failed"
                    )
                )
                || !m["created"].is_string()
                || field == "messages"
                    && (body.is_empty() || body.len() > 32768 || m["body_expired"] == true)
                || field == "compact" && (!body.is_empty() || m["body_expired"] != true)
            {
                return Err("Invalid correspondence record".into());
            }
            if version == 1 && (m.get("one_way").is_some() || m.get("reply_deadline_at").is_some())
            {
                return Err("Invalid correspondence version".into());
            }
            for k in ["route", "return_route"] {
                validate_route(&m[k], m[k].get("channel").is_some(), false)?;
            }
            if m["route"]["name"] != m["recipient"]
                || m["route"]["project"] != m["project"]
                || m["return_route"]["name"] != m["sender"]
            {
                return Err("Inconsistent correspondence route".into());
            }
            // Refuse snapshots from unfamiliar implementations before changing any durable field.
            let mut allow = MSG_OPTIONAL.to_vec();
            allow.extend(["note", "events"]);
            keys(m, MSG_FIELDS, &allow)?;
            let m = persisted(m)?;
            if field == "compact" {
                mail.compact.insert(id.into(), m);
            } else {
                mail.messages.insert(id.into(), m);
            }
        }
    }
    for row in v["keys"].as_array().ok_or("Invalid idempotency records")? {
        let arr = row
            .as_array()
            .filter(|a| a.len() == 3)
            .ok_or("Invalid idempotency record")?;
        let k = arr[0]
            .as_str()
            .filter(|s| !s.is_empty() && s.chars().count() <= 256)
            .ok_or("Invalid idempotency key")?;
        let id = arr[2].as_str().ok_or("Invalid message id")?;
        let intent = &arr[1];
        if !known.contains(id) || mail.keys.contains_key(k) {
            return Err("Invalid idempotency binding".into());
        }
        if mail.compact.contains_key(id) {
            keys(intent, &["fingerprint"], &[])?;
            if !intent["fingerprint"]
                .as_str()
                .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                return Err("Invalid fingerprint".into());
            }
        } else {
            keys(
                intent,
                INTENT_FIELDS,
                &["one_way", "reply_deadline_seconds"],
            )?;
            if intent.get("one_way").is_some_and(|b| !b.is_boolean())
                || intent.get("reply_deadline_seconds").is_some_and(|s| {
                    !s.is_null() && !s.as_f64().is_some_and(|n| n > 0. && n <= 604800.)
                })
                || version == 1
                    && intent
                        .as_object()
                        .is_none_or(|r| r.len() != INTENT_FIELDS.len())
                || intent["key"] != k
                || !INTENT_FIELDS
                    .iter()
                    .all(|f| intent[*f].is_null() || intent[*f].is_string())
            {
                return Err("Invalid idempotency intent".into());
            }
        }
        mail.keys.insert(k.into(), json!([intent, id]));
    }
    Ok((mail, version))
}
