use super::correspondence::valid_turn_id;
use super::*;

fn hex_hash(v: &Value) -> bool {
    v.as_str().is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}
fn valid_time(v: &Value) -> bool {
    v.as_f64().is_some_and(|v| v.is_finite() && v > 0.)
}
pub(super) fn validate_guards(route: &Value, version: u64) -> Result<()> {
    for (field, required) in [
        ("closing", 2),
        ("closing_native_scope", 3),
        ("closing_self_archive", 4),
        ("closing_self_archive_enqueued", 5),
        ("closing_reviewed_descendants", 6),
        ("closing_cascade_deferred", 6),
        ("closing_self_archive_requeued", 7),
    ] {
        if route.get(field).is_some() && version < required {
            return Err("Unsupported Codex close snapshot".into());
        }
    }
    if route.get("closing_native_scope").is_some()
        && (route.get("closing").is_none() || !hex_hash(&route["closing_native_scope"]))
    {
        return Err("Invalid Codex native close guard".into());
    }
    for (field, requires) in [
        ("closing_self_archive", "closing_native_scope"),
        ("closing_self_archive_enqueued", "closing_self_archive"),
        ("closing_self_archive_requeued", "closing_self_archive"),
    ] {
        if route.get(field).is_some() && (route[field] != true || route.get(requires).is_none()) {
            return Err("Invalid Codex self-archive guard".into());
        }
    }
    if route.get("closing_reviewed_descendants").is_some()
        || route.get("closing_cascade_deferred").is_some()
    {
        if route["closing_self_archive"] != true {
            return Err("Invalid Codex self-archive subtree guard".into());
        }
        let ids = |key: &str| -> Result<Vec<&str>> {
            let ids: Vec<_> = route[key]
                .as_array()
                .ok_or("Invalid descendant list")?
                .iter()
                .map(|v| {
                    v.as_str()
                        .filter(|id| {
                            exact_uuid(id) && *id != route["session"].as_str().unwrap_or("")
                        })
                        .ok_or("Invalid descendant UUID")
                })
                .collect::<std::result::Result<_, _>>()?;
            if !ids.windows(2).all(|w| w[0] < w[1]) {
                return Err("Invalid descendant list order".into());
            }
            Ok(ids)
        };
        let reviewed = ids("closing_reviewed_descendants")?;
        if !ids("closing_cascade_deferred")?
            .iter()
            .all(|id| reviewed.binary_search(id).is_ok())
        {
            return Err("Unreviewed deferred descendant".into());
        }
    }
    Ok(())
}
pub(super) fn validate_message(m: &Value, compact: bool) -> Result<()> {
    let codex = m["route"]["transport"] == "codex";
    let accepted = matches!(
        m["state"].as_str(),
        Some("submitted" | "received" | "in_progress" | "answered" | "done")
    );
    if m.get("mcp_operation_send").is_some()
        && (!m["mcp_operation_send"].is_boolean() || !m["reply_to"].is_null())
        || m.get("independent_reply").is_some()
            && (m["independent_reply"] != true || m["reply_to"].is_null())
    {
        return Err("Invalid scoped message marker".into());
    }
    if m.get("reason").is_some() && (!codex || m["reason"] != "archived" || m["state"] != "failed")
        || m.get("codex_queue_accepted").is_some()
            && (!codex || !accepted || m["codex_queue_accepted"] != true)
        || m.get("codex_queue_read").is_some()
            && (!codex
                || m.get("close_request").is_some()
                || m["state"] == "pending"
                || !matches!(m["codex_queue_read"].as_str(), Some("ready" | "retrieved")))
        || m.get("codex_turn_id").is_some()
            && (!codex || !accepted || !m["codex_turn_id"].as_str().is_some_and(valid_turn_id))
        || m.get("codex_hook_offer_recorded").is_some()
            && (!codex
                || m["codex_hook_offer_recorded"] != true
                || m.get("close_request").is_some())
        || m.get("codex_error_notified").is_some() && (!codex || m["codex_error_notified"] != true)
        || m.get("codex_error_notice").is_some()
            && (m["return_route"]["transport"] != "codex"
                || m["one_way"] != true
                || !matches!(m["codex_error_notice"].as_str(), Some("new" | "attempted")))
    {
        return Err("Invalid delivery checkpoint marker".into());
    }
    if let Some(guard) = m.get("close_request") {
        if guard.as_object().is_none_or(|o| o.len() != 2)
            || !guard["close_id"].as_str().is_some_and(exact_uuid)
            || guard["target"]["transport"] != "codex"
            || !codex
            || m["return_route"]["transport"] != "realtime"
            || !m["reply_to"].is_null()
        {
            return Err("Invalid close request".into());
        }
        super::checkpoint::validate_route(&guard["target"], false, false)?;
    }
    if m.get("dispatch_started_at").is_some() && timestamp(&m["dispatch_started_at"]).is_none()
        || m.get("acknowledged_at").is_some() && !m["acknowledged_at"].is_string()
    {
        return Err("Invalid dispatch or acknowledgement timestamp".into());
    }
    for key in [
        "delivered_at",
        "completed_at",
        "retention_adopted_at",
        "reply_deadline_at",
        "last_reply_at",
    ] {
        if m.get(key).is_some() && !valid_time(&m[key]) {
            return Err("Invalid retention timestamp".into());
        }
    }
    if m.get("one_way").is_some() && !m["one_way"].is_boolean()
        || m["one_way"] == true
            && (m.get("reply_deadline_at").is_some() || !m["reply_to"].is_null())
    {
        return Err("Invalid one-way intent".into());
    }
    if compact {
        let integer_in_body_range =
            |k: &str| m[k].as_u64().is_some_and(|n| (1..=32768).contains(&n));
        let t = m["compacted_at"]
            .as_f64()
            .filter(|t| *t > 0.)
            .ok_or("Invalid compaction timestamp")?;
        let anchor = m["body_ttl_anchor_at"]
            .as_f64()
            .filter(|t| *t > 0.)
            .ok_or("Invalid compaction anchor")?;
        let delivered = matches!(m["state"].as_str(), Some("received" | "submitted"));
        let one = m["one_way"] == true
            && (m["state"] == "received" || m["state"] == "submitted" && pushed(&m["route"]));
        let expired = delivered
            && m["reply_deadline_at"]
                .as_f64()
                .zip(m["delivered_at"].as_f64())
                .is_some_and(|(d, t0)| t >= d.max(t0) + 86400.0);
        if m["lookup_expires_at"].as_f64() != Some(t + 604800.)
            || t < anchor + 86400.
            || !hex_hash(&m["body_sha256"])
            || !integer_in_body_range("body_chars")
            || !integer_in_body_range("body_bytes")
            || (!matches!(m["state"].as_str(), Some("answered" | "done")) && !one && !expired)
        {
            return Err("Invalid or unsafe compact correspondence".into());
        }
    } else if m.get("body_ttl_anchor_at").is_some() {
        return Err("Compaction anchor on a full message".into());
    }
    if let Some(retry) = m.get("provider_retry") {
        validate_retry(retry)?;
    }
    Ok(())
}
pub(super) fn validate_retry(c: &Value) -> Result<()> {
    let fields = [
        "version",
        "status",
        "attempts",
        "backoff",
        "cap",
        "turn_id",
        "fingerprint",
        "kind",
        "failed_at",
        "source_message_id",
        "next_at",
        "reservation_id",
        "event_id",
    ];
    let valid = c
        .as_object()
        .is_some_and(|m| m.len() == fields.len() && fields.iter().all(|k| m.contains_key(*k)))
        && c["version"] == 1
        && matches!(
            c["status"].as_str(),
            Some(
                "waiting"
                    | "reserved"
                    | "accepted"
                    | "unsafe"
                    | "uncertain"
                    | "exhausted"
                    | "recovered"
            )
        )
        && c["backoff"]
            .as_array()
            .is_some_and(|v| !v.is_empty() && v.iter().all(|t| t.as_u64().is_some_and(|n| n > 0)))
        && c["cap"]
            .as_u64()
            .zip(c["attempts"].as_u64())
            .is_some_and(|(cap, n)| cap >= 1 && n <= cap)
        && c["kind"].as_str().is_some_and(|s| {
            s.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                && s.len() <= 128
                && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
        && c["turn_id"].as_str().is_some_and(|s| {
            !s.is_empty() && s.chars().count() <= 256 && !s.chars().any(char::is_whitespace)
        })
        && hex_hash(&c["fingerprint"])
        && ["source_message_id", "reservation_id", "event_id"]
            .iter()
            .all(|k| c[*k].is_null() || c[*k].as_str().is_some_and(exact_uuid))
        && (c["next_at"].is_null() || c["next_at"].as_f64().is_some_and(|t| t >= 0.))
        && (c["failed_at"].is_null()
            || c["failed_at"]
                .as_str()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .is_some_and(|dt| dt.offset().local_minus_utc() == 0))
        && (c["status"] != "reserved"
            || !c["reservation_id"].is_null() && !c["event_id"].is_null());
    if valid {
        Ok(())
    } else {
        Err("Invalid provider retry checkpoint".into())
    }
}

const WAKE_STATES: &[&str] = &[
    "woken",
    "already-live",
    "unsupported",
    "failed",
    "uncertain",
];
const WAKE_CODES: &[&str] = &[
    "woken",
    "already_live",
    "inbox_off",
    "live_unreachable",
    "ide_host",
    "no_desktop_session",
    "ambiguous_desktop_session",
    "archived",
    "scheduled_task",
    "budget_spent",
    "opener_failed",
    "opener_error",
    "record_timeout",
    "inbox_timeout",
    "host_mismatch",
    "unknown",
];
pub(super) fn wake(raw: &Value, attempt: u64) -> Option<Value> {
    let state = raw["state"].as_str().filter(|s| WAKE_STATES.contains(s))?;
    let code = raw["code"]
        .as_str()
        .filter(|s| WAKE_CODES.contains(s))
        .unwrap_or("unknown");
    let elapsed = raw["elapsed"]
        .as_f64()
        .filter(|t| (0.0..=86400.).contains(t));
    let at = raw["at"]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 40);
    Some(
        json!({"state":state,"code":code,"elapsed":elapsed,"at":at,"source":"push","attempt":attempt}),
    )
}
pub(super) fn restore_wakes(raw: &Value) -> Vec<Value> {
    let Some(wakes) = raw.as_array() else {
        return Vec::new();
    };
    wakes
        .iter()
        .skip(wakes.len().saturating_sub(10))
        .filter_map(|w| {
            if w.as_object()?.len() != 6
                || w["source"] != "push"
                || !WAKE_CODES.contains(&w["code"].as_str()?)
            {
                return None;
            }
            let attempt = w["attempt"]
                .as_u64()
                .filter(|n| (1..=1_000_000).contains(n))?;
            let normalized = wake(w, attempt)?;
            if normalized["elapsed"].is_null() != w["elapsed"].is_null()
                || normalized["at"] != w["at"]
            {
                None
            } else {
                Some(normalized)
            }
        })
        .collect()
}
