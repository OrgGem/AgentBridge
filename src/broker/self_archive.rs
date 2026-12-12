//! A verified receipt confirms only queuing. Native proof is required even if
//! the queue accepted the instruction and Desktop opened the requested root.
use super::{Result, Shared, State};
use crate::adapters::{ArchiveQueue, DesktopQueue, QueueSubmission};
use crate::cli::archive;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

fn finish_request(route: &Value) -> Value {
    json!({"project":route["project"], "name":route["name"], "session":route["session"], "close_id":route["closing"]})
}

/// Preflight, final protection checks and queue admission are serialized with
/// route changes. No client-supplied text or executable reaches the queue.
fn admit(
    state: &mut State,
    request: &Value,
    queue: &impl ArchiveQueue,
    deadline: Instant,
) -> Result<Value> {
    if crate::admin::policy::load(&state.directory)?["codex_self_archive"] == false {
        return Err("Codex self-archive is disabled by owner policy".into());
    }
    let retry = request["op"] == "close-requeue-self-archive";
    let mut route = if retry {
        let route = state.closing_for_finish(request)?;
        if route["closing_self_archive"] != true
            || route["closing_self_archive_enqueued"] == true
            || route["closing_self_archive_requeued"] == true
        {
            return Err(
                "Only an unconfirmed self-archive may be requeued once. Use ordinary --finish"
                    .into(),
            );
        }
        route
    } else {
        state.reserve_close(request, true)?["route"].clone()
    };
    let ready = (|| -> Result<()> {
        queue.check(&route, deadline)?;
        let descendants = archive::check_quiescence(&route, deadline)?;
        state.check_protected(&route, &descendants)?;
        if Instant::now() >= deadline {
            return Err("Codex self-archive deadline expired before queue submission. Retry with --timeout 120".into());
        }
        Ok(())
    })();
    if let Err(reason) = ready {
        if retry {
            return Err(reason);
        }
        // A concurrent native archive can make the preflight fail. It is
        // safe to retire only after repeating the full proof under this lock.
        if let Ok(report) = archive::self_archive_readback(&route)
            && report["complete"] == true
        {
            return state.finish_self_archive_readback(
                &finish_request(&route),
                &route,
                Some(&report),
            );
        }
        return state.queue_outcome(&route, &reason, true);
    }
    if retry {
        // Persist the single explicit operator override before launching.
        route["closing_self_archive_requeued"] = json!(true);
        state.save_closing(&route)?;
    }
    let sid = route["session"].as_str().ok_or("Missing Codex session")?;
    match queue.submit(sid, deadline) {
        QueueSubmission::Accepted => {
            let mut confirmed = route.clone();
            confirmed["closing_self_archive_enqueued"] = json!(true);
            if state.save_closing(&confirmed).is_ok() {
                return Ok(confirmed);
            }
        }
        QueueSubmission::Refused(reason) => {
            if retry {
                return Err(format!("{reason}. Closing route kept."));
            }
            return state.queue_outcome(&route, &reason, true);
        }
        QueueSubmission::Uncertain => {}
    }
    state.queue_outcome(&route, "queue_acceptance_uncertain", false)
}

pub(super) fn start(shared: &Shared, request: &Value, queue: &impl ArchiveQueue) -> Result<Value> {
    let timeout = request
        .get("timeout")
        .map_or(Some(120.), Value::as_f64)
        .filter(|t| *t > 0. && *t <= 600.)
        .ok_or("Timeout must be between 0 and 600 seconds")?;
    let deadline = Instant::now() + Duration::from_secs_f64(timeout);
    let route = shared.with_state(|state| admit(state, request, queue, deadline))?;
    if route.get("archive_path").is_some() {
        return Ok(route);
    }
    verify(
        shared,
        &finish_request(&route),
        &route,
        deadline,
        queue,
        true,
    )
}

pub(super) fn finish(
    shared: &Shared,
    req: &Value,
    route: &Value,
    deadline: Instant,
) -> Result<Value> {
    verify(shared, req, route, deadline, &DesktopQueue, false)
}

fn verify(
    shared: &Shared,
    req: &Value,
    route: &Value,
    mut deadline: Instant,
    queue: &impl ArchiveQueue,
    initial: bool,
) -> Result<Value> {
    let mut wake = None;
    let mut try_wake = route["closing_self_archive_enqueued"] == true;
    loop {
        let report = if initial && try_wake {
            None
        } else {
            archive::self_archive_readback(route).ok()
        };
        if try_wake
            && (initial
                || report.as_ref().is_some_and(|r| {
                    r["late_blocker"].is_null()
                        && r["results"]
                            .as_array()
                            .and_then(|rows| rows.last())
                            .is_some_and(|root| root["status"] == "not_archived")
                }))
        {
            let sid = route["session"].as_str().ok_or("Missing Codex session")?;
            if shared.lock()?.state.closing_for_finish(req)? != *route {
                return Err("Endpoint changed before Codex self-archive wake".into());
            }
            let started = Instant::now();
            wake = Some(queue.wake(sid));
            deadline += started.elapsed();
            try_wake = false;
            continue;
        }
        try_wake = false;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero()
            || report
                .as_ref()
                .is_some_and(|r| r["complete"] == true || !r["late_blocker"].is_null())
        {
            let mut result = shared.with_state(|state| {
                state.finish_self_archive_readback(req, route, report.as_ref())
            })?;
            match wake {
                Some(Ok(())) => {
                    result["wake_requested"] = json!(true);
                    result.as_object_mut().unwrap().remove("wake_reason");
                }
                Some(Err(reason)) => result["wake_reason"] = json!(reason),
                None if route["closing_self_archive_enqueued"] != true => {
                    result["wake_reason"] = json!("Self-archive queue acceptance was not confirmed")
                }
                None => {}
            }
            return Ok(result);
        }
        if shared.stopping_after(remaining.min(Duration::from_millis(250)))? {
            return Err("Broker is stopping".into());
        }
    }
}

#[cfg(test)]
#[path = "self_archive_tests.rs"]
mod tests;
