//! Read-only reconciliation of a previously reserved Codex Desktop archive.
use super::{Result, Shared};
use serde_json::Value;
use std::time::{Duration, Instant};

pub(super) fn finish(
    shared: &Shared,
    req: &Value,
    route: &Value,
    deadline: Instant,
) -> Result<Value> {
    loop {
        let report = crate::cli::archive::self_archive_readback(route).ok();
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero()
            || report
                .as_ref()
                .is_some_and(|r| r["complete"] == true || !r["late_blocker"].is_null())
        {
            return shared.with_state(|state| {
                state.finish_self_archive_readback(req, route, report.as_ref())
            });
        }
        if shared.stopping_after(remaining.min(Duration::from_millis(250)))? {
            return Err("Broker is stopping".into());
        }
    }
}
