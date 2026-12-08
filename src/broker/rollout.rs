//! Perform bounded native readback outside the broker lock, then revalidate
//! the exact route generation before exposing diagnostics or receipts.
use super::{Result, Shared};
use crate::broker::{req, turn_errors};
use serde_json::Value;
use std::time::Duration;

pub(super) fn observe(shared: &Shared, route: &Value) -> Result<()> {
    let (epoch, socket, usage) = shared.with_state(|s| {
        Ok((
            s.route_epoch,
            s.stops.socket.clone(),
            s.directory.join("usage"),
        ))
    })?;
    let bytes = crate::cli::archive::read_bound_rollout(route)?;
    let mut scanned = turn_errors::scan(&bytes, req(route, "session")?)?;
    scanned.enrich_reset(|at| crate::usage::saved_codex_reset(&usage, at));
    let result = shared.with_state(|s| s.observe_scan(route, epoch, scanned))?;
    if let (Some(notice), Some(path)) = (result, socket)
        && matches!(
            notice["route"]["transport"].as_str(),
            Some("codex" | "claude-peer")
        )
    {
        crate::adapters::deliver(&path, &notice, Duration::from_secs(10), false)?;
    }
    Ok(())
}
