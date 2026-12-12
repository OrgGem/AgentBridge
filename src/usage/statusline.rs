//! Opt-in Claude Code statusLine reports. Claude may invoke the command before
//! the first API response, or with only one of the two subscription windows.
//! https://code.claude.com/docs/en/statusline#rate-limit-usage
use super::*;
use serde::Deserialize;
use std::io::Read;

pub(super) const SOURCE: &str = "claude code statusLine";
const MAX_BYTES: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct Event {
    session_id: String,
    rate_limits: Option<Limits>,
}

#[derive(Deserialize)]
struct Limits {
    five_hour: Option<Window>,
    seven_day: Option<Window>,
}

#[derive(Deserialize)]
struct Window {
    used_percentage: f64,
    resets_at: i64,
}

pub(super) fn run(dir: &Path, now: f64, json_output: bool) -> Result<()> {
    let mut input = Vec::new();
    std::io::stdin()
        .lock()
        .take(MAX_BYTES + 1)
        .read_to_end(&mut input)
        .map_err(|_| "Cannot read Claude Code statusLine event")?;
    if input.len() as u64 > MAX_BYTES {
        return Err("Claude Code statusLine event exceeds 1 MiB".into());
    }
    let event: Event =
        serde_json::from_slice(&input).map_err(|_| "Invalid Claude Code statusLine event")?;
    let mut rows = Vec::new();
    let mut display = Vec::new();
    if let Some(limits) = event.rate_limits
        && (limits.five_hour.is_some() || limits.seven_day.is_some())
    {
        let account = store::report_account("--report-claude-statusline", Some(&event.session_id))?;
        for (window, label, slot, mins) in [
            (limits.five_hour, "5h", "primary", 300),
            (limits.seven_day, "7d", "secondary", 10080),
        ] {
            let Some(window) = window else {
                continue;
            };
            let used = window.used_percentage;
            // Only Unix seconds convertible to a four-digit RFC 3339 year.
            if !(0.0..=100.).contains(&used) || !(1..=253_402_300_799).contains(&window.resets_at) {
                return Err("Invalid Claude Code subscription window".into());
            }
            let reset = window.resets_at as f64;
            let stale = reset <= now;
            rows.push(json!({
                "observed_at":store::utc(now), "provider":"claude", "limit_id":"session",
                "slot":slot, "used_percent":used, "window_mins":mins, "resets_at":store::utc(reset),
                "allowed":null, "reset_credits":null, "source":SOURCE,
                "status":if stale {"stale"} else {"ok"}, "reason":null, "account":account
            }));
            display.push(format!(
                "{label} {used}%{}",
                if stale { " (stale)" } else { "" }
            ));
        }
        // The host refreshes for reasons unrelated to limits. Suppress duplicate samples.
        store::append(dir, "claude", &rows, now)?;
    }
    if json_output {
        let windows: Vec<_> = rows
            .iter()
            .map(|row| store::selected(row, &["slot", "used_percent", "resets_at", "status"]))
            .collect();
        wire::output(&json!({"source":SOURCE,"windows":windows}))?;
    } else if !display.is_empty() {
        println!("{}", display.join(" | "));
    }
    Ok(())
}
