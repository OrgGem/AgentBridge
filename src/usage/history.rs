use super::{Result, Usage, analytics, store, text, time, wire};
use chrono::Utc;
#[path = "display.rs"]
mod display;
use serde_json::{Value, json};
use std::path::Path;
const PROVIDERS: [&str; 3] = ["codex", "agy", "claude"];
struct Report {
    samples: Vec<Value>,
    rows: Vec<Value>,
    announcements: Vec<Value>,
    failure: Option<String>,
    claude_report: Option<Value>,
    provider: String,
}
fn since(s: &str) -> Result<f64> {
    let Some((unit, n)) = s.as_bytes().split_last() else {
        return Err("--since takes a duration such as 90m, 6h or 2d".into());
    };
    let duration = std::str::from_utf8(n)
        .ok()
        .filter(|v| !v.starts_with('0') && !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<u64>().ok());
    let factor = match unit {
        b'm' => 60,
        b'h' => 3600,
        b'd' => 86400,
        _ => 0,
    };
    duration
        .filter(|_| factor > 0)
        .and_then(|n| n.checked_mul(factor))
        .map(|n| n as f64)
        .ok_or_else(|| "--since takes a duration such as 90m, 6h or 2d".into())
}
fn query(dir: &Path, provider: &str, now: f64, since: f64) -> Result<Report> {
    let samples = store::load(
        &dir.join(format!("{provider}.jsonl")),
        provider,
        store::SAMPLE,
        "observed_at",
    )?;
    let announcements = if provider == "codex" {
        store::announcements(dir)?
    } else {
        vec![]
    };
    let events = store::load(
        &dir.join(format!("{provider}-events.jsonl")),
        provider,
        store::EVENT,
        "window_end",
    )?;
    let events = analytics::merge_events(events, &samples, provider);
    let mut rows = analytics::buckets(&samples, &events, &announcements, now, since);
    let claude_report = if provider == "claude" {
        analytics::claude_current(&mut rows, &samples, now)
    } else {
        None
    };
    let failure = samples
        .iter()
        .filter(|r| r["status"] == "failed")
        .filter_map(|r| time(&r["observed_at"]))
        .max_by(f64::total_cmp)
        .map(|n| text(&store::utc(n)).to_owned());
    Ok(Report {
        samples,
        rows,
        announcements,
        failure,
        claude_report,
        provider: provider.into(),
    })
}
fn current_time() -> f64 {
    Utc::now().timestamp_micros() as f64 / 1e6
}
fn local(value: &Value) -> String {
    let Some(seconds) = time(value) else {
        return "unknown".into();
    };
    let seconds = seconds.floor() as libc::time_t;
    let mut tm = std::mem::MaybeUninit::uninit();
    let mut buf = [0u8; 128];
    // libc provides the configured local zone abbreviation for this date, including DST.
    unsafe {
        if libc::localtime_r(&seconds, tm.as_mut_ptr()).is_null() {
            return "unknown".into();
        }
        let len = libc::strftime(
            buf.as_mut_ptr().cast(),
            buf.len(),
            c"%m-%d %H:%M %Z".as_ptr(),
            tm.as_ptr(),
        );
        String::from_utf8_lossy(&buf[..len]).into_owned()
    }
}
fn span(seconds: f64) -> String {
    let n = seconds.abs() as u64;
    let days = n / 86400;
    let h = n / 3600 % 24;
    let m = n / 60 % 60;
    if days > 0 {
        format!("{days}d{h}h")
    } else if h > 0 {
        format!("{h}h{m:02}m")
    } else {
        format!("{m}m")
    }
}
fn window(minutes: &Value) -> String {
    match minutes.as_u64() {
        Some(m) if m % 1440 == 0 => format!("{}d", m / 1440),
        Some(m) if m % 60 == 0 => format!("{}h", m / 60),
        Some(m) => format!("{m}m"),
        None => "window ?".into(),
    }
}
fn remaining(row: &Value) -> String {
    row["remaining_percent"]
        .as_f64()
        .map(|n| {
            let rounded = format!("{n:.1}");
            format!("{}% left", rounded.strip_suffix(".0").unwrap_or(&rounded))
        })
        .unwrap_or_else(|| "unknown".into())
}
fn verdict(row: &Value) -> String {
    match row["state"].as_str() {
        Some("at_risk") => format!("AT RISK: empty ~{} before reset", local(&row["empty_at"])),
        Some("exhausted") => "EXHAUSTED".into(),
        Some("holds") => "holds until reset".into(),
        _ => format!("risk unknown ({})", text(&row["reason"])),
    }
}
fn label(row: &Value) -> String {
    format!(
        "{}/{}{}",
        text(&row["provider"]),
        text(&row["limit_id"]),
        if row["slot"] == "primary" {
            String::new()
        } else {
            format!("/{}", text(&row["slot"]))
        }
    )
}
fn output_text(r: &Report, now: f64) {
    if let Some(info) = &r.claude_report {
        println!(
            "claude: current login = latest session report ({}, {} ago{})",
            local(&info["observed_at"]),
            span(info["age_seconds"].as_f64().unwrap_or(0.)),
            if info["fresh"] == true {
                ""
            } else {
                ", older than 1h"
            }
        );
        if let Some(hidden) = info["hidden"].as_array().filter(|v| !v.is_empty()) {
            println!(
                "claude: {} bucket{} of another account hidden (--json lists them under claude_report.hidden)",
                hidden.len(),
                if hidden.len() > 1 { "s" } else { "" }
            );
        }
    }
    for row in &r.rows {
        let mut name = label(row);
        let id = text(&row["limit_id"]);
        if row["current"] == true {
            name.push_str(" [current login]");
        }
        if !row["window_mins"].is_null()
            && !(id.ends_with("-weekly")
                || id.ends_with("-5h")
                || id.starts_with("gemini-5h:")
                || id.starts_with("partner-5h:"))
        {
            name.push(' ');
            name.push_str(&window(&row["window_mins"]));
        }
        let mut parts = vec![
            format!(
                "{name}: {}",
                if row["used_percent"].as_f64().is_some_and(|n| n >= 100.) {
                    "EXHAUSTED 0% left".into()
                } else {
                    remaining(row)
                }
            ),
            match time(&row["resets_at"]) {
                Some(t) if t > now => {
                    format!("resets {} (in {})", local(&row["resets_at"]), span(t - now))
                }
                Some(_) => format!("reset was due {}", local(&row["resets_at"])),
                None => "resets unknown".into(),
            },
            format!(
                "observed {} ({} ago, {})",
                local(&row["observed_at"]),
                span(row["age_seconds"].as_f64().unwrap_or(0.)),
                text(&row["freshness"])
            ),
        ];
        if row["allowed"] == false {
            parts.push("usage not allowed".into());
        }
        parts.push(
            row["rate"]["percent_per_hour"]
                .as_f64()
                .map(|n| {
                    format!(
                        "burn {n:+.2}%p/h over {}",
                        span(row["rate"]["hours"].as_f64().unwrap_or(0.) * 3600.)
                    )
                })
                .unwrap_or_else(|| "burn unknown (fewer than 2 samples in this period)".into()),
        );
        let guess = &row["early_reset"];
        if matches!(guess["state"].as_str(), Some("ahead" | "overdue")) {
            let state = if guess["state"] == "overdue" {
                ", overdue"
            } else {
                ""
            };
            parts.push(format!(
                "next early reset ~{} [est, n={}, {}{state}]",
                local(&guess["centre"]),
                guess["n"],
                text(&guess["source"])
            ));
        }
        if !row["risk"].is_null() {
            parts.push(verdict(&row["risk"]));
        }
        println!("{}", parts.join(" · "));
        for reset in row["resets"].as_array().into_iter().flatten() {
            let moved = if reset["resets_at_before"] != reset["resets_at_after"] {
                ", next reset moved"
            } else {
                ""
            };
            println!(
                "  RESET between {} and {}: used {}% -> {}%{moved}",
                local(&reset["after"]),
                local(&reset["before"]),
                display::number(&reset["used_before"]),
                display::number(&reset["used_after"])
            );
        }
    }
    if r.rows.is_empty() {
        println!("{}: unknown (no successful read recorded)", r.provider);
    }
    if let Some(f) = &r.failure {
        println!("{}: last failed read {}", r.provider, local(&json!(f)));
    }
}
pub(super) fn run(socket: &Path, args: Usage) -> Result<()> {
    let dir = wire::expand_home(
        &args
            .state_dir
            .unwrap_or_else(|| socket.with_extension("state")),
    )
    .join("usage");
    let now = current_time();
    if let Some(path) = args.seed_announcements {
        return wire::output(&store::seed(&dir, &path, now)?);
    }
    if args.report_claude_statusline {
        if !matches!(args.provider.as_str(), "claude" | "all") {
            return Err("--report-claude-statusline requires the Claude provider".into());
        }
        return super::statusline::run(&dir, now, args.json);
    }
    if let Some(path) = args.report_claude {
        return wire::output(&store::report(&dir, &path, now)?);
    }
    if args.refresh && matches!(args.provider.as_str(), "all" | "agy") {
        super::collector::sample("agy", &dir, "")?;
    }
    let duration = since(&args.since)?;
    let providers = if args.provider == "all" {
        let found: Vec<_> = PROVIDERS
            .into_iter()
            .filter(|p| dir.join(format!("{p}.jsonl")).exists())
            .collect();
        if found.is_empty() {
            PROVIDERS.to_vec()
        } else {
            found
        }
    } else {
        vec![args.provider.as_str()]
    };
    let reports = providers
        .iter()
        .map(|p| query(&dir, p, now, duration))
        .collect::<Result<Vec<_>>>()?;
    let rows: Vec<_> = reports
        .iter()
        .flat_map(|r| r.rows.iter().cloned())
        .collect();
    let notices: Vec<_> = reports
        .iter()
        .flat_map(|r| r.announcements.iter().cloned())
        .collect();
    let claude = reports.iter().find_map(|r| r.claude_report.as_ref());
    let warning=(!std::env::var("CLAUDE_CODE_SESSION_ID").unwrap_or_default().is_empty() && !claude.is_some_and(|c|c["fresh"]==true) && (args.provider=="claude"||rows.iter().any(|r|r["provider"]=="claude"))).then_some("warning: you are a Claude session; read your own Claude limits from the app (get_usage). Bridge Claude figures may lag or mix accounts.");
    let rec = (args.provider == "all" && !args.events).then(|| analytics::recommend(&rows, now));
    if args.json {
        let mut result = if args.events {
            json!({"announcements":notices,"buckets":rows.iter().map(|r|store::selected(r,&["limit_id","slot","resets_at","events","early_reset","spend_horizon","spend_basis","stop_risk_horizon"])).collect::<Vec<_>>()})
        } else {
            let records = reports
                .iter()
                .flat_map(|r| r.samples.iter())
                .filter(|r| {
                    time(&r["observed_at"]).is_some_and(|t| t >= now - duration)
                        && !(r["provider"] == "claude"
                            && claude
                                .and_then(|c| c["hidden"].as_array())
                                .is_some_and(|h| {
                                    h.iter().any(|item| {
                                        item["limit_id"] == r["limit_id"]
                                            && item["slot"] == r["slot"]
                                    })
                                }))
                })
                .collect::<Vec<_>>();
            let mut v = json!({"records":records,"provider":if providers.len()==1{providers[0]}else{"all"},"buckets":rows,"announcements":notices,"last_failure":reports.iter().filter_map(|r|r.failure.as_ref()).max()});
            if let Some(c) = claude {
                v["claude_report"] = c.clone();
            }
            if let Some(rec) = rec {
                v["recommend"] = rec;
            }
            v
        };
        if let Some(w) = warning {
            result["warning"] = json!(w);
        }
        wire::output(&result)
    } else {
        if let Some(rec) = rec {
            println!("{}", display::recommendation(&rec));
        }
        if let Some(w) = warning {
            println!("{w}");
        }
        if args.events {
            display::events(&reports, &notices);
        } else {
            for report in &reports {
                output_text(report, now);
            }
        }
        Ok(())
    }
}

/// The CLI attaches this bounded summary to correspondence involving provider routes.
pub fn brief(state_dir: &Path, provider: &str) -> Value {
    let r = match query(&state_dir.join("usage"), provider, current_time(), 3600.) {
        Ok(report) => report,
        Err(error) => {
            return json!({"provider":provider,"state":"unknown","reason":format!("usage unreadable: {error}"),"lines":[]});
        }
    };
    let priorities = ["exhausted", "at_risk", "unknown", "holds"];
    let mut worst = None;
    let mut lines = Vec::new();
    let mut buckets = Vec::new();
    for row in r.rows {
        let id = text(&row["limit_id"]);
        let mins = &row["window_mins"];
        let mut name = if provider == "agy" || mins.is_null() {
            format!("{provider} {id}")
        } else if provider == "claude" {
            format!("{provider} {id} {}", window(mins))
        } else {
            format!("{provider} {}", window(mins))
        };
        if row["slot"] != "primary" {
            name.push(' ');
            name.push_str(text(&row["slot"]));
        }
        let mut fields = vec![format!("{name}: {}", remaining(&row))];
        let risk = &row["risk"];
        if let Some(b) = risk["burn_per_hour"].as_f64() {
            fields.push(format!("burn {b:+.2}%p/h (3h)"));
        }
        if !row["resets_at"].is_null() {
            fields.push(format!("resets {}", local(&row["resets_at"])));
        }
        let mut bucket = store::selected(
            &row,
            &[
                "limit_id",
                "slot",
                "remaining_percent",
                "resets_at",
                "observed_at",
            ],
        );
        if let Some(obj) = risk.as_object() {
            fields.push(verdict(risk));
            bucket.as_object_mut().unwrap().extend(obj.clone());
            if let Some(i) = priorities.iter().position(|s| *s == text(&risk["state"])) {
                worst = Some(worst.map_or(i, |old: usize| old.min(i)));
            }
        } else {
            bucket["state"] = Value::Null;
        }
        lines.push(fields.join(" · "));
        buckets.push(bucket);
    }
    if buckets.is_empty() {
        lines.push(format!(
            "{provider}: risk unknown (no successful read recorded)"
        ));
    }
    json!({"provider":provider,"state":priorities[worst.unwrap_or(2)],"buckets":buckets,"lines":lines})
}

/// Use only a single unambiguous reset in the most recent, nearby Codex quota reading.
pub(crate) fn saved_codex_reset(dir: &Path, at: &str) -> Option<String> {
    let at = time(&json!(at))?;
    let rows = store::load(
        &dir.join("codex.jsonl"),
        "codex",
        store::SAMPLE,
        "observed_at",
    )
    .ok()?;
    let observed = &rows.last()?["observed_at"];
    if !(0.0..=900.0).contains(&(at - time(observed)?)) {
        return None;
    }
    let resets: std::collections::BTreeSet<String> = rows
        .iter()
        .filter(|r| {
            r["observed_at"] == *observed
                && r["status"] == "ok"
                && r["used_percent"].as_f64() == Some(100.)
        })
        .filter_map(|r| time(&r["resets_at"]).or_else(|| r["resets_at"].as_f64()))
        .filter(|t| *t > at)
        .filter_map(|t| store::utc(t).as_str().map(str::to_owned))
        .collect();
    (resets.len() == 1)
        .then(|| resets.into_iter().next())
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::{self, File},
        io::Write,
        os::unix::fs::PermissionsExt,
    };
    #[test]
    fn saved_reset_uses_only_an_unambiguous_exhausted_recent_batch() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("codex.jsonl");
        let mut out = File::create(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let row = json!({"observed_at":"2026-01-01T10:00:00Z","status":"ok","used_percent":100,"resets_at":"2026-01-01T13:00:00Z"});
        writeln!(out, "{row}").unwrap();
        let check = |at: &str| saved_codex_reset(tmp.path(), at);
        let at = "2026-01-01T10:15:00+00:00";
        assert_eq!(check(at).as_deref(), Some("2026-01-01T13:00:00+00:00"));
        assert!(check("2026-01-01T10:15:01Z").is_none());
        let mut other = row.clone();
        other["resets_at"] = json!("2026-01-01T14:00:00Z");
        writeln!(out, "{other}").unwrap();
        assert!(check(at).is_none());
    }
}
