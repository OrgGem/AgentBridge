//! Human-readable quota events and recommendations, including the basis of each estimate.
use super::{Report, Value, label, local, span, text, time, window};
pub(super) fn number(value: &Value) -> String {
    let Some(n) = value.as_f64() else {
        return "unknown".into();
    };
    // The reference displays raw usage percentages with the standard %g conversion.
    let mut buf = [0u8; 64];
    let len = unsafe { libc::snprintf(buf.as_mut_ptr().cast(), buf.len(), c"%.6g".as_ptr(), n) };
    if len < 0 || len as usize >= buf.len() {
        return n.to_string();
    }
    String::from_utf8_lossy(&buf[..len as usize]).into_owned()
}
pub(super) fn recommendation(rec: &Value) -> String {
    let rows = rec["ranking"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|r| {
            let status = if r["state"] == "eligible" {
                format!("{:+.1}", r["score"].as_f64().unwrap_or(0.))
            } else {
                format!("{} ({})", text(&r["state"]), text(&r["reason"]))
            };
            let mut pool = format!("{} {status}", text(&r["pool"]));
            let windows = [("7d", "weekly"), ("5h", "short")]
                .into_iter()
                .filter_map(|(name, key)| r[key].as_f64().map(|n| format!("{name} {n:+.1}")))
                .collect::<Vec<_>>();
            if !windows.is_empty() {
                pool.push_str(&format!(" [{}]", windows.join(", ")));
            }
            pool
        })
        .collect::<Vec<_>>();
    format!(
        "recommend: {} ({})",
        rec["pool"].as_str().unwrap_or("none"),
        rows.join(" · ")
    )
}
fn event(e: &Value) -> String {
    let mut line = format!("  {:<9} {}", text(&e["kind"]), local(&e["window_start"]));
    if e["window_start"] != e["window_end"] {
        line.push_str(&format!(" … {}", local(&e["window_end"])));
    }
    if !e["used_before"].is_null() {
        line.push_str(&format!(
            "  used {}% -> {}%",
            number(&e["used_before"]),
            number(&e["used_after"])
        ));
    }
    if e["resets_at_before"] != e["resets_at_after"] {
        line.push_str(&format!(
            ", resets {} -> {}",
            local(&e["resets_at_before"]),
            local(&e["resets_at_after"])
        ));
    }
    if let Some(width) = time(&e["window_end"])
        .zip(time(&e["window_start"]))
        .map(|(b, a)| b - a)
        .filter(|w| *w > 10800.)
    {
        line.push_str(&format!("  (window {}, too wide to time)", span(width)));
    }
    line.push_str(&format!("  [{}]", text(&e["source"])));
    if let Some(note) = e["note"].as_str().filter(|v| !v.is_empty()) {
        line.push(' ');
        line.push_str(note);
    }
    line
}
fn estimate(guess: &Value) {
    let count = &guess["counts"];
    let source = text(&guess["source"]);
    let n = &guess["n"];
    match text(&guess["state"]) {
        "too_few" => println!(
            "early-reset intervals: too few (observed n={}, announcement n={}; need 3) · no estimate",
            count["observed"], count["announcement"]
        ),
        "no_anchor" => println!(
            "early-reset intervals [{source}, n={n}] · no estimate: the latest early reset's window is too wide to anchor one"
        ),
        state => {
            let h = |k: &str| format!("{:.1}h", guess[k].as_f64().unwrap_or(0.));
            println!(
                "early-reset intervals [{source}, n={n}]: mean {} · median {} · range {}–{}",
                h("mean_hours"),
                h("median_hours"),
                h("min_hours"),
                h("max_hours")
            );
            let note = match state {
                "ahead" => "",
                "overdue" => " (overdue: centre has passed)",
                _ => " (lapsed: window passed with no early reset; not used)",
            };
            println!(
                "next early reset ~{} [est, n={n}, {source}] window {} … {}, from {} reset {}{note}",
                local(&guess["centre"]),
                local(&guess["low"]),
                local(&guess["high"]),
                text(&guess["anchor_source"]),
                local(&guess["anchor"])
            );
        }
    }
}
pub(super) fn events(reports: &[Report], announcements: &[Value]) {
    if announcements.is_empty() {
        println!("announcements: none seeded");
    } else {
        println!("announcements ({}):", announcements.len());
        for e in announcements {
            println!("{}", event(e));
        }
    }
    for row in reports.iter().flat_map(|r| &r.rows) {
        let list = row["events"].as_array().map(Vec::as_slice).unwrap_or(&[]);
        println!(
            "{} {} events ({}):",
            label(row),
            window(&row["window_mins"]),
            list.len()
        );
        if list.is_empty() {
            println!("  none observed");
        } else {
            for e in list {
                println!("{}", event(e));
            }
        }
        estimate(&row["early_reset"]);
        for (name, field, basis) in [
            ("spend", "spend_horizon", text(&row["spend_basis"])),
            ("stop risk", "stop_risk_horizon", "official resets_at"),
        ] {
            let when = if row[field].is_null() {
                "unknown".into()
            } else {
                format!("{} ({basis})", local(&row[field]))
            };
            println!("{name} horizon: {when}");
        }
    }
    for r in reports.iter().filter(|r| r.rows.is_empty()) {
        println!("{}: unknown (no successful read recorded)", r.provider);
    }
}
