//! Antigravity's documented read-only conversation inventory.
//! https://antigravity.google/docs/cli/conversations#listing-saved-conversations
use super::process;
use regex::Regex;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    process::Command,
    sync::LazyLock,
    time::{Duration, Instant},
};
use uuid::Uuid;

pub fn agy_sessions(executable: &str, timeout: Duration) -> Result<Vec<Value>, String> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or("Invalid timeout")?;
    let data = process::capture(
        Command::new(executable)
            .args(["conversations", "list", "--limit", "0"])
            .env("NO_COLOR", "1"),
        deadline,
    )
    .map_err(|e| e.text().to_owned())?;
    parse(std::str::from_utf8(&data).map_err(|_| "Antigravity inventory returned invalid UTF-8")?)
}

fn parse(data: &str) -> Result<Vec<Value>, String> {
    // Antigravity CLI 1.5.26 uses a single sentence for an empty inventory.
    if data.trim() == "No saved conversations found." {
        return Ok(Vec::new());
    }
    static HEADER: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?m)^Saved conversations:\s*(\d+)\b").unwrap());
    static ROW: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"^(\S+)\s+\d+(?:\.\d+)?\s*\w+\s+(\d{4}-\d\d-\d\d\s+\d\d:\d\d)\s+(idle|active)\s+(.+)$",
        )
        .unwrap()
    });
    let n: usize = HEADER
        .captures(data)
        .and_then(|c| c[1].parse().ok())
        .ok_or("Unsupported Antigravity inventory format")?;
    let mut seen = HashSet::new();
    let mut rows = vec![];
    for line in data.lines() {
        let Some(c) = ROW.captures(line.trim()) else {
            continue;
        };
        let id = Uuid::parse_str(&c[1])
            .map_err(|_| "Invalid Antigravity conversation ID")?
            .to_string();
        if !seen.insert(id.clone()) {
            return Err("Duplicate Antigravity conversation ID".into());
        }
        rows.push(json!({"id":id,"provider":"agy","name":&c[4],"title":&c[4],"cwd":null,"status":&c[3],"reported_status":&c[3],
                         "updated_at":&c[2],"scope":"Antigravity saved conversation inventory"}));
    }
    if rows.len() != n {
        return Err("Incomplete Antigravity conversation inventory".into());
    }
    Ok(rows)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reads_complete_inventory_and_rejects_truncated_output() {
        assert!(parse("No saved conversations found.\n").unwrap().is_empty());
        let row = format!(
            "{}  81.3 MB  2026-11-20 14:30  idle    A title with spaces",
            Uuid::new_v4()
        );
        assert_eq!(
            parse(&format!("Saved conversations: 1 (total 81.3 MB)\n{row}")).unwrap()[0]["name"],
            "A title with spaces"
        );
        assert!(parse(&format!("Saved conversations: 2\n{row}")).is_err());
    }
}
