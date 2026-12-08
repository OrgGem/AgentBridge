use super::*;
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
};
use uuid::Uuid;
pub(super) const COUNTS: [&str; 4] = [
    "input_tokens",
    "cached_input_tokens",
    "cache_write_tokens",
    "output_tokens",
];
pub(super) type Times = Vec<(Value, f64)>;
pub(super) fn empty(provider: &str, id: &str, path: &Path) -> Value {
    json!({"provider":provider,"id":id,"model":null,"input_tokens":null,"cached_input_tokens":null,"cache_write_tokens":null,"output_tokens":null,"first_ts":null,"last_ts":null,"wall_seconds":null,"active_seconds":null,"usd":null,"source":path,"scope":"session-alone","subagents":null,"notes":["sub-agent usage excluded; subagents not collected"]})
}
pub(super) fn note(row: &mut Value, item: impl Into<String>) {
    let value = json!(item.into());
    let notes = row["notes"]
        .as_array_mut()
        .expect("session notes are an array");
    if !notes.contains(&value) {
        notes.push(value);
    }
}
pub(super) fn unavailable(row: &mut Value) {
    for key in std::iter::once("model").chain(COUNTS) {
        if row[key].is_null() {
            note(row, format!("{key} unavailable from record"));
        }
    }
}
pub(super) fn durations(row: &mut Value, mut stamps: Times, chron_order: bool) {
    if stamps.is_empty() {
        note(row, "timestamps not recorded; durations unavailable");
        return;
    }
    let ordered = stamps.windows(2).all(|pair| pair[1].1 >= pair[0].1);
    if !ordered && chron_order {
        stamps.sort_by(|a, b| a.1.total_cmp(&b.1));
        note(
            row,
            "timestamps not in file order; first_ts, last_ts and durations use time order",
        );
    }
    let first = &stamps[0];
    let last = &stamps[stamps.len() - 1];
    row["first_ts"] = first.0.clone();
    row["last_ts"] = last.0.clone();
    if !ordered && !chron_order {
        note(row, "timestamps out of order; durations unavailable");
        return;
    }
    row["wall_seconds"] = json!(last.1 - first.1);
    row["active_seconds"] = json!(
        stamps
            .windows(2)
            .map(|pair| pair[1].1 - pair[0].1)
            .filter(|gap| *gap <= 600.)
            .sum::<f64>()
    );
}
pub(super) fn rows(
    reader: impl BufRead,
    path: &Path,
    mut consume: impl FnMut(usize, Value) -> Result<()>,
) -> Result<Times> {
    let mut stamps = Vec::new();
    for (index, line) in reader.lines().enumerate() {
        let n = index + 1;
        let read = || -> Result<()> {
            let line = line.map_err(|e| e.to_string())?;
            let row: Value = serde_json::from_str(&line).map_err(|_| "invalid JSON")?;
            if !row.is_object() {
                return Err("record is not an object".into());
            }
            if !row["timestamp"].is_null() {
                stamps.push((
                    row["timestamp"].clone(),
                    time(&row["timestamp"])
                        .ok_or("invalid timestamp or timestamp lacks timezone")?,
                ));
            }
            consume(n, row)
        };
        read().map_err(|e| format!("{}: record {n}: {e}", path.display()))?;
    }
    Ok(stamps)
}
pub(super) fn open(path: &Path) -> Result<BufReader<fs::File>> {
    fs::File::open(path)
        .map(BufReader::new)
        .map_err(|e| format!("{}: {e}", path.display()))
}
fn price_table(path: &Path) -> Result<BTreeMap<String, [f64; 3]>> {
    let mut table = BTreeMap::new();
    let mut header = false;
    let input = fs::read_to_string(path).map_err(|e| e.to_string())?;
    for line in input.lines().filter(|l| l.contains('|')) {
        let cells: Vec<_> = line
            .trim()
            .trim_matches('|')
            .split('|')
            .map(|s| s.trim().trim_matches('`').trim())
            .collect();
        if cells.iter().map(|s| s.to_lowercase()).eq([
            "model id",
            "input",
            "cached input",
            "output",
        ]) {
            header = true;
            continue;
        }
        if !header
            || cells
                .iter()
                .all(|s| s.chars().all(|c| matches!(c, '-' | ':' | ' ')))
        {
            continue;
        }
        if cells.len() != 4 {
            return Err(format!(
                "{}: price table must have four columns",
                path.display()
            ));
        }
        let mut rates = [0.; 3];
        for (rate, cell) in rates.iter_mut().zip(&cells[1..]) {
            *rate = cell
                .trim_start_matches('$')
                .replace(',', "")
                .parse::<f64>()
                .ok()
                .filter(|n| n.is_finite() && *n >= 0.)
                .ok_or_else(|| format!("{}: invalid price row", path.display()))?;
        }
        if cells[0].is_empty() || table.insert(cells[0].into(), rates).is_some() {
            return Err(format!(
                "{}: duplicate model or invalid price",
                path.display()
            ));
        }
    }
    if !header {
        return Err(format!(
            "{}: missing price table header: model id | input | cached input | output",
            path.display()
        ));
    }
    Ok(table)
}
pub(super) fn query(provider: &str, id: &str, prices: Option<&Path>) -> Result<Value> {
    let id = Uuid::parse_str(id)
        .map_err(|_| format!("Invalid {provider} session UUID"))?
        .to_string();
    let mut row = match provider {
        "codex" => codex::read(&id),
        "claude" => claude::read(&id),
        "agy" => agy::read(&id),
        _ => Err("Unknown provider".into()),
    }?;
    if let Some(path) = prices {
        let table = price_table(path)?;
        match (
            table.get(text(&row["model"])),
            row["input_tokens"].as_u64(),
            row["cached_input_tokens"].as_u64(),
            row["output_tokens"].as_u64(),
        ) {
            (None, _, _, _) => note(&mut row, "no price row for recorded model"),
            (Some(r), Some(input), Some(cached), Some(out)) if input >= cached => {
                if !row["notes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|v| text(v).contains("multiple models"))
                {
                    row["usd"] = json!(
                        ((input - cached) as f64 * r[0] + cached as f64 * r[1] + out as f64 * r[2])
                            / 1e6
                    );
                }
            }
            _ => note(
                &mut row,
                "usd unavailable: incomplete or inconsistent token counts",
            ),
        }
    } else {
        note(&mut row, "usd requires --prices FILE");
    }
    Ok(row)
}
