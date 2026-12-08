//! Read a private copy of SQLite and its WAL so a report cannot mutate a running session database.
use super::{session::*, *};
use rusqlite::{Connection, OptionalExtension};
use std::{
    collections::{HashMap, HashSet},
    fs,
};
fn varint(bytes: &mut &[u8]) -> Result<u64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let (&b, tail) = bytes
            .split_first()
            .ok_or("truncated or overflowed varint")?;
        *bytes = tail;
        if shift == 63 && b > 1 {
            break;
        }
        n |= u64::from(b & 127) << shift;
        if b & 128 == 0 {
            return Ok(n);
        }
    }
    Err("truncated or overflowed varint".into())
}
#[derive(Default)]
struct Fields<'a> {
    int: HashMap<u64, u64>,
    bytes: HashMap<u64, Vec<&'a [u8]>>,
}
impl<'a> Fields<'a> {
    fn parse(mut bytes: &'a [u8]) -> Result<Self> {
        let mut f = Self::default();
        while !bytes.is_empty() {
            let tag = varint(&mut bytes)?;
            let k = tag >> 3;
            if k == 0 {
                return Err("invalid field number".into());
            }
            match tag & 7 {
                0 => {
                    f.int.insert(k, varint(&mut bytes)?);
                }
                2 => {
                    let len: usize = varint(&mut bytes)?
                        .try_into()
                        .map_err(|_| "truncated length-delimited field")?;
                    let (part, tail) = bytes
                        .split_at_checked(len)
                        .ok_or("truncated length-delimited field")?;
                    f.bytes.entry(k).or_default().push(part);
                    bytes = tail;
                }
                1 => bytes = bytes.get(8..).ok_or("truncated 64-bit field")?,
                5 => bytes = bytes.get(4..).ok_or("truncated 32-bit field")?,
                wire => return Err(format!("unsupported wire type {wire}")),
            }
        }
        Ok(f)
    }
    fn sub(&self, n: u64) -> Option<Vec<u8>> {
        self.bytes.get(&n).map(|parts| parts.concat())
    }
    fn last(&self, n: u64) -> Option<&[u8]> {
        self.bytes.get(&n)?.last().copied()
    }
    fn num(&self, n: u64) -> u64 {
        self.int.get(&n).copied().unwrap_or(0)
    }
}
fn from_db(path: &Path, id: &str) -> Result<Value> {
    let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
    let copy = temp.path().join(format!("{id}.db"));
    for ext in ["db", "db-wal", "db-shm"] {
        match fs::copy(path.with_extension(ext), copy.with_extension(ext)) {
            Ok(_) => {}
            Err(e) if ext != "db" && e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    let conn = Connection::open(copy).map_err(|e| format!("{}: {e}", path.display()))?;
    let has = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='gen_metadata'",
            [],
            |_| Ok(()),
        )
        .optional()
        .map_err(|e| e.to_string())?
        .is_some();
    let mut result = empty("agy", id, path);
    let mut models = HashSet::new();
    let mut identified: HashMap<Vec<u8>, [u64; 4]> = HashMap::new();
    let mut anonymous = Vec::new();
    let mut failed = !has;
    let mut differed = false;
    if !has {
        note(
            &mut result,
            "gen_metadata table missing; tokens unavailable",
        );
    } else {
        let mut stmt = conn
            .prepare("SELECT idx, data FROM gen_metadata ORDER BY idx")
            .map_err(|e| e.to_string())?;
        let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let idx: i64 = row.get(0).map_err(|e| e.to_string())?;
            let parsed = (|| -> Result<()> {
                let raw = row.get_ref(1).map_err(|e| e.to_string())?;
                if raw == rusqlite::types::ValueRef::Null {
                    return Ok(());
                }
                let raw = raw.as_blob().map_err(|_| "row data is not bytes")?;
                let Some(cm) = Fields::parse(raw)?.sub(1) else {
                    return Ok(());
                };
                let cm = Fields::parse(&cm)?;
                if let Some(name) = cm.last(19) {
                    let name = String::from_utf8_lossy(name).trim().to_owned();
                    if !name.is_empty() {
                        models.insert(name.clone());
                        result["model"] = json!(name);
                    }
                }
                let Some(usage) = cm.sub(4) else {
                    return Ok(());
                };
                let usage = Fields::parse(&usage)?;
                if [2, 3, 4, 5, 9, 10].iter().all(|n| usage.num(*n) == 0) {
                    return Ok(());
                }
                if usage.num(9).checked_add(usage.num(10)) != Some(usage.num(3)) {
                    return Err("output identity".into());
                }
                let counts = [2, 3, 4, 5].map(|i| usage.num(i));
                if let Some(id) = usage.last(11) {
                    identified
                        .entry(id.to_vec())
                        .and_modify(|prev| {
                            differed |= *prev != counts;
                            for (v, n) in prev.iter_mut().zip(counts) {
                                *v = (*v).max(n);
                            }
                        })
                        .or_insert(counts);
                } else {
                    anonymous.push(counts);
                }
                Ok(())
            })();
            if let Err(e) = parsed {
                let why = if e == "output identity" {
                    "failed output identity (#9 + #10 != #3)".into()
                } else {
                    format!("invalid protobuf ({e})")
                };
                note(
                    &mut result,
                    format!("gen_metadata row {idx} {why}; tokens unavailable"),
                );
                failed = true;
                break;
            }
        }
    }
    if differed {
        note(
            &mut result,
            "duplicate response ids had differing counters; per-counter maximum kept",
        );
    }
    if !failed && (!identified.is_empty() || !anonymous.is_empty()) {
        let mut total = [0u64; 4];
        for row in identified.values().chain(anonymous.iter()) {
            for (a, b) in total.iter_mut().zip(row) {
                *a = a.checked_add(*b).ok_or("Token count overflow")?;
            }
        }
        let [input, out, write, read] = total;
        result["input_tokens"] = json!(
            input
                .checked_add(read)
                .and_then(|v| v.checked_add(write))
                .ok_or("Token count overflow")?
        );
        result["cached_input_tokens"] = json!(read);
        result["cache_write_tokens"] = json!(write);
        result["output_tokens"] = json!(out);
    }
    unavailable(&mut result);
    note(
        &mut result,
        "input_tokens is #2 + #5 + #4 (non-cached input + cached_input_tokens #5 + cache_write_tokens #4); output_tokens is #3 (#9 thinking + #10 response)",
    );
    note(
        &mut result,
        "whether retry usage is recorded in gen_metadata is unknown",
    );
    if models.len() > 1 {
        note(
            &mut result,
            "multiple models recorded; model is the last recorded model; usd unavailable",
        );
    }
    note(
        &mut result,
        "timestamps not recorded in gen_metadata; durations unavailable",
    );
    Ok(result)
}
pub(super) fn read(id: &str) -> Result<Value> {
    let roots = if let Some(root) = std::env::var_os("AGY_HOME").filter(|p| !p.is_empty()) {
        vec![wire::expand_home(Path::new(&root))]
    } else {
        ["antigravity", "antigravity-ide", "antigravity-cli"]
            .map(|p| wire::expand_home(Path::new("~/.gemini")).join(p))
            .to_vec()
    };
    let candidates: Vec<_> = roots
        .iter()
        .map(|p| p.join("conversations").join(format!("{id}.db")))
        .collect();
    let found: Vec<_> = candidates.iter().filter(|p| p.is_file()).collect();
    let [path] = found.as_slice() else {
        return Err(format!(
            "Expected one Antigravity record at {}; found {}",
            candidates
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", "),
            found.len()
        ));
    };
    from_db(path, id)
}
