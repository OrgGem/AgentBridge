use super::{session::*, *};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs,
};

#[derive(Clone, PartialEq, Eq, Hash)]
enum Key {
    Message(String, Option<String>),
    Anonymous(PathBuf, usize),
}
#[derive(Clone)]
struct Response {
    model: Value,
    counts: [Option<u64>; 4],
    order: usize,
}
#[derive(Default)]
struct Transcript {
    responses: HashMap<Key, Response>,
    first_key: HashMap<String, Key>,
    next_order: usize,
}
impl Transcript {
    fn read(&mut self, path: &Path, skip: &HashSet<String>, report: &mut Value) -> Result<Times> {
        rows(open(path)?, path, |line, row| {
            let message = &row["message"];
            let usage = &message["usage"];
            if row["type"] != "assistant" || !usage.is_object() {
                return Ok(());
            }
            let id = message["id"].as_str();
            if id.is_some_and(|v| skip.contains(v)) {
                return Ok(());
            }
            let mut fallback = None;
            let key = match id {
                None => {
                    note(report, "usage line without message.id counted per line");
                    Key::Anonymous(path.into(), line)
                }
                Some(id) => {
                    let unknown = Key::Message(id.into(), None);
                    if let Some(req) = row["requestId"].as_str().filter(|r| !r.is_empty()) {
                        fallback = self.responses.remove(&unknown);
                        let key = Key::Message(id.into(), Some(req.into()));
                        if self.first_key.get(id) == Some(&unknown) {
                            self.first_key.remove(id);
                        }
                        self.first_key
                            .entry(id.into())
                            .or_insert_with(|| key.clone());
                        key
                    } else {
                        self.first_key.entry(id.into()).or_insert(unknown).clone()
                    }
                }
            };
            let mut counts = [
                "input_tokens",
                "cache_creation_input_tokens",
                "cache_read_input_tokens",
                "output_tokens",
            ]
            .map(|k| usage[k].as_u64());
            let prev = self.responses.get(&key);
            if let Some(earlier) = prev.or(fallback.as_ref()) {
                if earlier.counts != counts {
                    note(
                        report,
                        "lines of one response carry differing usage; per-counter maximum kept",
                    );
                }
                for (v, old) in counts.iter_mut().zip(earlier.counts) {
                    *v = v.zip(old).map(|(a, b)| a.max(b));
                }
            }
            let order = prev.map(|r| r.order).unwrap_or_else(|| {
                self.next_order += 1;
                self.next_order
            });
            self.responses.insert(
                key,
                Response {
                    counts,
                    model: message["model"].clone(),
                    order,
                },
            );
            Ok(())
        })
    }
    fn totals(&self) -> Value {
        let mut result = json!({});
        for (field, indexes) in COUNTS.into_iter().zip([&[0, 1, 2][..], &[2], &[1], &[3]]) {
            let total = self
                .responses
                .values()
                .flat_map(|r| indexes.iter().map(|i| r.counts[*i]))
                .try_fold(0u64, |sum, n| sum.checked_add(n?));
            result[field] = json!(total);
        }
        result
    }
}
fn contents(path: &Path) -> Result<Vec<PathBuf>> {
    match fs::read_dir(path) {
        Ok(items) => items
            .map(|e| e.map(|e| e.path()).map_err(|e| e.to_string()))
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(vec![]),
        Err(e) => Err(e.to_string()),
    }
}
fn from_root(root: &Path, id: &str) -> Result<Value> {
    let paths: Vec<_> = contents(root)?
        .into_iter()
        .map(|p| p.join(format!("{id}.jsonl")))
        .filter(|p| p.is_file())
        .collect();
    let [path] = paths.as_slice() else {
        return Err(format!(
            "{}/*/{id}.jsonl: {}",
            root.display(),
            if paths.is_empty() {
                "no Claude transcript found".into()
            } else {
                format!("{} transcripts match", paths.len())
            }
        ));
    };
    let mut result = empty("claude", id, path);
    result["notes"] = json!([
        "sub-agent usage excluded from the top-level figures; reported separately under subagents"
    ]);
    let mut main = Transcript::default();
    let stamps = main.read(path, &HashSet::new(), &mut result)?;
    let ids = main.first_key.keys().cloned().collect();
    let mut subfiles = contents(&path.with_extension("").join("subagents"))?;
    subfiles.retain(|p| {
        p.file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("agent-") && n.ends_with(".jsonl"))
    });
    subfiles.sort();
    let mut side = Transcript::default();
    for file in &subfiles {
        side.read(file, &ids, &mut result)?;
    }
    let totals = main.totals();
    for field in COUNTS {
        result[field] = totals[field].clone();
    }
    result["subagents"] = side.totals();
    result["subagents"]["count"] = json!(subfiles.len());
    let mut responses: Vec<_> = main.responses.values().collect();
    responses.sort_by_key(|r| r.order);
    let mut models = BTreeSet::new();
    let mut skipped = BTreeSet::new();
    for response in responses {
        if let Some(name) = response
            .model
            .as_str()
            .filter(|s| !s.is_empty() && !s.starts_with('<'))
        {
            models.insert(name);
            result["model"] = json!(name);
        } else {
            skipped.insert(response.model.as_str().unwrap_or("None"));
        }
    }
    if !skipped.is_empty() {
        note(
            &mut result,
            format!(
                "placeholder model values ignored: {}",
                skipped.into_iter().collect::<Vec<_>>().join(", ")
            ),
        );
    }
    unavailable(&mut result);
    note(
        &mut result,
        "responses deduplicated on message.id + requestId (message.id alone when requestId is missing)",
    );
    note(
        &mut result,
        "input_tokens = input + cache_creation + cache_read; cached_input_tokens = cache_read; cache_write_tokens = cache_creation; output_tokens = output",
    );
    note(
        &mut result,
        "cache_write_tokens priced at the input rate; cache-write surcharge not applied",
    );
    if models.len() > 1 {
        note(
            &mut result,
            "multiple models recorded; model is the last recorded model; usd unavailable",
        );
    }
    durations(&mut result, stamps, true);
    Ok(result)
}
pub(super) fn read(id: &str) -> Result<Value> {
    from_root(&home("CLAUDE_CONFIG_DIR", "~/.claude").join("projects"), id)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn repeated_transcript_blocks_and_parent_prefix_in_subagents_are_counted_once() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/session-usage/claude/basic/projects");
        let r = from_root(&root, "00000000-0000-4000-8000-00000000c001").unwrap();
        assert_eq!(r["input_tokens"], 2205);
        assert_eq!(r["output_tokens"], 27);
        assert_eq!(r["cached_input_tokens"], 2100);
        assert_eq!(r["subagents"]["count"], 2);
    }
}
