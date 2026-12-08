//! The final cumulative token snapshot belongs to this session only after subtracting a proven fork prefix.
use super::{session::*, *};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
};

fn find(root: &Path, id: &str) -> Result<PathBuf> {
    let mut files = vec![];
    let mut dirs = vec![root.join("sessions"), root.join("archived_sessions")];
    let suffix = format!("-{id}.jsonl");
    while let Some(dir) = dirs.pop() {
        let contents = match fs::read_dir(&dir) {
            Ok(v) => v,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.to_string()),
        };
        for item in contents {
            let item = item.map_err(|e| e.to_string())?;
            let kind = item.file_type().map_err(|e| e.to_string())?;
            if kind.is_dir() {
                dirs.push(item.path());
            } else if kind.is_file() {
                let name = item.file_name();
                let name = name.to_string_lossy();
                if name.starts_with("rollout-") && name.ends_with(&suffix) {
                    files.push(item.path());
                }
            }
        }
    }
    if files.is_empty() {
        let end = format!("-{id}.jsonl.zst");
        if let Ok(items) = fs::read_dir(root.join("archived_sessions")) {
            for item in items {
                let item = item.map_err(|e| e.to_string())?;
                let name = item.file_name();
                let name = name.to_string_lossy();
                if name
                    .strip_prefix("rollout-")
                    .and_then(|s| s.strip_suffix(&end))
                    .is_some_and(|s| !s.is_empty())
                {
                    let archive = root
                        .canonicalize()
                        .map_err(|e| e.to_string())?
                        .join("archived_sessions");
                    if archive.canonicalize().map_err(|e| e.to_string())? != archive {
                        return Err("rollout_location_differs".into());
                    }
                    files.push(archive.join(&*name));
                }
            }
        }
    }
    if files.len() != 1 {
        return Err(format!(
            "Expected one Codex record at {}/{{sessions,archived_sessions}}/**/rollout-*-{id}.jsonl; found {}",
            root.display(),
            files.len()
        ));
    }
    Ok(files.remove(0))
}
#[derive(Default)]
struct Record {
    meta: Value,
    snapshots: Vec<(Option<u64>, Value)>,
    last_usage: Value,
    last_model: Value,
    models: BTreeSet<String>,
    stamps: Times,
}
fn read_record(path: &Path, id: &str) -> Result<Record> {
    let mut record = Record::default();
    let compressed = path.extension().is_some_and(|ext| ext == "zst");
    let consume = |n: usize, r: Value| -> Result<()> {
        let p = &r["payload"];
        if compressed && n == 1 && (r["type"] != "session_meta" || p["id"] != id) {
            return Err("rollout_identity_differs".into());
        }
        match r["type"].as_str() {
            Some("session_meta") => {
                if p["id"] != id {
                    return Err("session identity mismatch".into());
                }
                record.meta = p.clone();
            }
            Some("turn_context") => {
                if let Some(model) = p["model"].as_str().filter(|m| !m.is_empty()) {
                    record.models.insert(model.into());
                    record.last_model = json!(model);
                }
            }
            Some("event_msg") if p["type"] == "token_count" && p["info"].is_object() => {
                record.last_usage = p["info"]["total_token_usage"].clone();
                if record.last_usage.is_object() {
                    record
                        .snapshots
                        .push((r["ordinal"].as_u64(), record.last_usage.clone()));
                }
            }
            _ => {}
        }
        Ok(())
    };
    record.stamps = if compressed {
        let bind_stamp = |m: &fs::Metadata| {
            (
                m.dev(),
                m.ino(),
                m.size(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
            )
        };
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|e| e.to_string())?;
        let info = file.metadata().map_err(|e| e.to_string())?;
        if !info.is_file() || info.uid() != unsafe { libc::getuid() } || info.mode() & 0o022 != 0 {
            return Err("rollout_unprotected".into());
        }
        let stamp = bind_stamp(&info);
        const PREFIX_LIMIT: u64 = 1024 * 1024;
        let mut magic = [0; 4];
        file.read_exact(&mut magic)
            .map_err(|_| "rollout_zstd_bad_magic")?;
        if magic != [0x28, 0xb5, 0x2f, 0xfd] {
            return Err("rollout_zstd_bad_magic".into());
        }
        file.rewind().map_err(|_| "rollout_record_invalid")?;
        let mut prefix = zstd::stream::read::Decoder::new((&file).take(PREFIX_LIMIT))
            .map_err(|_| "rollout_zstd_invalid")?;
        prefix
            .window_log_max(26)
            .map_err(|_| "rollout_zstd_invalid")?;
        let mut meta = Vec::new();
        BufReader::new(prefix.take(PREFIX_LIMIT))
            .read_until(b'\n', &mut meta)
            .map_err(|_| "rollout_zstd_invalid")?;
        if !meta.ends_with(b"\n") {
            return Err("rollout_record_invalid".into());
        }
        let meta: Value = serde_json::from_slice(&meta).map_err(|_| "rollout_record_invalid")?;
        if meta["type"] != "session_meta" || meta["payload"]["id"] != id {
            return Err("rollout_identity_differs".into());
        }
        file.rewind().map_err(|_| "rollout_changed")?;
        let mut decoder =
            zstd::stream::read::Decoder::new(&file).map_err(|_| "rollout_record_invalid")?;
        decoder
            .window_log_max(26)
            .map_err(|_| "rollout_record_invalid")?;
        let stamps = rows(BufReader::new(decoder), path, consume)
            .map_err(|e| format!("rollout_zstd_invalid: {e}"))?;
        if fs::symlink_metadata(path.with_extension("")).is_ok()
            || bind_stamp(&file.metadata().map_err(|e| e.to_string())?) != stamp
            || fs::symlink_metadata(path).ok().map(|m| bind_stamp(&m)) != Some(stamp)
        {
            return Err("rollout_changed".into());
        }
        stamps
    } else {
        rows(
            BufReader::new(File::open(path).map_err(|e| e.to_string())?),
            path,
            consume,
        )?
    };
    Ok(record)
}
fn usage(path: &Path, id: &str, resolve: impl Fn(&str) -> Result<PathBuf>) -> Result<Value> {
    let rec = read_record(path, id)?;
    let mut result = empty("codex", id, path);
    result["model"] = rec.last_model.clone();
    let meta = &rec.meta;
    let parent = [
        &meta["forked_from_id"],
        &meta["parent_thread_id"],
        &meta["source"]["subagent"]["thread_spawn"]["parent_thread_id"],
    ]
    .into_iter()
    .filter_map(Value::as_str)
    .find(|id| !id.is_empty());
    let mut base = Some(json!({}));
    if let Some(parent) = parent {
        if let Some(boundary) = meta["subagent_history_start_ordinal"]
            .as_u64()
            .filter(|_| rec.snapshots.iter().all(|(n, _)| n.is_some()))
        {
            base = rec
                .snapshots
                .iter()
                .rev()
                .find(|(n, _)| n.is_some_and(|o| o < boundary))
                .map(|(_, u)| u.clone())
                .or(base);
            note(
                &mut result,
                "inherited cumulative prefix excluded using recorded subagent ordinal boundary",
            );
            if !meta["history_base"].is_null() && meta["history_base"] != false {
                base = None;
            }
        } else {
            base = uuid::Uuid::parse_str(parent)
                .ok()
                .and_then(|u| resolve(&u.to_string()).ok())
                .and_then(|p| read_record(&p, parent).ok())
                .and_then(|ancestor| {
                    rec.snapshots
                        .iter()
                        .zip(&ancestor.snapshots)
                        .take_while(|((_, c), (_, p))| c == p)
                        .last()
                        .map(|((_, c), _)| c.clone())
                });
            if base.is_some() {
                note(
                    &mut result,
                    "inherited cumulative prefix subtracted after exact parent snapshot match",
                );
            }
        }
        if base.is_none() {
            note(
                &mut result,
                "fork baseline cannot be determined from recorded boundary or parent prefix; tokens unavailable",
            );
        }
    }
    if let Some(base) = base.filter(|_| rec.last_usage.is_object()) {
        for (field, key) in COUNTS.into_iter().zip([
            "input_tokens",
            "cached_input_tokens",
            "cache_write_input_tokens",
            "output_tokens",
        ]) {
            let previous = if base.as_object().is_some_and(|m| m.is_empty()) {
                Some(0)
            } else {
                base[key].as_u64()
            };
            if let Some(v) = rec.last_usage[key]
                .as_u64()
                .zip(previous)
                .and_then(|(a, b)| a.checked_sub(b))
            {
                result[field] = json!(v);
            } else {
                note(
                    &mut result,
                    format!("{field} missing or cumulative counter decreased"),
                );
            }
        }
    }
    unavailable(&mut result);
    note(
        &mut result,
        "input_tokens includes cached_input_tokens; cache_write_tokens is recorded separately",
    );
    note(
        &mut result,
        "output_tokens includes reasoning as recorded by Codex; reasoning is not added again",
    );
    if rec.models.len() > 1 {
        note(
            &mut result,
            "multiple models recorded; model is the last recorded model; usd unavailable",
        );
    }
    durations(&mut result, rec.stamps, false);
    Ok(result)
}
pub(super) fn read(id: &str) -> Result<Value> {
    let root = home("CODEX_HOME", "~/.codex");
    usage(&find(&root, id)?, id, |parent| find(&root, parent))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn final_counts_and_fork_baselines_match_the_recorded_fixtures() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/session-usage");
        let id = "00000000-0000-4000-8000-000000000001";
        for (fixture, total) in [
            ("codex", Some(150)),
            ("fork-ordinal", Some(50)),
            ("subagent-ordinal", Some(50)),
            ("fork-parent", Some(50)),
            ("fork-unknown", None),
        ] {
            let row = usage(&root.join(format!("{fixture}.jsonl")), id, |_| {
                if fixture == "fork-parent" {
                    Ok(root.join("parent.jsonl"))
                } else {
                    Err("missing".into())
                }
            })
            .unwrap();
            assert_eq!(row["input_tokens"].as_u64(), total, "{fixture}");
        }
    }
}

#[cfg(test)]
mod archived_tests {
    use super::*;
    const ID: &str = "00000000-0000-4000-8000-000000000001";

    #[test]
    fn compressed_archives_require_matching_first_record_and_complete_frame() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(format!("rollout-fixture-{ID}.jsonl.zst"));
        let fixture = include_bytes!("../../tests/fixtures/session-usage/codex.jsonl");
        let frame = zstd::stream::encode_all(fixture.as_slice(), 1).unwrap();
        fs::write(&path, &frame).unwrap();
        let row = usage(&path, ID, |_| Err("missing".into())).unwrap();
        assert_eq!(row["input_tokens"], 150);
        assert!(matches!(read_record(&path,"different"),Err(e) if e == "rollout_identity_differs"));
        fs::write(&path, &frame[..frame.len() - 1]).unwrap();
        assert!(matches!(read_record(&path,ID),Err(e) if e.contains("rollout_zstd_invalid")));
        let oversized = format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"pad\":\"{}\",\"id\":\"{ID}\"}}}}\n",
            "a".repeat(1024 * 1024)
        );
        fs::write(
            &path,
            zstd::stream::encode_all(oversized.as_bytes(), 1).unwrap(),
        )
        .unwrap();
        assert!(matches!(read_record(&path,ID),Err(e) if e == "rollout_record_invalid"));
    }
}
