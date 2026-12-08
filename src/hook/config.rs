//! Reversible edits of one managed PreToolUse group in a user's hooks.json.
use crate::wire;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

const MARKER: &str = "Agent Bridge cooperative stop";
const MAX: usize = 1024 * 1024;

struct Document<'a> {
    raw: &'a [u8],
    offset: usize,
    hooks: Option<usize>,
    event: Option<usize>,
}
impl Document<'_> {
    fn skip(&mut self) {
        while self
            .raw
            .get(self.offset)
            .is_some_and(|c| c.is_ascii_whitespace())
        {
            self.offset += 1;
        }
    }
    fn byte(&mut self, b: u8) -> bool {
        self.skip();
        if self.raw.get(self.offset) == Some(&b) {
            self.offset += 1;
            true
        } else {
            false
        }
    }
    fn value(&mut self, path: usize, depth: usize) -> Result<(), String> {
        self.skip();
        if depth > 128 {
            return Err("hooks.json exceeds nesting limit".into());
        }
        if self.byte(b'{') {
            let mut keys = HashSet::new();
            if !self.byte(b'}') {
                loop {
                    self.skip();
                    let mut stream = serde_json::Deserializer::from_slice(&self.raw[self.offset..])
                        .into_iter::<String>();
                    let key = stream
                        .next()
                        .ok_or("Missing object key")?
                        .map_err(|e| e.to_string())?;
                    if !keys.insert(key.clone()) {
                        return Err("hooks.json contains duplicate keys".into());
                    }
                    self.offset += stream.byte_offset();
                    if !self.byte(b':') {
                        return Err("Missing colon".into());
                    }
                    self.skip();
                    let nested = match (path, key.as_str()) {
                        (0, "hooks") => {
                            self.hooks = Some(self.offset);
                            1
                        }
                        (1, "PreToolUse") => {
                            self.event = Some(self.offset);
                            2
                        }
                        _ => 3,
                    };
                    self.value(nested, depth + 1)?;
                    if self.byte(b'}') {
                        break;
                    }
                    if !self.byte(b',') {
                        return Err("Invalid hooks.json object".into());
                    }
                }
            }
        } else if self.byte(b'[') {
            if !self.byte(b']') {
                loop {
                    self.value(3, depth + 1)?;
                    if self.byte(b']') {
                        break;
                    }
                    if !self.byte(b',') {
                        return Err("Invalid hooks.json array".into());
                    }
                }
            }
        } else {
            let mut stream =
                serde_json::Deserializer::from_slice(&self.raw[self.offset..]).into_iter::<Value>();
            stream
                .next()
                .ok_or("Missing value")?
                .map_err(|e| e.to_string())?;
            self.offset += stream.byte_offset();
        }
        Ok(())
    }
}
fn shell_quote(path: &Path) -> Result<String, String> {
    let s = path.to_str().ok_or("Hook command path must be UTF-8")?;
    if s.bytes().any(|b| b.is_ascii_control()) {
        return Err("Hook command path contains a control character".into());
    }
    Ok(format!("'{}'", s.replace('\'', "'\"'\"'")))
}
fn group(socket: &Path) -> Result<Value, String> {
    let binary = std::env::current_exe()
        .map_err(|e| e.to_string())?
        .with_file_name("agent-bridge-stop-hook");
    let socket = std::path::absolute(wire::expand_home(socket)).map_err(|e| e.to_string())?;
    let command = format!(
        "{} --socket {}",
        shell_quote(&binary)?,
        shell_quote(&socket)?
    );
    Ok(json!({"hooks":[{"type":"command","command":command,"timeout":2,"statusMessage":MARKER}]}))
}

struct Plan {
    change: Value,
    after: Option<String>,
}
fn plan(text: Option<&str>, action: &str, group: &Value) -> Result<Plan, String> {
    let raw = text.unwrap_or("{}");
    let config: Value = serde_json::from_str(raw).map_err(|e| e.to_string())?;
    let mut doc = Document {
        raw: raw.as_bytes(),
        offset: 0,
        hooks: None,
        event: None,
    };
    doc.skip();
    let root = doc.offset;
    doc.value(0, 0)?;
    let obj = config.as_object().ok_or("Expected hooks.json object")?;
    let hooks = obj
        .get("hooks")
        .map(|h| h.as_object().ok_or("Expected hooks object"))
        .transpose()?;
    let event = hooks
        .and_then(|h| h.get("PreToolUse"))
        .map(|v| v.as_array().ok_or("Expected PreToolUse array"))
        .transpose()?;
    let owned: Vec<_> = event
        .into_iter()
        .flatten()
        .filter(|g| {
            g["hooks"]
                .as_array()
                .is_some_and(|hooks| hooks.iter().any(|h| h["statusMessage"] == MARKER))
        })
        .collect();
    if owned.len() > 1 {
        return Err("Multiple Agent Bridge hook entries require manual review".into());
    }
    let installed = !owned.is_empty();
    let unchanged = || {
        Ok(Plan {
            change: json!({"installed":installed}),
            after: None,
        })
    };
    if action == "status" || (action == "uninstall" && !installed) {
        return unchanged();
    }
    if installed && owned[0] != group {
        return Err("The managed hook differs from this install; review the marked entry".into());
    }
    if action == "install" && installed {
        return unchanged();
    }
    let entry = serde_json::to_string(group).map_err(|e| e.to_string())?;
    let event_text = format!("\"PreToolUse\":[{entry}]");
    let hooks_text = format!("\"hooks\":{{{event_text}}}");
    let file = format!("{{{hooks_text}}}\n");
    if action == "install" && text.is_none() {
        return Ok(Plan {
            change: json!({"create":file}),
            after: Some(file),
        });
    }
    if action == "uninstall" && raw == file {
        return Ok(Plan {
            change: json!({"delete":file}),
            after: None,
        });
    }
    let mut locations = vec![(root + 1, &hooks_text, !obj.is_empty())];
    if let (Some(pos), Some(h)) = (doc.hooks, hooks) {
        locations.push((pos + 1, &event_text, !h.is_empty()));
    }
    if let (Some(pos), Some(e)) = (doc.event, event) {
        locations.push((pos + 1, &entry, !e.is_empty()));
    }
    let snippet = |s: &str, comma: bool| format!("\n  {s}{}\n", if comma { "," } else { "" });
    if action == "install" {
        let (offset, body, other) = *locations.last().unwrap();
        let added = snippet(body, other);
        let mut after = raw.to_owned();
        after.insert_str(offset, &added);
        return Ok(Plan {
            change: json!({"offset":raw[..offset].chars().count(),"insert":added}),
            after: Some(after),
        });
    }
    for (offset, body, _) in locations {
        for other in [true, false] {
            let removed = snippet(body, other);
            if raw[offset..].starts_with(&removed) {
                let mut after = raw.to_owned();
                after.replace_range(offset..offset + removed.len(), "");
                if serde_json::from_str::<Value>(&after).is_ok() {
                    return Ok(Plan {
                        change: json!({"offset":raw[..offset].chars().count(),"remove":removed}),
                        after: Some(after),
                    });
                }
            }
        }
    }
    Err("Managed hook formatting changed; review the marked entry".into())
}

fn owner_controlled(meta: &fs::Metadata) -> bool {
    meta.uid() == unsafe { libc::getuid() } && meta.mode() & 0o022 == 0
}
fn config_file(path: &Path) -> Result<(Option<String>, u32), String> {
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((None, 0o600)),
        Err(e) => return Err(e.to_string()),
    };
    let meta = file.metadata().map_err(|e| e.to_string())?;
    if !meta.is_file() || !owner_controlled(&meta) || meta.len() > MAX as u64 {
        return Err("Expected owner-controlled hooks.json under 1 MiB".into());
    }
    let mut raw = String::new();
    file.take(MAX as u64 + 1)
        .read_to_string(&mut raw)
        .map_err(|e| e.to_string())?;
    if raw.len() > MAX {
        return Err("hooks.json exceeds size limit".into());
    }
    Ok((Some(raw), meta.mode() & 0o777))
}

pub fn configure(socket: &Path, action: &str, apply: bool) -> Result<Value, String> {
    if action == "status" && apply {
        return Err("--apply requires install or uninstall".into());
    }
    if apply && action == "install" {
        let hook = std::env::current_exe()
            .map_err(|e| e.to_string())?
            .with_file_name("agent-bridge-stop-hook");
        if !fs::metadata(hook).is_ok_and(|m| m.is_file() && m.mode() & 0o111 != 0) {
            return Err("Install agent-bridge-stop-hook alongside agent-bridge with cargo install --locked --path .".into());
        }
    }
    let dir = std::env::var_os("CODEX_HOME")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .map(|p| wire::expand_home(&p))
        .unwrap_or_else(|| wire::expand_home(Path::new("~/.codex")));
    let path = dir.join("hooks.json");
    if apply && action == "install" {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .map_err(|e| e.to_string())?;
    }
    let lock = if apply && dir.try_exists().map_err(|e| e.to_string())? {
        let f = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&dir)
            .map_err(|e| e.to_string())?;
        if !owner_controlled(&f.metadata().map_err(|e| e.to_string())?) {
            return Err("Codex config directory must be owner-controlled".into());
        }
        fs2::FileExt::try_lock_exclusive(&f).map_err(|e| e.to_string())?;
        Some(f)
    } else {
        None
    };
    let (raw, mode) = config_file(&path)?;
    let edit = plan(raw.as_deref(), action, &group(socket)?)?;
    let changed = edit.change.get("installed").is_none();
    if apply && changed {
        if let Some(after) = edit.after {
            let mut tmp = tempfile::NamedTempFile::new_in(&dir).map_err(|e| e.to_string())?;
            tmp.as_file()
                .set_permissions(fs::Permissions::from_mode(mode))
                .map_err(|e| e.to_string())?;
            tmp.write_all(after.as_bytes())
                .and_then(|()| tmp.as_file().sync_all())
                .map_err(|e| e.to_string())?;
            tmp.persist(&path).map_err(|e| e.error.to_string())?;
        } else {
            fs::remove_file(&path).map_err(|e| e.to_string())?;
        }
        lock.as_ref()
            .ok_or("Config directory lock missing")?
            .sync_all()
            .map_err(|e| e.to_string())?;
    }
    let mut result = edit.change;
    result["path"] = json!(path);
    result["changed"] = json!(changed);
    result["applied"] = json!(apply && changed);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preserves_unrelated_groups_and_custom_formatting() {
        let group = group(Path::new("/tmp/demo socket")).unwrap();
        for sample in [
            "  {}\n",
            "{\"other\":\"😸\"}\r\n",
            "{\"hooks\": {}}",
            "{\"hooks\":{\"Stop\":[]}}",
            "{\"hooks\":{\"PreToolUse\":[{\"matcher\":\"Bash\"}]}}",
        ] {
            let edited = plan(Some(sample), "install", &group)
                .unwrap()
                .after
                .unwrap();
            assert_eq!(
                plan(Some(&edited), "uninstall", &group)
                    .unwrap()
                    .after
                    .as_deref(),
                Some(sample)
            );
        }
        assert!(plan(Some("{\"hooks\":{},\"hooks\":{}}"), "install", &group).is_err());
    }
}
