//! Read Antigravity's CLI account catalogue through its common headless JSON writer.
//! The global output flag must precede `models` on CLI 1.5.26.
use super::*;
use crate::sessions::process::Reader;
use std::process::Command;

const ERROR: &str = "MODEL_UNAVAILABLE";

pub(super) fn list(
    executable: &str,
    cwd: &Path,
    policy: &Value,
    timeout: Duration,
) -> Result<Value, &'static str> {
    let mut command = Command::new(executable);
    command
        .args(["--output-format", "json", "models"])
        .current_dir(cwd)
        .env("NO_COLOR", "1");
    let data = Reader::spawn_command(&mut command, false)
        .and_then(|mut p| p.finish(timeout))
        .map_err(|_| ERROR)?;
    let report = serde_json::from_slice(&data).map_err(|_| ERROR)?;
    options(&report, policy)
}

fn options(report: &Value, policy: &Value) -> Result<Value, &'static str> {
    let command = &report["command"];
    if report["status"] != "SUCCESS" || command["name"] != "models" {
        return Err(ERROR);
    }
    let rows = command["data"]["models"]
        .as_array()
        .filter(|r| r.len() <= 10_000)
        .ok_or(ERROR)?;
    let deny: BTreeSet<String> = policy["deny"]["agy"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|s| s.trim().to_lowercase())
        .collect();
    let mut matched = BTreeSet::new();
    let mut blocked = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut display = Vec::new();
    for row in rows {
        if !keys(row, &["id"], &["label"]) {
            return Err(ERROR);
        }
        let id = row["id"].as_str().ok_or(ERROR)?;
        let label = row
            .get("label")
            .map(|v| v.as_str().ok_or(ERROR))
            .transpose()?;
        let key = id.to_lowercase();
        for name in std::iter::once(id).chain(label) {
            let normalized = name.trim().to_lowercase();
            if deny.contains(&normalized) {
                matched.insert(normalized);
                blocked.insert(key.clone());
            }
        }
        if !super::worker::valid_model_id(id) || id.starts_with("MODEL_") {
            continue;
        }
        let label = label
            .filter(|s| {
                !s.trim().is_empty()
                    && s.chars().count() <= 256
                    && s.chars()
                        .all(|c| c.is_alphanumeric() || c == ' ' || c.is_ascii_punctuation())
            })
            .unwrap_or(id);
        if !seen.insert(key.clone()) {
            // CLI names are case insensitive. With two identities sharing a name
            // we cannot determine which one a caller would be referring to.
            blocked.insert(key);
        } else {
            display.push((key, json!({"id":id,"label":label})));
        }
    }
    // CLI metadata contains no Desktop enums or aliases. An unmatched policy
    // entry could refer to one of those names and therefore cannot be evaluated.
    if matched != deny {
        return Err(ERROR);
    }
    let models: Vec<_> = display
        .into_iter()
        .filter(|(key, _)| !blocked.contains(key))
        .take(200)
        .map(|(_, row)| row)
        .collect();
    Ok(json!({"supports_model_selection":false,"default_model":null,"models":models}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    fn report(rows: Value) -> Value {
        json!({"status":"SUCCESS","command":{"name":"models","data":{"models":rows}}})
    }
    #[test]
    fn catalogue_projects_only_safe_rows_and_denies_unevaluable_aliases() {
        let data = report(
            json!([{"id":"sample-1","label":"Sample One"},{"id":"unwanted","label":"Refused"},
            {"id":"same"},{"id":"SAME","label":"collision"},{"id":"MODEL_PRIVATE"},{"id":"unsafe value"},
            {"id":"sample-2","label":"control\ncharacter"}]),
        );
        let result = options(&data, &json!({"deny":{"agy":["refused"]}})).unwrap();
        assert_eq!(
            result,
            json!({"supports_model_selection":false,"default_model":null,"models":[
            {"id":"sample-1","label":"Sample One"},{"id":"sample-2","label":"sample-2"}]})
        );
        assert_eq!(
            options(&data, &json!({"deny":{"agy":["MODEL_INTERNAL_ENUM"]}})),
            Err(ERROR)
        );
        for invalid in [
            report(json!([{"id":true}])),
            report(json!([{"id":"sample","label":42}])),
            report(json!([{"id":"sample","unexpected":"text"}])),
            json!({"status":"ERROR","command":{"name":"models","data":{"models":[]}}}),
        ] {
            assert_eq!(options(&invalid, &json!({})), Err(ERROR));
        }
    }
    #[test]
    fn cli_global_flag_precedes_subcommand_and_failed_or_slow_cli_is_unavailable() {
        let root = tempfile::tempdir().unwrap();
        let exe = root.path().join("agy");
        let read = |timeout| list(exe.to_str().unwrap(), root.path(), &json!({}), timeout);
        let script = |body: &str| {
            std::fs::write(&exe, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o700)).unwrap();
        };
        script(&format!(
            "[ \"$#\" = 3 ] && [ \"$1\" = --output-format ] && [ \"$2\" = json ] && [ \"$3\" = models ] || exit 1\nprintf '%s\\n' '{}'",
            report(json!([{"id":"test"}]))
        ));
        assert_eq!(
            read(Duration::from_secs(2)).unwrap()["models"][0]["id"],
            "test"
        );
        script("echo 'Please sign in' >&2; exit 1");
        assert_eq!(read(Duration::from_secs(2)), Err(ERROR));
        script("exec /bin/sleep 10");
        assert_eq!(read(Duration::from_millis(40)), Err(ERROR));
    }
}
