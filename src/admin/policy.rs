use super::*;

pub fn load(dir: &Path) -> Result<Value, String> {
    let path = dir.join("policy.json");
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Ok(json!({
                "path":path,"exists":false,"defaults":{},"deny":{"codex":["gpt-6-astra"]},"command_post":{}
            }));
        }
        Err(e) => return Err(err(e)),
    };
    let data: Value = serde_json::from_reader(file)
        .map_err(|e| format!("{} is not valid JSON: {e}", path.display()))?;
    if !data.is_object() {
        return Err(format!("{} must hold a JSON object", path.display()));
    }
    let mut result = json!({"path":path,"exists":true});
    let nonempty = |v: &Value| v.as_str().is_some_and(|s| !s.trim().is_empty());
    for (field, expected) in [
        ("defaults", "a model name"),
        ("deny", "a list of model names"),
        ("command_post", "a registered route name"),
    ] {
        let object = data.get(field).cloned().unwrap_or_else(|| json!({}));
        if !object.as_object().is_some_and(|o| {
            o.values().all(|v| {
                if field == "deny" {
                    v.as_array().is_some_and(|a| a.iter().all(nonempty))
                } else {
                    nonempty(v)
                }
            })
        }) {
            return Err(format!(
                "{}: \"{field}\" must map a provider to {expected}",
                path.display()
            ));
        }
        result[field] = object;
    }
    for key in ["codex_desktop_wake_permissions", "codex_self_archive"] {
        if let Some(v) = data.get(key) {
            if key == "codex_desktop_wake_permissions" && v != "workspace-write" {
                return Err(format!(
                    "In owner policy.json, \"{key}\" must be omitted or set to \"workspace-write\""
                ));
            }
            if key == "codex_self_archive" && !v.is_boolean() {
                return Err(format!("In owner policy.json, \"{key}\" must be a boolean"));
            }
            result[key] = v.clone();
        }
    }
    Ok(result)
}
