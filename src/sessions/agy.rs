use super::{
    Duration, Path, Value,
    adapters::{AgyProject, ConversationService},
    canonical_path, json,
};
use crate::admin;

pub(crate) fn open_agy(
    socket: &Path,
    state_dir: Option<&Path>,
    cwd: &Path,
    title: Option<&str>,
    model: Option<&str>,
    timeout: f64,
) -> Result<Value, String> {
    if !(timeout > 0. && timeout <= 3600.) {
        return Err("Timeout must be positive and at most 3600 seconds".into());
    }
    let cwd = canonical_path(cwd)?;
    let project = AgyProject::for_workspace(&cwd)?;
    let title = title
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| cwd.file_name()?.to_str())
        .unwrap_or("New conversation");
    if !crate::hook::printable(title, 512) {
        return Err("Expected a printable title up to 512 characters".into());
    }
    let policy = admin::policy::load(&admin::state(socket, state_dir.map(Path::to_owned))?)?;
    let model = model
        .or(policy["defaults"]["agy"].as_str())
        .unwrap_or("flash");
    if !crate::hook::printable(model, 128) || model.trim().is_empty() {
        return Err("Invalid Antigravity model".into());
    }
    let timeout = Duration::from_secs_f64(timeout);
    if policy["deny"]["agy"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
    {
        // A label may be denied instead of an ID. Resolve both with the same
        // policy-aware catalogue as the private MCP profile before creating.
        let allowed =
            crate::mcp::agy_models("agy", &cwd, &policy, timeout.min(Duration::from_secs(5)))
                .is_ok_and(|options| {
                    options["models"]
                        .as_array()
                        .is_some_and(|rows| rows.iter().any(|row| row["id"] == model))
                });
        if !allowed {
            return Err("Antigravity model unavailable or denied by owner policy".into());
        }
    }
    let client = ConversationService::connect(timeout)?;
    let uncertain = |id: Option<&str>, reason: String| {
        json!({
            "host":"desktop","created":id.is_some(),"registered":false,"uncertain":true,
            "session":{"provider":"agy","id":id},"error":format!("{reason}. Inspect Antigravity before creating another conversation.")
        })
    };
    let created = match client.create(&project, title, model) {
        Ok(row) => row,
        Err(reason) => return Ok(uncertain(None, reason)),
    };
    let sid = created["id"]
        .as_str()
        .expect("validated by ConversationService");
    if let Err(reason) = client.get(sid).and_then(|row| project.verify(&row)) {
        return Ok(uncertain(Some(sid), reason));
    }
    Ok(
        json!({"host":"desktop","created":true,"uncertain":false,"model":model,"warning":null,
        "session":{"provider":"agy","id":sid,"cwd":cwd,"name":title,"status":"idle","runtime_observed":true}}),
    )
}
