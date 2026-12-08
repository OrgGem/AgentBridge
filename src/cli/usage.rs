use crate::usage::brief;
use serde_json::Value;
use std::{collections::BTreeSet, path::Path};

pub(super) fn message_usage(
    socket: &Path,
    state_dir: Option<&Path>,
    message: &Value,
) -> Option<Value> {
    let mut providers: BTreeSet<&str> = ["route", "return_route"]
        .iter()
        .filter_map(|field| match message[field]["transport"].as_str() {
            Some("claude-peer") => Some("claude"),
            Some(s @ ("codex" | "agy")) => Some(s),
            _ => None,
        })
        .collect();
    if providers.len() > 1 {
        providers.remove("claude");
    }
    let dir = state_dir
        .map(crate::wire::expand_home)
        .unwrap_or_else(|| crate::wire::expand_home(socket).with_extension("state"));
    let mut briefs: Vec<_> = providers.into_iter().map(|p| brief(&dir, p)).collect();
    match briefs.len() {
        0 => None,
        1 => briefs.pop(),
        _ => Some(Value::Array(briefs)),
    }
}
