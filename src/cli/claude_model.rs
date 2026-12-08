//! Relay a model change to the owner's configured desktop command post.
use super::push_if_peer;
use crate::{adapters, wire};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use uuid::Uuid;

fn desktop(route: &Value) -> Result<Value, String> {
    let session = &route["session"];
    let sid = session.as_str().ok_or("Missing Claude session ID")?;
    let cwd = route["cwd"]
        .as_str()
        .ok_or("Missing registered workspace")?;
    let cwd = Path::new(cwd)
        .canonicalize()
        .map_err(|_| "The registered workspace is unavailable")?;
    adapters::claude_peer_session(sid)?;
    let mut found = adapters::claude_live_records()?
        .into_iter()
        .filter(|r| r["sessionId"] == *session && r["entrypoint"] == "claude-desktop");
    match (found.next(), found.next()) {
        (Some(r), None) => {
            let live = r["cwd"]
                .as_str()
                .and_then(|p| Path::new(p).canonicalize().ok());
            if live.as_deref() != Some(&cwd) {
                return Err(
                    "The Claude session workspace differs from the registered route".into(),
                );
            }
            Ok(r)
        }
        _ => {
            Err("The target and command post must be distinct live Claude Desktop sessions".into())
        }
    }
}

fn prepare(
    socket: &Path,
    route: &Value,
    model: &str,
    policy: &Value,
) -> Result<(Value, Value), String> {
    let project = route["project"]
        .as_str()
        .ok_or("Expected a registered route")?;
    let host = desktop(route)?;
    let name = policy["command_post"]["claude"]
        .as_str()
        .ok_or("No Claude Desktop command post configured in policy.json")?;
    let rows = wire::request(
        socket,
        &json!({"op":"routes","project":project}),
        Duration::from_secs(10),
    )?;
    let routes = rows.as_array().ok_or("Expected routes")?;
    let post = routes
        .iter()
        .find(|r| r["name"] == name && r["project"] == project && r["transport"] == "claude-peer")
        .ok_or("No registered Claude peer matches the configured command post")?;
    if post["session"] == route["session"] {
        return Err("The Claude command post cannot switch its own session".into());
    }
    desktop(post)?;
    match routes.iter().find(|r| r["name"] == "model-relay") {
        Some(r) if r["transport"] != "realtime" => {
            return Err("model-relay must be a realtime participant".into());
        }
        Some(_) => {}
        None => {
            let registration = json!({"op":"register","project":project,"name":"model-relay","transport":"realtime","cwd":post["cwd"]});
            wire::request(socket, &registration, Duration::from_secs(10))?;
        }
    }
    let id = Uuid::new_v4();
    let mut fields = json!({"v":1,"op":"set_session_model","id":id,"session_id":route["session"],"model":model,
        "target":route["name"],"project":project,"reply":"bridge-model-reply:"});
    if let Some(s) = host["hostSessionId"]
        .as_str()
        .filter(|s| s.starts_with("local_"))
    {
        fields["desktop_session"] = json!(s);
    }
    fields.sort_all_objects();
    let send = json!({"op":"send-if-current","project":project,"expected_recipient":post,
        "sender":"model-relay","recipient":name,"key":format!("model-request:{id}"),
        "body":format!("bridge-model-request: {fields}")});
    Ok((post.clone(), send))
}

pub(super) fn switch(
    socket: &Path,
    route: &Value,
    model: &str,
    timeout: Duration,
    policy: &Value,
) -> Result<Value, (String, bool)> {
    let (post, request) = prepare(socket, route, model, policy).map_err(|e| (e, false))?;
    let sent = wire::request_detailed(socket, &request, Duration::from_secs(10)).map_err(|e| {
        let ambiguous = !matches!(&e, wire::Error::Connect(_))
            && !matches!(&e, wire::Error::Protocol(s) if s=="Unknown operation" || s=="Recipient route changed");
        (e.to_string(), ambiguous)
    })?;
    let sent = push_if_peer(socket, sent).map_err(|e| (e, true))?;
    let wait = wire::request(
        socket,
        &json!({"op":"wait","id":sent["id"],"timeout":timeout.as_secs_f64()}),
        timeout + Duration::from_secs(5),
    )
    .map_err(|e| (e, true))?;
    let message = wait["replies"]
        .as_array()
        .and_then(|a| a.last())
        .filter(|r| r["return_route"]["session"] == post["session"] && r["reply_to"] == sent["id"]);
    let reply = message.and_then(|r| r["body"].as_str())
        .and_then(|body| body.lines().find_map(|line| line.trim().strip_prefix("bridge-model-reply:")))
        .and_then(|body| serde_json::from_str::<Value>(body).ok())
        .ok_or_else(|| (format!("Model change unconfirmed; inspect the session before issuing another request ({})", sent["id"]), true))?;
    if let Some(e) = reply["error"].as_str() {
        return Err((e.to_string(), reply["uncertain"].as_bool().unwrap_or(false)));
    }
    if !reply["model"].as_str().is_some_and(|s| !s.is_empty()) || !reply["changed"].is_boolean() {
        return Err(("Invalid model change receipt".into(), true));
    }
    let mut result = json!({"session":route["session"],"model":reply["model"],"changed":reply["changed"],"via":post["name"],"request":sent["id"]});
    if reply["applies"].is_string() {
        result["applies"] = reply["applies"].clone();
    }
    Ok(result)
}
