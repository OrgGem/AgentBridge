use super::{lifecycle, transcripts};
use crate::{adapters, admin, wire};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{
    env, fs,
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

fn saved(route: &Value) -> Result<Value, String> {
    let unknown = "The registered Codex Desktop rollout could not be read";
    if !cfg!(target_os = "macos")
        || [
            "CODEX_HOME",
            "CODEX_SQLITE_HOME",
            "CODEX_EXEC_SERVER_URL",
            "AGENT_BRIDGE_CODEX_IPC",
        ]
        .iter()
        .any(|k| env::var_os(k).is_some_and(|s| !s.is_empty()))
    {
        return Err(unknown.into());
    }
    let sid = route["session"].as_str().ok_or(unknown)?;
    let cwd = Path::new(route["cwd"].as_str().ok_or(unknown)?)
        .canonicalize()
        .map_err(|_| unknown)?;
    let home = env::home_dir().ok_or(unknown)?.join(".codex");
    let db = home.join("state_5.sqlite");
    let _verified = transcripts::protected(&db, false).map_err(|_| unknown)?;
    let conn =
        Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|_| unknown)?;
    conn.busy_timeout(Duration::from_millis(150))
        .map_err(|_| unknown)?;
    let (workspace, archived, path): (String, i64, String) = conn
        .query_row(
            "SELECT cwd,archived,rollout_path FROM threads WHERE id=?1",
            [sid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(|_| unknown)?;
    let path = Path::new(&path);
    if archived != 0
        || Path::new(&workspace).canonicalize().ok().as_deref() != Some(&cwd)
        || !path.starts_with(home.join("sessions"))
        || path.canonicalize().ok().as_deref() != Some(path)
        || !path
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|s| s.starts_with("rollout-") && s.ends_with(&format!("-{sid}.jsonl")))
    {
        return Err(unknown.into());
    }
    let file = transcripts::protected(path, false).map_err(|_| unknown)?;
    let initial = file.metadata().map_err(|_| unknown)?;
    let mut reader = BufReader::new(file);
    const MAX_LINE: usize = 4 * 1024 * 1024;
    const MAX_TAIL: u64 = 16 * 1024 * 1024;
    let mut meta = Vec::new();
    reader
        .by_ref()
        .take((MAX_LINE + 1) as u64)
        .read_until(b'\n', &mut meta)
        .map_err(|_| unknown)?;
    if !meta.ends_with(b"\n") || meta.len() > MAX_LINE {
        return Err(unknown.into());
    }
    let record: Value = serde_json::from_slice(&meta).map_err(|_| unknown)?;
    if record["type"] != "session_meta"
        || record["payload"]["id"] != sid
        || record["payload"]["cwd"].as_str() != cwd.to_str()
    {
        return Err(unknown.into());
    }
    let start = initial
        .len()
        .saturating_sub(MAX_TAIL)
        .max(meta.len() as u64)
        .saturating_sub(1);
    reader.seek(SeekFrom::Start(start)).map_err(|_| unknown)?;
    let mut bytes = Vec::new();
    reader
        .take(initial.len() - start)
        .read_to_end(&mut bytes)
        .map_err(|_| unknown)?;
    let current = fs::symlink_metadata(path).map_err(|_| unknown)?;
    if current.dev() != initial.dev()
        || current.ino() != initial.ino()
        || (bytes.len() as u64) != initial.len() - start
        || current.len() < initial.len()
    {
        return Err(unknown.into());
    }
    let mut lines = bytes.split(|b| *b == b'\n');
    lines.next();
    lines.next_back();
    for line in lines.rev() {
        if line.len() > MAX_LINE {
            return Err(unknown.into());
        }
        let item: Value = serde_json::from_slice(line).map_err(|_| unknown)?;
        if item["type"] != "turn_context" {
            continue;
        }
        let ctx = &item["payload"];
        if ctx["cwd"].as_str() != cwd.to_str()
            || !ctx["turn_id"]
                .as_str()
                .is_some_and(|s| Uuid::parse_str(s).is_ok())
        {
            return Err(unknown.into());
        }
        if let Some(model) = ctx["model"]
            .as_str()
            .filter(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
        {
            return Ok(
                json!({"model":model,"session":sid,"source":"Desktop rollout turn_context (last recorded turn)"}),
            );
        }
        break;
    }
    Err("No model recorded in the bounded Codex Desktop rollout".into())
}

pub(super) fn read(route: &Value, timeout: Duration) -> Value {
    let transport = route["transport"].as_str().unwrap_or("unknown");
    let provider = if transport == "claude-peer" {
        "claude"
    } else {
        transport
    };
    let v = match transport {
        "claude" | "claude-peer" => transcripts::claude_model(route),
        "codex" => match adapters::codex_model(route, timeout, None) {
            Err((e, _)) if e == "Default Codex IPC socket unavailable" => saved(route),
            Err((e, _)) => Err(e),
            Ok(v) => Ok(v),
        },
        "realtime" => Err(
            "realtime routes are CLI workers with no provider session; they have no model to read"
                .into(),
        ),
        _ => Err("The live provider model API is unavailable".into()),
    };
    let mut v = v.unwrap_or_else(|e| json!({"model":"unknown","reason":e}));
    v["provider"] = json!(provider);
    v
}

pub(super) fn banned(policy: &Value, provider: &str, name: &str) -> bool {
    let name = name.trim().to_lowercase();
    policy["deny"][provider].as_array().is_some_and(|a| {
        a.iter()
            .any(|s| s.as_str().is_some_and(|v| v.trim().to_lowercase() == name))
    })
}

pub(crate) fn flagged(socket: &Path, route: &Value, timeout: Duration, policy: &Value) -> Value {
    let mut v = read(route, timeout);
    if route["transport"] == "agy"
        && let Ok(live) = super::agy_acp::model(socket, route, None, timeout, policy)
    {
        v = live;
    } else if route["transport"] == "agy"
        && route["project"].is_string()
        && route["name"].is_string()
        && let Ok(status) = wire::request(
            socket,
            &json!({"op":"agy-hook-status","project":route["project"],"name":route["name"],"session":route["session"],"cwd":route["cwd"]}),
            timeout,
        )
        && status["registered"] == true
        && status["model"].is_string()
    {
        v = json!({"provider":"agy","session":route["session"],"model":status["model"],"source":"Antigravity PreInvocation hook (last observed invocation)"});
    }
    let denied = ["model", "model_enum", "label"]
        .iter()
        .filter_map(|k| v[k].as_str())
        .any(|s| banned(policy, v["provider"].as_str().unwrap_or(""), s));
    v["denied"] = json!(denied);
    v
}

pub(super) fn model(
    socket: &Path,
    route: &Value,
    target: Option<&str>,
    timeout: f64,
    state_dir: Option<PathBuf>,
) -> Result<i32, String> {
    let budget = lifecycle::seconds(timeout, 3600)?;
    let policy = admin::policy::load(&admin::state(socket, state_dir)?)?;
    let mut result = if let Some(model) = target {
        let transport = route["transport"]
            .as_str()
            .ok_or("Route has no transport")?;
        let provider = if transport == "claude-peer" {
            "claude"
        } else {
            transport
        };
        if banned(&policy, provider, model) {
            return Err(format!(
                "Model '{model}' is on the {provider} denylist; only a person edits that list"
            ));
        }
        if !matches!(transport, "codex" | "claude" | "claude-peer" | "agy") {
            wire::output(
                &json!({"error":format!("Live model switching is unavailable for {transport} routes"),"unsupported":true}),
            )?;
            return Ok(1);
        }
        let changed = if transport == "agy" {
            super::agy_acp::model(socket, route, Some(model), budget, &policy)
        } else if transport == "codex" {
            adapters::codex_model(route, budget, Some(model))
        } else {
            super::claude_model::switch(socket, route, model, budget, &policy)
        };
        match changed {
            Ok(row) => row,
            Err((e, uncertain)) => {
                wire::output(
                    &json!({"error":e,"uncertain":uncertain,"session":route["session"],"name":route["name"],"model":model}),
                )?;
                return Ok(1);
            }
        }
    } else {
        flagged(socket, route, budget.min(Duration::from_secs(30)), &policy)
    };
    result["name"] = route["name"].clone();
    wire::output(&result)?;
    Ok(0)
}

pub(super) fn by_session(socket: &Path, sid: &str, dir: Option<PathBuf>) -> Result<Value, String> {
    let sid = Uuid::parse_str(sid)
        .map_err(|_| "Invalid Codex session UUID")?
        .to_string();
    let path = admin::state(socket, dir)?.join("routes.json");
    let f = transcripts::protected(&path, false)?;
    if f.metadata().map_err(|e| e.to_string())?.len() > 4 * 1024 * 1024 {
        return Err("Invalid private routing snapshot".into());
    }
    let rows: Value = serde_json::from_reader(f.take(4 * 1024 * 1024 + 1))
        .map_err(|_| "Invalid private routing snapshot")?;
    let mut hits = rows["endpoints"]
        .as_array()
        .ok_or("Invalid private routing snapshot")?
        .iter()
        .filter(|r| r["transport"] == "codex" && r["session"] == sid);
    let found = hits
        .next()
        .ok_or("The exact Codex session is not registered")?;
    if hits.next().is_some() {
        return Err("Session has multiple routes; use model NAME --project P".into());
    }
    let route = lifecycle::route(
        socket,
        found["project"].as_str().ok_or("Invalid route project")?,
        found["name"].as_str().ok_or("Invalid route name")?,
    )?;
    if route["transport"] != "codex" || route["session"] != sid || route.get("closing").is_some() {
        return Err("The registered session has changed or is closing".into());
    }
    Ok(route)
}
