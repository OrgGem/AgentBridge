//! Read session metadata through the vendors' local CLIs.
mod agy;
pub(crate) use agy::open_agy;
pub(crate) mod codex;
mod open;
pub use open::{Open, open_claude, open_codex_registered};
pub(crate) mod process;

use crate::{adapters, wire};
use chrono::{SecondsFormat, Utc};
use clap::{Args, Subcommand};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

#[derive(Subcommand)]
pub enum Command {
    /// Open a new provider session in its own host
    Open(Open),
    /// Read a peer body named by an Antigravity PreInvocation notice
    ReceiveAgy {
        id: String,
        #[arg(long)]
        session: String,
    },
    /// Discover provider sessions without starting a turn
    Sessions(List),
    /// Inspect one exact provider session
    Session {
        #[arg(value_parser=["codex","claude","agy"])]
        provider: String,
        id: String,
        #[arg(long)]
        executable: Option<String>,
        #[arg(long, default_value="auto",value_parser=["auto","shared","saved"])]
        codex_mode: String,
    },
}

#[derive(Args)]
pub struct List {
    #[arg(long, default_value="all",value_parser=["all","codex","claude","agy"])]
    provider: String,
    #[arg(long)]
    cwd: Option<PathBuf>,
    #[arg(long)]
    search: Option<String>,
    #[arg(long, default_value_t = 100)]
    limit: usize,
    #[arg(long, default_value = "codex")]
    codex_executable: String,
    #[arg(long, default_value = "claude")]
    claude_executable: String,
    #[arg(long,default_value="auto",value_parser=["auto","saved","shared"])]
    codex_mode: String,
    #[arg(long, conflicts_with = "no_model")]
    with_model: bool,
    #[arg(long)]
    no_model: bool,
    #[arg(long)]
    state_dir: Option<PathBuf>,
}

fn observed_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, false)
}

fn canonical_path(path: &Path) -> Result<PathBuf, String> {
    let path = wire::expand_home(path);
    match path.canonicalize() {
        Ok(p) => Ok(p),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::path::absolute(path).map_err(|e| e.to_string())
        }
        Err(e) => Err(e.to_string()),
    }
}

fn list_claude(
    exe: &str,
    cwd: Option<&Path>,
    search: Option<&str>,
    limit: usize,
) -> Result<Value, String> {
    let (cmd, args) = if exe == "claude" {
        (
            "/bin/bash",
            vec![
                "-lc",
                "claude \"$@\"",
                "agent-bridge",
                "agents",
                "--json",
                "--all",
            ],
        )
    } else {
        (exe, vec!["agents", "--json", "--all"])
    };
    let raw = process::Reader::spawn(cmd, &args, false)?.finish(Duration::from_secs(10))?;
    let re =
        regex::bytes::Regex::new(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|[()][0-2A-Z])").expect("fixed regex");
    let clean = re.replace_all(&raw, &b""[..]);
    let items: Vec<Value> = serde_json::from_slice(&clean)
        .map_err(|_| "Claude agents did not return a session array")?;
    let folder = cwd.map(canonical_path).transpose()?;
    let search = search.map(str::to_lowercase);
    let mut rows = Vec::new();
    for item in items {
        let path = item["cwd"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("Claude returned a session without a working directory")?;
        let sid = item["sessionId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("Claude returned a session without an ID")?;
        if let Some(folder) = &folder
            && &canonical_path(Path::new(path))? != folder
        {
            continue;
        }
        if let Some(term) = &search
            && !item["name"]
                .as_str()
                .unwrap_or_default()
                .to_lowercase()
                .contains(term)
        {
            continue;
        }
        let id = Uuid::parse_str(sid).map_err(|_| "Claude returned an invalid session ID")?;
        rows.push(json!({"provider":"claude","id":id,"name":item["name"],"cwd":path,"status":item["status"].as_str().unwrap_or("unknown"),
        "runtime_observed":true,"kind":item["kind"],"pid":item["pid"],"observed_at":observed_now(),"scope":"CLI agent registry"}));
    }
    let more = rows.len() > limit;
    rows.truncate(limit);
    Ok(
        json!({"sessions":rows,"more_available":more,"warning":null,"scope":"active interactive/background sessions plus retained completed background sessions"}),
    )
}

fn list_agy(
    exe: &str,
    cwd: Option<&Path>,
    search: Option<&str>,
    limit: usize,
) -> Result<Value, String> {
    if cwd.is_some() {
        return Err("The Antigravity conversations CLI does not expose workspace paths".into());
    }
    let mut rows = adapters::agy_sessions(exe, Duration::from_secs(10))?;
    if let Some(term) = search {
        rows.retain(|row| {
            row["title"]
                .as_str()
                .or_else(|| row["name"].as_str())
                .unwrap_or_default()
                .to_lowercase()
                .contains(&term.to_lowercase())
        });
    }
    let more = rows.len() > limit;
    rows.truncate(limit);
    Ok(
        json!({"sessions":rows,"more_available":more,"warning":null,"scope":"Antigravity CLI conversations"}),
    )
}

/// Merge public saved-session rows with workspace observations from enrolled
/// Desktop/IDE hooks. An observed invocation does not prove the session is idle.
fn list_agy_at(
    socket: &Path,
    exe: &str,
    cwd: Option<&Path>,
    search: Option<&str>,
    limit: usize,
) -> Result<Value, String> {
    let saved = list_agy(exe, None, None, usize::MAX);
    let seen = wire::request(
        socket,
        &json!({"op":"agy-hook-sessions"}),
        Duration::from_secs(2),
    );
    let mut observed = std::collections::BTreeMap::new();
    if let Ok(rows) = seen
        && let Some(rows) = rows.as_array()
    {
        for r in rows {
            if let Some(id) = r["id"].as_str() {
                observed.entry(id.to_owned()).or_insert_with(|| r.clone());
            }
        }
    }
    let only_enrolled = saved.is_err();
    let mut all = match saved {
        Ok(mut page) => page["sessions"]
            .as_array_mut()
            .map(std::mem::take)
            .ok_or("Invalid Antigravity inventory")?,
        Err(e) if observed.is_empty() => return Err(e),
        Err(_) => Vec::new(),
    };
    for r in &mut all {
        if let Some(info) = r["id"].as_str().and_then(|id| observed.remove(id)) {
            for field in ["cwd", "model", "observed_at", "project"] {
                r[field] = info[field].clone();
            }
            r["registered_name"] = info["name"].clone();
        }
    }
    all.extend(observed.into_values());
    let cwd = cwd.map(canonical_path).transpose()?;
    let unscoped = all.iter().filter(|r| !r["cwd"].is_string()).count();
    let search = search.map(str::to_lowercase);
    all.retain(|r| {
        cwd.as_ref()
            .is_none_or(|p| r["cwd"].as_str().is_some_and(|s| Path::new(s) == p))
            && search
                .as_ref()
                .is_none_or(|q| r["name"].as_str().unwrap_or("").to_lowercase().contains(q))
    });
    let more = all.len() > limit;
    all.truncate(limit);
    let warning = if only_enrolled {
        Some("Saved inventory unavailable; showing enrolled hook observations")
    } else if cwd.is_some() && unscoped > 0 {
        Some("Saved sessions without a verified workspace were excluded")
    } else {
        None
    };
    Ok(
        json!({"sessions":all,"more_available":more,"scope":"saved inventory and enrolled hook observations","warning":warning}),
    )
}

pub(crate) fn inspect_at(
    socket: &Path,
    provider: &str,
    sid: &str,
    exe: Option<&str>,
    mode: &str,
) -> Result<Value, String> {
    if provider != "agy" {
        return inspect(provider, sid, exe, mode);
    }
    let sid = Uuid::parse_str(sid)
        .map_err(|_| "Expected an exact session UUID")?
        .to_string();
    let listing = list_agy_at(socket, exe.unwrap_or("agy"), None, None, usize::MAX)?;
    let row = listing["sessions"]
        .as_array()
        .and_then(|a| a.iter().find(|r| r["id"] == sid))
        .ok_or("Antigravity session was not found")?;
    Ok(json!({"session":row,"warning":listing["warning"]}))
}

pub(crate) fn list(
    provider: &str,
    cwd: Option<&Path>,
    search: Option<&str>,
    limit: usize,
    codex_mode: &str,
    codex_executable: &str,
    claude_executable: &str,
) -> Result<Value, String> {
    if limit == 0 {
        return Err("Limit must be positive".into());
    }
    match provider {
        "codex" => codex::list(codex_executable, codex_mode, cwd, search, limit),
        "claude" => list_claude(claude_executable, cwd, search, limit),
        "agy" => list_agy("agy", cwd, search, limit),
        _ => Err("Unknown discovery provider".into()),
    }
}

pub fn inspect(
    provider: &str,
    sid: &str,
    executable: Option<&str>,
    mode: &str,
) -> Result<Value, String> {
    let sid = Uuid::parse_str(sid)
        .map_err(|_| "Expected an exact session UUID")?
        .to_string();
    let listing = match provider {
        "claude-peer" => {
            return Ok(json!({"session":adapters::claude_peer_session(&sid)?, "warning":null}));
        }
        "codex" => return codex::inspect(executable.unwrap_or("codex"), &sid, mode),
        "claude" => list_claude(executable.unwrap_or("claude"), None, None, usize::MAX)?,
        "agy" => list_agy(executable.unwrap_or("agy"), None, None, usize::MAX)?,
        _ => return Err(format!("Unsupported discovery provider: {provider}")),
    };
    let mut found = listing["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["id"] == sid);
    match (found.next(), found.next()) {
        (Some(row), None) => Ok(json!({"session":row,"warning":null})),
        _ => Err(format!(
            "{provider} session is absent or ambiguous in the registry"
        )),
    }
}

pub fn run(socket: &Path, command: Command) -> Result<i32, String> {
    let result = match command {
        Command::ReceiveAgy { id, session } => {
            let read = wire::request(
                socket,
                &json!({"op":"agy-hook-read","id":id,"session":session}),
                Duration::from_secs(10),
            )?;
            let m = &read["message"];
            if m["id"] != id || m["route"]["transport"] != "agy" || m["route"]["session"] != session
            {
                return Err("The broker returned a different recipient".into());
            }
            json!({"id":id,"sender":m["sender"],"text":crate::cli::peer_text(socket,m)?,"provenance":"agent_bridge_peer",
                   "authorization":"none","marked_received":read["marked_received"]})
        }
        Command::Open(opts) => {
            let result = match opts.provider.as_str() {
                "codex" => open::open_codex(socket, &opts, None, true)?,
                "claude" if !opts.new && opts.project.is_none() && opts.register.is_none() => {
                    open_claude(
                        socket,
                        opts.state_dir.as_deref(),
                        &opts.cwd,
                        opts.title.as_deref(),
                        opts.model.as_deref(),
                        &opts.host,
                        opts.ide.as_deref(),
                        opts.timeout,
                    )?
                }
                "agy" if !opts.new && opts.project.is_none() && opts.register.is_none() => {
                    if opts.host != "desktop" || opts.ide.is_some() {
                        return Err(
                            "New Antigravity conversations require the App desktop host".into()
                        );
                    }
                    open_agy(
                        socket,
                        opts.state_dir.as_deref(),
                        &opts.cwd,
                        opts.title.as_deref(),
                        opts.model.as_deref(),
                        opts.timeout,
                    )?
                }
                _ => {
                    return Err(
                        "--register, --project and --new on open apply only to Codex".into(),
                    );
                }
            };
            wire::output(&result)?;
            return Ok(i32::from(!result["error"].is_null()));
        }
        Command::Session {
            provider,
            id,
            executable,
            codex_mode,
        } => inspect_at(socket, &provider, &id, executable.as_deref(), &codex_mode)?,
        Command::Sessions(opts) => {
            if opts.limit == 0 {
                return Err("Limit must be positive".into());
            }
            let policy = opts
                .with_model
                .then(|| crate::admin::policy::load(&crate::admin::state(socket, opts.state_dir)?))
                .transpose()?;
            let mut result = json!({"providers":{},"errors":{}});
            for provider in ["codex", "claude", "agy"] {
                if opts.provider != "all" && opts.provider != provider {
                    continue;
                }
                let cwd = opts.cwd.as_deref();
                let search = opts.search.as_deref();
                let found = if provider == "agy" {
                    list_agy_at(socket, "agy", cwd, search, opts.limit)
                } else {
                    list(
                        provider,
                        cwd,
                        search,
                        opts.limit,
                        &opts.codex_mode,
                        &opts.codex_executable,
                        &opts.claude_executable,
                    )
                };
                match found {
                    Ok(mut page) => {
                        if let Some(policy) = &policy
                            && let Some(rows) = page["sessions"].as_array_mut()
                        {
                            for row in rows {
                                let transport = if provider == "claude" {
                                    "claude-peer"
                                } else {
                                    provider
                                };
                                let route = json!({"transport":transport,"session":row["id"],"cwd":row["cwd"],"project":row["project"],"name":row.get("registered_name").unwrap_or(&row["name"])});
                                row["model"] = crate::cli::session_model(
                                    socket,
                                    &route,
                                    Duration::from_secs(10),
                                    policy,
                                );
                            }
                        }
                        result["providers"][provider] = page;
                    }
                    Err(e) => result["errors"][provider] = json!(e),
                }
            }
            result
        }
    };
    wire::output(&result)?;
    Ok(i32::from(
        result["errors"].as_object().is_some_and(|e| !e.is_empty()),
    ))
}

/// Complete inventory for worktree checks. A provider missing an identity, cwd or
/// reliable runtime state cannot establish that a worktree is idle.
pub fn list_for_worktrees(provider: &str) -> Result<Value, String> {
    let result = match provider {
        "claude" => list_claude("claude", None, None, usize::MAX)?,
        "codex" => codex::list("codex", "shared", None, None, 1_000_000)?,
        "agy" => list_agy("agy", None, None, usize::MAX)?,
        _ => return Err("Unknown provider".into()),
    };
    if result["more_available"] != false
        || result["sessions"].as_array().is_none_or(|rows| {
            rows.iter().any(|r| {
                !r["id"].is_string()
                    || !r["cwd"].is_string()
                    || !r["status"]
                        .as_str()
                        .is_some_and(|s| !s.is_empty() && s != "unknown")
            })
        })
    {
        return Err(format!("{provider} session inventory is incomplete"));
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
