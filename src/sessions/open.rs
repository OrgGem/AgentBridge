use super::{adapters, canonical_path, process::Reader};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    path::Path,
    thread,
    time::{Duration, Instant},
};

fn launch(cmd: &str, args: &[&str], timeout: Duration) -> Result<(), String> {
    Reader::spawn(cmd, args, false)?.finish(timeout)?;
    Ok(())
}

fn select_new(
    records: &[Value],
    before: &HashSet<String>,
    folder: &Path,
    host: &str,
    opened: i64,
) -> Result<Option<Value>, String> {
    let mut matched = None;
    let mut stray = false;
    for r in records {
        let Some(id) = r["sessionId"].as_str() else {
            continue;
        };
        if before.contains(id) || r["startedAt"].as_i64().is_some_and(|t| t < opened - 5000) {
            continue;
        }
        let is_host = if host == "ide" {
            r["entrypoint"] == "claude-vscode"
        } else {
            r["entrypoint"] == "claude-desktop"
                && r["hostSessionId"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("local_"))
        };
        if !is_host {
            continue;
        }
        let Some(cwd) = r["cwd"].as_str() else {
            continue;
        };
        if !canonical_path(Path::new(cwd))?.starts_with(folder) {
            stray = true;
            continue;
        }
        if matched.is_some() {
            return Err("Multiple new Claude sessions appeared in the requested workspace; register the exact session UUID manually".into());
        }
        matched = Some(r.clone());
    }
    if matched.is_none() && stray && host == "ide" {
        return Err("The new Claude tab opened in a different workspace".into());
    }
    Ok(matched)
}

#[allow(clippy::too_many_arguments)]
pub fn open_claude(
    socket: &Path,
    state_dir: Option<&Path>,
    cwd: &Path,
    title: Option<&str>,
    model: Option<&str>,
    host: &str,
    ide: Option<&str>,
    timeout: f64,
) -> Result<Value, String> {
    if !(0.0 < timeout && timeout <= 3600.0) {
        return Err("Timeout must be between 0 and 3600 seconds".into());
    }
    if !matches!(host, "desktop" | "ide") || (ide.is_some() && host != "ide") {
        return Err("Use --ide with --host ide".into());
    }
    let policy =
        crate::admin::policy::load(&crate::admin::state(socket, state_dir.map(Path::to_owned))?)?;
    if model.is_some()
        || std::env::var_os("AGENT_BRIDGE_CLAUDE_MODEL")
            .filter(|v| !v.is_empty())
            .is_some()
        || policy["defaults"]["claude"].is_string()
    {
        return Err(
            "The Claude composer starts with its host's model and cannot accept a requested model"
                .into(),
        );
    }
    let folder = canonical_path(cwd)?;
    if !folder.is_dir() {
        return Err("Workspace directory does not exist".into());
    }
    let title = title.map(str::trim).filter(|t| !t.is_empty());
    let prompt = title.unwrap_or(
        "agent-bridge: this session was opened to receive peer messages. Wait for them.",
    );
    let ide = ide.unwrap_or("antigravity-ide");
    let deadline = Instant::now() + Duration::from_secs_f64(timeout);
    let left = || {
        deadline.checked_duration_since(Instant::now()).filter(|t| !t.is_zero()).ok_or("Timed out waiting for the new Claude session; check the composer and register the exact session ID")
    };
    let url = if host == "desktop" {
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("folder", folder.to_str().ok_or("Workspace must be UTF-8")?)
            .append_pair("q", prompt)
            .append_pair("source", "url_external")
            .finish();
        format!("claude://code/new?{query}")
    } else {
        let cli = match ide {
            "vscode" => "code",
            "cursor" => "cursor",
            "antigravity-ide" => "antigravity-ide",
            _ => return Err("Unknown Claude IDE".into()),
        };
        launch(
            cli,
            &[folder.to_str().ok_or("Workspace must be UTF-8")?],
            left()?.min(Duration::from_secs(30)),
        )?;
        thread::sleep(left()?.min(Duration::from_secs(3)));
        format!("{ide}://anthropic.claude-code/open")
    };
    let before = adapters::claude_live_records()?
        .into_iter()
        .filter_map(|v| v["sessionId"].as_str().map(str::to_owned))
        .collect();
    let opened = chrono::Utc::now().timestamp_millis();
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    launch(opener, &[&url], left()?.min(Duration::from_secs(10)))?;
    loop {
        left()?;
        if let Some(record) = select_new(
            &adapters::claude_live_records()?,
            &before,
            &folder,
            host,
            opened,
        )? {
            let id = record["sessionId"].as_str().ok_or("Session ID missing")?;
            if let Ok(row) = adapters::claude_peer_session(id)
                && row["cwd"] == record["cwd"]
                && row["pid"] == record["pid"]
            {
                if host == "desktop" {
                    return Ok(
                        json!({"created":true,"session":row,"desktop_session":record["hostSessionId"],"url":url,"prompt":prompt,"warning":null}),
                    );
                }
                return Ok(
                    json!({"created":true,"session":row,"host":"ide","ide":ide,"url":url,"prompt":null,
                "warning":title.map(|_|"--title is ignored for IDE sessions")}),
                );
            }
        }
        thread::sleep(left()?.min(Duration::from_millis(500)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn new_sessions_require_unambiguous_workspace_and_host() {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().canonicalize().unwrap();
        let row = json!({"sessionId":"a","cwd":folder,"entrypoint":"claude-desktop","hostSessionId":"local_1"});
        let before = ["a".to_owned()].into_iter().collect();
        assert!(
            select_new(std::slice::from_ref(&row), &before, &folder, "desktop", 1)
                .unwrap()
                .is_none()
        );
        assert!(
            select_new(
                std::slice::from_ref(&row),
                &HashSet::new(),
                &folder,
                "ide",
                1
            )
            .unwrap()
            .is_none()
        );
        let mut second = row.clone();
        second["sessionId"] = json!("b");
        assert!(
            select_new(
                &[row.clone(), second],
                &HashSet::new(),
                &folder,
                "desktop",
                1
            )
            .is_err()
        );
        assert_eq!(
            select_new(
                std::slice::from_ref(&row),
                &HashSet::new(),
                &folder,
                "desktop",
                1
            )
            .unwrap(),
            Some(row)
        );
    }
}

#[derive(clap::Args)]
pub struct Open {
    #[arg(long, default_value="agy",value_parser=["agy","claude","codex"])]
    pub provider: String,
    #[arg(long)]
    pub cwd: std::path::PathBuf,
    #[arg(long)]
    pub title: Option<String>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long, default_value_t = 180.0)]
    pub timeout: f64,
    #[arg(long, default_value="desktop",value_parser=["desktop","ide"])]
    pub host: String,
    #[arg(long)]
    pub ide: Option<String>,
    #[arg(long)]
    pub state_dir: Option<std::path::PathBuf>,
    #[arg(long)]
    pub register: Option<String>,
    #[arg(long)]
    pub project: Option<String>,
    #[arg(long)]
    pub new: bool,
}

pub fn open_codex_registered(
    socket: &Path,
    opts: &Open,
    executable: Option<&str>,
) -> Result<Value, String> {
    open_codex(socket, opts, executable, false)
}

pub(super) fn open_codex(
    socket: &Path,
    opts: &Open,
    executable: Option<&str>,
    foreground: bool,
) -> Result<Value, String> {
    let mut refused = json!({"created":false,"adopted":false,"registered":false,"uncertain":false,
    "stage":"preflight","session":{"provider":"codex","id":null},"error":null,"registration_error":null});
    let validation = (|| -> Result<_, String> {
        if !(opts.timeout > 0. && opts.timeout <= 3600.) {
            return Err("Timeout must be between 0 and 3600 seconds".into());
        }
        if opts.host != "desktop" || opts.ide.is_some() {
            return Err("Codex requires the desktop host".into());
        }
        let address = match (&opts.project, &opts.register) {
            (None, None) => None,
            (Some(project), Some(name)) => {
                let valid = |s: &str| {
                    s.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
                        && s.bytes().all(|b| {
                            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'
                        })
                };
                if !valid(project) || !valid(name) {
                    return Err("Use lowercase project and participant identifiers".into());
                }
                Some((project, name))
            }
            _ => return Err("--register NAME and --project P must be supplied together".into()),
        };
        let policy =
            crate::admin::policy::load(&crate::admin::state(socket, opts.state_dir.clone())?)
                .map_err(|_| "Codex open stopped: the model policy could not be read")?;
        let (model, source) = if let Some(m) = &opts.model {
            (m.clone(), "--model")
        } else if let Ok(m) = std::env::var("AGENT_BRIDGE_CODEX_MODEL") {
            (m, "AGENT_BRIDGE_CODEX_MODEL")
        } else if let Some(m) = policy["defaults"]["codex"].as_str() {
            (m.to_owned(), "policy")
        } else {
            ("gpt-6.2-sol".into(), "default")
        };
        if model.trim().is_empty() {
            return Err("Requested Codex model is empty".into());
        }
        if policy["deny"]["codex"].as_array().is_some_and(|a| {
            a.iter().any(|v| {
                v.as_str()
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case(model.trim()))
            })
        }) {
            return Err("Requested Codex model is on the owner denylist".into());
        }
        if let Some((p, n)) = address {
            let rows = crate::wire::request(
                socket,
                &json!({"op":"routes","project":p}),
                Duration::from_secs(10),
            )?;
            let rows = rows.as_array().ok_or("Invalid route listing")?;
            if let Some(r) = rows.iter().find(|r| r["name"].as_str() == Some(n.as_str())) {
                refused["route_conflict"] =
                    json!({"transport":r["transport"],"session":r["session"],"cwd":r["cwd"]});
                return Err("Route name is already in use; use a different name".into());
            }
        }
        Ok((
            address,
            model,
            source,
            policy["codex_desktop_wake_permissions"] == "workspace-write",
        ))
    })();
    let (address, model, source, workspace_only) = match validation {
        Ok(v) => v,
        Err(e) => {
            refused["error"] = json!(e);
            return Ok(refused);
        }
    };
    let title = opts
        .title
        .clone()
        .or_else(|| address.map(|(p, n)| format!("{p}/{n}")));
    let mut result = adapters::open_codex_with_options(
        &opts.cwd,
        title.as_deref(),
        &model,
        Duration::from_secs_f64(opts.timeout),
        opts.new,
        foreground,
        workspace_only,
    );
    result["model_source"] = json!(source);
    if let Some((p, n)) = address
        && result["error"].is_null()
        && result["adopted"] == true
    {
        let session = &result["session"];
        if !session["id"]
            .as_str()
            .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok())
            || !session["cwd"].is_string()
        {
            result["error"] = json!("Codex creation returned an unusable identity");
            result["uncertain"] = json!(true);
            return Ok(result);
        }
        let request = json!({"op":"register","name":n,"project":p,"transport":"codex","cwd":session["cwd"],"session":session["id"],"executable":executable});
        match crate::wire::request_detailed(socket, &request, Duration::from_secs(10)) {
            Ok(route)
                if route["name"] == request["name"]
                    && route["project"] == request["project"]
                    && route["session"] == session["id"]
                    && route["transport"] == "codex"
                    && route["cwd"] == session["cwd"] =>
            {
                result["registered"] = json!(true);
                result["route"] = route;
            }
            outcome => {
                let conflict = matches!(&outcome,Err(crate::wire::Error::Protocol(s)) if s=="Route name is already in use; use a different name");
                result["stage"] = json!("registration");
                result["registered"] = json!(false);
                result["uncertain"] = json!(!conflict);
                let msg = if conflict {
                    "Route name is already in use; use a different name"
                } else {
                    "Registration outcome is unconfirmed; inspect routes before acting"
                };
                result["error"] = json!(msg);
                result["registration_error"] = json!(msg);
                result["recovery"] = json!({"project":p,"name":n,"session":request["session"],"cwd":request["cwd"],"action":"Inspect the registered routes and this exact session before registering again"});
            }
        }
    }
    Ok(result)
}
