use super::{models, rpc, transcripts};
use crate::{admin, wire};
use clap::Args;
use serde_json::{Value, json};
use std::{
    env,
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

#[derive(Args, serde::Serialize)]
pub struct Close {
    name: Option<String>,
    #[arg(long)]
    project: Option<String>,
    #[arg(long,value_parser=["codex","claude","agy"])]
    provider: Option<String>,
    #[arg(long)]
    session: Option<String>,
    #[arg(long,conflicts_with_all=["no_archive","finish"])]
    archive: bool,
    #[arg(long, conflicts_with = "finish")]
    no_archive: bool,
    #[arg(long)]
    finish: Option<String>,
    #[arg(long)]
    handoff: bool,
    #[arg(long)]
    expect_session: Option<String>,
    #[arg(long)]
    requeue_self_archive: bool,
    #[arg(long)]
    saved_state: bool,
    #[arg(long)]
    keep_route: bool,
    #[arg(long)]
    remove_worktree: bool,
    #[arg(long)]
    landed_in: Option<String>,
    #[arg(long)]
    timeout: Option<f64>,
    #[arg(long, conflicts_with = "no_retro")]
    retro_file: Option<PathBuf>,
    #[arg(long)]
    no_retro: Option<String>,
    #[arg(long)]
    card: Option<String>,
    #[arg(long)]
    tower: Option<String>,
    #[arg(long,default_value="note",value_parser=["stop","repeat","note"])]
    urgency: String,
    #[arg(long, default_value = "")]
    tags: String,
    #[arg(long)]
    notify: Option<String>,
    #[arg(long)]
    store: Option<PathBuf>,
    #[arg(long)]
    state_dir: Option<PathBuf>,
}

pub(super) fn route(socket: &Path, project: &str, name: &str) -> Result<Value, String> {
    rpc(socket, json!({"op":"routes","project":project}))?
        .as_array()
        .ok_or("Broker returned invalid routes")?
        .iter()
        .find(|r| r["name"] == name && r["project"] == project)
        .cloned()
        .ok_or_else(|| format!("No participant '{name}' is registered in project '{project}'"))
}

pub(super) fn seconds(s: f64, max: u32) -> Result<Duration, String> {
    if !s.is_finite() || s <= 0.0 || s > max as f64 {
        return Err(format!("Timeout must be between 0 and {max} seconds"));
    }
    Ok(Duration::from_secs_f64(s))
}

fn close_worktree(args: &Close, route: &Value, report: &mut Value) -> bool {
    if !args.remove_worktree {
        return false;
    }
    if report["closed"] != true
        || report["route_removed"] != true
        || report.get("cleanup_error").is_some()
        || report.get("operator_error").is_some()
        || ((args.archive || args.finish.is_some()) && report["archived"] != true)
    {
        return true;
    }
    let provider = match route["transport"].as_str() {
        Some("claude-peer") => "claude",
        Some(p) => p,
        None => return true,
    };
    if let (Some(cwd), Some(sid)) = (route["cwd"].as_str(), route["session"].as_str()) {
        report["worktree"] = admin::worktrees::remove_closed(
            Path::new(cwd),
            provider,
            sid,
            args.landed_in.as_deref(),
        )
        .unwrap_or_else(|e| json!({"removed":false,"reason":e}));
    }
    report["worktree"]["removed"] != true
}

pub(super) fn archive_view(socket: &Path, route: &Value, result: &Value) -> Result<Value, String> {
    let sid = &route["session"];
    let name = &route["name"];
    let project = &route["project"];
    if result["session"] != *sid
        || result["name"] != *name
        || result["project"] != *project
        || result["transport"] != "codex"
        || !result["route_removed"].is_boolean()
        || (route.get("closing").is_none() && result["archive_path"].as_str().is_none())
    {
        return Err("Broker did not confirm the addressed archive handoff".into());
    }
    let close_id = result["closing"]
        .as_str()
        .filter(|s| Uuid::parse_str(s).is_ok_and(|v| v.to_string() == *s))
        .ok_or("Missing close ID")?;
    let mut view = json!({"name":name,"project":project,"transport":"codex","session":sid,"close_id":close_id,"route_removed":result["route_removed"]});
    if let Some(path) = result["archive_path"].as_str() {
        let archived = matches!(path, "self_archive" | "root_cascade");
        view["archive_path"] = json!(path);
        view["archive_incomplete"] = json!(!archived);
        view["archived"] = json!(archived);
        view["closed"] = json!(archived);
    } else {
        view["archived"] = json!(true);
        view["closed"] = json!(true);
    }
    view["method"] = json!("archive");
    view["host"] = json!("codex");
    view["resumable"] = json!(true);
    view["status"] = if view["archived"] == true {
        if view["route_removed"] == true {
            json!("closed")
        } else {
            json!("archive_verified")
        }
    } else {
        view["archive_path"].clone()
    };
    for key in [
        "cleanup_error",
        "route_error",
        "operator_error",
        "correspondence_cleanup",
        "reason",
        "note",
        "results",
        "count",
        "root_archived",
        "readback",
        "wake_requested",
        "descendant",
        "descendant_state",
        "retro_recorded",
        "retro_error",
        "retro_id",
        "store",
        "notification",
        "identity",
        "rollout_format",
        "operator_receipt",
        "wake_reason",
    ] {
        if let Some(v) = result.get(key) {
            view[key] = v.clone();
        }
    }

    if view["archive_path"] == "pending_self_archive" {
        if !view["reason"].is_string() {
            view["reason"] = json!("archive_unverified");
        }
        if view.get("results").is_none() {
            view["readback"] = json!("unavailable");
            view["root_archived"] = Value::Null;
        }
    }
    if let Some(msg) = result.get("retro_message")
        && view["archived"] == true
        && view["route_removed"] == true
        && msg["id"].is_string()
        && result["notification"]["id"] == msg["id"]
    {
        match super::push_if_peer(socket, msg.clone()) {
            Ok(m) => view["notification"]["state"] = m["state"].clone(),
            Err(e) => {
                view["notification"]["error"] = json!(e);
                view["notification"]["retry"] = json!(false);
            }
        }
    }
    Ok(view)
}

pub(super) fn reservation(socket: &Path, route: &Value, reconciled: bool) -> Result<Value, String> {
    let mut result = route.clone();
    result["archive_path"] = json!("pending_self_archive");
    result["route_removed"] = json!(false);
    result["reason"] = json!(if reconciled {
        "self_archive_reply_unconfirmed"
    } else {
        "self_archive_already_reserved"
    });
    result["note"] = json!("Codex self-archive is already reserved");
    result["wake_requested"] = json!(false);
    result["wake_reason"] = json!("Self-archive is already reserved");
    archive_view(socket, route, &result)
}

fn finish_command(socket: &Path, args: &Close, view: &mut Value) -> Result<(), String> {
    use super::receive::quoted;
    if view["archive_path"] != "pending_self_archive" {
        return Ok(());
    }
    let exe = env::current_exe().map_err(|e| e.to_string())?;
    let address = std::path::absolute(wire::expand_home(socket)).map_err(|e| e.to_string())?;
    let mut words = vec![
        exe.to_str().ok_or("CLI path is not UTF-8")?,
        "--socket",
        address.to_str().ok_or("Socket path is not UTF-8")?,
        "close",
        view["name"].as_str().ok_or("Missing close route")?,
        "--project",
        view["project"].as_str().ok_or("Missing close project")?,
        "--finish",
        view["close_id"].as_str().ok_or("Missing close ID")?,
        "--expect-session",
        view["session"].as_str().ok_or("Missing close session")?,
    ];
    if args.remove_worktree {
        words.push("--remove-worktree");
        if let Some(spec) = args.landed_in.as_deref() {
            words.extend(["--landed-in", spec]);
        }
    }
    let command = words.into_iter().map(quoted).collect::<Vec<_>>().join(" ");
    view["finish_command"] = json!(command);
    Ok(())
}

pub(super) fn close(socket: &Path, args: Close) -> Result<i32, String> {
    let timeout = seconds(
        args.timeout
            .unwrap_or(if args.requeue_self_archive { 120. } else { 10. }),
        600,
    )?;
    if args.saved_state {
        return Err("The saved-state release was removed (#212): Agent Bridge never writes Codex state. Archive the thread natively in Codex, then run close --finish.".into());
    }
    if args.landed_in.is_some() && !args.remove_worktree {
        return Err("--landed-in requires --remove-worktree".into());
    }
    if args.remove_worktree && (args.keep_route || args.handoff) {
        return Err("--remove-worktree cannot be combined with --keep-route or --handoff".into());
    }
    if let Some(spec) = args.landed_in.as_deref() {
        admin::worktrees::validate_landed_in(spec)?;
    }
    if args.name.is_none()
        && args.provider.as_deref() == Some("agy")
        && args.archive
        && args.session.is_some()
    {
        Uuid::parse_str(args.session.as_deref().unwrap())
            .map_err(|_| "Invalid Antigravity session UUID")?;
        return Err("The Antigravity hook cannot archive a Desktop or IDE session. Archive the exact conversation in Antigravity.".into());
    }
    let name = args
        .name
        .as_deref()
        .ok_or("Native close requires a registered route NAME --project P")?;
    let project = args
        .project
        .as_deref()
        .ok_or("close NAME requires --project P")?;
    if args.provider.is_some() || args.session.is_some() {
        return Err(
            "Use close NAME --project P or close --archive --provider agy --session UUID, not both"
                .into(),
        );
    }
    if args.requeue_self_archive && args.finish.is_none() {
        return Err("--requeue-self-archive requires --finish".into());
    }
    let registered = route(socket, project, name)?;
    let sid = &registered["session"];
    if let Some(expected) = &args.expect_session
        && Uuid::parse_str(expected)
            .map_err(|_| "Invalid --expect-session UUID")?
            .to_string()
            != *sid
    {
        return Err("Endpoint does not match --expect-session".into());
    }
    if let Some(finish) = &args.finish {
        if args.keep_route || args.handoff || args.retro_file.is_some() || args.no_retro.is_some() {
            return Err("Finish a prepared handoff without --keep-route, --handoff or new retrospective options".into());
        }
        if args.expect_session.is_none() {
            return Err("--finish requires --expect-session".into());
        }
        let close_id = Uuid::parse_str(finish)
            .map_err(|_| "Invalid close ID")?
            .to_string();
        let op = if args.requeue_self_archive {
            "close-requeue-self-archive"
        } else {
            "close-finish"
        };
        let result = wire::request(
            socket,
            &json!({"op":op,"name":name,"project":project,"close_id":close_id,"session":sid,"timeout":timeout.as_secs_f64()}),
            timeout + Duration::from_secs(45),
        )?;
        if result["session"] != *sid || result["closing"] != close_id {
            return Err("Broker did not confirm the addressed archive handoff".into());
        }
        let mut view = archive_view(socket, &registered, &result)?;
        finish_command(socket, &args, &mut view)?;
        let failed = close_worktree(&args, &registered, &mut view)
            || view["archive_incomplete"] == true
            || view["route_removed"] != true;
        wire::output(&view)?;
        return Ok(i32::from(failed));
    }
    if args.handoff && !args.archive {
        return Err("--handoff requires --archive".into());
    }
    if args.archive
        && registered.get("closing").is_some()
        && registered.get("closing_self_archive").is_none()
    {
        if args.keep_route || (!args.handoff && registered.get("closing_native_scope").is_none()) {
            return Err(
                "Codex route is closing; finish the prepared native archive handoff".into(),
            );
        }
        let result = super::archive::close::resume_handoff(socket, &registered, timeout)?;
        wire::output(&result)?;
        return Ok(i32::from(result.get("operator_error").is_some()));
    }
    if registered["closing_self_archive"] == true
        && args.archive
        && !args.keep_route
        && !args.handoff
    {
        let mut view = reservation(socket, &registered, false)?;
        finish_command(socket, &args, &mut view)?;
        wire::output(&view)?;
        return Ok(1);
    }
    if registered.get("closing").is_some() {
        return Err("Codex route is closing; finish the native archive handoff".into());
    }
    let transport = registered["transport"]
        .as_str()
        .ok_or("Registration has no transport")?;
    let options = serde_json::to_value(&args).map_err(|e| e.to_string())?;
    if args.retro_file.is_none() && args.no_retro.is_none() {
        return Err("RETRO_REQUIRED: provide a retro file or --no-retro reason".into());
    }
    let reading = if args.retro_file.is_some() {
        models::read(&registered, timeout.min(Duration::from_secs(10)))
    } else {
        Value::Null
    };
    let retro =
        admin::retro::prepare_close(socket, &registered, &options, reading["model"].as_str())?;
    if args.archive && transport != "claude-peer" {
        let directory = admin::state(socket, args.state_dir.clone())?;
        let mut result = super::archive::close::start(
            socket,
            &directory,
            &registered,
            args.timeout.map(|_| timeout),
            args.handoff,
            args.keep_route,
            retro,
        )?;
        finish_command(socket, &args, &mut result)?;
        let failed = close_worktree(&args, &registered, &mut result)
            || result.get("cleanup_error").is_some()
            || result.get("operator_error").is_some()
            || result["archive_incomplete"] == true;
        wire::output(&result)?;
        return Ok(i32::from(failed));
    }
    let mut result = json!({"name":name,"project":project,"transport":transport,"session":sid,"archived":false,"route_removed":false});
    match transport {
        "codex" => {
            result["method"] = json!("detach");
            result["closed"] = json!(true);
            result["host"] = json!("codex");
            result["resumable"] = json!(true);
            result["note"] = json!(
                "The transcript is kept in the Codex sidebar; sending a message in that thread resumes the same session."
            );
        }
        "realtime" | "claude" => {
            result["method"] = json!("none");
            result["closed"] = json!(false);
            result["note"] = json!(format!(
                "{transport} routes have no provider session to close"
            ));
        }
        "claude-peer" => {
            if env::var("CLAUDE_CODE_SESSION_ID").ok().as_deref() == sid.as_str() {
                return Err("Refusing to close the calling session itself".into());
            }
            let mut archive = None;
            if args.archive {
                if args.handoff {
                    return Err("--handoff requires a Codex route".into());
                }
                let record =
                    transcripts::live_record(sid.as_str().ok_or("Missing Claude session UUID")?)?
                        .ok_or("Claude session is no longer running")?;
                if record["entrypoint"] != "claude-desktop" {
                    return Err(
                        "Claude Desktop archive requires a registered Desktop session".into(),
                    );
                }
                rpc(
                    socket,
                    json!({"op":"archive-correspondence","expected_route":registered,"check_only":true}),
                )?;
                let target = super::claude_archive::Target::find(&registered)?;
                target.check_host(&record)?;
                archive = Some(target);
            }
            let mut closed = transcripts::stop_peer(&registered, timeout, archive.as_ref())?;
            if let Some(target) = archive {
                closed["method"] = json!("archive");
                let verification = target.apply(Duration::from_secs(5));
                closed["archived"] = json!(verification.is_ok());
                closed["archive_incomplete"] = json!(verification.is_err());
                if let Err(note) = verification {
                    closed["status"] = json!("archive_unconfirmed");
                    closed["note"] = json!(note);
                } else {
                    closed["status"] = json!("archive_verified");
                }
            }
            result.as_object_mut().unwrap().extend(
                closed
                    .as_object()
                    .ok_or("Invalid Claude close result")?
                    .clone(),
            );
        }
        "agy" => {
            // The public CLI reports an open App/CLI database as active, even
            // between turns. Only an explicitly idle, exact ID proves detach
            // is safe. A hook observation alone is historical.
            let inventory = crate::adapters::agy_sessions("agy", timeout)?;
            let session = inventory.iter().find(|row| row["id"] == *sid).ok_or(
                "The registered Antigravity conversation is absent from the CLI inventory",
            )?;
            if session["status"] != "idle" {
                return Err(
                    "Antigravity reports this conversation as active. The route was kept.".into(),
                );
            }
            result["method"] = json!("detach");
            result["closed"] = json!(true);
            result["host"] = json!("agy");
            result["resumable"] = json!(true);
            result["note"] = json!("The conversation remains in Antigravity and can be resumed.");
        }
        _ => return Err("Unsupported transport for close".into()),
    }
    if args.archive && result["archived"] != true {
        result["retro_recorded"] = json!(false);
        result["correspondence_removed"] = json!(false);
        result["cleanup_error"] = json!("Provider archival was not confirmed");
        wire::output(&result)?;
        return Ok(1);
    }
    match admin::retro::record(socket, retro) {
        Ok(receipt) => result
            .as_object_mut()
            .unwrap()
            .extend(receipt.as_object().unwrap().clone()),
        Err(e) => {
            result["retro_recorded"] = json!(false);
            result["retro_error"] = json!(e);
        }
    }
    if args.archive {
        if result["archived"] == true {
            super::archive::close::cleanup(
                socket,
                &registered,
                timeout,
                args.keep_route,
                &mut result,
            );
        }
    } else if !args.keep_route {
        match rpc(
            socket,
            json!({"op":"unregister-if-current","name":name,"project":project,"expected_route":registered}),
        ) {
            Ok(_) => result["route_removed"] = json!(true),
            Err(e) => result["route_note"] = json!(e),
        }
    }
    let failed = close_worktree(&args, &registered, &mut result)
        || result["archive_incomplete"] == true
        || result.get("cleanup_error").is_some();
    wire::output(&result)?;
    Ok(i32::from(failed))
}
