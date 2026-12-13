//! Native client commands for Agent Bridge's broker protocol.
mod agy_acp;
pub(crate) mod archive;
mod args;
mod claude_archive;
mod claude_model;
mod lifecycle;
mod models;
pub(crate) use models::flagged as session_model;
mod post;
mod receive;
mod transcripts;
mod usage;

pub use args::Command;
pub use post::push_if_peer;
pub use receive::{close_notice, peer_text};
pub use transcripts::wake_route;
pub(crate) use transcripts::{claude_wake_eligible, saved_claude_peer_cwd};

use crate::{adapters, wire};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};

const RPC_TIMEOUT: Duration = Duration::from_secs(10);

fn rpc(socket: &Path, request: Value) -> Result<Value, String> {
    wire::request(socket, &request, RPC_TIMEOUT)
}

fn register(socket: &Path, mut args: args::Register) -> Result<Value, String> {
    let mut cwd = args.cwd;
    let mut observation = None;
    if args.new {
        if args.session.is_some() || args.discover {
            return Err("--new cannot be combined with --session or --discover".into());
        }
        let workdir = cwd.as_deref().ok_or("--new requires --cwd")?;
        match args.transport.as_str() {
            "codex" => {
                return crate::sessions::open_codex_registered(
                    socket,
                    &crate::sessions::Open {
                        provider: args.transport,
                        cwd: workdir.into(),
                        register: Some(args.name),
                        project: Some(args.project),
                        title: args.title,
                        model: args.model,
                        timeout: args.timeout,
                        host: args.host,
                        ide: args.ide,
                        state_dir: args.state_dir,
                        new: true,
                    },
                    args.executable.as_deref(),
                );
            }
            "claude-peer" | "agy" => {
                for label in [&args.name, &args.project] {
                    if !label.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
                        || !label.bytes().all(|b| {
                            b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b)
                        })
                    {
                        return Err("Use a lowercase identifier".into());
                    }
                }
                let rows = rpc(socket, json!({"op":"routes","project":args.project}))?;
                let rows = rows
                    .as_array()
                    .filter(|r| r.iter().all(Value::is_object))
                    .ok_or("Registration preflight returned invalid routes")?;
                if rows.iter().any(|r| r["name"] == args.name) {
                    return Err("Route name is already in use; use a different name".into());
                }
                let opened = if args.transport == "agy" {
                    if args.host != "desktop" || args.ide.is_some() {
                        return Err(
                            "New Antigravity conversations require the App desktop host".into()
                        );
                    }
                    let result = crate::sessions::open_agy(
                        socket,
                        args.state_dir.as_deref(),
                        workdir,
                        args.title.as_deref(),
                        args.model.as_deref(),
                        args.timeout,
                    )?;
                    if !result["error"].is_null() {
                        return Ok(result);
                    }
                    result
                } else {
                    crate::sessions::open_claude(
                        socket,
                        args.state_dir.as_deref(),
                        workdir,
                        args.title.as_deref(),
                        args.model.as_deref(),
                        &args.host,
                        args.ide.as_deref(),
                        args.timeout,
                    )?
                };
                args.session = Some(
                    opened["session"]["id"]
                        .as_str()
                        .ok_or("Creation returned no session ID")?
                        .into(),
                );
                cwd = Some(
                    Path::new(
                        opened["session"]["cwd"]
                            .as_str()
                            .ok_or("Creation returned no workspace")?,
                    )
                    .into(),
                );
                observation = Some(opened);
            }
            _ => return Err("The selected transport does not support new sessions".into()),
        }
    }
    if args.discover {
        let sid = args
            .session
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or("--discover requires a CLI transport and exact --session UUID")?;
        if args.transport == "realtime" {
            return Err("--discover requires a CLI transport and exact --session UUID".into());
        }
        let info = crate::sessions::inspect_at(
            socket,
            &args.transport,
            sid,
            args.executable.as_deref(),
            &args.codex_mode,
        )?;
        let discovered = Path::new(
            info["session"]["cwd"]
                .as_str()
                .ok_or("Session has no verified working directory")?,
        )
        .canonicalize()
        .map_err(|e| e.to_string())?;
        if let Some(expected) = &cwd
            && wire::expand_home(expected)
                .canonicalize()
                .map_err(|e| e.to_string())?
                != discovered
        {
            return Err("Requested cwd differs from the discovered session cwd".into());
        }
        cwd = Some(discovered);
        observation = Some(info);
    }
    let cwd = cwd.ok_or("Provide --cwd or use --discover to infer it")?;
    let registration = json!({"op":"register","name":args.name,"project":args.project,
        "cwd":cwd,"session":args.session,"transport":args.transport,"executable":args.executable});
    let mut result = match rpc(socket, registration) {
        Ok(v) => v,
        Err(e) if observation.as_ref().is_some_and(|v| v["created"] == true) => {
            // Recover the new UUID even when the registration reply was lost. Only
            // a second, read-only lookup is safe after the provider session opened.
            let found = rpc(socket, json!({"op":"routes","project":args.project}));
            let (registered, uncertain) = match found.as_ref().ok().and_then(Value::as_array) {
                Some(rows) => (
                    rows.iter().any(|r| {
                        r["project"] == args.project
                            && r["name"] == args.name
                            && r["transport"] == args.transport
                            && r["session"] == args.session.as_deref().unwrap_or("")
                            && r["cwd"] == json!(cwd)
                            && r["executable"] == json!(args.executable)
                    }),
                    false,
                ),
                None => (false, true),
            };
            return Ok(
                json!({"created":true,"session":args.session,"cwd":cwd,"name":args.name,"project":args.project,"transport":args.transport,
                "registered":registered,"registration_uncertain":uncertain,"registration_error":(!registered).then_some(e),"discovery":observation}),
            );
        }
        Err(e) => return Err(e),
    };
    if result["transport"] == "claude-peer" && result["session"].is_string() {
        result["title"] = transcripts::label(&result, false);
    }
    if let Some(info) = observation {
        result["discovery"] = info;
    }
    Ok(result)
}

fn routes(
    socket: &Path,
    project: String,
    no_model: bool,
    state_dir: Option<std::path::PathBuf>,
) -> Result<Value, String> {
    let mut result = rpc(
        socket,
        json!({"op":"routes","project":project,"include_turn_errors":true}),
    )?;
    let policy = if no_model {
        None
    } else {
        Some(crate::admin::policy::load(&crate::admin::state(
            socket, state_dir,
        )?)?)
    };
    for route in result
        .as_array_mut()
        .ok_or("Broker returned invalid routes")?
    {
        if route["transport"] == "codex"
            && let Some(cwd) = route["cwd"].as_str()
            && !Path::new(cwd).is_dir()
        {
            route["cwd_warning"] = json!(format!("Route cwd {cwd} no longer exists."));
        }
        if let Some(policy) = &policy {
            route["model"] = models::flagged(socket, route, Duration::from_secs(5), policy);
        }
    }
    Ok(result)
}

fn show(socket: &Path, id: String) -> Result<Value, String> {
    let mut result = rpc(socket, json!({"op":"show","id":id}))?;
    if result["route"]["transport"] == "codex" {
        match result["state"].as_str() {
            Some("submitted") => result["read_by_recipient"] = json!(false),
            Some("received" | "in_progress" | "answered" | "done") => {
                result["read_by_recipient"] = json!(true)
            }
            _ => {}
        }
    }
    Ok(result)
}

#[cfg(target_os = "macos")]
fn operator_health(socket: &Path, budget: Duration) -> Value {
    let status = wire::request(
        socket,
        &json!({"op":"close-operator-status","explicit":true}),
        budget,
    );
    match status {
        Ok(v) if v.get("operator") == Some(&Value::Null) => json!({"state":"none","reason":null}),
        Ok(v) if v["operator"]["route"].is_object() => {
            match adapters::probe_close_operator(
                socket,
                &v["operator"]["route"],
                budget,
                socket == wire::default_socket(),
            ) {
                Ok(()) => json!({"state":"ok","reason":null}),
                Err(_) => json!({"state":"unavailable","reason":"operator chat cannot be reached"}),
            }
        }
        Err(e) if e == "Unknown operation" => {
            json!({"state":"unavailable","reason":"broker cannot report it"})
        }
        _ => json!({"state":"unavailable","reason":"enrollment unavailable"}),
    }
}

fn ping(socket: &Path) -> Result<Value, String> {
    let mut result = rpc(socket, json!({"op":"ping"}))?;
    if !result.is_object() {
        return Err("Invalid ping response from broker".into());
    }
    result["cli_build"] = json!(crate::BUILD_ID);
    #[cfg(target_os = "macos")]
    {
        let budget = Duration::from_secs(2);
        result["codex_delivery"] = adapters::codex_delivery_health(budget);
        result["close_operator"] = operator_health(socket, budget);
    }
    if result["build"] != crate::BUILD_ID {
        let found = result["build"]
            .as_str()
            .map(|s| format!("is build {s}"))
            .unwrap_or_else(|| "predates build reporting".into());
        result["warning"] = json!(format!(
            "BROKER_BUILD_SKEW: the running broker {found} and this CLI is build {}. Bring both to the same build before trusting a failure.",
            crate::BUILD_ID
        ));
    }
    Ok(result)
}

pub fn run(socket: &Path, cmd: Command) -> Result<i32, String> {
    let result = match cmd {
        Command::AgyAcp(args) => {
            // ACP reserves stdout exclusively for JSON-RPC frames.
            return Ok(agy_acp::run(socket, args).unwrap_or_else(|e| {
                eprintln!("Antigravity ACP: {e}");
                1
            }));
        }
        Command::Register(args) => register(socket, args)?,
        Command::Ping => ping(socket)?,
        Command::Stop {
            name,
            project,
            reason,
            channel,
        } => {
            let fields = match (name, project) {
                (None, None) if reason.is_none() && !channel => json!({"op":"shutdown"}),
                (Some(name), Some(project)) => {
                    json!({"op":"codex-stop","name":name,"project":project,"reason":reason,"channel":channel})
                }
                _ => return Err("A targeted stop needs NAME and --project".into()),
            };
            rpc(socket, fields)?
        }
        Command::Routes {
            project,
            no_model,
            state_dir,
        } => routes(socket, project, no_model, state_dir)?,
        Command::Channels { project } => rpc(socket, json!({"op":"channels","project":project}))?,
        Command::ChannelBind {
            name,
            project,
            owner,
            description,
            expect_generation,
        } => rpc(
            socket,
            json!({
            "op":"channel-bind","name":name,"project":project,"owner":owner,"description":description,
            "expect_generation":expect_generation}),
        )?,
        Command::ChannelClose {
            name,
            project,
            expect_generation,
        } => rpc(
            socket,
            json!({"op":"channel-close","project":project,"name":name,"expect_generation":expect_generation}),
        )?,
        Command::Send { message, one_way } => {
            return post::post(
                socket,
                message.fields(one_way)?,
                message.content.state_dir.as_deref(),
                None,
            );
        }
        Command::Ask { message, timeout } => {
            post::validate_wait(timeout)?;
            return post::post(
                socket,
                message.fields(false)?,
                message.content.state_dir.as_deref(),
                Some(timeout),
            );
        }
        Command::Reply { id, content } => {
            return post::post(
                socket,
                post::reply_fields(id, &content)?,
                content.state_dir.as_deref(),
                None,
            );
        }
        Command::Watch {
            address,
            after,
            instance,
        } => {
            let fields = json!({"op":"watch","project":address.project,"name":address.name,"channel":address.channel,
                "after":after,"instance":instance});
            wire::stream(socket, &fields, None, |event| wire::output(&event))?;
            return Ok(0);
        }
        Command::Inbox {
            address,
            session,
            all,
        } => rpc(
            socket,
            json!({"op":"inbox","project":address.project,
            "name":address.name,"channel":address.channel,"session":session,"all":all}),
        )?,
        Command::Wait { id, timeout } => return post::wait(socket, &id, timeout),
        Command::Conversation { id } => rpc(socket, json!({"op":"conversation","id":id}))?,
        Command::Show { id } => show(socket, id)?,
        Command::Ack { id } => rpc(socket, json!({"op":"ack","id":id}))?,
        Command::Progress { id, note } => {
            rpc(socket, json!({"op":"progress","id":id,"note":note}))?
        }
        Command::Resolve { id, state, note } => rpc(
            socket,
            json!({"op":"resolve","id":id,"state":state,"note":note}),
        )?,
        Command::CloseOperator { id } => archive::close::operator(socket, &id)?,
        Command::ArchiveSweep(args) => return archive::sweep(socket, args),
        Command::Close(args) => return lifecycle::close(socket, *args),
        Command::Wake {
            name,
            project,
            timeout,
        } => return transcripts::wake(socket, &project, &name, timeout),
        Command::Title {
            name,
            project,
            force,
        } => {
            let route = lifecycle::route(socket, &project, &name)?;
            if route["transport"] != "claude-peer" {
                wire::output(
                    &json!({"error":"Titles can be changed only for Claude peer sessions","unsupported":true}),
                )?;
                return Ok(1);
            }
            let mut row = transcripts::label(&route, force);
            row["name"] = json!(name);
            row["project"] = json!(project);
            row["session"] = route["session"].clone();
            wire::output(&row)?;
            return Ok(i32::from(row["state"] == "skipped"));
        }
        Command::Model {
            name,
            project,
            target,
            timeout,
            state_dir,
        } => {
            let route = lifecycle::route(socket, &project, &name)?;
            return models::model(socket, &route, target.as_deref(), timeout, state_dir);
        }
        Command::CodexModel {
            id,
            model,
            timeout,
            state_dir,
        } => {
            let route = models::by_session(socket, &id, state_dir.clone())?;
            return models::model(socket, &route, Some(&model), timeout, state_dir);
        }
        Command::ReceiveCodex { id, reread } => receive::receive(socket, &id, reread)?,
        Command::Deliver {
            id,
            dry_run,
            timeout,
        } => {
            let budget = Duration::try_from_secs_f64(timeout)
                .ok()
                .filter(|t| !t.is_zero())
                .ok_or("Timeout must be a finite positive number")?;
            let start = std::time::Instant::now();
            let message = wire::request(
                socket,
                &json!({"op":"show","id":id}),
                budget.min(RPC_TIMEOUT),
            )?;
            let result = match adapters::deliver_detailed(
                socket,
                &message,
                budget.saturating_sub(start.elapsed()),
                dry_run,
            ) {
                Ok(m) => m,
                Err(e) => {
                    let mut fields = e.details.ok_or_else(|| e.message.clone())?;
                    fields["error"] = json!(e.message);
                    wire::output(&fields)?;
                    return Ok(1);
                }
            };
            let failed = matches!(result["state"].as_str(), Some("failed" | "uncertain"))
                || result["reason"] == "archived";
            wire::output(&result)?;
            return Ok(i32::from(failed));
        }
    };
    let failed = result.get("error").is_some_and(|v| !v.is_null())
        || result
            .get("registration_error")
            .is_some_and(|v| !v.is_null());
    wire::output(&result)?;
    Ok(i32::from(failed))
}

#[cfg(test)]
mod tests;
