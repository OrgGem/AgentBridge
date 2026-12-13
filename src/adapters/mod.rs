//! Transports for correspondence addressed to a registered local session.
mod conversations;
pub(crate) use conversations::{ConversationService, Project as AgyProject};
mod agy;
mod claim;
mod claude;
mod codex;
mod codex_open;
mod codex_queue;
pub(crate) use codex_queue::{ArchiveQueue, DesktopQueue, QueueSubmission, desktop_helpers};
mod codex_queue_open;
pub use codex_open::{open_codex, open_codex_with_options};
mod process;
pub(crate) use agy::agy_sidecar;
pub use agy::{agy_notice, agy_sessions};
pub use claude::{claude_live_records, claude_peer_session, verify_claude_pid};
pub use codex::{codex_model, codex_models};
pub(crate) use codex::{codex_observation, codex_resume};

use crate::wire;
use serde_json::{Value, json};
use socket2::{Domain, SockAddr, Socket, Type};
use std::fs;
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};
use uuid::Uuid;

const MAX_FRAME: usize = 1024 * 1024;
const BROKER_TIME: Duration = Duration::from_secs(10);
type DispatchResult<T> = Result<T, Failure>;

#[derive(Debug)]
enum Failure {
    Before(&'static str),
    Uncertain(&'static str),
    Archived,
}
impl Failure {
    fn text(&self) -> &'static str {
        match self {
            Self::Before(s) | Self::Uncertain(s) => s,
            Self::Archived => "Codex thread is archived. Message was not delivered.",
        }
    }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|t| !t.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}

fn owned_directory(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .is_ok_and(|m| m.is_dir() && m.uid() == unsafe { libc::getuid() } && m.mode() & 0o022 == 0)
}

fn validate_socket(path: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if !path.is_absolute()
        || !meta.file_type().is_socket()
        || meta.uid() != unsafe { libc::getuid() }
        || !path.parent().is_some_and(owned_directory)
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

fn private_connection(path: &Path, deadline: Instant) -> io::Result<UnixStream> {
    validate_socket(path)?;
    let sock = Socket::new(Domain::UNIX, Type::STREAM, None)?;
    sock.connect_timeout(&SockAddr::unix(path)?, remaining(deadline)?)?;
    Ok(sock.into())
}

fn uuid_field(obj: &Value, key: &str) -> Result<String, String> {
    obj[key]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok())
        .map(|id| id.to_string())
        .ok_or_else(|| format!("Invalid {key} UUID"))
}

fn rpc(
    path: &Path,
    id: &str,
    op: &str,
    mut fields: Value,
    timeout: Duration,
) -> Result<Value, String> {
    fields["op"] = json!(op);
    fields["id"] = json!(id);
    wire::request(path, &fields, timeout)
}

#[derive(Debug)]
pub(crate) struct DeliveryError {
    pub message: String,
    pub details: Option<Value>,
}
impl From<String> for DeliveryError {
    fn from(message: String) -> Self {
        Self {
            message,
            details: None,
        }
    }
}
impl From<&str> for DeliveryError {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}
impl DeliveryError {
    fn unconfirmed(id: &str, stage: &str) -> Self {
        Self {
            message: format!(
                "Claude delivery {stage} was not confirmed. Inspect message {id} before resolving."
            ),
            details: Some(json!({"id":id,"state":"unknown","stage":stage,"uncertain":true})),
        }
    }
}

pub(crate) fn deliver_detailed(
    socket: &Path,
    message: &Value,
    timeout: Duration,
    dry_run: bool,
) -> Result<Value, DeliveryError> {
    dispatch(socket, message, timeout, dry_run, None, None)
}

/// Claim exactly once before the provider write. A missing settlement leaves the broker
/// claim intact; only an operator can reconcile a potentially delivered message.
pub fn deliver(
    socket: &Path,
    message: &Value,
    timeout: Duration,
    dry_run: bool,
) -> Result<Value, String> {
    deliver_detailed(socket, message, timeout, dry_run).map_err(|e| e.message)
}

/// Send a broker-created control pointer only after a successful close-dispatch lookup.
pub fn deliver_close(
    socket: &Path,
    message: &Value,
    timeout: Duration,
    guarded: bool,
) -> Result<Value, String> {
    if message["route"]["transport"] != "codex"
        || uuid_field(&message["close_request"], "close_id").is_err()
    {
        return Err("Expected a broker close operator handoff".into());
    }
    dispatch(socket, message, timeout, false, None, Some(guarded)).map_err(|e| e.message)
}

pub(crate) fn auto_deliver(
    socket: &Path,
    message: &Value,
    instance: &str,
) -> Result<Value, String> {
    if !matches!(
        message["route"]["transport"].as_str(),
        Some("codex" | "claude-peer" | "agy")
    ) {
        return Err("Unsupported automatic delivery transport".into());
    }
    dispatch(
        socket,
        message,
        Duration::from_secs(30),
        false,
        Some(instance),
        None,
    )
    .map_err(|e| e.message)
}

fn confirmed_claim(claim: &Value, mid: &str) -> Result<Option<String>, String> {
    if let Some(token) = claim["dispatch_claim"]
        .as_str()
        .filter(|t| Uuid::parse_str(t).is_ok())
    {
        Ok(Some(token.to_owned()))
    } else if claim["id"] == mid && claim["state"] == "dispatching" {
        Ok(None)
    } else {
        Err("Broker reply did not confirm the delivery claim".into())
    }
}
fn dispatch(
    socket: &Path,
    message: &Value,
    timeout: Duration,
    dry_run: bool,
    auto: Option<&str>,
    close: Option<bool>,
) -> Result<Value, DeliveryError> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .filter(|_| !timeout.is_zero())
        .ok_or("Invalid delivery timeout")?;
    let mid = uuid_field(message, "id")?;
    let route = &message["route"];
    let transport = route["transport"].as_str().ok_or("Missing transport")?;
    if message.get("close_request").is_some() && close.is_none() {
        return Err("A close handoff cannot be delivered manually".into());
    }
    if message["reason"] == "archived" {
        return Err(Failure::Archived.text().into());
    }
    if !dry_run && message["state"] != "pending" {
        return Err("Only pending messages may be delivered".into());
    }
    match transport {
        "codex" | "claude-peer" | "claude" => {}
        "agy" => {
            let status = rpc(
                socket,
                &mid,
                "agy-hook-status",
                json!({}),
                remaining(deadline).map_err(|_| "Delivery timed out")?,
            )?;
            if status["registered"] != true {
                return Err(format!(
                    "Message {mid} is pending: the addressed Antigravity session has no enrolled PreInvocation hook"
                ).into());
            }
            if auto.is_some() || std::env::var_os("AGENT_BRIDGE_AGY_AGENTAPI").is_some() {
                return agy::deliver(socket, message, deadline, dry_run, auto).map_err(Into::into);
            }
            let mut result = message.clone();
            result["delivery_mode"] = json!("pre-invocation-hook");
            if dry_run {
                result["sent"] = json!(false);
            }
            return Ok(result);
        }
        "realtime" => {
            return Err(
                "Realtime route: subscribe with watch; no external CLI dispatch needed".into(),
            );
        }
        _ => return Err("Unknown transport".into()),
    }
    let session = uuid_field(route, "session")?;
    let cwd = route["cwd"]
        .as_str()
        .filter(|s| Path::new(s).is_absolute())
        .ok_or("Registered working directory is missing")?;
    if transport == "claude" && !dry_run && !Path::new(cwd).is_dir() {
        return Err("Registered working directory is missing".into());
    }
    let text = if close.is_some() {
        crate::cli::close_notice(socket, &mid)?
    } else {
        crate::cli::peer_text(socket, message)?
    };
    let allow_queue =
        transport == "codex" && close != Some(false) && codex_queue::permitted(socket);
    let mut behind = None;
    let token = if dry_run {
        None
    } else if transport == "claude-peer" {
        let (claim, waited) = claim::acquire(socket, &mid, deadline, auto)?;
        behind = waited;
        claim
    } else {
        let mut fields = json!({"guarded":!allow_queue});
        if close.is_some() {
            fields["close_id"] = message["close_request"]["close_id"].clone();
        }
        if let Some(instance) = auto {
            fields["auto_delivery_instance"] = json!(instance);
        }
        let claim = rpc(
            socket,
            &mid,
            "claim",
            fields,
            remaining(deadline)
                .map_err(|_| "Delivery timed out")?
                .min(BROKER_TIME),
        )?;
        confirmed_claim(&claim, &mid)?
    };
    let mut wake = None;
    let result = match transport {
        "codex" => codex::deliver(route, &mid, &session, cwd, &text, deadline, dry_run),
        "claude-peer" => claude::peer(message, &session, cwd, &text, deadline, dry_run, &mut wake),
        "claude" => claude::dedicated(route, &session, cwd, &text, deadline, dry_run),
        _ => unreachable!(),
    };
    let result = match result {
        Err(Failure::Before(
            "Codex Desktop IPC socket is missing. Message was not delivered."
            | "Codex Desktop IPC socket has no listening server. Message was not delivered.",
        )) if allow_queue => codex_queue::deliver(
            socket,
            route,
            &mid,
            &session,
            deadline,
            dry_run,
            close.is_some(),
        ),
        other => other,
    };
    if dry_run {
        return result
            .map(|mut r| {
                r["state"] = message["state"].clone();
                r
            })
            .map_err(|e| e.text().into());
    }
    let queue_accepted = result.as_ref().is_ok_and(|r| r["delivery_mode"] == "queue");
    let mut fields = match &result {
        Err(Failure::Archived) => {
            json!({"state":"failed","reason":"archived","event":"push_failed"})
        }
        Err(Failure::Before(note)) => json!({"state":"pending","note":note,"event":"push_failed"}),
        Err(Failure::Uncertain(note)) => json!({"state":"uncertain","note":note}),
        Ok(receipt) if transport == "claude" => {
            // Reply and parent settlement are one broker operation.
            match rpc(
                socket,
                &mid,
                "reply",
                json!({"body":receipt["result"],"key":format!("cli-response:{mid}")}),
                BROKER_TIME,
            ) {
                Ok(_) => {
                    return rpc(socket, &mid, "show", json!({}), BROKER_TIME).map_err(Into::into);
                }
                // The reply may already be durable. finish respects a settled parent.
                Err(_) => {
                    json!({"state":"uncertain","note":"Could not confirm the Claude reply; inspect the conversation before resolving"})
                }
            }
        }
        Ok(receipt) => {
            let mut fields = json!({"state":"submitted","event":"pushed","note":receipt["note"]});
            if let Some(id) = receipt.get("turn_id") {
                fields["codex_turn_id"] = id.clone();
            }
            fields
        }
    };
    if let Some(w) = wake.as_ref() {
        fields["wake"] = w.clone();
    }
    if queue_accepted {
        fields["codex_queue_accepted"] = json!(true);
    }
    if let Some(t) = token {
        fields["expect_dispatch_claim"] = json!(t);
    }
    let finish_budget = if transport == "claude-peer" && fields["state"] == "pending" {
        remaining(deadline)
            .map_err(|_| DeliveryError::unconfirmed(&mid, "finish"))?
            .min(BROKER_TIME)
    } else {
        BROKER_TIME
    };
    let mut saved = match rpc(socket, &mid, "finish", fields, finish_budget) {
        Ok(saved)
            if transport != "claude-peer" || (saved["id"] == mid && saved["state"].is_string()) =>
        {
            saved
        }
        _ if transport == "claude-peer" => return Err(DeliveryError::unconfirmed(&mid, "finish")),
        Err(e) => return Err(format!("Broker did not confirm settlement of {mid}: {e}").into()),
        Ok(_) => unreachable!(),
    };
    if saved["codex_queue_read"] == "retrieved"
        || (result.is_err()
            && close.is_some()
            && matches!(saved["state"].as_str(), Some("in_progress" | "done")))
    {
        return Ok(saved);
    }
    if let Err(e) = result {
        return Err(format!(
            "{} (message {mid}, state {})",
            e.text(),
            saved["state"].as_str().unwrap_or("unknown")
        )
        .into());
    }
    if !matches!(
        saved["state"].as_str(),
        Some("submitted" | "received" | "in_progress" | "answered" | "done")
    ) {
        return Err(format!("Broker did not confirm delivery of {mid}; inspect its state").into());
    }
    if let Some(w) = wake {
        saved["wake"] = w;
    }
    if let Some(waited) = behind {
        saved["behind"] = waited;
    }
    if queue_accepted {
        let reserved = saved
            .as_object_mut()
            .and_then(|o| o.remove("queue_wake_reserved"))
            == Some(json!(true));
        saved["delivery_path"] = json!("codex-desktop-queue");
        let wake = if reserved {
            codex_queue::wake(&session)
        } else {
            Err("The broker did not confirm a new queue wake reservation".into())
        };
        saved["wake_requested"] = json!(wake.is_ok());
        if let Err(e) = wake {
            saved["wake_reason"] = json!(e);
        }
    }
    Ok(saved)
}

/// Check the exact enrolled operator before mutating broker handoff state.
pub fn probe_close_operator(
    socket: &Path,
    route: &Value,
    timeout: Duration,
    guarded: bool,
) -> Result<(), String> {
    probe_codex(socket, route, timeout, guarded).map(|_| ())
}

/// Read-only transport preflight. A registered exact IPC owner or a verified signed queue may accept the route.
pub fn probe_codex(
    socket: &Path,
    route: &Value,
    timeout: Duration,
    allow_queue: bool,
) -> Result<Value, String> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .filter(|_| !timeout.is_zero())
        .ok_or("Invalid Codex availability deadline")?;
    if route["transport"] != "codex" {
        return Err("Availability check requires a registered Codex route".into());
    }
    let sid = uuid_field(route, "session")?;
    let cwd = route["cwd"]
        .as_str()
        .filter(|s| Path::new(s).is_absolute())
        .ok_or("Missing registered workspace")?;
    let result = codex::deliver(route, "", &sid, cwd, "", deadline, true);
    match result {
        Err(Failure::Before(
            "Codex Desktop IPC socket is missing. Message was not delivered."
            | "Codex Desktop IPC socket has no listening server. Message was not delivered.",
        )) if allow_queue && codex_queue::permitted(socket) => {
            codex_queue::deliver(socket, route, "", &sid, deadline, true, false)
                .map_err(|e| e.text().into())
        }
        other => other.map_err(|e| e.text().into()),
    }
}

/// Return local transport availability without sending an IPC request or launching a provider.
pub fn codex_delivery_health(timeout: Duration) -> Value {
    let unavailable = |why: &str| json!({"path":"unavailable","reason":why});
    let Some(deadline) = Instant::now()
        .checked_add(timeout)
        .filter(|_| !timeout.is_zero())
    else {
        return unavailable("health check timed out");
    };
    let Some(path) = codex::endpoint() else {
        return unavailable("non-default Codex configuration");
    };
    match private_connection(&path, Instant::now() + timeout / 4) {
        Ok(_) => return json!({"path":"ipc","reason":null}),
        Err(_) if !codex_queue::permitted(&wire::default_socket()) => {
            return unavailable("non-default Codex configuration");
        }
        Err(e)
            if !matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            return unavailable("Codex IPC socket unusable");
        }
        _ => {}
    }
    let Some(queue) = std::env::home_dir().map(|p| p.join(".codex/queue_1.sqlite")) else {
        return unavailable("queue store missing or not owned");
    };
    if !codex_queue::owned_file(&queue) {
        return unavailable("queue store missing or not owned");
    }
    if codex_queue::verify_owner(&queue, deadline).is_err() {
        return unavailable(if Instant::now() >= deadline {
            "queue owner check timed out"
        } else {
            "no single Desktop queue owner"
        });
    }
    json!({"path":"desktop-queue","reason":null})
}
