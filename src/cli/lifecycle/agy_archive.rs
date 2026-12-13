//! Antigravity App's bundled "conversations" skill documents GetConversation
//! and the partial annotations update. Only set archived on an idle, exact ID.
use super::*;
use crate::adapters::ConversationService;

struct Reservation<'a> {
    socket: &'a Path,
    claim: Value,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.claim["op"] = json!("agy-archive-release");
        let _ = wire::request(self.socket, &self.claim, Duration::from_secs(2));
    }
}

pub(super) fn without_route(socket: &Path, args: &Close, timeout: Duration) -> Result<i32, String> {
    if args.project.is_some()
        || args.remove_worktree
        || args.handoff
        || args.keep_route
        || args.expect_session.is_some()
        || args.requeue_self_archive
        || args.retro_file.is_some()
        || args.notify.is_some()
    {
        return Err("These close options require a registered route NAME --project P".into());
    }
    if args
        .no_retro
        .as_deref()
        .is_some_and(|s| s.trim().is_empty())
    {
        return Err("RETRO_REASON_EMPTY: --no-retro requires a non-empty reason".into());
    }
    let session = Uuid::parse_str(
        args.session
            .as_deref()
            .ok_or("Missing Antigravity session UUID")?,
    )
    .map_err(|_| "Invalid Antigravity session UUID")?
    .to_string();
    let mut result =
        json!({"provider":"agy","transport":"agy","session":session,"route_removed":false});
    run(socket, args, timeout, None, &mut result)?;
    wire::output(&result)?;
    Ok(i32::from(result["archived"] != true))
}

pub(super) fn run(
    socket: &Path,
    args: &Close,
    timeout: Duration,
    route: Option<&Value>,
    result: &mut Value,
) -> Result<(), String> {
    if args.handoff {
        return Err("--handoff requires a Codex route".into());
    }
    let sid = result["session"]
        .as_str()
        .ok_or("Missing Antigravity session UUID")?;
    let directory = args
        .state_dir
        .as_ref()
        .map(|path| {
            wire::expand_home(path)
                .canonicalize()
                .map_err(|_| "Routing snapshot could not be read: check --state-dir")
        })
        .transpose()?;
    let reserved = wire::request(
        socket,
        &json!({
            "op":"agy-archive-reserve","expected_route":route,"session":sid,"state_dir":directory,
            "timeout":timeout.as_secs_f64().ceil() as u64
        }),
        timeout,
    )?;
    if reserved["session"] != sid || !reserved["reservation"].is_string() {
        return Err("Broker did not confirm the Antigravity archive reservation".into());
    }
    let guard = Reservation {
        socket,
        claim: json!({"op":"agy-archive-check","session":sid,"reservation":reserved["reservation"]}),
    };
    let app = ConversationService::connect(timeout)?;
    let before = app.get(sid)?;
    if before["state"]["runState"] != "RUN_STATE_IDLE" {
        return Err(
            "Antigravity did not confirm the conversation is idle. No archive was attempted."
                .into(),
        );
    }
    if wire::request(socket, &guard.claim, timeout)?["reserved"] != true {
        return Err("Broker did not confirm the Antigravity archive reservation".into());
    }
    let already = before["annotations"]["archived"] == true;
    // The write may succeed even if its response is lost. Never retry it.
    let confirmed = already
        || app
            .archive(sid)
            .and_then(|_| app.get(sid))
            .is_ok_and(|c| c["annotations"]["archived"] == true);
    result["host"] = json!("agy");
    result["method"] = json!("archive");
    result["closed"] = json!(confirmed);
    result["archived"] = json!(confirmed);
    result["archive_incomplete"] = json!(!confirmed);
    result["uncertain"] = json!(!confirmed);
    result["restore_confirmed"] = json!(false);
    if confirmed {
        result["status"] = json!("archive_verified");
        result["already_archived"] = json!(already);
    } else {
        result["status"] = json!("archive_unconfirmed");
        result["error"] = json!(
            "Archive outcome unknown. Inspect this conversation in Antigravity before any further action."
        );
    }
    Ok(())
}
