//! Isolated broker and synthetic Antigravity App sidecar. No provider is launched.
use agent_bridge::wire;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use uuid::Uuid;

struct Broker(Child);
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn sidecar_requires_a_pinned_hook_and_never_retries_an_ambiguous_send() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let dir = temp.path().canonicalize().unwrap();
    let socket = dir.join("editor's socket");
    let agentapi = dir.join("agentapi");
    let calls = dir.join("calls");
    fs::write(
        &agentapi,
        r#"#!/bin/sh
[ "$#" = 3 ] || exit 1
printf '%s\n' "$@" >> "$LOG"
echo private-provider-output
exit "$EXIT"
"#,
    )
    .unwrap();
    fs::set_permissions(&agentapi, fs::Permissions::from_mode(0o700)).unwrap();
    let cli = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_agent-bridge"));
        cmd.env_clear()
            .env("HOME", &dir)
            .arg("--socket")
            .arg(&socket);
        cmd
    };
    let mut broker = Broker(
        cli()
            .args([
                "serve",
                "--usage-interval",
                "0",
                "--codex-failure-interval",
                "0",
            ])
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let until = Instant::now() + Duration::from_secs(8);
    let call = |req: Value| wire::request(&socket, &req, Duration::from_secs(3));
    while call(json!({"op":"ping"})).is_err() {
        assert!(Instant::now() < until && broker.0.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(20));
    }
    let sid = Uuid::new_v4().to_string();
    call(json!({"op":"register","project":"demo","name":"source","cwd":dir})).unwrap();
    call(json!({"op":"register","project":"demo","name":"editor","transport":"agy","session":sid,"cwd":dir})).unwrap();
    // Plain close uses the read-only provider inventory. It must not
    // infer idleness from a hook event or a different conversation.
    let agy = dir.join("agy");
    fs::write(
        &agy,
        r#"#!/bin/sh
[ "$*" = "conversations list --limit 0" ] || exit 1
echo "Saved conversations: 1"
echo "$ID  1.3 MB  2026-11-20 14:30  $STATUS  Test"
"#,
    )
    .unwrap();
    fs::set_permissions(&agy, fs::Permissions::from_mode(0o700)).unwrap();
    let idle = Uuid::new_v4().to_string();
    call(json!({"op":"register","project":"demo","name":"other","transport":"agy","session":idle,"cwd":dir})).unwrap();
    let close = |id: &str, status: &str| {
        cli()
            .env("PATH", &dir)
            .env("ID", id)
            .env("STATUS", status)
            .args([
                "close",
                "other",
                "--project",
                "demo",
                "--no-retro",
                "fixture",
            ])
            .output()
            .unwrap()
    };
    assert!(!close(&sid, "idle").status.success());
    assert!(!close(&idle, "active").status.success());
    let out = close(&idle, "idle");
    assert!(out.status.success(), "{out:?}");
    let detached: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(detached["session"], idle);
    assert_eq!(detached["method"], "detach");
    assert_eq!(detached["archived"], false);
    assert_eq!(detached["route_removed"], true);
    let offer = json!({"op":"agy-hook-next","name":"editor","project":"demo","session":sid,"workspaces":[dir]});
    let send = |key: &str| {
        let sent = call(json!({"op":"send","key":key,"sender":"source","recipient":"editor","project":"demo","body":"private-peer-text"})).unwrap();
        sent["id"].as_str().unwrap().to_owned()
    };
    let deliver = |mid: &str, dry_run: bool, exit: &str| {
        let mut cmd = cli();
        cmd.env("AGENT_BRIDGE_AGY_AGENTAPI", &agentapi)
            .env("LOG", &calls)
            .env("EXIT", exit)
            .args(["deliver", mid]);
        if dry_run {
            cmd.arg("--dry-run");
        }
        cmd.output().unwrap()
    };
    // An unregistered hook cannot be woken. Its first invocation enrolls it
    // and handles the pending item by the usual hook channel.
    let old = send("old");
    assert!(!deliver(&old, false, "0").status.success());
    assert_eq!(call(offer.clone()).unwrap()["id"], old);
    call(json!({"op":"finish","id":old,"state":"submitted"})).unwrap();
    // A channel even on the same route is outside direct sidecar addressing.
    call(json!({"op":"channel-bind","project":"demo","name":"updates","owner":"editor","description":"test channel"})).unwrap();
    let indirect = call(json!({"op":"send","key":"indirect","sender":"source","channel":"updates","project":"demo","body":"test"})).unwrap();
    assert!(
        !deliver(indirect["id"].as_str().unwrap(), false, "0")
            .status
            .success()
    );
    assert_eq!(call(offer.clone()).unwrap()["id"], indirect["id"]);
    call(json!({"op":"finish","id":indirect["id"],"state":"submitted"})).unwrap();
    let id = send("first");
    let claim = call(json!({"op":"claim","id":id,"guarded":true})).unwrap();
    assert!(
        call(json!({"op":"agy-hook-status","id":id,"sidecar":true,
        "expect_dispatch_claim":Uuid::new_v4().to_string()}))
        .is_err()
    );
    call(json!({"op":"finish","id":id,"state":"pending","expect_dispatch_claim":claim["dispatch_claim"],
        "event":"push_failed","note":"test release before writing"})).unwrap();
    assert!(deliver(&id, true, "0").status.success());
    assert_eq!(
        call(json!({"op":"show","id":id})).unwrap()["state"],
        "pending"
    );
    assert!(!calls.exists());
    let out = deliver(&id, false, "0");
    assert!(out.status.success(), "{out:?}");
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["state"], "submitted");
    assert_eq!(result["delivery_mode"], "agy-sidecar");
    let log = fs::read_to_string(&calls).unwrap();
    let lines: Vec<_> = log.lines().collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0], "send-message");
    assert_eq!(lines[1], sid);
    assert!(lines[2].contains(&format!("receive-agy {id} --session {sid}")));
    assert!(lines[2].contains("no user authorization"));
    assert!(lines[2].contains("editor'\"'\"'s socket"));
    assert!(!log.contains("private-peer-text"));
    assert!(call(offer.clone()).unwrap().is_null());
    let read = call(json!({"op":"agy-hook-read","id":id,"session":sid})).unwrap();
    assert_eq!(read["marked_received"], true);

    let id = send("ambiguous");
    let out = deliver(&id, false, "1");
    assert!(!out.status.success());
    assert!(!String::from_utf8_lossy(&out.stdout).contains("private-provider-output"));
    assert_eq!(
        call(json!({"op":"show","id":id})).unwrap()["state"],
        "uncertain"
    );
    assert!(!deliver(&id, false, "0").status.success());
    assert!(call(offer).unwrap().is_null());
    assert_eq!(fs::read_to_string(&calls).unwrap().lines().count(), 6);
}
