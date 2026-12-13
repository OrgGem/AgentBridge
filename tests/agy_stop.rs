//! Real broker and hooks with synthetic Antigravity hook input. No vendor process.
use agent_bridge::wire;
use serde_json::{Value, json};
use std::{
    io::Write,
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
fn stop_reserves_once_and_waits_for_provider_confirmation() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let dir = temp.path().canonicalize().unwrap();
    let socket = dir.join("bridge.sock");
    let mut server = Broker(
        Command::new(env!("CARGO_BIN_EXE_agent-bridge"))
            .env_clear()
            .env("HOME", &dir)
            .arg("--socket")
            .arg(&socket)
            .args([
                "serve",
                "--usage-interval",
                "0",
                "--codex-failure-interval",
                "0",
                "--agy-failure-interval",
                "1",
                "--provider-retry-backoff",
                "1",
            ])
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let rpc = |req: Value| wire::request(&socket, &req, Duration::from_secs(3));
    let until = Instant::now() + Duration::from_secs(8);
    while rpc(json!({"op":"ping"})).is_err() {
        assert!(Instant::now() < until && server.0.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(20));
    }
    let sid = Uuid::new_v4().to_string();
    rpc(json!({"op":"register","project":"demo","name":"source","cwd":dir})).unwrap();
    let registration = json!({"op":"register","project":"demo","name":"editor","transport":"agy","session":sid,"cwd":dir});
    rpc(registration.clone()).unwrap();
    let call = |event: &Value, enable: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-bridge-agy-hook"));
        command
            .env_clear()
            .env("HOME", &dir)
            .arg("--socket")
            .arg(&socket)
            .args(["--project", "demo", "--by-session"]);
        if enable {
            command.arg("--continue-on-timeout");
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(event.to_string().as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let pre = |steps: u64| {
        json!({"hookEventName":"PreInvocation","conversationId":sid,"workspacePaths":[dir],
        "invocationNum":0,"initialNumSteps":steps,"lastUserInput":"private operator prompt"})
    };
    let error = json!({"hookEventName":"Stop","conversationId":sid,"workspacePaths":[dir],
        "lastUserInput":"private operator prompt","executionNum":0,"terminationReason":"ERROR","fullyIdle":true,
        "continuationActive":false,"error":"private diagnostic http2: timeout awaiting response headers"});
    let inbox = || {
        let rows = rpc(json!({"op":"inbox","project":"demo","name":"source"})).unwrap();
        Value::Array(
            rows.as_array()
                .unwrap()
                .iter()
                .map(|row| rpc(json!({"op":"show","id":row["id"]})).unwrap())
                .collect(),
        )
    };
    let post = |key: &str| {
        rpc(json!({"op":"send","project":"demo","sender":"source","recipient":"editor","key":key,"body":"peer task"})).unwrap()
    };
    let first = post("first");
    let mut alias = registration.clone();
    alias["name"] = json!("alias");
    rpc(alias).unwrap();
    assert_eq!(call(&pre(1), false), json!({}));
    rpc(json!({"op":"unregister","project":"demo","name":"alias"})).unwrap();
    let mut other = pre(1);
    other["workspacePaths"] = json!(["/"]);
    assert_eq!(call(&other, false), json!({}));
    assert_eq!(call(&error, true), json!({}));
    assert!(inbox().as_array().unwrap().is_empty());
    assert!(
        call(&pre(1), false)
            .to_string()
            .contains(first["id"].as_str().unwrap())
    );
    let mut busy = error.clone();
    busy["fullyIdle"] = json!(false);
    assert_eq!(call(&busy, true), json!({}));
    assert!(inbox().as_array().unwrap().is_empty());
    let mut terminal = error.clone();
    terminal["error"] = json!("private diagnostic unrelated error");
    assert_eq!(call(&terminal, true), json!({}));
    let records = inbox();
    assert_eq!(records.as_array().unwrap().len(), 1);
    assert!(
        records[0]["body"]
            .as_str()
            .unwrap()
            .contains("terminal_error")
    );
    assert_eq!(call(&pre(3), false), json!({}));
    assert_eq!(call(&error, false), json!({}));
    assert_eq!(inbox().as_array().unwrap().len(), 2);
    assert_eq!(call(&pre(5), false), json!({}));
    assert_eq!(call(&error, true)["decision"], "continue");
    let record = inbox()[2].clone();
    let id = &record["id"];
    let status = || rpc(json!({"op":"show","id":id})).unwrap()["provider_retry"]["status"].clone();
    assert_eq!(status(), "reserved");
    assert_eq!(call(&error, true), json!({}));
    assert_eq!(status(), "reserved");
    let mut confirmation = error.clone();
    confirmation["executionNum"] = json!(1);
    confirmation["continuationActive"] = json!(true);
    confirmation["terminationReason"] = json!("NO_TOOL_CALL");
    confirmation["error"] = json!("");
    assert_eq!(call(&pre(7), false), json!({}));
    assert_eq!(call(&confirmation, true), json!({}));
    assert_eq!(status(), "recovered");
    assert_eq!(call(&pre(5), false), json!({}));
    assert_eq!(call(&error, true), json!({}));
    assert_eq!(call(&pre(9), false), json!({}));
    assert_eq!(call(&error, true)["decision"], "continue");
    let retried = inbox()
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["provider_retry"]["status"] == "reserved")
        .unwrap()
        .clone();
    assert_eq!(call(&pre(11), false), json!({}));
    confirmation["terminationReason"] = json!("ERROR");
    confirmation["error"] = error["error"].clone();
    assert_eq!(call(&confirmation, true), json!({}));
    assert_eq!(
        rpc(json!({"op":"show","id":retried["id"]})).unwrap()["provider_retry"]["status"],
        "exhausted"
    );
    // Further input while the Stop callback waits invalidates the grant.
    assert_eq!(call(&pre(13), false), json!({}));
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| call(&error, true));
        let until = Instant::now() + Duration::from_secs(5);
        while !inbox()
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["provider_retry"]["status"] == "waiting")
        {
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(10));
        }
        post("intervening");
        assert_eq!(waiter.join().unwrap(), json!({}));
    });
    assert!(
        inbox()
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["provider_retry"]["status"] == "unsafe")
    );
    let saved = std::fs::read_to_string(dir.join("bridge.state/correspondence.json")).unwrap();
    assert!(!saved.contains("private diagnostic") && !saved.contains("private operator prompt"));
}
