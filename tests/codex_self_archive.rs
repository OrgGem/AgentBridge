//! Exercise the compiled CLI with a disposable saved profile and a broker
//! that commits the reservation but loses its first self-archive response.
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    process::Command,
    thread,
};
use uuid::Uuid;

#[test]
fn lost_reply_and_repeated_close_only_report_the_existing_reservation() {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let socket = root.join("demo's socket");
    let listener = UnixListener::bind(&socket).unwrap();
    let dir = socket.with_extension("state");
    fs::create_dir(&dir).unwrap();
    let sid = Uuid::new_v4().to_string();
    let close = Uuid::new_v4().to_string();
    let mut route = json!({"name":"worker","project":"demo","cwd":root,"session":sid,"transport":"codex","executable":null});
    let routes = dir.join("routes.json");
    fs::write(
        &routes,
        json!({"version":1,"endpoints":[route],"channels":[]}).to_string(),
    )
    .unwrap();
    fs::set_permissions(&routes, fs::Permissions::from_mode(0o600)).unwrap();
    let db = Connection::open(root.join("state_5.sqlite")).unwrap();
    db.execute_batch("CREATE TABLE threads(id TEXT PRIMARY KEY,title TEXT,cwd TEXT,updated_at INTEGER,archived INTEGER,archived_at INTEGER,rollout_path TEXT);CREATE TABLE thread_spawn_edges(parent_thread_id TEXT,child_thread_id TEXT)").unwrap();
    db.execute(
        "INSERT INTO threads VALUES (?1,'demo',?2,0,0,NULL,NULL)",
        [&sid[..], root.to_str().unwrap()],
    )
    .unwrap();
    let lsof = root.join("lsof");
    fs::write(
        &lsof,
        "#!/bin/sh\nprintf 'p10\\0cshell\\0n/fixture\\0\\n'\n",
    )
    .unwrap();
    fs::set_permissions(lsof, fs::Permissions::from_mode(0o700)).unwrap();
    let cid = close.clone();
    let broker = thread::spawn(move || {
        let mut calls = Vec::new();
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut line = String::new();
            if BufReader::new(&stream).read_line(&mut line).unwrap() == 0 {
                break;
            }
            let request: Value = serde_json::from_str(&line).unwrap();
            let op = request["op"].as_str().unwrap();
            calls.push(op.to_owned());
            let result = match op {
                "routes" => json!([route]),
                "archive-correspondence" => json!({"supported":true}),
                "close-operator-status" => json!({"operator":null}),
                "close-self-archive" => {
                    assert_eq!(request["timeout"], 120.);
                    assert_eq!(request["expected_route"], route);
                    assert_eq!(
                        request["cascade"],
                        json!({"held":[],"reviewed":[],"deferred":[]})
                    );
                    assert_eq!(request["retro"]["row"]["no_retro"], "fixture");
                    route["closing"] = json!(cid);
                    route["closing_self_archive"] = json!(true);
                    route["closing_native_scope"] = request["native_scope"].clone();
                    continue;
                }
                "close-finish" => {
                    assert_eq!(request["close_id"], cid);
                    assert_eq!(request["session"], route["session"]);
                    assert_eq!(request["timeout"], 10.);
                    let mut result = route.clone();
                    result["archive_path"] = json!("pending_self_archive");
                    result["route_removed"] = json!(false);
                    result
                }
                _ => panic!("Unexpected operation {op}"),
            };
            writeln!(stream, "{}", json!({"result":result})).unwrap();
        }
        calls
    });
    let run = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_agent-bridge"))
            .env_clear()
            .env("HOME", &root)
            .env("PATH", &root)
            .env("CODEX_HOME", &root)
            .arg("--socket")
            .arg(&socket)
            .args(["close", "worker", "--project", "demo", "--remove-worktree"])
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let view: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(view["archive_path"], "pending_self_archive", "{view}");
        assert_eq!(view["close_id"], close);
        assert!(view["reason"].is_string());
        let command = view["finish_command"].as_str().unwrap();
        assert!(command.contains("demo'\"'\"'s socket"));
        assert!(command.ends_with(&format!(
            "--finish {close} --expect-session {sid} --remove-worktree"
        )));
        view
    };
    let first = run(&["--archive", "--no-retro", "fixture"]);
    assert_eq!(first["reason"], "self_archive_reply_unconfirmed");
    let repeated = run(&["--archive"]);
    assert_eq!(repeated["reason"], "self_archive_already_reserved");
    let pending = run(&["--finish", &close, "--expect-session", &sid]);
    assert_eq!(pending["finish_command"], first["finish_command"]);
    drop(UnixStream::connect(socket).unwrap());
    assert_eq!(
        broker.join().unwrap(),
        [
            "routes",
            "archive-correspondence",
            "close-operator-status",
            "close-self-archive",
            "routes",
            "routes",
            "routes",
            "close-finish"
        ]
    );
}
