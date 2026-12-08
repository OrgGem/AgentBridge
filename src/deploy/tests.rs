use super::*;
use std::os::unix::fs::DirBuilderExt;
use std::process::Command;

fn mkdir(p: &Path) {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(p)
        .unwrap();
}
fn write(p: &Path, b: &[u8]) {
    mkdir(p.parent().unwrap());
    atomic(p, b).unwrap()
}
fn executable(p: &Path, s: &str) {
    write(p, s.as_bytes());
    fs::set_permissions(p, fs::Permissions::from_mode(0o700)).unwrap()
}
fn git(p: &Path, a: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(p)
        .args(a)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {:?}: {}",
        a,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}
fn plist(p: &Path, v: &Value) {
    let mut bytes = vec![];
    plist::to_writer_xml(&mut bytes, v).unwrap();
    write(p, &bytes)
}
fn source(p: &Path) -> (String, String) {
    mkdir(p);
    git(p, &["init", "-q", "-b", "main"]);
    git(p, &["config", "user.name", "Fixture"]);
    git(p, &["config", "user.email", "fixture@invalid"]);
    write(
        &p.join("Cargo.toml"),
        b"[package]\nname='deployment-fixture'\nversion='0.1.0'\nedition='2021'\n",
    );
    write(
        &p.join("Cargo.lock"),
        b"version=3\n[[package]]\nname='deployment-fixture'\nversion='0.1.0'\n",
    );
    let cli = r#"fn main(){let retention=std::env::args().any(|s|s=="retention");if retention{println!("{{\"active_waits\":0}}")}else{println!("{{\"build\":\"fixture\",\"cli_build\":\"fixture\",\"correspondence_lost\":false}}")}}"#;
    for name in [
        "agent-bridge",
        "agent-bridge-mcp",
        "agent-bridge-stop-hook",
        "agent-bridge-agy-hook",
    ] {
        write(&p.join(format!("src/bin/{name}.rs")), cli.as_bytes())
    }
    write(&p.join(SKILL).join("SKILL.md"), b"fixture\n");
    git(p, &["add", "."]);
    git(p, &["commit", "-qm", "first"]);
    let old = git(p, &["rev-parse", "HEAD"]);
    write(&p.join(SKILL).join("SKILL.md"), b"fixture two\n");
    git(p, &["add", "."]);
    git(p, &["commit", "-qm", "second"]);
    let new = git(p, &["rev-parse", "HEAD"]);
    git(p, &["update-ref", "refs/remotes/origin/main", &new]);
    (old, new)
}
struct Fixture {
    dir: tempfile::TempDir,
    layout: Layout,
    old: String,
    new: String,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let repo = dir.path().join("source");
        let (old, new) = source(&repo);
        let layout = Layout::new(repo, &home).unwrap();
        let runner = r#"#!/bin/sh
case "$3" in
ping) echo '{"build":"fixture","cli_build":"fixture","correspondence_lost":false}' ;;
retention) echo '{"active_waits":0}' ;;
*) exit 17 ;;
esac
"#;
        for kind in ["broker", "facade"] {
            let skill = layout.release(kind, &old).join(SKILL);
            executable(&skill.join(CLI), runner);
            executable(&skill.join(MCP), runner);
        }
        for link in &layout.pins {
            mkdir(link.parent().unwrap());
            pin(link, &layout.release("facade", &old).join(SKILL)).unwrap();
        }
        plist(
            &layout.plist(),
            &json!({"Label":layout.broker_label,"ProgramArguments":[layout.release("broker",&old).join(SKILL).join(CLI),"--socket",layout.socket,"serve","--state-dir",layout.state]}),
        );
        plist(
            &layout.agents.join("com.fixture.facade.plist"),
            &json!({"Label":"com.fixture.facade","ProgramArguments":["fixture",layout.profile]}),
        );
        write(
            &layout.profile,
            format!(
                "command: {}\ncredential: fixture-profile-value\n",
                layout
                    .release("facade", &old)
                    .join(SKILL)
                    .join(MCP)
                    .display()
            )
            .as_bytes(),
        );
        mkdir(&layout.state);
        write_json(
            &layout.state.join("routes.json"),
            &json!({"endpoints":[],"channels":[]}),
        )
        .unwrap();
        write_json(
            &layout.state.join("correspondence.json"),
            &json!({"messages":[{"id":"held","state":"pending"}]}),
        )
        .unwrap();
        Self {
            dir,
            layout,
            old,
            new,
        }
    }
    fn options(&self, components: &[&str], dry: bool) -> Options {
        Options {
            commit: Some(self.new.clone()),
            repo: self.layout.repo.clone(),
            rollback: None,
            dry_run: dry,
            allow_non_ancestor: false,
            components: components.iter().map(|s| s.to_string()).collect(),
        }
    }
    fn mock_launchd(&self) {
        // Running this test never invokes the actual launchctl, including on macOS.
        let ctl = self.dir.path().join("launchctl");
        let jobs = self.dir.path().join("jobs");
        mkdir(&jobs);
        for l in [&self.layout.broker_label, "com.fixture.facade"] {
            write(&jobs.join(l), b"fixture")
        }
        executable(
            &ctl,
            r#"#!/bin/sh
jobs="$(dirname "$0")/jobs"
label=${2##*/}
case "$1" in
bootout) rm -f "$jobs/$label" ;;
print) test -f "$jobs/$label" || exit 113 ;;
bootstrap) label=${3##*/}; label=${label%.plist}
    if test -f "$jobs/$label.fail-once"; then rm "$jobs/$label.fail-once"; exit 9; fi
    touch "$jobs/$label" ;;
list) test -f "$jobs/$label" && echo '"PID" = 123;' ;;
*) exit 13 ;;
esac
"#,
        );
        services::TEST_LAUNCH.set(Some(ctl));
    }
    fn snapshot(&self) -> PathBuf {
        fs::read_dir(&self.layout.runtime)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("deploy-")
            })
            .unwrap()
    }
}
#[test]
fn native_release_deploy_and_rollback_preserve_live_state() {
    let f = Fixture::new();
    f.mock_launchd();
    let l = &f.layout;
    deploy(l, &f.options(&["cli", "broker"], true)).unwrap();
    assert!(!l.release("broker", &f.new).exists());
    deploy(l, &f.options(&["cli", "broker"], false)).unwrap();
    let b = f.snapshot();
    assert_eq!(Live::read(l, false).unwrap().cli, f.new);
    assert!(l.release("broker", &f.new).join(SKILL).join(CLI).is_file());
    let report = read_json(&b.join("result.json")).unwrap();
    assert_eq!(report["broker_pid"], 123);
    assert_eq!(report["routes_preserved"], true);
    assert_eq!(report["protected_correspondence_preserved"], true);
    assert!(!b.join("facade.json").exists());
    let live = json!({"messages":[{"id":"held","state":"pending"},{"id":"arrived-after-deployment","state":"pending"}]});
    write_json(&l.state.join("correspondence.json"), &live).unwrap();
    // A partially moved set of pins can be rolled back using the original mixed live state.
    pin(&l.pins[1], &l.release("facade", &f.old).join(SKILL)).unwrap();
    rollback(l, &b, true).unwrap();
    rollback(l, &b, false).unwrap();
    assert_eq!(l.broker(&l.plist()).unwrap(), f.old);
    assert_eq!(Live::read(l, false).unwrap().cli, f.old);
    assert_eq!(
        read_json(&l.state.join("correspondence.json")).unwrap(),
        live
    );
    assert_eq!(read_json(&b.join("rollback.json")).unwrap()["ok"], true);
    let before_pin = fs::read_link(&l.pins[0]).unwrap();
    write(
        &l.release("broker", &f.new).join(SKILL).join("SKILL.md"),
        b"tampered",
    );
    assert!(
        deploy(l, &f.options(&["broker"], false))
            .unwrap_err()
            .contains("RELEASE_MISMATCH")
    );
    assert_eq!(fs::read_link(&l.pins[0]).unwrap(), before_pin);
}
#[test]
fn private_facade_snapshot_contains_only_revision_and_durable_ledger() {
    let f = Fixture::new();
    let l = &f.layout;
    let live = Live::read(l, true).unwrap();
    let root = l.facade.join("state");
    mkdir(&root);
    write_json(
        &root.join("events.json"),
        &json!({"version":1,"subscriptions":[]}),
    )
    .unwrap();
    let ledger = root.join("ledger.sqlite3");
    write(&ledger, b"");
    let db = rusqlite::Connection::open(&ledger).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; CREATE TABLE fixture(n); INSERT INTO fixture VALUES (7);",
    )
    .unwrap();
    let b = snapshot::create(l, &live, &f.new).unwrap();
    assert_eq!(
        read_json(&b.join("facade.json")).unwrap(),
        json!({"release":f.old})
    );
    assert!(!b.join("tunnel.yaml").exists());
    assert_eq!(fs::metadata(&b).unwrap().mode() & 0o777, 0o700);
    assert_eq!(
        rusqlite::Connection::open(b.join("ledger.sqlite3"))
            .unwrap()
            .query_row("SELECT n FROM fixture", [], |r| r.get::<_, i32>(0))
            .unwrap(),
        7
    );
    for file in fs::read_dir(&b).unwrap().flatten() {
        assert_eq!(file.metadata().unwrap().mode() & 0o777, 0o600);
        let data = fs::read(file.path()).unwrap();
        assert!(
            !data
                .windows(b"fixture-profile-value".len())
                .any(|s| s == b"fixture-profile-value")
        );
    }
    let changed = layout_with_legacy_broker(l, &f.old);
    plist(&l.plist(), &changed);
    assert!(
        Live::read(l, false)
            .err()
            .unwrap()
            .contains("NATIVE_LAYOUT_REQUIRED")
    );
}
fn layout_with_legacy_broker(l: &Layout, id: &str) -> Value {
    json!({"Label":l.broker_label,"ProgramArguments":["/usr/bin/python3",l.release("broker",id).join(SKILL).join("scripts/bridge.py"),"--socket",l.socket,"serve"]})
}
#[test]
fn quiet_gates_keep_work_and_track_exact_protected_ids() {
    let f = Fixture::new();
    let l = &f.layout;
    write_json(
        &l.state.join("routes.json"),
        &json!({"endpoints":[{"closing":"close-id"}],"channels":[]}),
    )
    .unwrap();
    for state in ["dispatching", "submitted", "uncertain", "in_progress"] {
        write_json(&l.state.join("correspondence.json"),&json!({"messages":[{"id":"msg","state":state,"close_request":{"close_id":"close-id"}}]})).unwrap();
        assert!(quiet(l, true).is_err());
    }
    write_json(
        &l.state.join("correspondence.json"),
        &json!({"messages":[{"id":"held","state":"pending"}]}),
    )
    .unwrap();
    assert!(quiet(l, true).is_ok());
    let before = Snapshot::read(l).unwrap();
    write_json(
        &l.state.join("correspondence.json"),
        &json!({"messages":[{"id":"other","state":"pending"}]}),
    )
    .unwrap();
    let mut result = json!({});
    assert!(
        snapshot::compare(
            &before,
            &Snapshot::read(l).unwrap(),
            &BTreeSet::new(),
            &mut result
        )
        .is_err()
    );
    assert_eq!(result["protected_correspondence_preserved"], false);
}

#[test]
fn facade_handoff_recovers_old_job_after_failed_broker_start() {
    let f = Fixture::new();
    f.mock_launchd();
    let l = &f.layout;
    write(
        &f.dir
            .path()
            .join("jobs")
            .join(format!("{}.fail-once", l.broker_label)),
        b"fail once",
    );
    let old_profile = l.profile_text().unwrap();
    assert!(
        deploy(l, &f.options(&["cli", "broker", "facade"], false))
            .unwrap_err()
            .contains("start broker")
    );
    let receipt = read_json(&f.snapshot().join("result.json")).unwrap();
    assert_eq!(receipt["actions"]["start broker"]["exit"], 9);
    assert_eq!(receipt["facade_recovery"]["restarted"], true);
    assert!(services::loaded("com.fixture.facade").unwrap());
    assert_eq!(l.profile_text().unwrap(), old_profile);
}
#[test]
fn facade_readiness_is_observed_and_pins_restored() {
    let f = Fixture::new();
    f.mock_launchd();
    let l = &f.layout;
    let socket = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    socket.set_nonblocking(true).unwrap();
    write(
        &l.facade.join("health.url"),
        format!("http://{}", socket.local_addr().unwrap()).as_bytes(),
    );
    let thread = std::thread::spawn(move || {
        use std::io::{BufRead, BufReader};
        let deadline = Instant::now() + Duration::from_secs(15);
        for _ in 0..2 {
            let mut conn = loop {
                match socket.accept() {
                    Ok((s, _)) => break s,
                    Err(e)
                        if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    other => panic!("readiness probe missing: {other:?}"),
                }
            };
            conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut first = String::new();
            BufReader::new(&conn).read_line(&mut first).unwrap();
            assert!(first.starts_with("GET /readyz HTTP/"));
            conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
        }
    });
    let old = l.profile_text().unwrap();
    deploy(l, &f.options(&["cli", "broker", "facade"], false)).unwrap();
    let snapshot = f.snapshot();
    let receipt = read_json(&snapshot.join("result.json")).unwrap();
    assert_eq!(receipt["facade_sha"], f.new);
    assert_eq!(receipt["facade_ready"], true);
    assert_eq!(l.profile_text().unwrap(), old.replace(&f.old, &f.new));
    rollback(l, &snapshot, false).unwrap();
    assert_eq!(l.profile_text().unwrap(), old);
    thread.join().unwrap();
}
#[test]
fn only_fresh_archived_desktop_evidence_justifies_losing_a_route() {
    let f = Fixture::new();
    let l = &f.layout;
    write_json(&l.state.join("routes.json"),&json!({"endpoints":[{"project":"proj","name":"runner","session":"s","transport":"claude-peer","cwd":f.dir.path()}],"channels":[]})).unwrap();
    let before = Snapshot::read(l).unwrap();
    let log = l.state.join("service.stderr.log");
    let record = json!({"routing_drop":"endpoint","reason":"Claude Desktop session archived","index":0,"project":"proj","name":"runner"});
    write(&log, format!("{record}\n").as_bytes());
    let pos = snapshot::Log::position(l).unwrap();
    write_json(
        &l.state.join("routes.json"),
        &json!({"endpoints":[],"channels":[]}),
    )
    .unwrap();
    let after = Snapshot::read(l).unwrap();
    assert!(snapshot::compare(&before, &after, &pos.archived(l).unwrap(), &mut json!({})).is_err());
    let mut file = OpenOptions::new().append(true).open(&log).unwrap();
    let mut wrong = record.clone();
    wrong["name"] = json!("other");
    writeln!(file, "{wrong}").unwrap();
    assert!(pos.archived(l).unwrap().is_empty());
    writeln!(file, "{record}").unwrap();
    let mut receipt = json!({});
    snapshot::compare(&before, &after, &pos.archived(l).unwrap(), &mut receipt).unwrap();
    assert_eq!(receipt["routes_dropped_expected"][0]["name"], "runner");
}
