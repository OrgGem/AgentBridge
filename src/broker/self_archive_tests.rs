use super::*;
use crate::broker::server::Hub;
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex};
use uuid::Uuid;

struct Queue {
    directory: PathBuf,
    sid: String,
    attempts: Cell<usize>,
    wakes: Cell<usize>,
    outcome: Cell<&'static str>,
}

impl Queue {
    fn route(&self) -> Value {
        let routes: Value =
            serde_json::from_slice(&fs::read(self.directory.join("routes.json")).unwrap()).unwrap();
        routes["endpoints"][0].clone()
    }
}
impl ArchiveQueue for Queue {
    fn check(&self, route: &Value, _deadline: Instant) -> Result<()> {
        assert_eq!(self.route(), *route);
        assert_eq!(route["session"], self.sid);
        assert_eq!(route["closing_self_archive"], true);
        Ok(())
    }
    fn submit(&self, sid: &str, _deadline: Instant) -> QueueSubmission {
        assert_eq!(self.sid, sid);
        let route = self.route();
        assert!(route["closing"].is_string());
        if self.attempts.get() == 2 {
            assert_eq!(route["closing_self_archive_requeued"], true);
        }
        self.attempts.set(self.attempts.get() + 1);
        match self.outcome.get() {
            "accepted" => QueueSubmission::Accepted,
            "refused" => QueueSubmission::Refused("fixture refusal".into()),
            _ => QueueSubmission::Uncertain,
        }
    }
    fn wake(&self, sid: &str) -> Result<()> {
        assert_eq!(self.sid, sid);
        assert_eq!(self.route()["closing_self_archive_enqueued"], true);
        self.wakes.set(self.wakes.get() + 1);
        Ok(())
    }
}
fn shared(dir: &Path) -> Shared {
    let state = State::load(dir, 10, false, false).unwrap();
    Shared {
        instance: state.instance.clone(),
        committed_ping: Mutex::new(state.ping()),
        hub: Mutex::new(Hub {
            state,
            watchers: vec![],
            next_id: 0,
            stopping: false,
        }),
        changed: Condvar::new(),
    }
}

fn review(route: &Value, path: &Path, child: Option<&str>) -> Value {
    let ids: Vec<_> = child.into_iter().collect();
    let mut members = vec![json!([route["session"], null, route["cwd"]])];
    if let Some(id) = child {
        members.push(json!([id, route["session"], route["cwd"]]));
    }
    let mut input = json!({"store":path,"route":route,"members":members,"deferred":ids});
    input.sort_all_objects();
    let scope = format!("{:x}", Sha256::digest(input.to_string()));
    json!({"op":"close-self-archive","project":route["project"],"name":route["name"],"expected_route":route,
        "native_scope":scope,"cascade":{"reviewed":ids,"held":ids,"deferred":ids},"timeout":1.0})
}

#[test]
fn reservation_receipt_restart_and_verified_retirement() {
    // Isolate CODEX_HOME without changing another test's environment.
    let Ok(home) = std::env::var("ARCHIVE_TEST_PROFILE") else {
        let temp = tempfile::tempdir().unwrap();
        let output=std::process::Command::new(std::env::current_exe().unwrap())
          .args(["--exact","broker::server::self_archive::tests::reservation_receipt_restart_and_verified_retirement","--nocapture"])
          .env_remove("CODEX_SQLITE_HOME")
          .env("CODEX_HOME",temp.path())
          .env("ARCHIVE_TEST_PROFILE",temp.path())
          .output().unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    };
    let home = fs::canonicalize(home).unwrap();
    let path = home.join("state_5.sqlite");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE threads(id TEXT PRIMARY KEY,title TEXT,cwd TEXT,updated_at INTEGER,archived INTEGER,archived_at INTEGER,rollout_path TEXT); CREATE TABLE thread_spawn_edges(parent_thread_id TEXT,child_thread_id TEXT);").unwrap();
    let dir = home.join("broker");
    fs::create_dir(&dir).unwrap();
    let broker = shared(&dir);
    let sid = Uuid::new_v4().to_string();
    let queue = Queue {
        directory: dir.clone(),
        sid: sid.clone(),
        attempts: Cell::new(0),
        wakes: Cell::new(0),
        outcome: Cell::new("refused"),
    };
    let route=broker.with_state(|s|s.action(&json!({"op":"register","name":"worker","project":"demo","cwd":home,"session":sid,"transport":"codex"}))).unwrap();
    let insert = |id: &str| {
        conn.execute(
            "INSERT INTO threads VALUES (?1,'demo',?2,0,0,NULL,NULL)",
            [id, home.to_str().unwrap()],
        )
        .unwrap();
    };
    insert(&sid);
    let mut request = review(&route, &path, None);
    let retro = home.join("retro.jsonl");
    request["retro"] = json!({"store":retro,"row":{"id":Uuid::new_v4().to_string(),"time":"2026-01-01T00:00:00Z","runner":"worker","project":"demo","session":sid,"urgency":"note","no_retro":"fixture","tags":[]},"target":null});
    let mut invalid = request.clone();
    invalid["native_scope"] = json!("0".repeat(64));
    assert!(start(&broker, &invalid, &queue).is_err());
    assert_eq!(queue.attempts.get(), 0);
    let refused = start(&broker, &request, &queue).unwrap();
    assert_eq!(refused["archive_path"], "not_archived");
    assert_eq!(queue.route(), route);
    assert_eq!(
        fs::read_dir(dir.join("pending-close-retros"))
            .unwrap()
            .count(),
        0
    );
    queue.outcome.set("uncertain");
    let unknown = start(&broker, &request, &queue).unwrap();
    assert_eq!(unknown["reason"], "queue_acceptance_uncertain");
    assert!(start(&broker, &request, &queue).is_err());
    assert!(!retro.exists());
    let retry = |route: &Value| {
        let mut req = finish_request(route);
        req["op"] = json!("close-requeue-self-archive");
        req["timeout"] = json!(0.3);
        req
    };
    let requeue = retry(&unknown);
    let broker = shared(&dir);
    assert_eq!(queue.route()["closing"], unknown["closing"]);
    let second = start(&broker, &requeue, &queue).unwrap();
    assert_eq!(second["reason"], "queue_acceptance_uncertain");
    assert_eq!(queue.wakes.get(), 0);
    let broker = shared(&dir);
    assert!(start(&broker, &requeue, &queue).is_err());
    assert_eq!(queue.attempts.get(), 3);
    let archived = home.join("archived_sessions");
    fs::create_dir(&archived).unwrap();
    let archive = |id: &str| {
        let rollout = archived.join(format!("rollout-demo-{id}.jsonl"));
        fs::write(
            &rollout,
            format!(
                "{}\n",
                json!({"type":"session_meta","payload":{"id":id,"cwd":home}})
            ),
        )
        .unwrap();
        conn.execute(
            "UPDATE threads SET archived=1,rollout_path=?1 WHERE id=?2",
            [rollout.to_str().unwrap(), id],
        )
        .unwrap();
    };
    archive(&sid);
    let finished = verify(
        &broker,
        &requeue,
        &queue.route(),
        Instant::now(),
        &queue,
        false,
    )
    .unwrap();
    assert_eq!(finished["route_removed"], true);
    assert_eq!(fs::read_to_string(&retro).unwrap().lines().count(), 1);
    assert_eq!(queue.wakes.get(), 0);

    // An accepted receipt must be durable before the wake. A held child
    // blocks the root while it has queued work or a nonterminal rollout.
    let child = Uuid::new_v4().to_string();
    insert(&child);
    conn.execute("UPDATE threads SET archived=0,rollout_path=NULL", [])
        .unwrap();
    conn.execute(
        "INSERT INTO thread_spawn_edges VALUES (?1,?2)",
        [&sid, &child],
    )
    .unwrap();
    broker.with_state(|s|s.action(&json!({"op":"register","name":"worker","project":"demo","cwd":home,"session":sid,"transport":"codex"}))).unwrap();
    let mut request = review(&route, &path, Some(&child));
    request["timeout"] = json!(3.);
    let work = Connection::open(home.join("queue_1.sqlite")).unwrap();
    work.execute_batch("CREATE TABLE queued_items(thread_id TEXT)")
        .unwrap();
    work.execute("INSERT INTO queued_items VALUES (?1)", [&child])
        .unwrap();
    queue.outcome.set("accepted");
    let busy = start(&broker, &request, &queue).unwrap();
    assert_eq!(busy["reason"], "descendant_queue_pending");
    work.execute("DELETE FROM queued_items", []).unwrap();
    fs::create_dir(home.join("sessions")).unwrap();
    let rollout = home.join("sessions").join("child.jsonl");
    conn.execute(
        "UPDATE threads SET rollout_path=?1 WHERE id=?2",
        [rollout.to_str().unwrap(), &child],
    )
    .unwrap();
    let event = |kind: &str| {
        format!(
            "{}\n",
            json!({"type":"event_msg","payload":{"type":kind,"turn_id":"fixture"}})
        )
    };
    let active = format!(
        "{}\n{}",
        json!({"type":"session_meta","payload":{"id":child,"cwd":home}}),
        event("task_started")
    );
    fs::write(&rollout, &active).unwrap();
    assert_eq!(
        start(&broker, &request, &queue).unwrap()["reason"],
        "descendant_turn_open"
    );
    assert_eq!(queue.attempts.get(), 3);
    fs::write(&rollout, active + &event("task_complete")).unwrap();
    let pending = start(&broker, &request, &queue).unwrap();
    assert_eq!(pending["archive_path"], "pending_self_archive");
    assert_eq!(pending["wake_requested"], true);
    assert!(start(&broker, &retry(&pending), &queue).is_err());
    assert_eq!(queue.wakes.get(), 1);
    archive(&sid);
    archive(&child);
    let closed = verify(
        &broker,
        &finish_request(&pending),
        &queue.route(),
        Instant::now(),
        &queue,
        false,
    )
    .unwrap();
    assert_eq!(closed["archive_path"], "root_cascade");
    assert_eq!(closed["route_removed"], true);
    assert_eq!(queue.wakes.get(), 1);
    assert_eq!(queue.attempts.get(), 4);
}
