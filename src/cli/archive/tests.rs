use super::*;
use rusqlite::Connection;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

fn executable_file(path: &Path, body: &str) {
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn reviewed_archive_applies_once_and_verifies_each_row() {
    // Separate process to isolate provider HOME and PATH from concurrent tests.
    let Ok(root) = env::var("AGENT_BRIDGE_ARCHIVE_TEST_ROOT") else {
        let tmp = tempfile::tempdir().unwrap();
        let paths = env::join_paths(
            std::iter::once(tmp.path().join("bin"))
                .chain(env::split_paths(&env::var_os("PATH").unwrap_or_default())),
        )
        .unwrap();
        let p = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "cli::archive::tests::reviewed_archive_applies_once_and_verifies_each_row",
                "--nocapture",
            ])
            .env("AGENT_BRIDGE_ARCHIVE_TEST_ROOT", tmp.path())
            .env("CODEX_HOME", tmp.path().join("codex"))
            .env_remove("CODEX_SQLITE_HOME")
            .env("PATH", paths)
            .output()
            .unwrap();
        assert!(
            p.status.success(),
            "{}{}",
            String::from_utf8_lossy(&p.stdout),
            String::from_utf8_lossy(&p.stderr)
        );
        return;
    };
    let root = Path::new(&root);
    let db = store().unwrap();
    let home = db.parent().unwrap();
    fs::create_dir(home).unwrap();
    let archived = home.join("archived_sessions");
    fs::create_dir(&archived).unwrap();
    let bin = root.join("bin");
    fs::create_dir(&bin).unwrap();
    executable_file(
        &bin.join("lsof"),
        "#!/bin/sh\nprintf 'p10\\0cshell\\0n/fixture\\0\\n'\n",
    );
    let exe = bin.join("codex");
    executable_file(
        &exe,
        r#"#!/usr/bin/env python3
import json,os,pathlib,sqlite3,sys
base=pathlib.Path(os.environ["CODEX_HOME"])
for line in sys.stdin:
    req=json.loads(line)
    if "id" not in req: continue
    m=req["method"]; answer={}
    if m=="config/read":
        if (base/"fail_after_one").exists() and (base/"calls").exists():
            print(json.dumps({"id":req["id"],"error":{"code":-32603,"message":"fixture"}}),flush=True)
            continue
        answer={"config":{"sqlite_home":str(base)}}
    elif m=="configRequirements/read": answer={"requirements":None}
    elif m in ("thread/archive","thread/unarchive"):
        sid=req["params"]["threadId"]
        with sqlite3.connect(base/"state_5.sqlite") as db:
            cwd=db.execute("SELECT cwd FROM threads WHERE id=?", (sid,)).fetchone()[0]
            path=base/"archived_sessions"/f"rollout-demo-{sid}.jsonl"
            path.write_text(json.dumps({"type":"session_meta","payload":{"id":sid,"cwd":cwd}})+"\n")
            db.execute("UPDATE threads SET archived=?,rollout_path=? WHERE id=?", (int(m=="thread/archive"),str(path),sid))
        with (base/"calls").open("a") as out: out.write(m+" "+sid+"\n")
    print(json.dumps({"id":req["id"],"result":answer}),flush=True)
"#,
    );
    let root_id = Uuid::new_v4().to_string();
    let child = Uuid::new_v4().to_string();
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch("CREATE TABLE threads(id TEXT PRIMARY KEY,title TEXT,cwd TEXT,updated_at INTEGER,archived INTEGER,archived_at INTEGER,rollout_path TEXT);CREATE TABLE thread_spawn_edges(parent_thread_id TEXT,child_thread_id TEXT)").unwrap();
    for id in [&root_id, &child] {
        conn.execute(
            "INSERT INTO threads(id,title,cwd,updated_at,archived) VALUES (?1,'demo',?2,0,0)",
            [id.as_str(), root.join("missing-cwd").to_str().unwrap()],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO thread_spawn_edges VALUES (?1,?2)",
        [&root_id, &child],
    )
    .unwrap();
    let dir = root.join("routing");
    fs::create_dir(&dir).unwrap();
    let plan = plan(&db, &dir, None).unwrap();
    let item = &plan["candidates"][0];
    assert_eq!(item["id"], root_id);
    for attempt in 0..2 {
        let (receipts, stopped) = apply::apply_group(
            exe.to_str().unwrap(),
            &db,
            &dir,
            None,
            item,
            Duration::from_secs(10),
            apply::Target::Sweep,
        )
        .unwrap();
        assert!(!stopped);
        assert_eq!(receipts.len(), 2);
        assert_eq!(receipts[0]["id"], child);
        assert_eq!(receipts[1]["id"], root_id);
        for row in &receipts {
            assert_eq!(
                row["status"],
                if attempt == 0 {
                    "archived"
                } else {
                    "already_archived"
                },
                "{row}"
            );
            assert_eq!(row["identity"], "session_meta");
        }
    }
    assert_eq!(
        fs::read_to_string(home.join("calls")).unwrap(),
        format!("thread/archive {child}\nthread/archive {root_id}\n")
    );

    let route = json!({"transport":"codex","session":child,"cwd":root.join("missing-cwd")});
    let exact = read_bound_rollout(&route).unwrap();
    let live = home.join("sessions").join("2026");
    fs::create_dir_all(&live).unwrap();
    let plain = live.join(format!("rollout-demo-{child}.jsonl"));
    fs::write(&plain, &exact).unwrap();
    conn.execute(
        "UPDATE threads SET rollout_path=?1,archived=0 WHERE id=?2",
        [plain.to_str().unwrap(), &child],
    )
    .unwrap();
    assert_eq!(read_bound_rollout(&route).unwrap(), exact);
    let wrong =
        json!({"type":"session_meta","payload":{"id":child,"cwd":root.join("another-cwd")}});
    fs::write(&plain, format!("{wrong}\n")).unwrap();
    assert!(read_bound_rollout(&route).is_err());

    let file = archived.join(format!("rollout-demo-{child}.jsonl"));
    conn.execute(
        "UPDATE threads SET rollout_path=?1,archived=1 WHERE id=?2",
        [file.to_str().unwrap(), &child],
    )
    .unwrap();
    let compressed = file.with_extension("jsonl.zst");
    fs::write(
        &compressed,
        zstd::encode_all(fs::File::open(&file).unwrap(), 1).unwrap(),
    )
    .unwrap();
    fs::remove_file(&file).unwrap();
    let snap = Snapshot::read(&db, true).unwrap();
    assert_eq!(snap.proof(&child).unwrap()["rollout_format"], "zstd");
    assert_eq!(read_bound_rollout(&route).unwrap(), exact);
    fs::write(&compressed, b"invalid").unwrap();
    assert!(snap.proof(&child).is_err());
    assert!(read_bound_rollout(&route).is_err());

    // A later target's provider refusal must retain evidence for the prior mutation.
    conn.execute("UPDATE threads SET rollout_path=NULL,archived=0", [])
        .unwrap();
    fs::remove_file(home.join("calls")).unwrap();
    fs::write(home.join("fail_after_one"), b"").unwrap();
    let (receipts, stopped) = apply::apply_group(
        exe.to_str().unwrap(),
        &db,
        &dir,
        None,
        item,
        Duration::from_secs(10),
        apply::Target::Sweep,
    )
    .unwrap();
    assert!(stopped);
    assert_eq!(receipts.len(), 2);
    assert_eq!(receipts[0]["id"], child);
    assert_eq!(receipts[0]["status"], "archived");
    assert_eq!(receipts[1]["id"], root_id);
    assert_eq!(receipts[1]["status"], "safety_or_readback_failed");
    assert_eq!(
        fs::read_to_string(home.join("calls")).unwrap(),
        format!("thread/archive {child}\n")
    );

    std::os::unix::fs::symlink(root.join("absent"), dir.join("routes.json")).unwrap();
    assert!(Guard::load(&dir, None, None).is_err());
}
