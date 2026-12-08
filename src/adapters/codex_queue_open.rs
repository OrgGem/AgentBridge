//! Attest a newly created thread in a Desktop installation with queue-only delivery.
//! One notice, one fresh queue-triggered turn, no provider setting mutations.
use super::{codex_queue as queue, remaining};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

const TARGET: &str = "The exact newly saved Codex thread could not be verified";
const PROOF: &str = "The exact Codex Desktop wake turn could not be verified";
const OWNER: &str = "The verified Desktop queue owner changed";
const MARKER: &str = "AB_WAKE_TEST_OK";
const LINE: u64 = 4 * 1024 * 1024;
const TAIL: u64 = 16 * 1024 * 1024;

pub(super) struct Desktop {
    db: PathBuf,
    queue: PathBuf,
    owner: String,
    pub version: String,
    pub build: String,
}
pub(super) fn prepare(deadline: Instant) -> Result<Desktop, String> {
    let (version, build) = queue::capabilities(deadline)?;
    let (db, queue) = queue::stores(deadline).map_err(|e| e.text())?;
    let owner = queue::verify_owner(&queue, deadline).map_err(|e| e.text())?;
    Ok(Desktop {
        db,
        queue,
        owner,
        version,
        build,
    })
}
fn rollout(db: &Path, sid: &str, cwd: &Path) -> Result<PathBuf, String> {
    if !queue::owned_file(db) || !cwd.is_absolute() {
        return Err(TARGET.into());
    }
    let conn =
        Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|_| TARGET)?;
    conn.busy_timeout(Duration::from_millis(100))
        .map_err(|_| TARGET)?;
    let (saved, archived, path): (String, i64, String) = conn
        .query_row(
            "SELECT cwd,archived,rollout_path FROM threads WHERE id=?1",
            [sid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(|_| TARGET)?;
    let path = PathBuf::from(path);
    let sessions = db.parent().ok_or(TARGET)?.join("sessions");
    if archived != 0
        || !Path::new(&saved).is_absolute()
        || !fs::canonicalize(saved).is_ok_and(|p| p == cwd)
        || !path.is_absolute()
        || !path.starts_with(sessions)
        || !fs::canonicalize(&path).is_ok_and(|p| p == path)
        || !queue::owned_file(&path)
        || !path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("rollout-") && n.ends_with(&format!("-{sid}.jsonl")))
    {
        return Err(TARGET.into());
    }
    Ok(path)
}
fn workspace_profile(cwd: &Path) -> Value {
    let mut entries = vec![
        json!({"path":{"type":"special","value":{"kind":"root"}},"access":"read"}),
        json!({"path":{"type":"path","path":cwd},"access":"write"}),
        json!({"path":{"type":"special","value":{"kind":"slash_tmp"}},"access":"write"}),
        json!({"path":{"type":"special","value":{"kind":"tmpdir"}},"access":"write"}),
    ];
    for name in [".git", ".agents", ".codex", ".aws"] {
        entries.push(json!({"path":{"type":"path","path":cwd.join(name)},"access":"read","missing_path_behavior":"skip"}));
    }
    json!({"type":"managed","network":"restricted","file_system":{"type":"restricted","entries":entries}})
}

// Check the creator's *existing* mode before sending even the verification
// notice. The underlying turn must present this same effective profile.
pub(super) fn creation_profile(summary: &Value, workspace_only: bool) -> Result<&str, String> {
    let id = summary["activePermissionProfile"]["id"]
        .as_str()
        .ok_or("Codex creator returned no permission profile")?;
    let expected = match id {
        ":workspace" => ("on-request", "workspaceWrite"),
        ":read-only" if !workspace_only => ("on-request", "readOnly"),
        ":danger-full-access" if !workspace_only => ("never", "dangerFullAccess"),
        _ => {
            return Err(
                "Current Codex permission profile cannot be verified for queue adoption".into(),
            );
        }
    };
    if summary["approvalPolicy"] != expected.0 || summary["sandbox"]["type"] != expected.1 {
        return Err(
            "Current Codex approval and sandbox settings cannot be verified for queue adoption"
                .into(),
        );
    }
    Ok(id)
}
fn permissions(context: &Value, cwd: &Path, expected: &str) -> Result<Value, String> {
    let actual = &context["active_permission_profile"];
    if actual != &json!({"id":expected}) {
        return Err("Codex wake used a different permission profile".into());
    }
    let (approval, mode, rules, public) = match expected {
        ":read-only" => (
            "on-request",
            json!({"type":"read-only"}),
            json!({"type":"managed","network":"restricted","file_system":{"type":"restricted","entries":[{"path":{"type":"special","value":{"kind":"root"}},"access":"read"}]}}),
            json!({"type":"readOnly"}),
        ),
        ":danger-full-access" => (
            "never",
            json!({"type":"danger-full-access"}),
            json!({"type":"disabled"}),
            json!({"type":"dangerFullAccess"}),
        ),
        ":workspace" => (
            "on-request",
            json!({"type":"workspace-write","network_access":false,"exclude_tmpdir_env_var":false,"exclude_slash_tmp":false}),
            workspace_profile(cwd),
            json!({"type":"workspaceWrite","networkAccess":false}),
        ),
        _ => return Err(PROOF.into()),
    };
    if context["approval_policy"] != approval
        || context["sandbox_policy"] != mode
        || context["permission_profile"] != rules
    {
        return Err("Codex wake used unconfirmed effective permissions".into());
    }
    Ok(json!({"activePermissionProfile":actual,"approvalPolicy":approval,"sandboxPolicy":public}))
}
struct Evidence<'a> {
    thread: &'a str,
    cwd: &'a Path,
    model: &'a str,
    profile: &'a str,
    notice: &'a str,
    turn: Option<String>,
    permission: Option<Value>,
    seen_input: bool,
    seen_final: bool,
}
impl<'a> Evidence<'a> {
    fn new(
        thread: &'a str,
        cwd: &'a Path,
        model: &'a str,
        profile: &'a str,
        notice: &'a str,
    ) -> Self {
        Self {
            thread,
            cwd,
            model,
            profile,
            notice,
            turn: None,
            permission: None,
            seen_input: false,
            seen_final: false,
        }
    }
    fn feed(&mut self, v: &Value) -> Result<Option<Value>, String> {
        let kind = v["type"].as_str().ok_or(PROOF)?;
        let p = &v["payload"];
        if !p.is_object() {
            return Err(PROOF.into());
        }
        let event = if kind == "event_msg" {
            p["type"].as_str()
        } else {
            None
        };
        match (kind, event) {
            (_, Some("task_started")) => {
                let turn = super::uuid_field(p, "turn_id").map_err(|_| PROOF)?;
                let a = &p["turn_attribution"];
                if self.turn.is_some()
                    || p["root_turn_id"] != turn
                    || a["turn_trigger"] != "queue"
                    || a["turn_id"] != turn
                    || a["root_turn_id"] != turn
                    || !a["parent_turn_id"].is_null()
                {
                    return Err(PROOF.into());
                }
                self.turn = Some(turn);
            }
            ("turn_context", _) => {
                if self.turn.is_none()
                    || self.turn.as_deref() != p["turn_id"].as_str()
                    || self.permission.is_some()
                    || p["cwd"].as_str() != self.cwd.to_str()
                    || p["model"] != self.model
                {
                    return Err(PROOF.into());
                }
                self.permission = Some(permissions(p, self.cwd, self.profile)?);
            }
            (_, Some("model_reroute" | "error" | "turn_aborted")) => return Err(PROOF.into()),
            (_, Some("item_completed")) => {
                if self.permission.is_none()
                    || p["thread_id"] != self.thread
                    || self.turn.as_deref() != p["turn_id"].as_str()
                {
                    return Err(PROOF.into());
                }
                let item = &p["item"];
                match item["type"].as_str() {
                    Some("UserMessage")
                        if !self.seen_input
                            && !self.seen_final
                            && item["content"]
                                == json!([{"type":"text","text":self.notice,"text_elements":[]}]) =>
                    {
                        self.seen_input = true
                    }
                    Some("AgentMessage")
                        if self.seen_input
                            && !self.seen_final
                            && item["phase"] == "final_answer"
                            && item["content"] == json!([{"type":"Text","text":MARKER}]) =>
                    {
                        self.seen_final = true
                    }
                    _ => return Err(PROOF.into()),
                }
            }
            (_, Some("task_complete")) => {
                if !self.seen_final
                    || p["last_agent_message"] != MARKER
                    || p["turn_id"].as_str() != self.turn.as_deref()
                    || p["root_turn_id"].as_str() != self.turn.as_deref()
                {
                    return Err(PROOF.into());
                }
                return Ok(Some(
                    json!({"turn_id":self.turn,"permission_settings":self.permission}),
                ));
            }
            ("response_item", _)
                if !matches!(
                    p["type"].as_str(),
                    Some("message" | "reasoning" | "additional_tools")
                ) =>
            {
                return Err(PROOF.into());
            }
            _ => {}
        }
        Ok(None)
    }
}
fn read_line(reader: &mut BufReader<File>, line: &mut Vec<u8>) -> Result<(), String> {
    line.clear();
    reader
        .take(LINE + 1)
        .read_until(b'\n', line)
        .map_err(|_| PROOF)?;
    if line.len() as u64 > LINE {
        return Err(PROOF.into());
    }
    Ok(())
}
impl Desktop {
    pub fn adopt(
        &self,
        sid: &str,
        cwd: &Path,
        model: &str,
        profile: &str,
        foreground: bool,
        deadline: Instant,
    ) -> Result<Value, String> {
        let path = rollout(&self.db, sid, cwd)?;
        let check_owner = || {
            if queue::verify_owner(&self.queue, deadline).map_err(|e| e.text())? != self.owner {
                Err(OWNER.to_string())
            } else {
                Ok(())
            }
        };
        let notice = format!(
            "Agent Bridge is checking that Desktop opened this new session. Reply exactly {MARKER}. Use no tools. Verification nonce {}",
            Uuid::new_v4()
        );
        let evidence = Evidence::new(sid, cwd, model, profile, &notice);
        let proof = attest(&path, evidence, deadline, || {
            check_owner()?;
            queue::enqueue(sid, &notice, deadline).map_err(|e| e.text())?;
            queue::open_wake(sid, foreground, deadline)
        })?;
        check_owner()?;
        if rollout(&self.db, sid, cwd)? != path {
            return Err(OWNER.into());
        }
        remaining(deadline).map_err(|_| PROOF)?;
        Ok(proof)
    }
}

fn attest(
    path: &Path,
    mut evidence: Evidence<'_>,
    deadline: Instant,
    wake: impl FnOnce() -> Result<(), String>,
) -> Result<Value, String> {
    let fd = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| TARGET)?;
    let initial = fd.metadata().map_err(|_| TARGET)?;
    if !initial.is_file()
        || initial.uid() != unsafe { libc::getuid() }
        || initial.mode() & 0o022 != 0
        || !(1..=TAIL).contains(&initial.len())
    {
        return Err(TARGET.into());
    }
    let same = |m: &fs::Metadata| {
        m.is_file()
            && m.uid() == initial.uid()
            && m.mode() & 0o022 == 0
            && (m.dev(), m.ino()) == (initial.dev(), initial.ino())
    };
    if !fs::symlink_metadata(path).is_ok_and(|m| same(&m)) {
        return Err(TARGET.into());
    }
    let mut input = BufReader::new(fd);
    let mut line = vec![];
    read_line(&mut input, &mut line)?;
    let meta: Value = serde_json::from_slice(&line).map_err(|_| TARGET)?;
    if !line.ends_with(b"\n")
        || meta["type"] != "session_meta"
        || meta["payload"]["id"] != evidence.thread
        || meta["payload"]["cwd"].as_str() != evidence.cwd.to_str()
    {
        return Err(TARGET.into());
    }
    input
        .seek(SeekFrom::Start(initial.len() - 1))
        .map_err(|_| TARGET)?;
    let mut last = [0];
    input.read_exact(&mut last).map_err(|_| TARGET)?;
    if last != *b"\n" || input.get_ref().metadata().map_err(|_| TARGET)?.len() != initial.len() {
        return Err(TARGET.into());
    }
    wake()?;
    loop {
        let left = remaining(deadline).map_err(|_| PROOF)?;
        let pos = input.stream_position().map_err(|_| PROOF)?;
        let observed = fs::symlink_metadata(path).map_err(|_| PROOF)?;
        if !same(&observed) || observed.len() < pos || observed.len() - initial.len() > TAIL {
            return Err(PROOF.into());
        }
        read_line(&mut input, &mut line)?;
        if pos
            .saturating_add(line.len() as u64)
            .saturating_sub(initial.len())
            > TAIL
        {
            return Err(PROOF.into());
        }
        if !line.ends_with(b"\n") {
            input.seek(SeekFrom::Start(pos)).map_err(|_| PROOF)?;
            thread::sleep(left.min(Duration::from_millis(100)));
            continue;
        }
        let record: Value = serde_json::from_slice(&line).map_err(|_| PROOF)?;
        if let Some(v) = evidence.feed(&record)? {
            if !fs::symlink_metadata(path)
                .is_ok_and(|m| same(&m) && m.len() >= pos + line.len() as u64)
            {
                return Err(PROOF.into());
            }
            remaining(deadline).map_err(|_| PROOF)?;
            return Ok(v);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    const SID: &str = "00000000-0000-4000-8000-000000000101";
    const TURN: &str = "00000000-0000-4000-8000-000000000102";
    const MODEL: &str = "demo-model";
    const NOTICE: &str = "An exact nonce-bound local confirmation";

    fn records(cwd: &Path) -> Vec<Value> {
        vec![
            json!({"type":"event_msg","payload":{"type":"task_started","turn_id":TURN,"root_turn_id":TURN,"turn_attribution":{"turn_id":TURN,"root_turn_id":TURN,"parent_turn_id":null,"turn_trigger":"queue"}}}),
            json!({"type":"turn_context","payload":{"turn_id":TURN,"model":MODEL,"cwd":cwd,"active_permission_profile":{"id":":workspace"},"approval_policy":"on-request",
                "sandbox_policy":{"type":"workspace-write","network_access":false,"exclude_tmpdir_env_var":false,"exclude_slash_tmp":false},"permission_profile":workspace_profile(cwd)}}),
            json!({"type":"event_msg","payload":{"type":"item_completed","turn_id":TURN,"thread_id":SID,"item":{"type":"UserMessage","content":[{"type":"text","text":NOTICE,"text_elements":[]}]}}}),
            json!({"type":"event_msg","payload":{"type":"item_completed","turn_id":TURN,"thread_id":SID,"item":{"type":"AgentMessage","phase":"final_answer","content":[{"type":"Text","text":MARKER}]}}}),
            json!({"type":"event_msg","payload":{"type":"task_complete","turn_id":TURN,"root_turn_id":TURN,"last_agent_message":MARKER}}),
        ]
    }
    fn append(path: &Path, rows: &[Value]) {
        let mut f = OpenOptions::new().append(true).open(path).unwrap();
        for record in rows {
            writeln!(f, "{record}").unwrap();
        }
    }
    #[test]
    fn queue_adoption_reads_only_fresh_turn_and_preserves_permission_profile() {
        let d = tempfile::tempdir().unwrap();
        let cwd = fs::canonicalize(d.path()).unwrap();
        let sessions = cwd.join("sessions");
        fs::create_dir(&sessions).unwrap();
        let path = sessions.join(format!("rollout-demo-{SID}.jsonl"));
        let db = cwd.join("state_5.sqlite");
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE threads(id TEXT, cwd TEXT, archived INTEGER, rollout_path TEXT)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO threads VALUES(?1,?2,0,?3)",
            [SID, cwd.to_str().unwrap(), path.to_str().unwrap()],
        )
        .unwrap();
        fs::write(
            &path,
            format!(
                "{}\n",
                json!({"type":"session_meta","payload":{"id":SID,"cwd":cwd}})
            ),
        )
        .unwrap();
        assert_eq!(rollout(&db, SID, &cwd).unwrap(), path);
        let evidence = || Evidence::new(SID, &cwd, MODEL, ":workspace", NOTICE);
        // Previously completed records must never satisfy a new notice.
        let rows = records(&cwd);
        append(&path, &rows);
        let start = || Instant::now() + Duration::from_secs(1);
        assert!(
            attest(
                &path,
                evidence(),
                Instant::now() + Duration::from_millis(10),
                || Ok(())
            )
            .is_err()
        );
        let result = attest(&path, evidence(), start(), || {
            append(&path, &rows);
            Ok(())
        })
        .unwrap();
        assert_eq!(result["turn_id"], TURN);
        assert_eq!(
            result["permission_settings"]["sandboxPolicy"],
            json!({"type":"workspaceWrite","networkAccess":false})
        );
        for case in [
            "nonce", "network", "turn", "model", "tool", "trigger", "file",
        ] {
            let mut altered = rows.clone();
            match case {
                "nonce" => {
                    altered[2]["payload"]["item"]["content"][0]["text"] = json!("unrelated text")
                }
                "network" => {
                    altered[1]["payload"]["permission_profile"]["network"] = json!("enabled")
                }
                "turn" => altered[4]["payload"]["turn_id"] = json!(SID),
                "model" => altered[1]["payload"]["model"] = json!("other"),
                "tool" => altered.insert(
                    3,
                    json!({"type":"response_item","payload":{"type":"function_call"}}),
                ),
                "trigger" => {
                    altered[0]["payload"]["turn_attribution"]["turn_trigger"] = json!("composer")
                }
                _ => {}
            }
            let mut calls = 0;
            let result = attest(&path, evidence(), start(), || {
                calls += 1;
                if case == "file" {
                    fs::rename(&path, path.with_extension("old")).unwrap();
                    fs::write(&path, b"").unwrap();
                }
                append(&path, &altered);
                Ok(())
            });
            assert!(result.is_err(), "accepted altered {case}");
            assert_eq!(calls, 1);
        }
        conn.execute("UPDATE threads SET archived=1", []).unwrap();
        assert!(rollout(&db, SID, &cwd).is_err());
    }
    #[test]
    fn queue_creation_checks_existing_policy_before_the_notice() {
        let sandbox = json!({"approvalPolicy":"on-request","activePermissionProfile":{"id":":read-only"},"sandbox":{"type":"readOnly"}});
        assert_eq!(creation_profile(&sandbox, false).unwrap(), ":read-only");
        assert!(creation_profile(&sandbox, true).is_err());
        let mut altered = sandbox;
        altered["approvalPolicy"] = json!("never");
        assert!(creation_profile(&altered, false).is_err());
    }
}
