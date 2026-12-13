//! The single-owner worker persists intent before each side effect. On restart it only
//! observes in-flight operations. A new dispatch is possible only from the queued state.
use super::*;
use crate::adapters::{AgyProject, ConversationService};
use chrono::{SecondsFormat, Utc};
use rusqlite::params;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::Instant;

#[derive(Clone, Copy)]
enum Purpose {
    Availability,
    Send,
    PrepareSend,
    RegisterNew,
}
impl Purpose {
    fn for_send(self) -> bool {
        matches!(self, Self::Send | Self::PrepareSend)
    }
}
struct Verified {
    status: &'static str,
    // Pin an enrolled Antigravity endpoint through the broker commit.
    agy_route: Option<Value>,
}
type Fault = &'static str;
const UNKNOWN: Fault = "DELIVERY_UNKNOWN";
const FULL: Fault = "CAPACITY_EXCEEDED";
const RETENTION: f64 = 720. * 3600.;
fn stamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, false)
}
fn opaque(prefix: &str) -> String {
    format!("{prefix}{}", Uuid::new_v4().simple())
}
pub(super) fn transport(agent: &str) -> Option<&'static str> {
    match agent {
        "claude" => Some("claude-peer"),
        "codex" => Some("codex"),
        "agy" => Some("agy"),
        _ => None,
    }
}
pub(super) fn agent(transport: &Value) -> Option<&'static str> {
    match transport.as_str() {
        Some("claude-peer") => Some("claude"),
        Some("codex") => Some("codex"),
        Some("agy") => Some("agy"),
        _ => None,
    }
}
fn agy_available(workspace: &Value) -> bool {
    workspace["host"] != "ide"
        && workspace["cwd"]
            .as_str()
            .is_some_and(|cwd| AgyProject::for_workspace(Path::new(cwd)).is_ok())
        && ConversationService::connect(Duration::from_secs(5)).is_ok()
}

fn creation_provider(op: &Value) -> &str {
    op["agent_type"]
        .as_str()
        .or(op["workspace"]["agent_type"].as_str())
        .unwrap_or("claude")
}

pub(super) fn valid_model_id(id: &str) -> bool {
    id.len() <= 128
        && id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_./:-".contains(&b))
}

fn valid_state(state: &Value) -> bool {
    matches!(
        state.as_str(),
        Some(
            "pending"
                | "dispatching"
                | "submitted"
                | "received"
                | "in_progress"
                | "answered"
                | "done"
                | "failed"
                | "uncertain"
        )
    )
}

fn get_text<'a>(v: &'a Value, k: &str) -> Result<&'a str, Fault> {
    v[k].as_str().filter(|s| !s.is_empty()).ok_or(OFFLINE)
}

pub(in crate::mcp) struct Worker {
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(t) = self.thread.take() {
            t.thread().unpark();
            let _ = t.join();
        }
    }
}

impl Inbox {
    pub(in crate::mcp) fn duplicate(&self) -> Result<Self, String> {
        let db = Connection::open(
            Path::new(self.config["state_dir"].as_str().unwrap()).join("ledger.sqlite3"),
        )
        .map_err(|e| e.to_string())?;
        self.duplicate_with(db)
    }
    fn duplicate_with(&self, db: Connection) -> Result<Self, String> {
        Ok(Self {
            events: self.events.clone(),
            config: self.config.clone(),
            pins: self.pins.clone(),
            binding: self.binding.clone(),
            policy: self.policy.clone(),
            key: self.key.clone(),
            socket: self.socket.clone(),
            db,
            worker_failed: self.worker_failed.clone(),
            _worker: self._worker.try_clone().map_err(|e| e.to_string())?,
            namespace: self.namespace.clone(),
        })
    }
    pub(in crate::mcp) fn start_worker(&self) -> Result<Worker, String> {
        let mut db = Connection::open(
            Path::new(&self.config["state_dir"].as_str().unwrap()).join("ledger.sqlite3"),
        )
        .map_err(|e| e.to_string())?;
        db.busy_timeout(Duration::from_secs(5))
            .map_err(|e| e.to_string())?;
        db.execute_batch("PRAGMA synchronous=FULL")
            .map_err(|e| e.to_string())?;
        // Refuse an unattempted job for a provider this worker cannot execute.
        // Another compatible worker can later pick it up without a state change.
        let tx = db.transaction().map_err(|e| e.to_string())?;
        {
            let mut stmt=tx.prepare("SELECT doc FROM operations WHERE json_extract(doc,'$.status')='accepted' ORDER BY rowid").map_err(|e|e.to_string())?;
            for row in stmt
                .query_map([], |r| r.get::<_, String>(0))
                .map_err(|e| e.to_string())?
            {
                let op: Value = serde_json::from_str(&row.map_err(|e| e.to_string())?)
                    .map_err(|_| "Invalid queued operation")?;
                match op["kind"].as_str() {
                    Some("session_create") if matches!(creation_provider(&op),"claude"|"codex"|"agy") => (),
                    Some("message_send") if op["stage"] == "queued"
                        && op["backend_id"].is_null() && op["instance"].is_null()
                        && (op["destination"].is_null() || agent(&op["destination"]["transport"]).is_some()) => (),
                    _ => return Err("This ledger has an unattempted operation for another worker implementation".into()),
                }
            }
        }
        tx.commit().map_err(|e| e.to_string())?;
        let me = self.duplicate_with(db)?;
        me.recover_active()
            .map_err(|_| "Private MCP ledger recovery failed")?;
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let thread = thread::Builder::new()
            .name("agent-bridge-mcp-worker".into())
            .spawn(move || {
                let mut next_observation: BTreeMap<String, (Instant, Duration)> = BTreeMap::new();
                while !flag.load(Ordering::Acquire) {
                    if me.tick(&mut next_observation, &flag).is_err() {
                        me.worker_failed.store(true, Ordering::Release);
                        eprintln!("Private MCP worker stopped after a ledger error");
                        break;
                    }
                    thread::park_timeout(Duration::from_millis(200));
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Worker {
            stop,
            thread: Some(thread),
        })
    }

    fn operations(&self, predicate: &str) -> Result<Vec<Value>, Fault> {
        // Only fixed internal predicates are passed to this query.
        let sql = format!(
            "SELECT doc FROM operations WHERE principal=?1 AND ({predicate}) ORDER BY rowid"
        );
        let mut stmt = self.db.prepare(&sql).map_err(|_| FULL)?;
        stmt.query_map([self.config["principal"].as_str().unwrap()], |r| {
            r.get::<_, String>(0)
        })
        .map_err(|_| FULL)?
        .map(|s| serde_json::from_str(&s.map_err(|_| FULL)?).map_err(|_| FULL))
        .collect()
    }

    pub(in crate::mcp) fn operation(&self, id: &Value) -> Result<Value, Fault> {
        let raw: Option<String> = self
            .db
            .query_row(
                "SELECT doc FROM operations WHERE id=?1 AND principal=?2",
                params![id.as_str(), self.config["principal"].as_str()],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| FULL)?;
        let op: Value = serde_json::from_str(&raw.ok_or(MISSING)?).map_err(|_| FULL)?;
        if op["expired"] == true {
            return Err("OPERATION_EXPIRED");
        }
        Ok(op)
    }

    fn write_op(&self, op: &mut Value, fields: Value) -> Result<(), Fault> {
        op.as_object_mut()
            .ok_or(FULL)?
            .extend(fields.as_object().unwrap().clone());
        op["updated_at"] = json!(stamp());
        if matches!(op["status"].as_str(), Some("succeeded" | "failed"))
            && op.get("finished_epoch").is_none()
        {
            op["finished_epoch"] = json!(now())
        }
        let changed = self
            .db
            .execute(
                "UPDATE operations SET doc=?1 WHERE id=?2 AND principal=?3",
                params![
                    op.to_string(),
                    op["operation_id"].as_str(),
                    self.config["principal"].as_str()
                ],
            )
            .map_err(|_| FULL)?;
        if changed == 1 { Ok(()) } else { Err(FULL) }
    }

    fn fail(&self, op: &mut Value, code: Fault, unknown: bool) -> Result<(), Fault> {
        let mut failure = public_error(code);
        failure["operation_id"] = op["operation_id"].clone();
        self.write_op(op,json!({"status":if unknown {"unknown"}else{"failed"},"failure":failure,"result":null,"closed_epoch":now()}))
    }

    fn live_instance(&self) -> Result<Value, Fault> {
        let p = self.rpc(&json!({"op":"ping"}))?;
        p.get("instance")
            .filter(|v| v.as_str().is_some_and(|s| !s.is_empty()))
            .cloned()
            .ok_or(OFFLINE)
    }

    fn pinned_session(&self, sid: &str) -> Option<Value> {
        self.config["pinned_sessions"].as_object()?.iter().find_map(|(alias,g)|{
            let hash=digest(&json!([self.config["principal"],self.config["tunnel_id"],alias,g]));
            if sid!=format!("as_{}",&hash[..32]) {return None}
            let kind=g["agent_type"].as_str().or(agent(&g["transport"])).unwrap_or("claude");
            Some(json!({"id":sid,"uuid":g["uuid"],"alias":alias,"pinned":true,"registered":true,"route":g["route"],"sender":format!("mcp-{}",&hash[32..]),
                "agent_type":kind,"transport":transport(kind),"explicit_type":g.get("agent_type").is_some() || g.get("transport").is_some(),
                "workspace":{"cwd":g["cwd"],"root":g["cwd"],"project":g["project"],"ide":"antigravity-ide"},
                "principal":self.config["principal"],"created_at":g["authorized_at"],"last_activity_at":g["authorized_at"]}))
        })
    }

    fn session(&self, id: &Value) -> Result<Value, Fault> {
        let sid = id.as_str().ok_or(BAD)?;
        if let Some(p) = self.pinned_session(sid) {
            return Ok(p);
        }
        let doc: Option<String> = self
            .db
            .query_row(
                "SELECT doc FROM owned_sessions WHERE id=?1 AND principal=?2",
                params![sid, self.config["principal"].as_str()],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| FULL)?;
        let Some(raw) = doc else {
            return self.discover().remove(sid).ok_or(MISSING);
        };
        let s: Value = serde_json::from_str(&raw).map_err(|_| OFFLINE)?;
        if s["principal"] != self.config["principal"]
            || s["id"] != sid
            || self.config["workspaces"].get(get_text(&s, "alias")?) != s.get("workspace")
            || s.get("workspace").is_none()
        {
            return Err("WORKSPACE_NOT_ALLOWED");
        }
        let cwd = s
            .get("cwd")
            .filter(|v| !v.is_null())
            .unwrap_or(&s["workspace"]["cwd"]);
        if !canonical_dir(cwd)
            || !Path::new(cwd.as_str().ok_or(OFFLINE)?)
                .starts_with(get_text(&s["workspace"], "root")?)
        {
            return Err("WORKSPACE_NOT_ALLOWED");
        }
        Ok(s)
    }

    fn route_rows(&self, s: &Value) -> Result<Vec<Value>, Fault> {
        self.rpc(&json!({"op":"routes","project":s["workspace"]["project"]}))?
            .as_array()
            .cloned()
            .ok_or(OFFLINE)
    }

    fn destination(&self, s: &Value) -> Result<Value, Fault> {
        let route = if s["pinned"] == true && s["explicit_type"] == false {
            let row = self
                .route_rows(s)?
                .into_iter()
                .find(|r| r["name"] == s["route"])
                .ok_or(BINDING_CONFLICT)?;
            row["transport"].clone()
        } else {
            s["transport"].clone()
        };
        if !matches!(route.as_str(), Some("claude-peer" | "codex" | "agy")) {
            return Err(OFFLINE);
        }
        Ok(json!({"uuid":s["uuid"],"transport":route}))
    }

    fn verify(
        &self,
        s: &Value,
        dest: &Value,
        allow_missing: bool,
        purpose: Purpose,
    ) -> Result<Verified, Fault> {
        let sid = get_text(s, "uuid")?;
        let cwd = s
            .get("cwd")
            .filter(|v| !v.is_null())
            .unwrap_or(&s["workspace"]["cwd"]);
        let cwd = cwd.as_str().ok_or(OFFLINE)?;
        if s["uuid"] != dest["uuid"] {
            return Err(BINDING_CONFLICT);
        }
        if !canonical_dir(&json!(cwd)) {
            return Err(OFFLINE);
        }
        let transport = get_text(dest, "transport")?;
        let rows = self.route_rows(s)?;
        let project = &s["workspace"]["project"];
        let target = json!({"project":project,"name":s["route"],"session":sid,"transport":transport,"cwd":cwd});
        let sender = json!({"project":project,"name":s["sender"],"session":null,"transport":"realtime","cwd":cwd});
        let registering = matches!(purpose, Purpose::RegisterNew);
        let mut agy_route = None;
        for expected in [&target, &sender] {
            match rows.iter().find(|r| r["name"] == expected["name"]) {
                Some(row)
                    if ["project", "name", "session", "transport", "cwd"]
                        .iter()
                        .all(|k| row[k] == expected[k]) =>
                {
                    if expected["transport"] == "agy" {
                        agy_route = Some(row.clone());
                    }
                }
                None if allow_missing
                    && !((s["pinned"] == true || (transport == "agy" && !registering))
                        && expected["name"] == s["route"]) => {}
                _ => return Err(BINDING_CONFLICT),
            }
        }
        let bound = s["pinned"] == true || s["registered"] == true;
        let status = match transport {
            "agy" if registering => {
                // Recovery can re-register a confirmed, idle creation. It never
                // submits another CreateConversation after a lost response.
                let project = AgyProject::for_workspace(Path::new(cwd)).map_err(|_| OFFLINE)?;
                let row = ConversationService::connect(Duration::from_secs(5))
                    .and_then(|app| app.get(sid))
                    .map_err(|_| OFFLINE)?;
                project.verify(&row).map_err(|_| OFFLINE)?;
                "unavailable"
            }
            "agy" if bound || s["discovered"] == true => {
                let mut probe = target.clone();
                probe["op"] = json!("agy-hook-status");
                if self.rpc(&probe)?["registered"] != true {
                    return Err(OFFLINE);
                }
                // A PreInvocation registration can accept pending mail. It does
                // not report whether a provider is currently running or idle.
                "unavailable"
            }
            "claude-peer" => match crate::adapters::claude_peer_session(sid) {
                Ok(row) if row["id"] == sid && row["cwd"] == cwd => match row["status"].as_str() {
                    Some("idle" | "ready") | None => "ready",
                    Some("running" | "busy") => "busy",
                    _ => return Err(OFFLINE),
                },
                Ok(_) => return Err(BINDING_CONFLICT),
                Err(_)
                    if purpose.for_send()
                        && bound
                        && crate::cli::claude_wake_eligible(&target).unwrap_or(false) =>
                {
                    "unavailable"
                }
                _ => return Err(OFFLINE),
            },
            "codex" => {
                let row = crate::sessions::inspect("codex", sid, None, "auto")
                    .map(|v| v["session"].clone())
                    .ok();
                if row
                    .as_ref()
                    .is_some_and(|r| r["id"] != sid || r["cwd"] != cwd)
                {
                    return Err(BINDING_CONFLICT);
                }
                let allow_queue = purpose.for_send() && bound;
                let probe = crate::adapters::probe_codex(
                    &self.socket,
                    &target,
                    Duration::from_secs(3),
                    allow_queue,
                )
                .map_err(|_| OFFLINE)?;
                if probe["session"] != sid || probe["sent"] != false {
                    return Err(OFFLINE);
                }
                if probe["delivery_mode"] == "queue" {
                    if !allow_queue {
                        return Err(OFFLINE);
                    }
                    "unavailable"
                } else {
                    // The live delivery protocol verifies the desktop owner.
                    // Only trusted session metadata supplies its workspace.
                    let row = row.ok_or(OFFLINE)?;
                    if !probe["owner"].is_string() {
                        return Err(OFFLINE);
                    }
                    match row["status"].as_str() {
                        Some("running" | "busy" | "active") => "busy",
                        _ => "ready",
                    }
                }
            }
            _ => return Err(OFFLINE),
        };
        if matches!(purpose, Purpose::PrepareSend | Purpose::RegisterNew) {
            for mut expected in [target, sender] {
                if !rows.iter().any(|r| r["name"] == expected["name"]) {
                    expected["op"] = json!("register");
                    let r = self.rpc(&expected)?;
                    if !["project", "name", "session", "transport", "cwd"]
                        .iter()
                        .all(|k| r[k] == expected[k])
                    {
                        return Err(BINDING_CONFLICT);
                    }
                }
            }
        }
        Ok(Verified { status, agy_route })
    }

    fn workspace<'a>(&'a self, args: &Value) -> Result<(&'a Value, String), Fault> {
        let w = self.config["workspaces"]
            .get(args["workspace_alias"].as_str().ok_or(BAD)?)
            .ok_or("WORKSPACE_NOT_ALLOWED")?;
        if !canonical_dir(&w["cwd"]) || !canonical_dir(&w["root"]) {
            return Err("WORKSPACE_NOT_ALLOWED");
        }
        let provider = args["agent_type"]
            .as_str()
            .or(w["agent_type"].as_str())
            .unwrap_or("claude");
        Ok((w, provider.to_owned()))
    }

    fn public_accept(op: &Value, replayed: bool) -> Value {
        let mut result = json!({"operation_id":op["operation_id"],"kind":op["kind"],"accepted_at":op["accepted_at"],"replayed":replayed});
        if !op["message_request_id"].is_null() {
            result["message_request_id"] = op["message_request_id"].clone()
        }
        result
    }

    fn accept(&self, name: &str, args: &Value) -> Result<Value, Fault> {
        let creating = name == "bridge_session_create";
        let (payload, session, workspace, provider) = if creating {
            let (w, p) = self.workspace(args)?;
            if !matches!(p.as_str(), "claude" | "codex" | "agy") {
                return Err(OFFLINE);
            }
            if p == "claude" && args.get("model").is_some() {
                return Err("UNSUPPORTED_MODEL_SELECTION");
            }
            let mut payload = json!({"contract_version":"0.1.0","workspace_alias":args["workspace_alias"],"agent_type":p});
            if let Some(model) = args.get("model") {
                payload["model"] = model.clone();
            }
            (payload, Value::Null, w.clone(), p)
        } else {
            let s = self.session(&args["agent_session_id"])?;
            (
                json!({"contract_version":"0.1.0","agent_session_id":args["agent_session_id"],"message":args["message"]}),
                s,
                Value::Null,
                String::new(),
            )
        };
        let principal = &self.config["principal"];
        let key = digest(&json!([principal, name, args["idempotency_key"]]));
        let payload_hash = digest(&payload);
        // Only this stdio command loop inserts operations; the worker only advances existing rows.
        // Keep provider I/O outside the IMMEDIATE admission transaction.
        let previous:Option<(String,String)>=self.db.query_row("SELECT doc,payload_hash FROM operations WHERE principal=?1 AND tool=?2 AND key_hash=?3",params![principal.as_str(),name,&key],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|FULL)?;
        if let Some((raw, hash)) = previous {
            if hash != payload_hash {
                return Err("IDEMPOTENCY_CONFLICT");
            }
            let op: Value = serde_json::from_str(&raw).map_err(|_| FULL)?;
            if op["expired"] == true {
                return Err("IDEMPOTENCY_EXPIRED");
            }
            return Ok(Self::public_accept(&op, true));
        }
        if self.worker_failed.load(Ordering::Acquire) {
            return Err(OFFLINE);
        }
        self.live_instance()?;
        let dest = if creating {
            if provider == "agy" && !agy_available(&workspace) {
                return Err(OFFLINE);
            }
            Value::Null
        } else {
            if session["registered"] != true && session["discovered"] != true {
                return Err(OFFLINE);
            }
            let dest = self.destination(&session)?;
            self.verify(
                &session,
                &dest,
                session["pinned"] == true || session["discovered"] == true,
                Purpose::Send,
            )?;
            dest
        };
        let tx = rusqlite::Transaction::new_unchecked(
            &self.db,
            rusqlite::TransactionBehavior::Immediate,
        )
        .map_err(|_| FULL)?;
        let existing =
            self.operations("json_extract(doc,'$.status') IN ('accepted','running','unknown')")?;
        if existing.len() >= 64
            || Path::new(self.config["state_dir"].as_str().ok_or(FULL)?)
                .join("ledger.sqlite3")
                .metadata()
                .map_err(|_| FULL)?
                .len()
                >= 64 * 1024 * 1024
        {
            return Err(FULL);
        }
        if !creating
            && existing
                .iter()
                .any(|op| op["status"] == "unknown" && blocked(op, &dest))
        {
            return Err("SESSION_BUSY");
        }
        if !creating && session["discovered"] == true {
            tx.execute(
                "INSERT OR IGNORE INTO owned_sessions VALUES(?1,?2,?3)",
                params![
                    session["id"].as_str(),
                    principal.as_str(),
                    session.to_string()
                ],
            )
            .map_err(|_| FULL)?;
        }
        let when = stamp();
        let mut op = json!({"operation_id":opaque("op_"),"kind":if creating{"session_create"}else{"message_send"},"status":"accepted",
            "accepted_at":when,"updated_at":when,"accepted_epoch":now(),"agent_session_id":args["agent_session_id"],"message_request_id":if creating{Value::Null}else{json!(opaque("msg_"))},
            "backend_message_state":null,"result":null,"failure":null,"stage":"queued","principal":principal,"key_hash":key,"instance":null,"backend_id":null,"downstream_key":digest(&json!([self.namespace,key]))});
        if creating {
            op["workspace"] = workspace;
            op["alias"] = args["workspace_alias"].clone();
            if let Some(model) = args.get("model") {
                op["model"] = model.clone()
            }
            op["agent_type"] = json!(provider)
        } else {
            op["message"] = args["message"].clone();
            op["destination"] = dest
        }
        tx.execute("INSERT INTO operations(id,principal,tool,key_hash,payload_hash,doc) VALUES(?1,?2,?3,?4,?5,?6)",params![op["operation_id"].as_str(),principal.as_str(),name,&key,payload_hash,op.to_string()]).map_err(|_|FULL)?;
        tx.commit().map_err(|_| FULL)?;
        Ok(Self::public_accept(&op, false))
    }

    fn recover_active(&self) -> Result<(), Fault> {
        for mut op in self.operations("json_extract(doc,'$.status')='running'")? {
            if op["kind"] == "message_send" && !op["backend_id"].is_null() {
                self.write_op(&mut op, json!({"recovered":true}))?;
            } else {
                self.fail(&mut op, UNKNOWN, true)?;
            }
        }
        Ok(())
    }

    fn tick(
        &self,
        schedule: &mut BTreeMap<String, (Instant, Duration)>,
        stop: &AtomicBool,
    ) -> Result<(), Fault> {
        let ops=self.operations("json_extract(doc,'$.status') IN ('accepted','running','unknown') OR (json_extract(doc,'$.status') IN ('failed','succeeded') AND (json_array_length(doc,'$.pending_reply_cleanup')>0 OR COALESCE(json_extract(doc,'$.finished_epoch'),1e99) < unixepoch()-2592000 OR (json_extract(doc,'$.kind')='message_send' AND json_extract(doc,'$.status')='failed' AND json_extract(doc,'$.backend_id') IS NOT NULL AND json_extract(doc,'$.reply_watch_closed') IS NULL)) AND NOT COALESCE(json_extract(doc,'$.expired'),0))")?;
        let mut live = BTreeSet::new();
        let mut earlier = Vec::new();
        for mut op in ops {
            if stop.load(Ordering::Acquire) {
                break;
            }
            let id = get_text(&op, "operation_id")?.to_owned();
            live.insert(id.clone());
            if op["status"] == "accepted" {
                // Only unattempted work can inherit today's binding. Compare
                // that concrete destination against earlier ambiguous writes.
                if op["kind"] == "message_send" && op["destination"].is_null() {
                    let Ok(dest) = self
                        .session(&op["agent_session_id"])
                        .and_then(|s| self.destination(&s))
                    else {
                        self.fail(&mut op, OFFLINE, false)?;
                        continue;
                    };
                    self.write_op(&mut op, json!({"destination":dest}))?;
                }
                if !earlier
                    .iter()
                    .any(|other| blocked(other, &op["destination"]))
                {
                    self.dispatch(&mut op)?;
                }
            } else if op["status"] == "succeeded"
                && op["pending_reply_cleanup"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty())
            {
                self.retire(&mut op)?;
            } else if matches!(op["status"].as_str(), Some("failed" | "succeeded"))
                && op["finished_epoch"]
                    .as_f64()
                    .is_some_and(|e| e < now() - RETENTION)
            {
                self.write_op(
                    &mut op,
                    json!({"expired":true,"message":null,"result":null,"text":null}),
                )?;
            } else if op["kind"] == "message_send"
                && op["backend_id"].is_string()
                && op["reply_watch_closed"].is_null()
                && schedule
                    .get(&id)
                    .is_none_or(|(at, _)| *at <= Instant::now())
            {
                let delay = self.observe(&mut op, schedule.get(&id).map(|(_, d)| *d))?;
                schedule.insert(id, (Instant::now() + delay, delay));
            }
            if matches!(
                op["status"].as_str(),
                Some("unknown" | "accepted" | "running")
            ) {
                earlier.push(op)
            }
        }
        schedule.retain(|id, _| live.contains(id));
        Ok(())
    }

    fn dispatch(&self, op: &mut Value) -> Result<(), Fault> {
        let Ok(instance) = self.live_instance() else {
            return self.fail(op, OFFLINE, false);
        };
        if op["kind"] == "session_create" {
            return self.create(op, instance);
        }
        let Ok(s) = self.session(&op["agent_session_id"]) else {
            return self.fail(op, OFFLINE, false);
        };
        let dest = match self.destination(&s) {
            Ok(dest) if dest == op["destination"] => dest,
            Ok(_) => return self.fail(op, BINDING_CONFLICT, false),
            Err(code) => return self.fail(op, code, false),
        };
        let verified = match self.verify(
            &s,
            &dest,
            s["pinned"] == true || s["discovered"] == true,
            Purpose::PrepareSend,
        ) {
            Ok(verified) => verified,
            Err(code) => return self.fail(op, code, false),
        };
        let cwd = s
            .get("cwd")
            .filter(|v| !v.is_null())
            .unwrap_or(&s["workspace"]["cwd"]);
        self.write_op(
            op,
            json!({"status":"running","stage":"post_intent","instance":instance,"post_cwd":cwd}),
        )?;
        let key = op.get("downstream_key").unwrap_or(&op["key_hash"]);
        let mut post = json!({"op":"send","project":s["workspace"]["project"],"sender":s["sender"],"recipient":s["route"],"body":op["message"],"key":key,"mcp_operation_send":true});
        if let Some(route) = verified.agy_route {
            post["op"] = json!("send-if-current");
            post["expected_recipient"] = route;
        }
        let msg = match crate::wire::request(&self.socket, &post, Duration::from_secs(15)) {
            Ok(m) => m,
            Err(e)
                if post["op"] == "send-if-current"
                    && matches!(
                        e.as_str(),
                        "Expected recipient route changed; no message was posted"
                            | "Unregistered endpoint"
                    ) =>
            {
                return self.fail(op, BINDING_CONFLICT, false);
            }
            Err(e)
                if e == "Codex route is closing"
                    || e == "In-memory message limit reached: no evictable terminal messages; pending or protected work is retained"
                    || e == "Active-message limit reached: TTL or protected work prevents safe cleanup; inspect retention --live; no messages evicted before TTL" =>
            {
                return self.fail(op, OFFLINE, false);
            }
            Err(_) => return self.fail(op, UNKNOWN, true),
        };
        if msg["route"]["session"] != dest["uuid"]
            || msg["route"]["transport"] != dest["transport"]
            || msg["route"]["cwd"] != *cwd
            || msg["route"]["name"] != s["route"]
            || msg["return_route"]["name"] != s["sender"]
            || !msg["id"].is_string()
        {
            return self.fail(op, UNKNOWN, true);
        }
        self.write_op(
            op,
            json!({"stage":"posted","backend_id":msg["id"],"backend_message_state":msg["state"]}),
        )?;
        if self.live_instance().as_ref() != Ok(&instance) {
            return self.fail(op, UNKNOWN, true);
        }
        match self.verify(&s, &dest, false, Purpose::Send) {
            Err(BINDING_CONFLICT) => return self.fail(op, UNKNOWN, true),
            Err(_) => return self.fail(op, OFFLINE, false),
            Ok(_) => (),
        }
        self.write_op(op, json!({"stage":"push_intent"}))?;
        let result = if msg["state"] == "pending" {
            crate::adapters::deliver(&self.socket, &msg, Duration::from_secs(10), false)
        } else {
            Ok(msg)
        };
        let state = match result {
            Ok(m) => m["state"].clone(),
            Err(_) => {
                let m = self
                    .rpc(&json!({"op":"delivery-state","id":op["backend_id"]}))
                    .unwrap_or_default();
                self.write_op(op, json!({"backend_message_state":m["state"]}))?;
                if m["state"] == "pending" || m["state"] == "failed" {
                    return self.fail(op, OFFLINE, false);
                }
                return self.fail(op, UNKNOWN, true);
            }
        };
        // Publish the owned return route with the dispatch receipt. A pinned
        // session belongs to the configuration, not the owned-session table.
        let tx = self.db.unchecked_transaction().map_err(|_| FULL)?;
        if s["pinned"] != true {
            let changed = tx.execute(
                "UPDATE owned_sessions SET doc=json_set(doc,'$.registered',json('true'),'$.last_activity_at',?1)
                 WHERE principal=?2 AND id=?3",
                params![stamp(),self.config["principal"].as_str(),s["id"].as_str()]
            ).map_err(|_| FULL)?;
            if changed != 1 {
                return Err(FULL);
            }
        }
        self.write_op(
            op,
            json!({"stage":"observing","backend_message_state":state}),
        )?;
        tx.commit().map_err(|_| FULL)
    }

    fn create(&self, op: &mut Value, instance: Value) -> Result<(), Fault> {
        let w = op["workspace"].clone();
        if self.config["workspaces"].get(get_text(op, "alias")?) != Some(&w)
            || !canonical_dir(&w["cwd"])
            || !canonical_dir(&w["root"])
        {
            return self.fail(op, OFFLINE, false);
        }
        let uid = unsafe { libc::getuid() };
        let Ok(lock) = private_file(
            &std::env::temp_dir().join(format!("agent-bridge-mcp-create-{uid}.lock")),
            true,
        ) else {
            return self.fail(op, OFFLINE, false);
        };
        if let Err(e) = lock.try_lock_exclusive() {
            return if e.kind() == std::io::ErrorKind::WouldBlock {
                Ok(())
            } else {
                self.fail(op, OFFLINE, false)
            };
        }
        if let Some(model) = op.get("model")
            && !self
                .model_options(creation_provider(op), &w, None)
                .is_ok_and(|v| {
                    v["models"]
                        .as_array()
                        .is_some_and(|rows| rows.iter().any(|r| r["id"] == *model))
                })
        {
            return self.fail(op, "MODEL_UNAVAILABLE", false);
        }
        self.write_op(
            op,
            json!({"status":"running","stage":"create_intent","instance":instance}),
        )?;
        let cwd = Path::new(get_text(&w, "cwd")?);
        let created = if creation_provider(op) == "agy" {
            match crate::sessions::open_agy(
                &self.socket,
                None,
                cwd,
                None,
                op["model"].as_str(),
                30.,
            ) {
                Ok(v) if v["uncertain"] == false && v["created"] == true => v,
                Ok(_) => return self.fail(op, UNKNOWN, true),
                Err(_) => return self.fail(op, OFFLINE, false),
            }
        } else if creation_provider(op) == "codex" {
            let opts = crate::sessions::Open {
                provider: "codex".into(),
                cwd: cwd.to_owned(),
                title: None,
                model: op["model"].as_str().map(str::to_owned),
                timeout: 180.,
                host: "desktop".into(),
                ide: None,
                state_dir: None,
                register: None,
                project: None,
                new: true,
            };
            match crate::sessions::open_codex_registered(&self.socket, &opts, None) {
                Ok(v) if v["error"].is_null() && v["created"] == true => v,
                Ok(v) => {
                    if let Some(id) = v["session"]["id"]
                        .as_str()
                        .and_then(|s| Uuid::parse_str(s).ok())
                        && v["created"] == true
                    {
                        self.write_op(op, json!({"backend_session":id}))?;
                    }
                    let ambiguous = v["created"] == true || v["uncertain"] == true;
                    return self.fail(
                        op,
                        if ambiguous {
                            UNKNOWN
                        } else if op["model"].is_string() {
                            "MODEL_UNAVAILABLE"
                        } else {
                            OFFLINE
                        },
                        ambiguous,
                    );
                }
                Err(_) => return self.fail(op, UNKNOWN, true),
            }
        } else {
            let host = w["host"].as_str().unwrap_or("ide");
            let ide = w["ide"].as_str().filter(|_| host == "ide");
            match crate::sessions::open_claude(&self.socket, None, cwd, None, None, host, ide, 180.)
            {
                Ok(v) => v,
                Err(_) => return self.fail(op, UNKNOWN, true),
            }
        };
        let Some(uuid) = created["session"]["id"]
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok())
        else {
            return self.fail(op, UNKNOWN, true);
        };
        self.write_op(op, json!({"stage":"created","backend_session":uuid}))?;
        let s = self.save_new_session(op)?;
        self.finish_registration(op, s)
    }

    fn save_new_session(&self, op: &mut Value) -> Result<Value, Fault> {
        let sid = opaque("as_");
        let s = json!({"id":sid,"uuid":op["backend_session"],"workspace":op["workspace"],"alias":op["alias"],
            "agent_type":creation_provider(op),"transport":transport(creation_provider(op)),"route":opaque("mcp-"),"sender":opaque("mcp-"),"created_at":stamp(),
            "last_activity_at":stamp(),"principal":self.config["principal"],"registered":false});
        let tx = self.db.unchecked_transaction().map_err(|_| FULL)?;
        tx.execute(
            "INSERT INTO owned_sessions VALUES(?1,?2,?3)",
            params![&sid, self.config["principal"].as_str(), s.to_string()],
        )
        .map_err(|_| FULL)?;
        self.write_op(
            op,
            json!({"agent_session_id":sid,"stage":"register_intent"}),
        )?;
        tx.commit().map_err(|_| FULL)?;
        Ok(s)
    }

    fn finish_registration(&self, op: &mut Value, mut s: Value) -> Result<(), Fault> {
        let dest = json!({"uuid":s["uuid"],"transport":s["transport"]});
        if self.verify(&s, &dest, true, Purpose::RegisterNew).is_err() {
            return self.fail(op, UNKNOWN, true);
        }
        s["registered"] = json!(true);
        let tx = self.db.unchecked_transaction().map_err(|_| FULL)?;
        tx.execute(
            "UPDATE owned_sessions SET doc=?1 WHERE principal=?2 AND id=?3",
            params![
                s.to_string(),
                self.config["principal"].as_str(),
                s["id"].as_str()
            ],
        )
        .map_err(|_| FULL)?;
        self.write_op(op,json!({"stage":"registered","status":"succeeded","failure":null,"result":{"type":"session_created","agent_session_id":s["id"]}}))?;
        tx.commit().map_err(|_| FULL)
    }

    fn observe(&self, op: &mut Value, previous: Option<Duration>) -> Result<Duration, Fault> {
        let late = matches!(op["status"].as_str(), Some("unknown" | "failed"));
        let mut delay = Duration::from_secs(if late {
            if op["closed_epoch"]
                .as_f64()
                .is_some_and(|n| now() - n < 600.)
            {
                5
            } else {
                60
            }
        } else {
            1
        });
        let instance = self.live_instance();
        if let Ok(epoch) = &instance
            && epoch != &op["instance"]
        {
            if late {
                self.write_op(op, json!({"reply_watch_closed":"instance_changed"}))?
            } else {
                self.fail(op, UNKNOWN, true)?
            }
            return Ok(delay);
        }
        let read = (|| {
            instance?;
            let msg = crate::wire::request(
                &self.socket,
                &json!({"op":"show","id":op["backend_id"]}),
                Duration::from_secs(3),
            )
            .map_err(|e| {
                if e == "Unknown message; broker may have restarted" {
                    "NOT_RETAINED"
                } else {
                    OFFLINE
                }
            })?;
            if msg["id"] != op["backend_id"] || !valid_state(&msg["state"]) {
                return Err(OFFLINE);
            }
            let wait = self.rpc(&json!({"op":"wait","id":op["backend_id"],"timeout":0.01}))?;
            let replies = wait["replies"].as_array().cloned().ok_or(OFFLINE)?;
            Ok((msg, replies))
        })();
        let Ok((msg, mut replies)) = read else {
            if read == Err("NOT_RETAINED") {
                if late {
                    self.write_op(op, json!({"reply_watch_closed":"message_unknown"}))?;
                    return Ok(delay);
                }
                if op["stage"] == "observing"
                    && matches!(
                        op["backend_message_state"].as_str(),
                        Some("submitted" | "received" | "in_progress" | "answered" | "done")
                    )
                {
                    let same = self.live_instance().is_ok_and(|v| v == op["instance"]);
                    self.fail(op, if same { OFFLINE } else { UNKNOWN }, !same)?;
                    if same {
                        let mut failure = op["failure"].clone();
                        failure["message"] = json!("The message is no longer retained.");
                        self.write_op(op, json!({"failure":failure}))?;
                    }
                    return Ok(delay);
                }
            }
            if late {
                return Ok(delay);
            }
            let count = op["observe_errors"].as_u64().unwrap_or(0) + 1;
            self.write_op(op, json!({"observe_errors":count}))?;
            if count >= 6 {
                self.fail(op, UNKNOWN, true)?
            }
            return Ok(Duration::from_secs(1u64 << count.min(6).saturating_sub(1)));
        };
        let state = &msg["state"];
        if !late {
            delay = if op["backend_message_state"] != *state
                || op["observe_errors"].as_u64().unwrap_or(0) > 0
            {
                Duration::from_millis(500)
            } else {
                (previous.unwrap_or(Duration::from_millis(250)) * 2).min(Duration::from_secs(5))
            };
        }
        if !late
            && (op["backend_message_state"] != *state
                || op["observe_errors"].as_u64().unwrap_or(0) != 0)
        {
            self.write_op(
                op,
                json!({"backend_message_state":state,"observe_errors":0}),
            )?
        }
        replies.retain(|r| {
            r["id"].is_string()
                && r["reply_to"] == op["backend_id"]
                && r["body"].as_str().is_some_and(|b| !b.trim().is_empty())
        });
        if !replies.is_empty() {
            replies.sort_by(|a, b| {
                (a["created"].as_str(), a["id"].as_str())
                    .cmp(&(b["created"].as_str(), b["id"].as_str()))
            });
            let text = replies
                .iter()
                .filter_map(|r| r["body"].as_str())
                .collect::<Vec<_>>()
                .join("\n\n");
            if text.len() > 1024 * 1024 {
                if late {
                    self.write_op(op, json!({"reply_watch_closed":"result_too_large"}))?
                } else {
                    self.fail(op, FULL, false)?
                }
            } else {
                self.write_op(op,json!({"status":"succeeded","stage":"complete","text":text,"result":{"type":"message_result"},
                    "pending_reply_cleanup":replies.iter().map(|r|&r["id"]).collect::<Vec<_>>(),"failure":null,"finished_epoch":now()}))?;
                if let Some(events) = &self.events {
                    events.result_ready(op, &msg, &replies);
                }
                self.retire(op)?;
            }
        } else if !late && (state == "failed" || state == "answered") {
            self.fail(op, OFFLINE, false)?
        } else if !late
            && (state == "uncertain"
                || op["recovered"] == true
                    && matches!(state.as_str(), Some("pending" | "dispatching")))
        {
            self.fail(op, UNKNOWN, true)?
        }
        Ok(delay)
    }

    fn retire(&self, op: &mut Value) -> Result<(), Fault> {
        let Ok(epoch) = self.live_instance() else {
            return Ok(());
        };
        if epoch != op["instance"] {
            return self.write_op(op, json!({"pending_reply_cleanup":[]}));
        }
        let ids = op["pending_reply_cleanup"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for (i, id) in ids.iter().enumerate() {
            let row = match crate::wire::request(
                &self.socket,
                &json!({"op":"show","id":id}),
                Duration::from_secs(3),
            ) {
                Ok(row) => row,
                Err(e) if e == "Unknown message; broker may have restarted" => {
                    self.write_op(op, json!({"pending_reply_cleanup":ids[i+1..]}))?;
                    continue;
                }
                Err(_) => break,
            };
            if row["id"] != *id || row["reply_to"] != op["backend_id"] {
                break;
            }
            if !matches!(row["state"].as_str(),Some("done"|"answered"|"failed")) && (!matches!(row["state"].as_str(),Some("pending"|"received"|"in_progress")) || self.rpc(&json!({"op":"resolve","id":id,"state":"done","note":"MCP result durably captured"})).is_err()){break}
            self.write_op(op, json!({"pending_reply_cleanup":ids[i+1..]}))?;
        }
        Ok(())
    }

    fn cursor(&self, kind: &str, target: &Value, offset: Value) -> String {
        let raw = serde_json::to_vec(&json!([
            self.config["principal"],
            kind,
            target,
            offset,
            now() as i64 + 3600
        ]))
        .unwrap();
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).unwrap();
        mac.update(&raw);
        URL_SAFE_NO_PAD.encode([raw, mac.finalize().into_bytes().to_vec()].concat())
    }

    fn offset(&self, kind: &str, target: &Value, cursor: &Value) -> Result<Value, Fault> {
        let buf = URL_SAFE_NO_PAD
            .decode(cursor.as_str().ok_or(BAD)?)
            .map_err(|_| BAD)?;
        if buf.len() <= 32 {
            return Err(BAD);
        }
        let (raw, sig) = buf.split_at(buf.len() - 32);
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).unwrap();
        mac.update(raw);
        mac.verify_slice(sig).map_err(|_| BAD)?;
        let v: Value = serde_json::from_slice(raw).map_err(|_| BAD)?;
        if v.as_array().is_none_or(|a| a.len() != 5)
            || v[0] != self.config["principal"]
            || v[1] != kind
            || v[2] != *target
            || v[4].as_f64().is_none_or(|e| e < now())
        {
            return Err(BAD);
        }
        Ok(v[3].clone())
    }

    pub(super) fn operation_get(&self, args: &Value) -> Result<Value, Fault> {
        let id = &args["operation_id"];
        let deadline =
            Instant::now() + Duration::from_millis(args["wait_ms"].as_u64().unwrap_or(0));
        let op = loop {
            let op = self.operation(id)?;
            if args.get("cursor").is_some()
                || !matches!(op["status"].as_str(), Some("accepted" | "running"))
                || Instant::now() >= deadline
            {
                break op;
            }
            thread::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(20)),
            );
        };
        let mut out = json!({});
        for key in [
            "operation_id",
            "kind",
            "status",
            "accepted_at",
            "updated_at",
            "agent_session_id",
            "message_request_id",
            "backend_message_state",
            "result",
            "failure",
        ] {
            out[key] = op[key].clone()
        }
        if op["kind"] == "message_send" && op["status"] == "succeeded" {
            let index = if let Some(c) = args.get("cursor") {
                self.offset("result", id, c)?.as_u64().ok_or(BAD)? as usize
            } else {
                0
            };
            let text = op["text"].as_str().ok_or(OFFLINE)?;
            let limit = args["max_chars"].as_u64().unwrap_or(8000) as usize;
            let page: String = text.chars().skip(index).take(limit).collect();
            let end = index + page.chars().count();
            let more = text.chars().count() > end;
            out["result"] = json!({"type":"message_result","text":page,"has_more":more,"next_cursor":more.then(||self.cursor("result",id,json!(end)))});
        } else if args.get("cursor").is_some() {
            return Err(BAD);
        }
        Ok(out)
    }

    fn list_sessions(&self, args: &Value) -> Result<Value, Fault> {
        let mut sessions = BTreeMap::new();
        let mut stmt = self
            .db
            .prepare("SELECT id FROM owned_sessions WHERE principal=?1 ORDER BY id")
            .map_err(|_| FULL)?;
        for id in stmt
            .query_map([self.config["principal"].as_str()], |r| {
                r.get::<_, String>(0)
            })
            .map_err(|_| FULL)?
        {
            let id = id.map_err(|_| FULL)?;
            if let Ok(s) = self.session(&json!(id)) {
                sessions.insert(id, s);
            }
        }
        let mut known: BTreeSet<_> = sessions
            .values()
            .filter_map(|s| s["uuid"].as_str().map(str::to_owned))
            .collect();
        for id in self.pins.keys() {
            if let Some(pin) = self.pinned_session(id)
                && pin["uuid"]
                    .as_str()
                    .is_some_and(|u| known.insert(u.to_owned()))
            {
                sessions.insert(id.clone(), pin);
            }
        }
        let mut live_metadata = BTreeMap::new();
        for (id, s) in self.discover() {
            if let Some(uuid) = s["uuid"].as_str() {
                live_metadata.insert(uuid.to_owned(), s.clone());
                if known.insert(uuid.to_owned()) {
                    sessions.insert(id, s);
                }
            }
        }
        let last = if let Some(c) = args.get("cursor") {
            self.offset("sessions", &json!(""), c)?
                .as_str()
                .ok_or(BAD)?
                .to_owned()
        } else {
            String::new()
        };
        let limit = args["limit"].as_u64().unwrap_or(20) as usize;
        let mut matches =
            sessions.range((std::ops::Bound::Excluded(last), std::ops::Bound::Unbounded));
        let ops =
            self.operations("json_extract(doc,'$.status') IN ('accepted','running','unknown')")?;
        let rows:Vec<_>=matches.by_ref().take(limit).map(|(id,s)|{
            let dest=self.destination(s);
            let state = if ops.iter().any(|o|o["agent_session_id"]==*id) {
                "busy"
            } else {
                dest.as_ref().ok().and_then(|d|self.verify(s,d,s["pinned"]==true || s["discovered"]==true,Purpose::Availability).ok()).map(|v|v.status).unwrap_or("unavailable")
            };
            let metadata = s["uuid"].as_str().and_then(|u|live_metadata.get(u));
            let field = |key: &str| s.get(key).filter(|v|!v.is_null())
                    .or_else(||metadata.and_then(|r|r.get(key))).cloned().unwrap_or_default();
            let route_name = if s["pinned"]==true {s["route"].clone()} else {field("route_name")};
            let observed = metadata.and_then(|r|r["observed_at"].as_str()).map(str::to_owned).unwrap_or_else(stamp);
            json!({"agent_session_id":id,"agent_type":dest.ok().and_then(|d|agent(&d["transport"])).unwrap_or_else(||s["agent_type"].as_str().unwrap_or("claude")),
                "workspace_alias":s["alias"],"title":field("title"),"route_name":route_name,"state":state,
                "created_at":field("created_at"),"last_activity_at":field("last_activity_at"),"observed_at":observed})
        }).collect();
        let more = matches.next().is_some();
        let next = rows
            .last()
            .filter(|_| more)
            .map(|row| self.cursor("sessions", &json!(""), row["agent_session_id"].clone()));
        Ok(json!({"sessions":rows,"has_more":more,"next_cursor":next}))
    }

    pub(in crate::mcp) fn recover(&self, id: &str, registration: bool) -> Result<Value, Fault> {
        let mut op = self.operation(&json!(id))?;
        if op["status"] != "unknown" {
            return Err(BAD);
        }
        if registration {
            if op["kind"] != "session_create"
                || !op["backend_session"].is_string()
                || !matches!(creation_provider(&op), "claude" | "codex" | "agy")
                || self.config["workspaces"].get(get_text(&op, "alias")?) != op.get("workspace")
            {
                return Err(BAD);
            }
            let session = if op["agent_session_id"].is_null() {
                self.save_new_session(&mut op)?
            } else {
                self.session(&op["agent_session_id"])?
            };
            if session["uuid"] != op["backend_session"] {
                return Err(BAD);
            }
            self.finish_registration(&mut op, session)?;
        } else {
            if op["kind"] != "message_send"
                || op["stage"] != "post_intent"
                || !op["backend_id"].is_null()
            {
                return Err(BAD);
            }
            let key = op.get("downstream_key").unwrap_or(&op["key_hash"]);
            let lookup = self.rpc(&json!({"op":"lookup-message-key","key":key}))?;
            if !lookup["instance"].as_str().is_some_and(|s| !s.is_empty())
                || lookup.get("message").is_none()
            {
                return Err(OFFLINE);
            }
            let m = &lookup["message"];
            if m.is_null() {
                self.fail(&mut op, OFFLINE, false)?
            } else {
                let session = self.session(&op["agent_session_id"])?;
                let cwd = op
                    .get("post_cwd")
                    .or(session.get("cwd"))
                    .unwrap_or(&session["workspace"]["cwd"]);
                if op["destination"]["uuid"] != session["uuid"]
                    || !m["id"].as_str().is_some_and(|v| !v.is_empty())
                    || !valid_state(&m["state"])
                    || m["route"]["session"] != op["destination"]["uuid"]
                    || m["route"]["transport"] != op["destination"]["transport"]
                    || m["route"]["cwd"] != *cwd
                    || m["body"] != op["message"]
                {
                    return Err(BAD);
                }
                self.write_op(&mut op,json!({"status":"running","stage":"observing","instance":lookup["instance"],"backend_id":m["id"],
                    "backend_message_state":m["state"],"failure":null,"recovered":true,"observe_errors":0}))?;
            }
        }
        self.operation_get(&json!({"operation_id":id}))
    }

    fn model_options(
        &self,
        provider: &str,
        workspace: &Value,
        limit: Option<usize>,
    ) -> Result<Value, Fault> {
        if provider == "claude" {
            return Ok(json!({"supports_model_selection":false,"default_model":null,"models":[]}));
        }
        let dir = crate::admin::state(&self.socket, None).map_err(|_| "MODEL_UNAVAILABLE")?;
        let policy = crate::admin::policy::load(&dir).map_err(|_| "MODEL_UNAVAILABLE")?;
        if provider == "agy" {
            let mut options = super::agy_models::list(
                "agy",
                Path::new(get_text(workspace, "cwd")?),
                &policy,
                Duration::from_secs(5),
            )?;
            options["supports_model_selection"] = json!(agy_available(workspace));
            return Ok(options);
        }
        if provider != "codex" {
            return Err("MODEL_UNAVAILABLE");
        }
        let rows = crate::adapters::codex_models(None, Duration::from_secs(5))
            .map_err(|_| "MODEL_UNAVAILABLE")?;
        if rows.len() > 10000 {
            return Err("MODEL_UNAVAILABLE");
        }
        let mut options = Vec::new();
        let mut seen = BTreeSet::new();
        let mut blocked = BTreeSet::new();
        let deny: BTreeSet<String> = policy["deny"]["codex"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(|s| s.trim().to_lowercase())
            .collect();
        for row in &rows {
            let Some(id) = row["model"].as_str().filter(|s| valid_model_id(s)) else {
                continue;
            };
            if [&row["model"], &row["id"], &row["displayName"]]
                .iter()
                .filter_map(|v| v.as_str())
                .any(|s| deny.contains(&s.trim().to_lowercase()))
            {
                blocked.insert(id);
            }
            if seen.insert(id) {
                let label = row["displayName"]
                    .as_str()
                    .filter(|s| {
                        !s.trim().is_empty()
                            && s.chars().count() <= 256
                            && !s.chars().any(char::is_control)
                    })
                    .unwrap_or(id);
                options.push(json!({"id":id,"label":label}));
            }
        }
        options.retain(|r| !blocked.contains(r["id"].as_str().unwrap()));
        let requested = std::env::var("AGENT_BRIDGE_CODEX_MODEL").unwrap_or_else(|_| {
            policy["defaults"]["codex"]
                .as_str()
                .unwrap_or("gpt-6.2-sol")
                .to_owned()
        });
        let default = options.iter().find(|r| r["id"] == requested).cloned();
        if let Some(limit) = limit {
            options.truncate(limit);
            if let Some(default) = &default
                && !options.contains(default)
                && !options.is_empty()
            {
                *options.last_mut().unwrap() = default.clone();
            }
        }
        Ok(
            json!({"supports_model_selection":true,"default_model":default.map(|d|d["id"].clone()),"models":options}),
        )
    }

    pub(super) fn worker_call(&self, name: &str, args: &Value) -> Result<Value, Fault> {
        match name {
            "bridge_operation_get" => self.operation_get(args),
            "bridge_session_create" | "bridge_message_send" => self.accept(name, args),
            "bridge_sessions_list" => self.list_sessions(args),
            "bridge_models_list" => {
                let (workspace, kind) = self.workspace(args)?;
                let mut result = self.model_options(&kind, workspace, Some(200))?;
                result["agent_type"] = json!(kind);
                result["workspace_alias"] = args["workspace_alias"].clone();
                Ok(result)
            }
            _ => Err(BAD),
        }
    }
}

fn blocked(op: &Value, dest: &Value) -> bool {
    if op["kind"] != "message_send" {
        return false;
    }
    let delivered = op["stage"] == "observing"
        && op["backend_id"].is_string()
        && matches!(
            op["backend_message_state"].as_str(),
            Some("submitted" | "received" | "in_progress" | "answered" | "done")
        );
    !delivered && (op["destination"].is_null() || op["destination"] == *dest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{BufRead, BufReader, Write},
        os::unix::{fs::PermissionsExt, net::UnixListener},
    };

    fn config(dir: &Path) -> (PathBuf, Value) {
        let file = dir.join("config.json");
        let value = json!({"principal":"test-owner","tunnel_id":"test-tunnel","writes_enabled":true,
            "scopes":["bridge:read","bridge:session:create","bridge:message:send"],
            "inbox_enabled":true,"state_dir":dir.join("ledger"),"workspaces":{"demo":{"cwd":dir,"root":dir,"project":"demo","ide":"vscode"}}});
        write_config(&file, &value);
        (file, value)
    }
    fn write_config(path: &Path, cfg: &Value) {
        std::fs::write(path, cfg.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    #[test]
    fn persisted_creation_intent_is_never_replayed_and_identical_keys_return_the_original_id() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let (cfg, mut policy) = config(&root);
        let path = root.join("broker.sock");
        let socket = UnixListener::bind(&path).unwrap();
        let ping = thread::spawn(move || {
            let (mut s, _) = socket.accept().unwrap();
            let mut line = String::new();
            BufReader::new(&s).read_line(&mut line).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&line).unwrap(),
                json!({"op":"ping"})
            );
            writeln!(s, "{}", json!({"result":{"instance":"fixture"}})).unwrap();
        });
        let input = json!({"workspace_alias":"demo","idempotency_key":"example-creation-0001"});
        let engine = Inbox::open(&cfg, path.clone()).unwrap();
        assert!(Inbox::open(&cfg, path.clone()).is_err());
        let accepted = engine.accept("bridge_session_create", &input).unwrap();
        ping.join().unwrap();
        let mut op = engine.operation(&accepted["operation_id"]).unwrap();
        engine
            .write_op(
                &mut op,
                json!({"status":"running","stage":"create_intent","instance":"fixture"}),
            )
            .unwrap();
        drop(engine);
        let engine = Inbox::open(&cfg, path.clone()).unwrap();
        engine.recover_active().unwrap();
        let recovered = engine.operation(&accepted["operation_id"]).unwrap();
        assert_eq!(recovered["status"], "unknown");
        let replay = engine.accept("bridge_session_create", &input).unwrap();
        assert_eq!(replay["operation_id"], accepted["operation_id"]);
        assert_eq!(replay["replayed"], true);
        let handle = engine.sign("message", json!({"o":"test","s":"slot"}));
        assert_eq!(engine.decode("body", &json!(handle)), Err(BAD));
        assert_eq!(
            engine.decode("message", &json!(handle)).unwrap()["s"],
            "slot"
        );
        drop(engine);
        policy["tunnel_id"] = json!("other-owner");
        write_config(&cfg, &policy);
        assert!(Inbox::open(&cfg, path).is_err());
    }

    #[test]
    fn scope_and_grant_changes_invalidate_handles_and_reject_excess_route_access() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let (cfg, mut policy) = config(&root);
        let path = root.join("absent.sock");
        let engine = Inbox::open(&cfg, path.clone()).unwrap();
        let handle = engine.sign("message", json!({"o":"sample","s":"sample"}));
        drop(engine);
        policy["workspaces"]["demo"]["project"] = json!("new-project");
        write_config(&cfg, &policy);
        let engine = Inbox::open(&cfg, path.clone()).unwrap();
        assert_eq!(engine.decode("message", &json!(handle)), Err(BAD));
        assert_eq!(
            engine.call("bridge_message_get", &json!({"message_id":"bad"})),
            Err(BAD)
        );
        drop(engine);
        policy["inbox_route_prefixes"] = json!({"new-project":["mcp-"]});
        write_config(&cfg, &policy);
        assert!(Inbox::open(&cfg, path.clone()).is_err());
        policy
            .as_object_mut()
            .unwrap()
            .remove("inbox_route_prefixes");
        write_config(&cfg, &policy);
        std::fs::set_permissions(&cfg, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(Inbox::open(&cfg, path).is_err());
    }
}
