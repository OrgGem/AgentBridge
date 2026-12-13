//! Private stdio inbox. Identity and routes come from the operator's configuration and ledger.
pub(super) mod agy_models;
mod discovery;
mod worker;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use fs2::FileExt;
use hmac::{Hmac, Mac};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const BAD: &str = "INVALID_ARGUMENT";
const OFFLINE: &str = "BACKEND_UNAVAILABLE";
// A binding refusal before posting has a distinct public diagnostic. Inbox
// cursor errors named ROUTE_CHANGED still use their own public error code.
const BINDING_CONFLICT: &str = "SEND_BINDING_CONFLICT";
pub(super) fn public_error(code: &str) -> Value {
    if code == BINDING_CONFLICT {
        return json!({"code":OFFLINE,"message":"ROUTE_CHANGED: The registered route does not match this session; no message was sent.","retryable":false});
    }
    json!({"code":code,"message":code.replace('_'," ").to_lowercase(),"retryable":false})
}
const MISSING: &str = "NOT_FOUND";

pub(super) struct Inbox {
    pub(super) config: Value,
    namespace: String,
    pins: BTreeMap<String, Value>,
    pub(super) events: Option<std::sync::Arc<super::events::Events>>,
    binding: String,
    policy: String,
    key: Vec<u8>,
    pub(super) socket: PathBuf,
    db: Connection,
    worker_failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    _worker: File,
}

fn bytes(value: &Value) -> Vec<u8> {
    let mut sorted = value.clone();
    sorted.sort_all_objects();
    serde_json::to_vec(&sorted).expect("JSON value serialization")
}

pub(super) fn digest(value: &Value) -> String {
    hex::encode(Sha256::digest(bytes(value)))
}
pub(super) fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn identifier(text: &str) -> bool {
    text.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && text
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

fn alias(text: &str) -> bool {
    text.len() <= 32 && identifier(text)
}

fn field<'v>(value: &'v Value, key: &str) -> Result<&'v str, String> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("Invalid {key} in private configuration"))
}

pub(super) fn keys(obj: &Value, required: &[&str], optional: &[&str]) -> bool {
    obj.as_object().is_some_and(|map| {
        required.iter().all(|k| map.contains_key(*k))
            && map
                .keys()
                .all(|key| required.contains(&key.as_str()) || optional.contains(&key.as_str()))
    })
}

fn canonical_dir(value: &Value) -> bool {
    value.as_str().is_some_and(|v| {
        let path = Path::new(v);
        path.is_absolute() && path.is_dir() && path.canonicalize().ok().as_deref() == Some(path)
    })
}

fn private_file(path: &Path, create: bool) -> Result<File, String> {
    let file = OpenOptions::new()
        .read(true)
        .write(create)
        .create(create)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| format!("Cannot open private file: {}", e.kind()))?;
    let meta = file.metadata().map_err(|e| e.to_string())?;
    // SAFETY: getuid has no arguments or caller obligations.
    if !meta.is_file() || meta.uid() != unsafe { libc::getuid() } || meta.mode() & 0o7777 != 0o600 {
        return Err("Private regular file owned by the current user (0600) required".into());
    }
    Ok(file)
}

fn validate_config(config: &Value) -> Result<(), String> {
    if !keys(
        config,
        &[
            "principal",
            "tunnel_id",
            "state_dir",
            "workspaces",
            "scopes",
            "writes_enabled",
        ],
        &[
            "inbox_enabled",
            "pinned_sessions",
            "inbox_route_prefixes",
            "events_enabled",
            "mcp_2026_enabled",
        ],
    ) {
        return Err("Unexpected private configuration fields".into());
    }
    field(config, "principal")?;
    field(config, "tunnel_id")?;
    if config["writes_enabled"] != true
        || config.get("inbox_enabled").is_some_and(|v| !v.is_boolean())
    {
        return Err(
            "Inbox mode requires explicit writes_enabled and inbox_enabled approval".into(),
        );
    }
    if config
        .get("events_enabled")
        .is_some_and(|v| !v.is_boolean() || (v == true && config["inbox_enabled"] != true))
    {
        return Err("events_enabled requires an approved inbox".into());
    }
    if config
        .get("mcp_2026_enabled")
        .is_some_and(|v| !v.is_boolean())
    {
        return Err("mcp_2026_enabled must be a boolean".into());
    }
    let scopes: Option<BTreeSet<_>> = config["scopes"]
        .as_array()
        .and_then(|a| a.iter().map(Value::as_str).collect());
    if scopes
        != Some(BTreeSet::from([
            "bridge:read",
            "bridge:session:create",
            "bridge:message:send",
        ]))
    {
        return Err("The private configuration must have the three approved bridge scopes".into());
    }
    let ws = config["workspaces"]
        .as_object()
        .filter(|m| !m.is_empty())
        .ok_or("At least one approved workspace is required")?;
    for (name, w) in ws {
        if !alias(name)
            || !keys(
                w,
                &["cwd", "root", "project"],
                &["agent_type", "host", "ide"],
            )
            || !identifier(field(w, "project")?)
            || !canonical_dir(&w["cwd"])
            || !canonical_dir(&w["root"])
            || !Path::new(field(w, "cwd")?).starts_with(field(w, "root")?)
        {
            return Err("Invalid workspace mapping".into());
        }
        let provider = w
            .get("agent_type")
            .map(|v| v.as_str().unwrap_or(""))
            .unwrap_or("claude");
        if !["codex", "agy", "claude"].contains(&provider)
            || w.get("host").is_some_and(|v| v != "desktop" && v != "ide")
            || ((provider == "claude" || w.get("ide").is_some())
                && !["vscode", "cursor", "antigravity-ide"]
                    .contains(&w["ide"].as_str().unwrap_or("")))
        {
            return Err("Invalid workspace provider, host or IDE".into());
        }
    }
    if let Some(prefixes) = config.get("inbox_route_prefixes") {
        let prefixes = prefixes
            .as_object()
            .filter(|p| p.len() <= 8)
            .ok_or("Invalid route prefixes")?;
        for (project, names) in prefixes {
            if !ws.values().any(|w| w["project"] == *project)
                || !names.as_array().is_some_and(|a| {
                    (1..=8).contains(&a.len())
                        && a.iter().all(|v| {
                            v.as_str().is_some_and(|n| {
                                alias(n) && !n.starts_with("mcp-") && !"mcp-".starts_with(n)
                            })
                        })
                })
            {
                return Err("Invalid or reserved inbox route prefix".into());
            }
        }
    }
    Ok(())
}

fn pins(config: &Value) -> Result<BTreeMap<String, Value>, String> {
    let mut out = BTreeMap::new();
    let Some(grants) = config.get("pinned_sessions") else {
        return Ok(out);
    };
    for (name, g) in grants.as_object().ok_or("Invalid pinned grants")? {
        if !alias(name)
            || config["workspaces"].get(name).is_some()
            || !keys(
                g,
                &["uuid", "cwd", "project", "route", "authorized_at"],
                &["agent_type", "transport"],
            )
            || !canonical_dir(&g["cwd"])
            || !identifier(field(g, "project")?)
            || !identifier(field(g, "route")?)
        {
            return Err("Invalid pinned session grant".into());
        }
        let id = field(g, "uuid")?;
        if Uuid::parse_str(id).ok().map(|v| v.to_string()).as_deref() != Some(id)
            || chrono::DateTime::parse_from_rfc3339(field(g, "authorized_at")?).is_err()
        {
            return Err("Invalid pinned session UUID or timestamp".into());
        }
        let allowed = [
            ("codex", "codex"),
            ("claude", "claude-peer"),
            ("agy", "agy"),
        ];
        if !allowed.iter().any(|(p, t)| {
            g.get("agent_type").is_none_or(|v| v == p) && g.get("transport").is_none_or(|v| v == t)
        }) {
            return Err("Invalid pinned session provider".into());
        }
        let hash = digest(&json!([config["principal"], config["tunnel_id"], name, g]));
        let slot = format!("as_{}", &hash[..32]);
        out.insert(slot.clone(),json!({"slot":slot,"route":{
            "name":format!("mcp-{}",&hash[32..]),"project":g["project"],"cwd":g["cwd"],"transport":"realtime","session":null}}));
    }
    Ok(out)
}

fn metadata(db: &Connection, key: &str) -> Result<String, String> {
    db.query_row("SELECT value FROM metadata WHERE key=?1", [key], |r| {
        r.get(0)
    })
    .map_err(|e| e.to_string())
}

impl Inbox {
    pub fn open(config_path: &Path, socket: PathBuf) -> Result<Self, String> {
        let mut data = Vec::new();
        private_file(config_path, false)?
            .take(1_048_577)
            .read_to_end(&mut data)
            .map_err(|e| e.to_string())?;
        if data.len() > 1_048_576 {
            return Err("Private configuration exceeds limit".into());
        }
        let config: Value =
            serde_json::from_slice(&data).map_err(|_| "Invalid private configuration JSON")?;
        validate_config(&config)?;
        let pins = pins(&config)?;
        let root = Path::new(field(&config, "state_dir")?);
        if !root.is_absolute()
            || root
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err("Private state directory must be canonical and absolute".into());
        }
        // Refuse symlink parents before creating any missing directory.
        if !root
            .ancestors()
            .find(|p| p.exists())
            .is_some_and(|p| p.canonicalize().ok().as_deref() == Some(p))
        {
            return Err("Private state directory has a noncanonical parent".into());
        }
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(root)
            .map_err(|e| e.to_string())?;
        let m = root.symlink_metadata().map_err(|e| e.to_string())?;
        if !m.is_dir()
            || m.mode() & 0o7777 != 0o700
            || m.uid() != unsafe { libc::getuid() }
            || root.canonicalize().ok().as_deref() != Some(root)
        {
            return Err("State directory must be owner-only (0700)".into());
        }
        let lock = private_file(&root.join("worker.lock"), true)?;
        lock.try_lock_exclusive()
            .map_err(|_| "A worker already owns this ledger")?;
        let ledger = root.join("ledger.sqlite3");
        private_file(&ledger, true)?;
        let mut db = Connection::open(&ledger).map_err(|e| e.to_string())?;
        db.execute_batch("PRAGMA synchronous=FULL")
            .map_err(|e| e.to_string())?;
        let transaction = db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        transaction.execute_batch("CREATE TABLE IF NOT EXISTS operations(id TEXT PRIMARY KEY,principal TEXT NOT NULL,tool TEXT NOT NULL,key_hash TEXT NOT NULL,payload_hash TEXT NOT NULL,doc TEXT NOT NULL,UNIQUE(principal,tool,key_hash));
            CREATE TABLE IF NOT EXISTS owned_sessions(id TEXT PRIMARY KEY,principal TEXT NOT NULL,doc TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);").map_err(|e|e.to_string())?;
        let owner = digest(&json!([config["principal"], config["tunnel_id"]]));
        transaction
            .execute(
                "INSERT OR IGNORE INTO metadata VALUES('owner_binding',?1)",
                [&owner],
            )
            .map_err(|e| e.to_string())?;
        if metadata(&transaction, "owner_binding")? != owner {
            return Err("Ledger belongs to another private tunnel owner".into());
        }
        for key in ["cursor_key", "ledger_namespace"] {
            let mut value = [0u8; 32];
            getrandom::fill(&mut value).map_err(|_| "System randomness unavailable")?;
            transaction
                .execute(
                    "INSERT OR IGNORE INTO metadata VALUES(?1,?2)",
                    [key, &hex::encode(value)],
                )
                .map_err(|e| e.to_string())?;
        }
        let key = hex::decode(metadata(&transaction, "cursor_key")?)
            .map_err(|_| "Invalid private cursor key")?;
        let namespace = metadata(&transaction, "ledger_namespace")?;
        if key.len() != 32 || hex::decode(&namespace).map(|v| v.len()).ok() != Some(32) {
            return Err("Invalid private ledger metadata".into());
        }
        transaction.commit().map_err(|e| e.to_string())?;
        let binding = digest(&json!([
            config["principal"],
            config["tunnel_id"],
            namespace
        ]));
        let policy = digest(&json!([
            config["workspaces"],
            config
                .get("pinned_sessions")
                .cloned()
                .unwrap_or_else(|| json!({}))
        ]));
        let events = if config["events_enabled"] == true {
            Some(
                super::events::Events::open(root, &binding, &policy)
                    .map_err(|e| e.reason.to_owned())?,
            )
        } else {
            None
        };
        Ok(Self {
            events,
            config,
            namespace,
            pins,
            binding,
            policy,
            key,
            socket,
            db,
            worker_failed: Default::default(),
            _worker: lock,
        })
    }

    pub fn aliases(&self) -> Vec<&str> {
        let mut aliases: Vec<_> = self.config["workspaces"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        aliases.sort();
        aliases
    }

    fn sign(&self, kind: &str, mut fields: Value) -> String {
        fields["p"] = json!(self.binding);
        fields["g"] = json!(self.policy);
        fields["k"] = json!(kind);
        let mut raw = bytes(&fields);
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).expect("HMAC key length");
        mac.update(&raw);
        raw.extend_from_slice(&mac.finalize().into_bytes());
        URL_SAFE_NO_PAD.encode(raw)
    }

    fn decode(&self, kind: &str, token: &Value) -> Result<Value, &'static str> {
        let buf = URL_SAFE_NO_PAD
            .decode(token.as_str().ok_or(BAD)?)
            .map_err(|_| BAD)?;
        if buf.len() <= 32 {
            return Err(BAD);
        }
        let (raw, sig) = buf.split_at(buf.len() - 32);
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).map_err(|_| BAD)?;
        mac.update(raw);
        mac.verify_slice(sig).map_err(|_| BAD)?;
        let data: Value = serde_json::from_slice(raw).map_err(|_| BAD)?;
        if data["p"] != self.binding || data["g"] != self.policy || data["k"] != kind {
            return Err(BAD);
        }
        if data
            .get("x")
            .is_some_and(|v| v.as_f64().is_none_or(|n| n <= now()))
        {
            return Err("CURSOR_EXPIRED");
        }
        Ok(data)
    }

    pub(super) fn rpc(&self, args: &Value) -> Result<Value, &'static str> {
        crate::wire::request(&self.socket, args, Duration::from_secs(3)).map_err(|e| {
            match e.as_str() {
                "Route name is already in use; use a different name"
                    if args["op"] == "register" =>
                {
                    BINDING_CONFLICT
                }
                "BROKER_RESTARTED" => "BROKER_RESTARTED",
                "ROUTE_CHANGED" => "ROUTE_CHANGED",
                "CURSOR_EXPIRED" => "CURSOR_EXPIRED",
                "NOT_FOUND" => MISSING,
                "MESSAGE_UNAVAILABLE" => "MESSAGE_UNAVAILABLE",
                "ACK_EXPIRED" => "ACK_EXPIRED",
                "DELIVERY_UNKNOWN" => "DELIVERY_UNKNOWN",
                "CAPACITY_EXCEEDED" => "CAPACITY_EXCEEDED",
                "INVALID_ARGUMENT" => BAD,
                "INBOX_ITEM_TOO_LARGE" => "INBOX_ITEM_TOO_LARGE",
                "IDEMPOTENCY_CONFLICT" => "IDEMPOTENCY_CONFLICT",
                "UNSUPPORTED_TRANSPORT" => "UNSUPPORTED_TRANSPORT",
                "MESSAGE_BODY_EXPIRED" => "MESSAGE_BODY_EXPIRED",
                _ if args["op"] == "inbox_reply" && e != "Unknown operation" => "DELIVERY_UNKNOWN",
                _ => OFFLINE,
            }
        })
    }

    pub(super) fn routes(&self, selector: &Value) -> Result<Vec<Value>, &'static str> {
        let mut all = self.pins.clone();
        let mut owned_count = self.pins.len();
        if selector.is_null() && owned_count > 64 {
            return Err("CAPACITY_EXCEEDED");
        }
        let mut stmt = self
            .db
            .prepare("SELECT id,doc FROM owned_sessions WHERE principal=?1 AND (?2 IS NULL OR id=?2) ORDER BY id LIMIT 65")
            .map_err(|_| OFFLINE)?;
        let rows = stmt
            .query_map(
                rusqlite::params![self.config["principal"].as_str(), selector.as_str()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .map_err(|_| OFFLINE)?;
        for row in rows {
            let (slot, raw) = row.map_err(|_| OFFLINE)?;
            owned_count += 1;
            if selector.is_null() && owned_count > 64 {
                return Err("CAPACITY_EXCEEDED");
            }
            if !selector.is_null() && selector != &slot {
                continue;
            }
            let s: Value = serde_json::from_str(&raw).map_err(|_| OFFLINE)?;
            let alias = s["alias"].as_str().ok_or(OFFLINE)?;
            if self.config["workspaces"].get(alias) != s.get("workspace")
                || s.get("workspace").is_none()
                || s["principal"] != self.config["principal"]
            {
                return Err("WORKSPACE_NOT_ALLOWED");
            }
            let cwd = s
                .get("cwd")
                .filter(|v| !v.is_null())
                .unwrap_or(&s["workspace"]["cwd"]);
            if !canonical_dir(cwd)
                || !Path::new(cwd.as_str().ok_or(OFFLINE)?)
                    .starts_with(s["workspace"]["root"].as_str().ok_or(OFFLINE)?)
            {
                return Err("WORKSPACE_NOT_ALLOWED");
            }
            if s["registered"] == true {
                all.insert(slot.clone(),json!({"slot":slot,"route":{"project":s["workspace"]["project"],"name":s["sender"],"cwd":cwd,"transport":"realtime","session":null}}));
            }
        }
        if let Some(prefixes) = self.config["inbox_route_prefixes"].as_object().filter(|_| {
            selector.is_null() || selector.as_str().is_some_and(|v| v.starts_with("ar_"))
        }) {
            for (project, values) in prefixes {
                let rows = self.rpc(&json!({"op":"routes","project":project}))?;
                for r in rows.as_array().ok_or(OFFLINE)? {
                    let Some(name) = r["name"].as_str() else {
                        continue;
                    };
                    if r["project"] != *project
                        || r["transport"] != "realtime"
                        || !r["session"].is_null()
                        || !r["cwd"].as_str().is_some_and(|v| !v.is_empty())
                        || !values.as_array().is_some_and(|a| {
                            a.iter()
                                .any(|p| p.as_str().is_some_and(|v| name.starts_with(v)))
                        })
                    {
                        continue;
                    }
                    let hash = digest(&json!([
                        self.config["principal"],
                        self.config["tunnel_id"],
                        "adopted",
                        project,
                        name
                    ]));
                    let slot = format!("ar_{}", &hash[..32]);
                    if !selector.is_null() && selector != &slot {
                        continue;
                    }
                    all.insert(slot.clone(),json!({"slot":slot,"route":{"project":project,"name":name,"cwd":r["cwd"],"transport":"realtime","session":null}}));
                    owned_count += 1;
                    if owned_count > 64 && selector.is_null() {
                        return Err("CAPACITY_EXCEEDED");
                    }
                }
            }
        }
        if !selector.is_null() {
            return Ok(vec![
                all.remove(selector.as_str().ok_or(BAD)?).ok_or(MISSING)?,
            ]);
        }
        if all.len() > 64 {
            return Err("CAPACITY_EXCEEDED");
        }
        Ok(all.into_values().collect())
    }

    pub(super) fn inbox_rpc(
        &self,
        op: &str,
        routes: &[Value],
        epoch: &Value,
        mut args: Value,
    ) -> Result<Value, &'static str> {
        args["op"] = json!(op);
        args["owner"] = json!(self.binding);
        args["context"] = json!(digest(&json!([self.policy, routes])));
        args["routes"] = json!(routes);
        args["instance"] = epoch.clone();
        self.rpc(&args)
    }

    fn message(
        &self,
        mut m: Value,
        epoch: &Value,
        routes: &[Value],
    ) -> Result<Value, &'static str> {
        let id = m
            .as_object_mut()
            .and_then(|o| o.remove("id"))
            .filter(Value::is_string)
            .ok_or(OFFLINE)?;
        let slot = &m["agent_session_id"];
        let own = routes.iter().find(|r| r["slot"] == *slot).ok_or(OFFLINE)?;
        m["message_id"] = json!(self.sign(
            "message",
            json!({"e":epoch,"o":id,"s":slot,"r":digest(&json!([own]))})
        ));
        Ok(m)
    }

    fn list(&self, args: &Value) -> Result<Value, &'static str> {
        let cursor = args
            .get("cursor")
            .map(|v| self.decode("inbox", v))
            .transpose()?
            .unwrap_or(Value::Null);
        let selector = args.get("agent_session_id").unwrap_or(&cursor["s"]);
        let routes = self.routes(selector)?;
        let hash = digest(&json!(routes));
        let count = args["limit"]
            .as_u64()
            .or(cursor["n"].as_u64())
            .unwrap_or(20);
        let epoch = if !cursor.is_null() {
            if cursor["s"] != *selector
                || cursor["r"] != hash
                || cursor["n"] != count
                || args
                    .get("expected_broker_instance")
                    .is_some_and(|v| *v != cursor["e"])
            {
                return Err(BAD);
            }
            cursor["e"].clone()
        } else if let Some(i) = args.get("expected_broker_instance") {
            i.clone()
        } else {
            self.rpc(&json!({"op":"ping"}))?["instance"].clone()
        };
        if !epoch.as_str().is_some_and(|v| !v.is_empty()) {
            return Err(OFFLINE);
        }
        let result = self.inbox_rpc("inbox_list",&routes,&epoch,json!({"limit":count,"snapshot":cursor["o"],"offset":cursor["i"].as_u64().unwrap_or(0),"uninitialized_pins":self.pins.keys().collect::<Vec<_>>()}))?;
        let more = result["has_more"].as_bool().ok_or(OFFLINE)?;
        let next = more.then(||self.sign("inbox",json!({"e":epoch,"o":result["snapshot"],"s":selector,"r":hash,"n":count,"i":result["offset"],"x":result["expires"]})));
        let messages = result["messages"]
            .as_array()
            .ok_or(OFFLINE)?
            .iter()
            .map(|m| self.message(m.clone(), &epoch, &routes))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(
            json!({"messages":messages,"uninitialized_agent_session_ids":result["uninitialized_agent_session_ids"],
            "has_more":more,"next_cursor":next,"broker_instance":epoch,
            "restart_policy":"durable correspondence; restart requires a fresh list and re-issued handles"}),
        )
    }

    pub fn call(&self, name: &str, args: &Value) -> Result<Value, &'static str> {
        if !super::is_inbox_tool(name) {
            return self.worker_call(name, args);
        }
        if self.config["inbox_enabled"] != true {
            return Err("NOT_AUTHORIZED");
        }
        if name == "bridge_inbox_list" {
            return self.list(args);
        }
        let token = &args["message_id"];
        let h = self.decode("message", token)?;
        let routes = self.routes(&h["s"])?;
        let hash = digest(&json!(routes));
        if h["r"] != hash {
            return Err(MISSING);
        }
        if name == "bridge_message_ack" {
            let mut result = self.inbox_rpc("inbox_ack", &routes, &h["e"], json!({"id":h["o"]}))?;
            result
                .as_object_mut()
                .ok_or(OFFLINE)?
                .remove("id")
                .ok_or(OFFLINE)?;
            result["message_id"] = token.clone();
            return Ok(result);
        }
        if name == "bridge_message_reply" {
            // Check native transport availability before posting a retained reply.
            let before = self.inbox_rpc(
                "inbox_get",
                &routes,
                &h["e"],
                json!({"id":h["o"],"offset":0,"max_chars":1}),
            )?;
            let transport = before["sender"]["transport"].as_str().ok_or(OFFLINE)?;
            if transport == "agy" {
                let parent = self.rpc(&json!({"op":"show","id":h["o"]}))?;
                let back = &parent["return_route"];
                if parent["id"] != h["o"]
                    || back["transport"] != "agy"
                    || back["name"] != before["sender"]["name"]
                    || back["project"] != before["sender"]["project"]
                {
                    return Err("ROUTE_CHANGED");
                }
                let enrollment=self.rpc(&json!({"op":"agy-hook-status","project":back["project"],"name":back["name"],"session":back["session"],"cwd":back["cwd"]}))?;
                if enrollment["registered"] != true {
                    return Err(OFFLINE);
                }
            } else if !matches!(transport, "realtime" | "claude-peer" | "codex") {
                return Err("UNSUPPORTED_TRANSPORT");
            }
            let posted = self.inbox_rpc(
                "inbox_reply",
                &routes,
                &h["e"],
                json!({"id":h["o"],"body":args["message"],"key":args["idempotency_key"]}),
            )?;
            let msg = &posted["message"];
            let replayed = posted["replayed"].as_bool().ok_or("DELIVERY_UNKNOWN")?;
            if msg["reply_to"] != h["o"] || msg["route"]["transport"] != transport {
                return Err("DELIVERY_UNKNOWN");
            }
            let mut state = msg["state"].clone();
            if state == "pending" && transport != "realtime" {
                // Never retry a failed dispatch. Only inspect its committed state.
                state = match crate::adapters::deliver(
                    &self.socket,
                    msg,
                    Duration::from_secs(10),
                    false,
                ) {
                    Ok(result) => result["state"].clone(),
                    Err(_) => self
                        .rpc(&json!({"op":"delivery-state","id":msg["id"]}))
                        .map_err(|_| "DELIVERY_UNKNOWN")?["state"]
                        .clone(),
                };
            }
            if !matches!(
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
            ) {
                return Err("DELIVERY_UNKNOWN");
            }
            return Ok(json!({"message_id":token,"delivery_state":state,"replayed":replayed}));
        }
        if name != "bridge_message_get" {
            return Err(BAD);
        }
        let c = args
            .get("cursor")
            .map(|v| self.decode("body", v))
            .transpose()?
            .unwrap_or(Value::Null);
        let count = args["max_chars"]
            .as_u64()
            .or(c["n"].as_u64())
            .unwrap_or(8000);
        let signed_message = digest(token);
        if !c.is_null()
            && (c["h"] != signed_message || c["n"] != count || c["r"] != hash || c["e"] != h["e"])
        {
            return Err(BAD);
        }
        let data = self.inbox_rpc(
            "inbox_get",
            &routes,
            &h["e"],
            json!({"id":h["o"],"offset":c["i"].as_u64().unwrap_or(0),"max_chars":count}),
        )?;
        let mut result = self.message(data, &h["e"], &routes)?;
        let next = result["has_more"].as_bool().ok_or(OFFLINE)?.then(||self.sign("body",json!({"e":h["e"],"r":hash,"h":signed_message,"n":count,"i":result["end"],"x":c["x"].as_f64().unwrap_or_else(||now()+3600.)})));
        result["next_cursor"] = json!(next);
        Ok(result)
    }
}
