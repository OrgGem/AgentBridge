use super::{DispatchResult, Failure, MAX_FRAME, private_connection, remaining};
use crate::wire::expand_home;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::env;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use uuid::Uuid;

const TRANSPORT_FAILURE: &str = "Codex desktop delivery transport or response failed";
const STEER: &str = "thread-follower-steer-turn";
const START: &str = "thread-follower-start-turn";

fn codex_home() -> Option<PathBuf> {
    env::var_os("CODEX_HOME")
        .filter(|s| !s.is_empty())
        .map(|p| expand_home(Path::new(&p)))
        .or_else(|| env::home_dir().map(|p| p.join(".codex")))
}
pub(super) fn endpoint() -> Option<PathBuf> {
    env::var_os("AGENT_BRIDGE_CODEX_IPC")
        .filter(|s| !s.is_empty())
        .map(|p| expand_home(Path::new(&p)))
        .or_else(|| codex_home().map(|p| p.join("ipc/ipc.sock")))
}

/// Resolve the installed app-server's effective native store, including managed requirements.
pub(super) fn configured_state(executable: &str, deadline: Instant) -> Result<PathBuf, String> {
    const ERROR: &str = "Codex native state configuration is unavailable";
    let mut config = crate::sessions::codex::Client::start_until(executable, false, true, deadline)
        .map_err(|_| ERROR)?;
    let options = config
        .call_until("config/read", json!({"includeLayers":false}), deadline)
        .map_err(|_| ERROR)?;
    let req = config
        .call_until("configRequirements/read", json!({}), deadline)
        .map_err(|_| ERROR)?;
    if !options["config"].is_object()
        || !(req["requirements"].is_null() || req["requirements"].is_object())
    {
        return Err(ERROR.into());
    }
    let location = |v: &Value| -> Result<Option<PathBuf>, String> {
        if v.is_null() {
            return Ok(None);
        }
        v.as_str()
            .filter(|s| !s.trim().is_empty())
            .map(|s| Some(expand_home(Path::new(s))))
            .ok_or_else(|| ERROR.into())
    };
    let root = if let Some(p) = location(&req["requirements"]["sqliteHome"])? {
        p
    } else if let Some(p) = env::var_os("CODEX_SQLITE_HOME").filter(|s| !s.is_empty()) {
        expand_home(Path::new(&p))
    } else if let Some(p) = location(&options["config"]["sqlite_home"])? {
        p
    } else {
        codex_home().ok_or(ERROR)?
    };
    if !root.is_absolute() {
        return Err(ERROR.into());
    }
    let db = root.join("state_5.sqlite");
    let mut found = false;
    for entry in fs::read_dir(&root).map_err(|_| ERROR)? {
        let entry = entry.map_err(|_| ERROR)?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("state_") && name.ends_with(".sqlite") {
            if entry.path() != db {
                return Err(ERROR.into());
            }
            found = true;
        }
    }
    if !found || !super::codex_queue::owned_file(&db) {
        return Err(ERROR.into());
    }
    Ok(db)
}

fn saved_archive(db: &Path, session: &str, cwd: &str) -> bool {
    let Ok(conn) = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY) else {
        return false;
    };
    if conn.busy_timeout(Duration::from_millis(100)).is_err() {
        return false;
    }
    let row = conn.query_row(
        "SELECT cwd, archived FROM threads WHERE id=?1",
        [session],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
    );
    matches!(row,Ok((path,1)) if Path::new(&path)==Path::new(cwd)
        || fs::canonicalize(cwd).ok().is_some_and(|c| fs::canonicalize(&path).ok()==Some(c)))
}

struct Client {
    socket: UnixStream,
    client_id: String,
    deadline: Instant,
    possible_write: bool,
}

impl Client {
    fn error(&self, msg: &'static str) -> Failure {
        if self.possible_write {
            Failure::Uncertain(msg)
        } else {
            Failure::Before(msg)
        }
    }

    fn write(&mut self, value: &Value, mutating: bool) -> DispatchResult<()> {
        let bytes = serde_json::to_vec(value).map_err(|_| self.error(TRANSPORT_FAILURE))?;
        if bytes.is_empty() || bytes.len() > MAX_FRAME {
            return Err(self.error("Codex desktop IPC frame exceeds the adapter limit"));
        }
        for mut slice in [&(bytes.len() as u32).to_le_bytes()[..], &bytes[..]] {
            while !slice.is_empty() {
                let left = remaining(self.deadline).map_err(|_| self.error(TRANSPORT_FAILURE))?;
                self.socket
                    .set_write_timeout(Some(left))
                    .map_err(|_| self.error(TRANSPORT_FAILURE))?;
                if mutating {
                    self.possible_write = true;
                }
                match self.socket.write(slice) {
                    Ok(0) => return Err(self.error(TRANSPORT_FAILURE)),
                    Ok(n) => slice = &slice[n..],
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => return Err(self.error(TRANSPORT_FAILURE)),
                }
            }
        }
        Ok(())
    }

    fn exact(&mut self, mut buf: &mut [u8]) -> DispatchResult<()> {
        while !buf.is_empty() {
            self.socket
                .set_read_timeout(Some(
                    remaining(self.deadline).map_err(|_| self.error(TRANSPORT_FAILURE))?,
                ))
                .map_err(|_| self.error(TRANSPORT_FAILURE))?;
            match self.socket.read(buf) {
                Ok(0) => return Err(self.error("Codex desktop IPC closed before its response")),
                Ok(n) => buf = &mut buf[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return Err(self.error(TRANSPORT_FAILURE)),
            }
        }
        Ok(())
    }
    fn event(&mut self) -> DispatchResult<Value> {
        loop {
            let mut size = [0u8; 4];
            self.exact(&mut size)?;
            let len = u32::from_le_bytes(size) as usize;
            if !(1..=MAX_FRAME).contains(&len) {
                return Err(self.error("Codex desktop IPC returned an invalid frame size"));
            }
            let mut frame = vec![0; len];
            self.exact(&mut frame)?;
            let response: Value = serde_json::from_slice(&frame)
                .map_err(|_| self.error("Codex desktop IPC returned invalid JSON"))?;
            if !response.is_object() {
                return Err(self.error(TRANSPORT_FAILURE));
            }
            if response["type"] == "client-discovery-request" {
                self.write(&json!({"type":"client-discovery-response","requestId":response["requestId"],"response":{"canHandle":false}}),false)?;
                continue;
            }
            return Ok(response);
        }
    }
    fn snapshot(&mut self, session: &str, owner: &str) -> DispatchResult<Value> {
        let following = |client: &mut Self, subscribe: bool| {
            client.write(
                &json!({"type":"broadcast","method":"thread-stream-following-changed",
            "sourceClientId":client.client_id,"targetClientIds":[owner],"version":1,
            "params":{"hostId":"local","conversationId":session,"following":subscribe}}),
                false,
            )
        };
        following(self, true)?;
        let read = (|| loop {
            let ev = self.event()?;
            if ev["type"] != "broadcast"
                || ev["method"] != "thread-stream-state-changed"
                || ev["params"]["conversationId"] != session
            {
                continue;
            }
            if ev["sourceClientId"] != owner
                || !matches!(ev["version"].as_u64(), Some(11 | 13))
                || ev["params"]["hostId"] != "local"
                || !ev["targetClientIds"]
                    .as_array()
                    .is_some_and(|ids| ids.iter().any(|id| id == self.client_id.as_str()))
            {
                return Err(
                    self.error("Codex Desktop snapshot owner, version, or destination differs")
                );
            }
            let change = &ev["params"]["change"];
            if change["type"] != "snapshot" {
                continue;
            }
            let state = &change["conversationState"];
            if state["id"] != session || !state.is_object() {
                return Err(self.error("Codex desktop snapshot returned a different thread"));
            }
            return Ok(state.clone());
        })();
        let stop = following(self, false);
        let settings = read?;
        stop?;
        Ok(settings)
    }
    fn call(
        &mut self,
        method: &str,
        params: Value,
        version: u8,
        owner: Option<&str>,
        mutating: bool,
    ) -> DispatchResult<Value> {
        let id = Uuid::new_v4().to_string();
        let timeout = remaining(self.deadline)
            .map_err(|_| self.error(TRANSPORT_FAILURE))?
            .as_millis()
            .clamp(1, u32::MAX as u128) as u32;
        let mut request = json!({"type":"request","requestId":id,"sourceClientId":self.client_id,
            "version":version,"method":method,"params":params,"timeoutMs":timeout});
        if let Some(target) = owner {
            request["targetClientId"] = json!(target);
        }
        self.write(&request, mutating)?;
        loop {
            let response = self.event()?;
            if response["type"] != "response" || response["requestId"] != id {
                continue;
            }
            match response["resultType"].as_str() {
                Some("success")
                    if response["method"] == method
                        && owner.is_none_or(|o| response["handledByClientId"] == o) =>
                {
                    return Ok(response);
                }
                Some("error") => return Ok(response),
                _ => {
                    return Err(
                        self.error("Codex desktop IPC returned a different method or owner")
                    );
                }
            }
        }
    }
}

pub(super) fn deliver(
    route: &Value,
    mid: &str,
    session: &str,
    cwd: &str,
    text: &str,
    deadline: Instant,
    dry_run: bool,
) -> DispatchResult<Value> {
    // Preserve a short remaining budget for exact live-owner IPC when local metadata is unavailable.
    let budget = deadline.saturating_duration_since(Instant::now()) / 3;
    let exe = route["executable"]
        .as_str()
        .unwrap_or_else(|| provider_executable());
    if !budget.is_zero()
        && configured_state(exe, Instant::now() + budget.min(Duration::from_secs(10)))
            .is_ok_and(|db| saved_archive(&db, session, cwd))
    {
        return Err(Failure::Archived);
    }
    let path = endpoint().ok_or(Failure::Before("Codex desktop IPC endpoint is unavailable"))?;
    direct(&path, mid, session, cwd, text, deadline, dry_run)
}

fn connect(path: &Path, deadline: Instant) -> DispatchResult<Client> {
    let sock=private_connection(path,deadline).map_err(|e| Failure::Before(match e.kind() {
        io::ErrorKind::NotFound=>"Codex Desktop IPC socket is missing. Message was not delivered.",
        io::ErrorKind::ConnectionRefused=>"Codex Desktop IPC socket has no listening server. Message was not delivered.",
        io::ErrorKind::PermissionDenied=>"Codex Desktop IPC socket is not an owned private socket. Message was not delivered.",
        _=>"Codex Desktop IPC connection failed. Message was not delivered.",
    }))?;
    let mut client = Client {
        socket: sock,
        client_id: "initializing-client".into(),
        possible_write: false,
        deadline,
    };
    let init = client.call(
        "initialize",
        json!({"clientType":"agent-bridge"}),
        0,
        None,
        false,
    )?;
    client.client_id = init["result"]["clientId"]
        .as_str()
        .filter(|s| !s.is_empty() && init["resultType"] == "success")
        .ok_or(Failure::Before("Codex desktop initialization was refused"))?
        .to_string();
    Ok(client)
}

fn owner(client: &mut Client, session: &str) -> DispatchResult<String> {
    let reply = client.call(
        "thread-owner-discovery",
        json!({"hostId":"local","conversationId":session}),
        1,
        None,
        false,
    )?;
    let owner=reply["handledByClientId"].as_str().filter(|s|!s.is_empty() && reply["resultType"]=="success"
            && reply["result"]["supportsUntrustedAppInput"]==true)
        .ok_or(Failure::Before("Exact Codex thread has no owner supporting untrusted input. Message was not delivered."))?;
    Ok(owner.to_owned())
}

fn direct(
    path: &Path,
    mid: &str,
    session: &str,
    cwd: &str,
    text: &str,
    deadline: Instant,
    dry_run: bool,
) -> DispatchResult<Value> {
    let mut client = connect(path, deadline)?;
    let owner = owner(&mut client, session)?;
    if dry_run {
        return Ok(
            json!({"sent":false,"transport":"codex","session":session,"owner":owner,"input_role":"toolOutput","methods":[STEER,START]}),
        );
    }
    let tool = json!({"name":"agent_bridge","namespace":null,"output":text});
    let steer = json!({"conversationId":session,"clientUserMessageId":mid,"input":[],"attachments":[],"toolOutput":tool,
        "restoreMessage":{"id":mid,"text":text,"createdAt":chrono::Utc::now().timestamp_millis(),"cwd":cwd,
        "context":{"prompt":text,"addedFiles":[],"fileAttachments":[],"ideContext":null,"imageAttachments":[],"workspaceRoots":[cwd]}}});
    let mut response = client.call(STEER, steer, 1, Some(&owner), true)?;
    let mut mode = "active";
    if response["resultType"] == "error" {
        let inactive =
            format!("Cannot steer conversation {session} because its active turn already ended");
        if response["error"] != inactive
            || response.get("method").is_some_and(|m| m != STEER)
            || response
                .get("handledByClientId")
                .is_some_and(|s| s != &owner)
        {
            return Err(Failure::Uncertain(
                "Codex desktop active submission returned an unconfirmed error",
            ));
        }
        // Only this explicit rejection proves the first request could not have delivered.
        client.possible_write = false;
        let start = json!({"conversationId":session,"turnStart":{"request":{"threadId":session,"clientUserMessageId":mid,
            "input":[],"toolOutput":tool},"context":{"inheritThreadSettings":true,"writingBlockContextPrepared":true}}});
        response = client.call(START, start, 2, Some(&owner), true)?;
        mode = "idle";
    }
    if response["resultType"] != "success" {
        return Err(Failure::Uncertain(
            "Codex desktop idle submission returned an unconfirmed error",
        ));
    }
    let turn = accepted_turn(&response)?;
    Ok(
        json!({"session":session,"owner":owner,"turn_id":turn,"delivery_mode":mode,"input_role":"toolOutput",
              "note":format!("Codex {mode} tool output accepted by turn {turn}")}),
    )
}

fn accepted_turn(response: &Value) -> DispatchResult<&str> {
    let result = &response["result"]["result"];
    let turn = result["turnId"]
        .as_str()
        .or_else(|| result["turn"]["id"].as_str())
        .filter(|s| {
            let b = s.as_bytes();
            !b.is_empty()
                && b.len() <= 256
                && b[0].is_ascii_alphanumeric()
                && b.iter()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
        })
        .ok_or(Failure::Uncertain(
            "Codex desktop returned no accepted turn ID",
        ))?;
    Ok(turn)
}

fn catalog(
    c: &mut crate::sessions::codex::Client,
    deadline: Instant,
    select: Option<&str>,
) -> Result<Vec<Value>, String> {
    let mut seen = std::collections::HashSet::new();
    let mut params = json!({"limit":100,"includeHidden":true});
    let mut rows = vec![];
    loop {
        let response = c.call_until("model/list", params.clone(), deadline)?;
        for r in response["data"]
            .as_array()
            .ok_or("Codex model/list returned no model catalog")?
        {
            if !r.is_object() {
                continue;
            }
            if let Some(model) = select {
                if r["model"] == model {
                    return Ok(vec![r.clone()]);
                }
            } else {
                rows.push(r.clone());
            }
        }
        match response.get("nextCursor") {
            None | Some(Value::Null) => return Ok(rows),
            Some(Value::String(s))
                if !s.is_empty() && seen.len() < 100 && seen.insert(s.clone()) =>
            {
                params["cursor"] = json!(s)
            }
            _ => return Err("Invalid Codex model catalog cursor".into()),
        }
    }
}
pub(super) fn verify_catalog(
    c: &mut crate::sessions::codex::Client,
    model: &str,
    deadline: Instant,
) -> Result<(), String> {
    if catalog(c, deadline, Some(model))?.is_empty() {
        return Err("Requested model is not advertised by the installed Codex provider".into());
    }
    Ok(())
}
pub fn codex_models(executable: Option<&str>, timeout: Duration) -> Result<Vec<Value>, String> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .filter(|_| !timeout.is_zero())
        .ok_or("Invalid model catalog deadline")?;
    let mut c = crate::sessions::codex::Client::start_until(
        executable.unwrap_or_else(|| provider_executable()),
        false,
        true,
        deadline,
    )?;
    catalog(&mut c, deadline, None)
}

fn settings(client: &mut Client, sid: &str, owner: &str) -> DispatchResult<String> {
    let r = client.call(
        "thread-follower-read-model-settings",
        json!({"conversationId":sid}),
        1,
        Some(owner),
        false,
    )?;
    let settings = &r["result"]["settings"];
    settings["model"]
        .as_str()
        .filter(|s| {
            !s.trim().is_empty()
                && r["resultType"] == "success"
                && settings["resumeState"] == "resumed"
        })
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            client.error("Exact Codex Desktop owner did not confirm resumed model settings")
        })
}

pub fn codex_model(
    route: &Value,
    timeout: Duration,
    new_model: Option<&str>,
) -> Result<Value, (String, bool)> {
    let sid = super::uuid_field(route, "session").map_err(|s| (s, false))?;
    let deadline = Instant::now()
        .checked_add(timeout)
        .filter(|_| !timeout.is_zero() && timeout <= Duration::from_secs(3600))
        .ok_or((
            "Timeout must be between 0 and 3600 seconds".to_owned(),
            false,
        ))?;
    if let Some(model) = new_model {
        if model.trim().is_empty() {
            return Err(("Model must be a nonempty string".into(), false));
        }
        let mut c = crate::sessions::codex::Client::start_until(
            route["executable"].as_str().unwrap_or("codex"),
            false,
            true,
            deadline,
        )
        .map_err(|e| (e, false))?;
        verify_catalog(&mut c, model, deadline).map_err(|e| (e, false))?;
    }
    let path = endpoint().ok_or(("Codex IPC unavailable".into(), false))?;
    let default_path = ["AGENT_BRIDGE_CODEX_IPC", "CODEX_HOME"]
        .iter()
        .all(|k| env::var_os(k).is_none_or(|s| s.is_empty()));
    let mut client = connect(&path, deadline).map_err(|e| {
        let absent = matches!(
            e,
            Failure::Before(
                "Codex Desktop IPC socket is missing. Message was not delivered."
                    | "Codex Desktop IPC socket has no listening server. Message was not delivered."
            )
        );
        (
            if default_path && absent {
                "Default Codex IPC socket unavailable"
            } else {
                e.text()
            }
            .into(),
            false,
        )
    })?;
    let owner = owner(&mut client, &sid).map_err(|e| (e.text().into(), false))?;
    select_model(&mut client, &sid, &owner, new_model)
        .map_err(|e| (e.text().into(), matches!(e, Failure::Uncertain(_))))
}

fn select_model(
    client: &mut Client,
    sid: &str,
    owner: &str,
    new_model: Option<&str>,
) -> DispatchResult<Value> {
    let previous = settings(client, sid, owner)?;
    let Some(model) = new_model else {
        return Ok(
            json!({"session":sid,"model":previous,"source":"Desktop owner resumed model settings (next turn)"}),
        );
    };
    if previous != model {
        let response = client.call(
            "thread-follower-update-thread-settings",
            json!({"conversationId":sid,"threadSettings":{"model":model}}),
            2,
            Some(owner),
            true,
        )?;
        if response["resultType"] != "success" || response["result"]["applied"] != true {
            return Err(Failure::Uncertain(
                "Exact Codex Desktop owner did not confirm the model update",
            ));
        }
    }
    let current = settings(client, sid, owner)?;
    if current != model {
        return Err(client.error("Exact Codex Desktop owner reads back a different model"));
    }
    Ok(
        json!({"session":sid,"owner":owner,"model":current,"previous_model":previous,"changed":previous!=model,"applies":"next turn; an active turn is not interrupted"}),
    )
}

pub(super) fn provider_executable() -> &'static str {
    if std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
        .any(|d| d.join("codex").is_file())
    {
        return "codex";
    }
    [
        "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex",
        "/Applications/Codex.app/Contents/Resources/codex",
    ]
    .into_iter()
    .find(|s| Path::new(s).is_file())
    .unwrap_or("codex")
}
pub(super) fn desktop_preflight(path: &Path, deadline: Instant) -> Result<(), String> {
    connect(path, deadline)
        .map(|_| ())
        .map_err(|e| e.text().into())
}
pub(super) fn permission_summary(values: &Value, sandbox_key: &str) -> Value {
    fn limited(v: &Value, allowed: &[&str]) -> Value {
        match v.as_str() {
            Some(s) if allowed.contains(&s) => json!(s),
            Some(_) => json!("<unrecognized>"),
            None => Value::Null,
        }
    }
    let profile = &values["activePermissionProfile"];
    let mut reduced = if profile.is_object() {
        json!({"id":limited(&profile["id"],&[":danger-full-access",":workspace",":workspace-write",":read-only"])})
    } else {
        Value::Null
    };
    if reduced.is_object() && profile.get("extends") == Some(&Value::Null) {
        reduced["extends"] = Value::Null;
    }
    let sandbox = &values[sandbox_key];
    let filtered = if sandbox.is_object() {
        json!({"type":limited(&sandbox["type"],&["dangerFullAccess","workspaceWrite","readOnly","externalSandbox"])})
    } else {
        Value::Null
    };
    let mut out = json!({"activePermissionProfile":reduced,"approvalPolicy":limited(&values["approvalPolicy"],&["never","on-request","on-failure","untrusted"])});
    out[sandbox_key] = filtered;
    out
}

pub(super) fn confirm_owner(
    path: &Path,
    sid: &str,
    deadline: Instant,
) -> Result<(String, String, Value), String> {
    let mut c = connect(path, deadline).map_err(|e| e.text())?;
    let owner = owner(&mut c, sid).map_err(|e| e.text())?;
    let model = settings(&mut c, sid, &owner).map_err(|e| e.text())?;
    let snapshot = c.snapshot(sid, &owner).map_err(|e| e.text())?;
    if !snapshot["latestThreadSettings"].is_object() {
        return Err("Exact Codex owner snapshot supplied no next-turn settings".into());
    }
    let permissions = permission_summary(&snapshot["latestThreadSettings"], "sandboxPolicy");
    Ok((owner, model, permissions))
}

fn observation_client(
    route: &Value,
    timeout: Duration,
) -> Result<(Client, String, String), String> {
    if route["transport"] != "codex" {
        return Err("A registered Codex route is required".into());
    }
    let sid = super::uuid_field(route, "session")?;
    let path = endpoint().ok_or("Codex IPC unavailable")?;
    let mut c = connect(&path, Instant::now() + timeout).map_err(|e| e.text())?;
    let owner = owner(&mut c, &sid).map_err(|e| e.text())?;
    Ok((c, sid, owner))
}

/// Volatile owner snapshot. Never serialize this frame into a checkpoint or diagnostic.
pub(crate) fn codex_observation(route: &Value) -> Result<(String, Value), String> {
    let (mut client, sid, owner) = observation_client(route, Duration::from_secs(3))?;
    let state = client.snapshot(&sid, &owner).map_err(|e| e.text())?;
    Ok((owner, state))
}

/// The broker rechecks the exact observed turn, agency and pending input, then
/// durably reserves one continuation in check. A failed check makes no write.
pub(crate) fn codex_resume(
    route: &Value,
    pinned_owner: &str,
    check: impl FnOnce(&Value) -> Result<(), String>,
) -> Result<String, (String, bool)> {
    let (mut client, sid, owner) =
        observation_client(route, Duration::from_secs(10)).map_err(|s| (s, false))?;
    if owner != pinned_owner {
        return Err(("desktop_owner_changed".into(), false));
    }
    let fresh = client
        .snapshot(&sid, &owner)
        .map_err(|e| (e.text().into(), false))?;
    check(&fresh).map_err(|s| (s, false))?;
    let request = json!({"conversationId":sid,"turnStart":{"request":{"threadId":sid,"input":[],"turnTrigger":"resume_interrupted_task"},
        "context":{"inheritThreadSettings":true,"writingBlockContextPrepared":true}}});
    let response = client
        .call(START, request, 2, Some(&owner), true)
        .map_err(|e| (e.text().into(), client.possible_write))?;
    if response["resultType"] != "success" {
        return Err(("Codex continuation outcome was not confirmed".into(), true));
    }
    accepted_turn(&response)
        .map(str::to_owned)
        .map_err(|e| (e.text().into(), true))
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;
    use std::thread;
    use tempfile::tempdir;

    #[test]
    fn direct_delivery_obeys_managed_state_directory_before_contacting_desktop() {
        use std::os::unix::fs::PermissionsExt;
        let d = tempdir().unwrap();
        let exe = d.path().join("codex");
        fs::write(&exe,r#"#!/usr/bin/env python3
import json,sys
from pathlib import Path
for line in sys.stdin:
    r=json.loads(line)
    if 'id' not in r:continue
    ans={'initialize':{},'config/read':{'config':{'sqlite_home':'/irrelevant'}},'configRequirements/read':{'requirements':{'sqliteHome':str(Path(__file__).parent)}}}[r['method']]
    print(json.dumps({'id':r['id'],'result':ans}),flush=True)
"#).unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
        let db = d.path().join("state_5.sqlite");
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE threads (id TEXT,cwd TEXT,archived INTEGER)",
            [],
        )
        .unwrap();
        let id = Uuid::new_v4().to_string();
        conn.execute(
            "INSERT INTO threads VALUES(?1,?2,1)",
            [&id, d.path().to_str().unwrap()],
        )
        .unwrap();
        let exe = exe.to_str().unwrap();
        let route = json!({"executable":exe});
        assert!(matches!(
            deliver(
                &route,
                "",
                &id,
                d.path().to_str().unwrap(),
                "",
                Instant::now() + Duration::from_secs(3),
                false
            ),
            Err(Failure::Archived)
        ));
        fs::write(d.path().join("state_6.sqlite"), b"").unwrap();
        assert!(configured_state(exe, Instant::now() + Duration::from_secs(2)).is_err());
    }

    // One real Unix connection, with an isolated fake Desktop speaking the
    // production length-prefixed protocol. No live sessions are consulted.
    fn scenario(behavior: &str) -> (DispatchResult<Value>, Vec<Value>) {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ipc.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let behavior = behavior.to_owned();
        let session = Uuid::new_v4().to_string();
        let mid = Uuid::new_v4().to_string();
        let handle = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut calls = vec![];
            loop {
                let mut size = [0; 4];
                if socket.read_exact(&mut size).is_err() {
                    break;
                }
                let mut body = vec![0; u32::from_le_bytes(size) as usize];
                socket.read_exact(&mut body).unwrap();
                let req: Value = serde_json::from_slice(&body).unwrap();
                let method = req["method"].as_str().unwrap();
                let mut reply = json!({"type":"response","resultType":"success","handledByClientId":"owner","method":method,"requestId":req["requestId"]});
                match method {
                    "initialize" => reply["result"] = json!({"clientId":"client"}),
                    "thread-owner-discovery" => {
                        reply["result"] = json!({"supportsUntrustedAppInput":behavior!="refuse"})
                    }
                    STEER if behavior == "ambiguous" => {
                        calls.push(req);
                        break;
                    }
                    STEER if behavior == "idle" || behavior == "wrong-owner" => {
                        reply["resultType"] = json!("error");
                        reply["error"] = json!(format!(
                            "Cannot steer conversation {} because its active turn already ended",
                            req["params"]["conversationId"].as_str().unwrap()
                        ));
                        reply.as_object_mut().unwrap().remove("method");
                        if behavior == "idle" {
                            reply.as_object_mut().unwrap().remove("handledByClientId");
                        } else {
                            reply["handledByClientId"] = json!("different");
                        }
                    }
                    STEER | START => reply["result"] = json!({"result":{"turnId":"turn-demo"}}),
                    _ => panic!("Unexpected call"),
                }
                calls.push(req);
                let out = serde_json::to_vec(&reply).unwrap();
                socket.write_all(&(out.len() as u32).to_le_bytes()).unwrap();
                for chunk in out.chunks(7) {
                    socket.write_all(chunk).unwrap();
                }
            }
            calls
        });
        let result = direct(
            &path,
            &mid,
            &session,
            "/tmp",
            "peer text",
            Instant::now() + Duration::from_secs(2),
            false,
        );
        (result, handle.join().unwrap())
    }

    #[test]
    fn active_and_idle_route_only_untrusted_tool_output() {
        for (mode, count) in [("active", 3), ("idle", 4)] {
            let (result, calls) = scenario(mode);
            assert_eq!(result.unwrap()["delivery_mode"], mode);
            assert_eq!(calls.len(), count);
            let params = &calls.last().unwrap()["params"];
            let submitted = if mode == "active" {
                params
            } else {
                &params["turnStart"]["request"]
            };
            assert_eq!(submitted["input"], json!([]));
            assert_eq!(submitted["toolOutput"]["output"], "peer text");
            assert_eq!(calls.last().unwrap()["targetClientId"], "owner");
        }
    }

    #[test]
    fn no_write_without_owner_capability_and_no_repeat_after_possible_write() {
        let (error, calls) = scenario("refuse");
        assert!(matches!(error, Err(Failure::Before(_))));
        assert_eq!(calls.len(), 2);
        for mode in ["ambiguous", "wrong-owner"] {
            let (error, calls) = scenario(mode);
            assert!(matches!(error, Err(Failure::Uncertain(_))));
            assert_eq!(calls.len(), 3);
        }
    }
}
