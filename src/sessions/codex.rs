use super::{canonical_path, observed_now, process::Reader};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    path::Path,
    time::{Duration, Instant},
};
use uuid::Uuid;

pub(crate) enum ArchiveReply {
    Accepted,
    ActiveWriter,
}

pub(crate) struct Client {
    reader: Reader,
    seq: u64,
    shared: bool,
    warning: Option<&'static str>,
}

impl Client {
    pub(crate) fn start(exe: &str, shared: bool) -> Result<Self, String> {
        Self::start_until(exe, shared, false, Instant::now() + Duration::from_secs(10))
    }
    pub(crate) fn start_until(
        exe: &str,
        shared: bool,
        experimental: bool,
        deadline: Instant,
    ) -> Result<Self, String> {
        let args = if shared {
            ["app-server", "proxy"]
        } else {
            ["app-server", "--stdio"]
        };
        let mut client = Self {
            reader: Reader::spawn(exe, &args, true)?,
            seq: 0,
            shared,
            warning: None,
        };
        let mut info =
            json!({"clientInfo":{"name":"agent_bridge","version":env!("CARGO_PKG_VERSION")}});
        if experimental {
            info["capabilities"] = json!({"experimentalApi":true});
        }
        client.call_until("initialize", info, deadline)?;
        client.reader.write(&json!({"method":"initialized"}))?;
        Ok(client)
    }

    fn connect(exe: &str, mode: &str) -> Result<Self, String> {
        let exe = if exe == "codex"
            && !std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
                .any(|dir| dir.join("codex").is_file())
        {
            ["/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex",
             "/Applications/Codex.app/Contents/Resources/codex"].into_iter().find(|s| Path::new(s).is_file()).unwrap_or(exe)
        } else {
            exe
        };
        match mode {
            "auto" => Self::start(exe,true).or_else(|_| {
                let mut c = Self::start(exe,false)?;
                c.warning = Some("Shared app-server unavailable; reading saved metadata. Runtime status is unknown.");
                Ok(c)
            }),
            "shared" => Self::start(exe,true),
            "saved" => Self::start(exe,false),
            _ => Err("Unknown Codex discovery mode".into()),
        }
    }

    pub(crate) fn call(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.call_until(method, params, Instant::now() + Duration::from_secs(10))
    }
    pub(crate) fn call_until(
        &mut self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Value, String> {
        let obj = self.exchange(method, params, deadline)?;
        if obj.get("error").is_some() {
            return Err(format!("Codex {method} returned an error"));
        }
        if !obj["result"].is_object() {
            return Err(format!("Codex {method}: missing result"));
        }
        Ok(obj["result"].clone())
    }
    /// A definite writer-lock refusal may be reviewed for a later root cascade.
    /// No other provider message is exposed or interpreted as permission to defer.
    pub(crate) fn archive_until(
        &mut self,
        sid: &str,
        deadline: Instant,
    ) -> Result<ArchiveReply, String> {
        let obj = self.exchange("thread/archive", json!({"threadId":sid}), deadline)?;
        if let Some(error) = obj.get("error") {
            if error["code"].as_i64() == Some(-32600)
                && error["message"] == format!("thread {sid} already has an active writer")
            {
                return Ok(ArchiveReply::ActiveWriter);
            }
            return Err("Codex thread/archive returned an error".into());
        }
        if !obj["result"].is_object() {
            return Err("Codex thread/archive: missing result".into());
        }
        Ok(ArchiveReply::Accepted)
    }
    fn exchange(
        &mut self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Value, String> {
        if Instant::now() >= deadline {
            return Err(format!("Codex {method} timed out"));
        }
        self.seq += 1;
        self.reader
            .write(&json!({"id":self.seq,"method":method,"params":params}))?;

        loop {
            if Instant::now() >= deadline {
                return Err(format!("Codex {method} timed out"));
            }
            let raw = self.reader.line(deadline)?;
            let obj: Value =
                serde_json::from_slice(&raw).map_err(|_| "Invalid JSON from Codex app-server")?;
            if !obj.is_object() {
                return Err("Unexpected Codex app-server response".into());
            }
            if obj["id"] != self.seq {
                continue;
            }
            return Ok(obj);
        }
    }

    fn row(&self, thread: &Value) -> Result<Value, String> {
        let id = Uuid::parse_str(thread["id"].as_str().ok_or("Missing Codex thread ID")?)
            .map_err(|_| "Invalid Codex thread ID")?;
        let cwd = thread["cwd"].as_str().ok_or("Missing Codex thread cwd")?;
        let status = thread["status"]["type"].as_str().unwrap_or("unknown");
        Ok(
            json!({"provider":"codex","id":id,"cwd":cwd,"name":thread["name"],"source":thread["source"],
        "status":if self.shared {status} else {"unknown"},"reported_status":status,"runtime_observed":self.shared,
        "updated_at":thread["updatedAt"],"observed_at":observed_now(),"scope":if self.shared {"shared-server"} else {"saved-metadata"}}),
        )
    }
}

pub(super) fn inspect(exe: &str, sid: &str, mode: &str) -> Result<Value, String> {
    let mut c = Client::connect(exe, mode)?;
    let result = c.call("thread/read", json!({"threadId":sid,"includeTurns":false}))?;
    if result["thread"]["id"] != sid {
        return Err("Codex returned a different or missing thread".into());
    }
    Ok(json!({"session":c.row(&result["thread"])?, "warning":c.warning}))
}

pub(super) fn list(
    exe: &str,
    mode: &str,
    cwd: Option<&Path>,
    search: Option<&str>,
    limit: usize,
) -> Result<Value, String> {
    let mut c = Client::connect(exe, mode)?;
    let mut seen = HashSet::new();
    let mut rows = Vec::new();
    let mut cursor: Option<String> = None;
    while rows.len() < limit {
        let mut params = json!({"limit":100.min(limit - rows.len()),"sortKey":"updated_at","useStateDbOnly":true});
        if let Some(cwd) = cwd {
            params["cwd"] = json!(canonical_path(cwd)?);
        }
        if let Some(search) = search {
            params["searchTerm"] = json!(search);
        }
        if let Some(cursor) = cursor {
            params["cursor"] = json!(cursor);
        }
        let page = c.call("thread/list", params)?;
        for item in page["data"]
            .as_array()
            .ok_or("Codex thread/list did not return a data array")?
        {
            rows.push(c.row(item)?);
        }
        cursor = match page.get("nextCursor") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(Value::String(s)) if seen.insert(s.clone()) => Some(s.clone()),
            _ => return Err("Codex returned an invalid or repeated pagination cursor".into()),
        };
        if cursor.is_none() {
            break;
        }
    }
    let more = cursor.is_some() || rows.len() > limit;
    rows.truncate(limit);
    Ok(
        json!({"sessions":rows,"more_available":more,"warning":c.warning,"scope":"non-archived interactive threads in the CLI store"}),
    )
}
