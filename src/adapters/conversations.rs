//! App 2.40's bundled "conversations" skill documents the Connect JSON contract.
//! https://antigravity.google/docs/changelog/ (Conversation Management API)
use super::{Duration, Instant, MAX_FRAME, Path, Uuid, Value, json, remaining};
use reqwest::{blocking::Client, header::HeaderValue};
use std::{env, io::Read, net::SocketAddr};

pub(crate) struct ConversationService {
    client: Client,
    address: SocketAddr,
    token: HeaderValue,
    deadline: Instant,
}

impl ConversationService {
    pub(crate) fn connect(timeout: Duration) -> Result<Self, String> {
        let address = env::var("ANTIGRAVITY_LS_ADDRESS")
            .ok()
            .and_then(|v| {
                v.strip_prefix("localhost:")
                    .map(|port| format!("127.0.0.1:{port}"))
                    .unwrap_or(v)
                    .parse::<SocketAddr>()
                    .ok()
            })
            .filter(|a| a.ip().is_loopback() && a.port() != 0)
            .ok_or("Run inside an Antigravity App shell with a local ANTIGRAVITY_LS_ADDRESS")?;
        let mut token = env::var("ANTIGRAVITY_CSRF_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty() && s.len() <= 4096)
            .and_then(|s| HeaderValue::from_str(&s).ok())
            .ok_or("The Antigravity App shell did not supply valid authorization")?;
        token.set_sensitive(true);
        let deadline = Instant::now() + timeout;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| "Cannot initialize the local conversation client")?;
        Ok(Self {
            client,
            address,
            token,
            deadline,
        })
    }

    fn call(&self, method: &str, args: Value) -> Result<Value, String> {
        let budget = remaining(self.deadline).map_err(|_| "Antigravity deadline expired")?;
        let response = self
            .client
            .post(format!(
                "http://{}/product.v1.ConversationService/{method}",
                self.address
            ))
            .timeout(budget)
            .header("content-type", "application/json")
            .header("connect-protocol-version", "1")
            .header("x-antigravity-csrf-token", self.token.clone())
            .body(args.to_string())
            .send()
            .map_err(|_| format!("No confirmed Antigravity {method} response"))?;
        if !response.status().is_success() {
            return Err(format!(
                "Antigravity {method} returned HTTP {}",
                response.status().as_u16()
            ));
        }
        let mut data = Vec::new();
        response
            .take((MAX_FRAME + 1) as u64)
            .read_to_end(&mut data)
            .map_err(|_| "Incomplete Antigravity response")?;
        if data.len() > MAX_FRAME {
            return Err("Oversized Antigravity response".into());
        }
        let mut reply: Value =
            serde_json::from_slice(&data).map_err(|_| "Invalid Antigravity response")?;
        if !reply["error"].is_null() {
            return Err(format!("Antigravity rejected {method}"));
        }
        // Create returns a wrapper. Get and Update can return the object directly.
        if reply.get("conversation").is_some() {
            reply = reply["conversation"].take();
        }
        if !reply["id"].as_str().is_some_and(exact_id) {
            return Err("Missing or invalid Antigravity conversation UUID".into());
        }
        Ok(reply)
    }

    fn exact(&self, method: &str, sid: &str, mut args: Value) -> Result<Value, String> {
        if !exact_id(sid) {
            return Err("Expected canonical Antigravity conversation UUID".into());
        }
        args["conversationId"] = json!(sid);
        let row = self.call(method, args)?;
        if row["id"] != sid {
            return Err("Antigravity returned a different conversation".into());
        }
        Ok(row)
    }

    pub(crate) fn get(&self, sid: &str) -> Result<Value, String> {
        self.exact("GetConversation", sid, json!({}))
    }

    pub(crate) fn archive(&self, sid: &str) -> Result<Value, String> {
        self.exact(
            "UpdateConversation",
            sid,
            json!({"annotations":{"archived":true}}),
        )
    }

    pub(crate) fn create(
        &self,
        project: &Project,
        title: &str,
        model: &str,
    ) -> Result<Value, String> {
        let mut args = json!({"projectId":project.id,"title":title,"model":model});
        if let Some(id) = &project.environment {
            args["environmentId"] = json!(id);
        }
        // Omit prompt so the App opens an empty, idle conversation.
        self.call("CreateConversation", args)
    }
}

fn exact_id(s: &str) -> bool {
    Uuid::parse_str(s).is_ok_and(|u| !u.is_nil() && u.to_string() == s)
}

/// The public API identifies a project/environment, never a filesystem path.
/// Require an owner-supplied binding instead of inferring it from a project name.
pub(crate) struct Project {
    id: String,
    environment: Option<String>,
}

impl Project {
    pub(crate) fn for_workspace(cwd: &Path) -> Result<Self, String> {
        let bound = env::var_os("AGENT_BRIDGE_AGY_PROJECT_CWD")
            .map(std::path::PathBuf::from)
            .filter(|p| p.is_absolute())
            .and_then(|p| p.canonicalize().ok());
        if !cwd.is_dir() || bound.as_deref() != Some(cwd) {
            return Err("Set AGENT_BRIDGE_AGY_PROJECT_CWD to the absolute workspace of the selected Antigravity project environment".into());
        }
        let id = env::var("ANTIGRAVITY_PROJECT_ID")
            .ok()
            .filter(|s| !s.trim().is_empty() && crate::hook::printable(s, 512))
            .ok_or(
                "Create a conversation from an Antigravity App project with ANTIGRAVITY_PROJECT_ID",
            )?;
        let environment = env::var_os("AGENT_BRIDGE_AGY_ENVIRONMENT_ID")
            .map(|s| {
                s.into_string()
                    .ok()
                    .filter(|s| !s.trim().is_empty() && crate::hook::printable(s, 512))
                    .ok_or("Invalid Antigravity environment ID")
            })
            .transpose()?;
        Ok(Self { id, environment })
    }

    pub(crate) fn verify(&self, row: &Value) -> Result<(), String> {
        if row["metadata"]["projectId"] != self.id
            || self
                .environment
                .as_ref()
                .is_some_and(|env| row["metadata"]["environmentId"] != *env)
            || row["state"]["runState"] != "RUN_STATE_IDLE"
            || row["annotations"]
                .get("archived")
                .is_some_and(|v| v != false)
        {
            return Err("Could not verify an idle, unarchived Antigravity conversation in the requested project environment".into());
        }
        Ok(())
    }
}
