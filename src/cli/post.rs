use super::{
    args::{Addressed, Content},
    usage,
};
use crate::{adapters, wire};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read},
    path::Path,
    time::Duration,
};
use uuid::Uuid;

const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const BODY_BYTES: usize = 32768;

impl Content {
    fn body(&self) -> Result<String, String> {
        let input: Box<dyn Read> = if self.file == Path::new("-") {
            Box::new(io::stdin().lock())
        } else {
            Box::new(File::open(&self.file).map_err(|e| e.to_string())?)
        };
        // Text-mode bridge clients normalize line endings. At most two input
        // bytes are needed for each normalized byte, even for all-CRLF text.
        let mut bytes = Vec::new();
        input
            .take((2 * BODY_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|e| e.to_string())?;
        let invalid = "Message must contain 1–32768 UTF-8 bytes";
        if bytes.len() > 2 * BODY_BYTES {
            return Err(invalid.into());
        }
        let text = String::from_utf8(bytes)
            .map_err(|_| "Message file is not UTF-8")?
            .replace("\r\n", "\n")
            .replace('\r', "\n");
        if text.len() > BODY_BYTES || text.trim().is_empty() {
            return Err(invalid.into());
        }
        Ok(text)
    }
}

impl Addressed {
    pub(super) fn fields(&self, one_way: bool) -> Result<Value, String> {
        if self
            .reply_deadline
            .is_some_and(|d| !d.is_finite() || d <= 0.0 || d > 604800.0)
        {
            return Err("Reply deadline must be positive and at most 604800 seconds".into());
        }
        let op = if one_way || self.reply_deadline.is_some() {
            "send-with-retention"
        } else {
            "send"
        };
        Ok(
            json!({"op":op,"project":self.project,"sender":self.sender,"sender_channel":self.sender_channel,
                  "recipient":self.recipient,"channel":self.channel,"key":self.content.key,"body":self.content.body()?,
                  "one_way":one_way,"reply_deadline_seconds":self.reply_deadline}),
        )
    }
}

pub(super) fn reply_fields(id: String, content: &Content) -> Result<Value, String> {
    Ok(json!({"op":"reply","id":id,"key":content.key,"body":content.body()?}))
}

pub(super) fn validate_wait(timeout: f64) -> Result<(), String> {
    if timeout.is_finite() && timeout > 0.0 && timeout <= 3600.0 {
        Ok(())
    } else {
        Err("Timeout must be between 0 and 3600 seconds".into())
    }
}

pub(super) fn wait(socket: &Path, id: &str, timeout: f64) -> Result<i32, String> {
    validate_wait(timeout)?;
    let req = json!({"op":"wait","id":id,"timeout":timeout});
    let result = wire::request(socket, &req, Duration::from_secs_f64(timeout + 5.0))?;
    let timed_out = result["timed_out"]
        .as_bool()
        .ok_or("Invalid wait response from broker")?;
    wire::output(&result)?;
    Ok(if timed_out { 2 } else { 0 })
}

fn delivery_state(socket: &Path, id: &str, post: Option<&Value>) -> Value {
    let mut lookup = json!({"op":"delivery-state","id":id});
    if let Some(fields) = post {
        lookup["post"] = fields.clone();
    }
    match wire::request(socket, &lookup, Duration::from_millis(250)) {
        Ok(row) if row["id"].is_string() && row["state"].is_string() => {
            json!({"id":row["id"],"state":row["state"]})
        }
        _ => json!({"id":id,"state":"unknown"}),
    }
}

pub fn push_if_peer(socket: &Path, message: Value) -> Result<Value, String> {
    push_detailed(socket, message).map_err(|e| e.message)
}

fn push_detailed(socket: &Path, message: Value) -> Result<Value, adapters::DeliveryError> {
    let transport = message["route"]["transport"]
        .as_str()
        .ok_or("Broker returned no delivery transport")?;
    let id = message["id"]
        .as_str()
        .ok_or("Broker returned no message ID")?;
    if transport == "claude-peer" && message["state"] == "uncertain" {
        return Err(format!(
            "Claude delivery replay was not confirmed. Inspect message {id} before resolving."
        )
        .into());
    }
    if message["reason"] == "archived" {
        return Err("Codex thread is archived. Message was not delivered.".into());
    }
    if message["state"] != "pending" || !matches!(transport, "codex" | "agy" | "claude-peer") {
        return Ok(message);
    }
    let timeout = if transport == "claude-peer" {
        Duration::from_secs(30)
    } else {
        RPC_TIMEOUT
    };
    let mut delivered = adapters::deliver_detailed(socket, &message, timeout, false)?;
    if let Some(stale) = message.get("stale_deliveries") {
        delivered["stale_deliveries"] = stale.clone();
    }
    if matches!(delivered["state"].as_str(), Some("failed" | "uncertain")) {
        return Err(format!("Delivery of message {id} was not confirmed").into());
    }
    Ok(delivered)
}

pub(super) fn post(
    socket: &Path,
    mut fields: Value,
    state_dir: Option<&Path>,
    wait_timeout: Option<f64>,
) -> Result<i32, String> {
    if wait_timeout.is_none() {
        fields["warn_unwatched"] = Value::Bool(true);
    }
    let proposed = Uuid::new_v4().to_string();
    let mut request = fields.clone();
    request["message_id"] = json!(proposed);
    let sent = match wire::request_detailed(socket, &request, RPC_TIMEOUT) {
        Ok(message) => message,
        Err(wire::Error::Io(err))
            if matches!(
                err.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ) =>
        {
            let mut result = delivery_state(socket, &proposed, Some(&fields));
            result["error"] = json!(err.to_string());
            result["timed_out"] = json!(true);
            wire::output(&result)?;
            return Ok(1);
        }
        Err(err) => return Err(err.to_string()),
    };
    let id = sent["id"]
        .as_str()
        .ok_or("Broker returned no message ID")?
        .to_owned();
    let stale = sent.get("stale_deliveries").cloned();
    let uncertain_replay =
        sent["state"] == "uncertain" && sent["route"]["transport"] == "claude-peer";
    let result = match push_detailed(socket, sent) {
        Ok(m) => m,
        Err(e) => {
            let mut result = e
                .details
                .unwrap_or_else(|| delivery_state(socket, &id, None));
            result["error"] = json!(e.message);
            if uncertain_replay {
                result["stage"] = json!("replay");
                result["uncertain"] = json!(true);
            } else if result["uncertain"] != true {
                result["push_failed"] = json!(true);
            }
            if let Some(stale) = stale {
                result["stale_deliveries"] = stale;
            }
            wire::output(&result)?;
            return Ok(1);
        }
    };
    let usage = usage::message_usage(socket, state_dir, &result);
    let mut event = if wait_timeout.is_some() {
        json!({"type":"sent","message":result})
    } else {
        result
    };
    if let Some(usage) = usage {
        event["usage"] = usage;
    }
    wire::output(&event)?;
    match wait_timeout {
        None => Ok(0),
        Some(timeout) => wait(socket, &id, timeout),
    }
}
