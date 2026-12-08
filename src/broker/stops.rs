//! Short-lived cooperative stops are bound to one exact route and never persisted.
use super::*;
use std::time::Duration;

struct Stop {
    route: Value,
    receipt: Value,
    expires: Instant,
    claimed: bool,
}

#[derive(Default)]
pub(super) struct Stops {
    by_session: HashMap<String, Stop>,
    mail: HashMap<String, Offer>,
    pub(super) socket: Option<std::path::PathBuf>,
}

impl State {
    pub(super) fn stop_action(&mut self, op: &str, args: &Value) -> Result<Value> {
        let pending = &mut self.stops.by_session;
        let current = Instant::now();
        pending.retain(|_, stop| current < stop.expires);
        if op == "codex-stop" {
            let project = ident(req(args, "project")?)?;
            let name = ident(req(args, "name")?)?;
            let channel = args
                .get("channel")
                .map(|v| v.as_bool().ok_or("Invalid Codex stop route selector"))
                .transpose()?
                .unwrap_or(false);
            let route = self.route(project, (!channel).then_some(name), channel.then_some(name))?;
            if route["transport"] != "codex" {
                return Err("Cooperative stop requires a Codex route".into());
            }
            let reason = &args["reason"];
            if !reason.is_null()
                && !reason
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty() && crate::hook::printable(s, 256))
            {
                return Err("Stop reason must be 1 to 256 printable characters".into());
            }
            let sid = req(&route, "session")?.to_owned();
            let pending = &mut self.stops.by_session;
            if pending.contains_key(&sid) {
                return Err("A cooperative stop is already pending for this Codex thread".into());
            }
            if pending.len() >= 256 {
                return Err("Too many pending Codex stop requests".into());
            }
            let stamp = now();
            let id = uuid();
            let receipt = json!({"id":id,"requested_at":stamp,"reason":reason});
            pending.insert(
                sid,
                Stop {
                    route,
                    receipt,
                    claimed: false,
                    expires: current + Duration::from_secs(30),
                },
            );
            return Ok(json!({"id":id,"requested_at":stamp,"state":"requested","expires_in":30}));
        }
        let sid = req(args, "session")?;
        let Some(stop) = pending.get(sid) else {
            return Ok(Value::Null);
        };
        if op == "codex-stop-finish" {
            let confirmed = stop.claimed && args["id"] == stop.receipt["id"];
            if confirmed {
                pending.remove(sid);
            }
            return Ok(json!(confirmed));
        }
        let now = crate::wire::monotonic()?;
        if !args["deadline"]
            .as_f64()
            .is_some_and(|d| now < d && d <= now + 1.0)
            || stop.claimed
        {
            return Ok(Value::Null);
        }
        let route = stop.route.clone();
        if self
            .route(
                req(&route, "project")?,
                route["name"].as_str(),
                route["channel"].as_str(),
            )
            .as_ref()
            != Ok(&route)
        {
            self.stops.by_session.remove(sid);
            return Ok(Value::Null);
        }
        let stop = self.stops.by_session.get_mut(sid).expect("registered stop");
        stop.claimed = true;
        Ok(stop.receipt.clone())
    }
}

struct Offer {
    id: String,
    deadline: f64,
    ids: Vec<String>,
    digest: String,
}

fn bounded_offer(
    socket: &Path,
    messages: impl Iterator<Item = Value>,
) -> Result<(Vec<String>, String)> {
    const LIMIT: usize = 4096;
    let mut ids = vec![];
    let mut reason = crate::hook::MAIL_PREFIX.trim_end_matches('\n').to_owned();
    for m in messages.take(8) {
        let id = req(&m, "id")?;
        let full = crate::cli::peer_text(socket, &m)?;
        if reason.len() + 2 + full.len() <= LIMIT {
            reason.push_str("\n\n");
            reason.push_str(&full);
            ids.push(id.to_owned());
            continue;
        }
        if !ids.is_empty() {
            break;
        }
        let (header, _) = full.split_once("\n\n").ok_or("Invalid peer envelope")?;
        let quoted = socket
            .to_str()
            .ok_or("Socket path is not UTF-8")?
            .replace('\'', "'\"'\"'");
        let trailer = format!(
            "\n\n[Bridge message truncated. Read the full message with agent-bridge --socket '{quoted}' receive-codex {id} --reread]"
        );
        let used = reason.len() + 4 + header.len() + trailer.len();
        if used >= LIMIT {
            break;
        }
        let body = req(&m, "body")?;
        let n = body.floor_char_boundary((LIMIT - used).min(body.len()));
        reason.push_str("\n\n");
        reason.push_str(header);
        reason.push_str("\n\n");
        reason.push_str(&body[..n]);
        reason.push_str(&trailer);
        ids.push(id.to_owned());
        break;
    }
    Ok((ids, reason))
}

impl State {
    fn mail_ready(&self, m: &Value, sid: &str) -> bool {
        let r = &m["route"];
        m["codex_queue_read"] == "ready"
            && m["body_expired"] != true
            && m["codex_hook_offer_recorded"] != true
            && m.get("close_request").is_none()
            && matches!(m["state"].as_str(), Some("dispatching" | "submitted"))
            && r["transport"] == "codex"
            && r["session"] == sid
            && !self.dropped(r)
            && self.require_open(r).is_ok()
    }

    pub(super) fn pretool(&mut self, op: &str, a: &Value) -> Result<Value> {
        use sha2::{Digest, Sha256};
        let Some(sid) = a["session"].as_str().filter(|s| exact_uuid(s)) else {
            return Ok(Value::Null);
        };
        let now = crate::wire::monotonic()?;
        let Some(deadline) = a["deadline"]
            .as_f64()
            .filter(|d| now < *d && *d <= now + 1.)
        else {
            return Ok(Value::Null);
        };
        self.stops.mail.retain(|_, item| item.deadline > now);
        let preview = op == "codex-pretool-offer-claim";
        let previous = if preview {
            None
        } else {
            if !self.stops.mail.get(sid).is_some_and(|item| {
                item.deadline == deadline && a["id"] == item.id && a["digest"] == item.digest
            }) {
                return Ok(Value::Null);
            }
            self.stops.mail.remove(sid)
        };
        let mut stop = self.stop_action("codex-stop-claim", a)?;
        if !stop.is_null() {
            stop["kind"] = json!("stop");
            return Ok(stop);
        }
        if self.stops.by_session.contains_key(sid) {
            return Ok(Value::Null);
        }
        if preview {
            if self.stops.mail.contains_key(sid) || self.stops.mail.len() >= 256 {
                return Ok(Value::Null);
            }
            let socket = self
                .stops
                .socket
                .clone()
                .unwrap_or_else(crate::wire::default_socket);
            let (ids, reason) = bounded_offer(
                &socket,
                self.mail
                    .messages
                    .values()
                    .filter(|m| self.mail_ready(m, sid))
                    .cloned(),
            )?;
            if ids.is_empty() {
                return Ok(Value::Null);
            }
            let id = uuid();
            self.stops.mail.insert(
                sid.into(),
                Offer {
                    id: id.clone(),
                    deadline,
                    ids,
                    digest: hex::encode(Sha256::digest(reason.as_bytes())),
                },
            );
            return Ok(json!({"kind":"mail","id":id,"reason":reason}));
        }
        let previous = previous.expect("matched one volatile claim");
        if !previous.ids.iter().all(|id| {
            self.mail
                .messages
                .get(id)
                .is_some_and(|m| self.mail_ready(m, sid))
        }) {
            return Ok(Value::Null);
        }
        let saved = self.mail.clone();
        for id in previous.ids {
            self.mail.messages[&id]["codex_hook_offer_recorded"] = json!(true);
        }
        if let Err(e) = self.save_mail() {
            self.mail = saved;
            return Err(e);
        }
        Ok(json!({"kind":"mail","id":previous.id}))
    }
}
