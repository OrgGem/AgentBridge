//! Synchronous Stop callbacks are the only opportunity to continue an
//! Antigravity turn. Never replay the originating message or the user's text.
//! https://antigravity.google/docs/hooks/#stop
use super::*;
use sha2::{Digest, Sha256};

// The short-lived input digest prevents correlating a Stop with another
// prompt. It is never written to correspondence or included in notices.
pub(super) struct Turn {
    step: u64,
    invocation: u64,
    epoch: u64,
    source: Option<String>,
    input: Option<String>,
}
impl Turn {
    pub(super) fn new(s: &State, route: &Value, a: &Value) -> Option<Self> {
        Some(Self {
            step: a["steps"].as_u64()?,
            invocation: a["invocation"].as_u64()?,
            epoch: s.route_epoch,
            source: s.last_sender_id(route),
            input: a["input_digest"]
                .as_str()
                .filter(|s| s.len() == 64)
                .map(str::to_owned),
        })
    }
}

// This grant exists only inside a live hook invocation. The durable
// reservation itself uses the same broker checkpoint as provider-retry.
pub(super) struct Attempt {
    id: String,
    token: String,
    input: String,
    epoch: u64,
    started: Instant,
    reserved: bool,
}

impl State {
    fn agy_halt(&mut self, id: &str, uncertain: bool) -> Result<Value> {
        let event = if uncertain {
            "provider_retry_uncertain"
        } else {
            "provider_retry_unsafe"
        };
        self.action(&json!({"op":"provider-retry","id":id,"action":"stop","event":event,
            "kind":if uncertain {"unconfirmed_hook_continuation"} else {"intervening_input_or_route_changed"}}))?;
        Ok(Value::Null)
    }
    pub(super) fn agy_stop(
        &mut self,
        op: &str,
        a: &Value,
        key: &(String, String),
        route: &Value,
    ) -> Result<Value> {
        let Some(delay) = self.agy_hooks.failure_delay else {
            return Ok(Value::Null);
        };
        let Some(seen) = self
            .agy_hooks
            .routes
            .get_mut(key)
            .filter(|s| s.route == *route)
        else {
            return Ok(Value::Null);
        };
        if op == "agy-hook-reserve" {
            let Some(grant) = seen.attempt.as_ref() else {
                return Ok(Value::Null);
            };
            if grant.reserved || a["token"] != grant.token || a["id"] != grant.id {
                return Ok(Value::Null);
            }
            let grant = seen.attempt.take().unwrap();
            // A newer PreInvocation, registration change, or hook timeout
            // invalidates the proposal. The broker rechecks mail at reserve.
            if seen.at >= grant.started
                || grant.epoch != self.route_epoch
                || grant.started.elapsed() > Duration::from_secs(25)
                || grant.started.elapsed() < Duration::from_secs(delay)
                || self.is_lost()
            {
                return self.agy_halt(&grant.id, false);
            }
            let control = &self.message(&grant.id)?["provider_retry"];
            if let Some(id) = control["source_message_id"].as_str() {
                let task = self.message(id)?;
                if terminal(task)
                    || expired(task, seconds())
                    || task["body_expired"] == true
                    || !task["close_request"].is_null()
                    || !self.current_route_is(&task["route"])
                    || !self.current_route_is(&task["return_route"])
                {
                    return self.agy_halt(&grant.id, false);
                }
            }
            let request = json!({"op":"provider-retry","id":grant.id,"action":"reserve","fingerprint":control["fingerprint"]});
            if self.action(&request).is_err() {
                return self.agy_halt(&grant.id, false);
            }
            self.agy_hooks.routes.get_mut(key).unwrap().attempt = Some(Attempt {
                reserved: true,
                ..grant
            });
            return Ok(json!({"decision":"continue"}));
        }
        if a["idle"] != true {
            return Ok(Value::Null);
        }
        let Some(turn) = seen.turn.take() else {
            return Ok(Value::Null);
        };
        let attempt = seen.attempt.take();
        if turn.epoch != self.route_epoch
            || turn.input.as_deref() != a["input_digest"].as_str()
            || turn.source != self.last_sender_id(route)
        {
            if let Some(grant) = attempt {
                return self.agy_halt(&grant.id, grant.reserved);
            }
            return Ok(Value::Null);
        }
        let turn_id = format!("agy:{}", turn.step);
        let fingerprint = hex::encode(Sha256::digest(
            json!([route["session"], turn.step, turn.invocation])
                .to_string()
                .as_bytes(),
        ));
        let failure =
            json!({"kind":a["kind"],"failed_at":null,"turn_id":turn_id,"error_id":fingerprint});
        let failed = matches!(
            a["kind"].as_str(),
            Some("provider_header_timeout" | "terminal_error")
        );
        let notice = if failed {
            Some(self.action(&json!({"op":"provider-failure","expected_route":route,"source_message_id":turn.source,
                "failure":failure}))?)
        } else {
            None
        };
        // A successful stdout write alone cannot confirm that the host
        // continued. Only a subsequent continuation Stop can do that.
        if let Some(grant) = attempt {
            if !grant.reserved
                || a["active"] != true
                || a["execution"] != 1
                || grant.epoch != self.route_epoch
                || Some(grant.input) != turn.input
            {
                return self.agy_halt(&grant.id, grant.reserved);
            }
            let c = &self.message(&grant.id)?["provider_retry"];
            if c["status"] != "reserved"
                || c["source_message_id"].as_str() != turn.source.as_deref()
            {
                return self.agy_halt(&grant.id, true);
            }
            let finish = json!({"op":"provider-retry","id":grant.id,"action":"finish","outcome":"accepted",
                "reservation_id":c["reservation_id"],"turn_id":c["turn_id"]});
            self.action(&finish)?;
            if failed {
                self.action(&json!({"op":"provider-retry","id":grant.id,"action":"wait",
                    "failure":failure,"fingerprint":fingerprint}))?;
            } else if a["kind"] == "completed" {
                self.action(&json!({"op":"provider-retry","id":grant.id,"action":"reset","turn_id":turn_id}))?;
            } else {
                return self.agy_halt(&grant.id, false);
            }
            return Ok(Value::Null);
        }
        // With no live grant a persisted reservation may have been written
        // before a restart. It can never authorize a second continuation.
        if let Some(previous) = self.retry_notice(route) {
            let status = &previous["provider_retry"]["status"];
            if status == "reserved" || status == "waiting" {
                return self.agy_halt(req(&previous, "id")?, status == "reserved");
            }
        }
        let (Some(notice), Some(input)) = (notice, turn.input) else {
            return Ok(Value::Null);
        };
        if a["allow_continue"] != true
            || a["kind"] != "provider_header_timeout"
            || a["active"] != false
            || a["execution"] != 0
            || delay > 20
            || self.is_lost()
            || !notice["provider_retry"].is_null()
            || self
                .observe_routes("agy")
                .iter()
                .filter(|r| r["session"] == route["session"])
                .count()
                != 1
        {
            return Ok(Value::Null);
        }
        let id = req(&notice, "id")?.to_owned();
        // Stop hooks must not loop. Even if the generic provider cap is
        // larger, this callback may request at most one continuation.
        self.action(
            &json!({"op":"provider-retry","id":id,"action":"arm","fingerprint":fingerprint,
            "backoff":[delay],"cap":1}),
        )?;
        let token = uuid();
        let proposal = json!({"id":id,"token":token,"delay":delay});
        self.agy_hooks.routes.get_mut(key).unwrap().attempt = Some(Attempt {
            id,
            token,
            input,
            epoch: self.route_epoch,
            started: Instant::now(),
            reserved: false,
        });
        Ok(proposal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn disabled_unmatched_and_restarted_hooks_cannot_continue() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut s = State::load(dir.path(), 12, false, false).unwrap();
        let sid = uuid();
        s.action(
            &json!({"op":"register","transport":"agy","project":"demo","name":"editor",
            "session":sid,"cwd":dir.path()}),
        )
        .unwrap();
        let pre = json!({"op":"agy-hook-next","project":"demo","name":"editor","session":sid,
            "workspaces":[dir.path()],"steps":4,"invocation":1,"input_digest":"a".repeat(64)});
        let mut stop = pre.clone();
        stop["op"] = json!("agy-hook-stop");
        stop["kind"] = json!("provider_header_timeout");
        stop["idle"] = json!(true);
        stop["active"] = json!(false);
        stop["execution"] = json!(0);
        stop["allow_continue"] = json!(true);
        assert!(s.action(&pre).unwrap().is_null());
        assert!(s.action(&stop).unwrap().is_null());
        assert!(s.mail.messages.is_empty());
        s.agy_hooks.failure_delay = Some(1);
        assert!(s.action(&pre).unwrap().is_null());
        let mut changed = stop.clone();
        changed["input_digest"] = json!("b".repeat(64));
        assert!(s.action(&changed).unwrap().is_null());
        assert!(s.mail.messages.is_empty());
        assert!(s.action(&pre).unwrap().is_null());
        let proposal = s.action(&stop).unwrap();
        assert_eq!(proposal["delay"], 1);
        drop(s);
        let mut restarted = State::load(dir.path(), 12, false, false).unwrap();
        restarted.agy_hooks.failure_delay = Some(1);
        let mut reserve = stop.clone();
        reserve["op"] = json!("agy-hook-reserve");
        reserve["id"] = proposal["id"].clone();
        reserve["token"] = proposal["token"].clone();
        assert!(restarted.action(&reserve).unwrap().is_null());
        // The local failure receipt stays in the inbox, out of the model's prompt.
        assert!(restarted.action(&pre).unwrap().is_null());
        assert!(restarted.action(&stop).unwrap().is_null());
        let status = &restarted.message(proposal["id"].as_str().unwrap()).unwrap()["provider_retry"]
            ["status"];
        assert_eq!(status, "unsafe");
    }
}
