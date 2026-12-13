//! Opt-in Antigravity PreInvocation delivery. Only the recipient hook can claim
//! a message here. The model reads the body separately as peer tool output.
mod stop;
use super::*;
use std::time::Duration;

struct Seen {
    route: Value,
    at: Instant,
    model: Option<String>,
    observed_at: String,
    turn: Option<stop::Turn>,
    attempt: Option<stop::Attempt>,
}
#[derive(Default)]
pub(super) struct Hooks {
    routes: HashMap<(String, String), Seen>,
    pub(super) failure_delay: Option<u64>,
}

const ENROLLMENT_TTL: Duration = Duration::from_secs(86400);

impl State {
    fn enrolled_hook(&self, route: &Value) -> Option<&Seen> {
        let key = (
            route["project"].as_str()?.to_owned(),
            route["name"].as_str()?.to_owned(),
        );
        self.agy_hooks.routes.get(&key).filter(|seen| {
            seen.at.elapsed() < ENROLLMENT_TTL
                && route["transport"] == "agy"
                && !self.dropped(route)
                && same(
                    &seen.route,
                    route,
                    &["name", "project", "cwd", "session", "transport"],
                )
        })
    }

    pub(super) fn agy_enrolled(&self, route: &Value) -> bool {
        self.enrolled_hook(route).is_some()
    }

    pub(super) fn agy_hook_action(&mut self, op: &str, a: &Value) -> Result<Value> {
        let hooks = &mut self.agy_hooks.routes;
        hooks.retain(|_, seen| seen.at.elapsed() < ENROLLMENT_TTL);
        if op == "agy-hook-sessions" {
            let mut rows = Vec::new();
            for item in self.agy_hooks.routes.values() {
                let r = &item.route;
                if self.dropped(r)
                    || (!a["session"].is_null() && a["session"] != r["session"])
                    || (!a["cwd"].is_null() && a["cwd"] != r["cwd"])
                {
                    continue;
                }
                rows.push(json!({"id":r["session"],"provider":"agy","name":r["name"],"project":r["project"],"cwd":r["cwd"],
                    "model":item.model,"observed_at":item.observed_at,"status":"unknown","runtime_observed":false,
                    "scope":"last observed Antigravity PreInvocation hook"}));
            }
            rows.sort_by(|a, b| b["observed_at"].as_str().cmp(&a["observed_at"].as_str()));
            return Ok(Value::Array(rows));
        }
        if op == "agy-hook-status" {
            let route = if a.get("id").is_some() {
                let m = self.message(req(a, "id")?)?;
                if a["sidecar"] == true {
                    // Preflight is read-only. Immediately before starting agentapi,
                    // check enrollment and the guarded claim under this same lock.
                    let owned = match a.get("expect_dispatch_claim") {
                        Some(claim) => {
                            claim.is_string()
                                && claim == &m["dispatch_claim"]
                                && m["state"] == "dispatching"
                        }
                        None => m["state"] == "pending" && self.blocker(&m["route"]).is_none(),
                    };
                    if let Some(instance) = a.get("auto_delivery_instance")
                        && (instance != &self.instance
                            || !self.current_route_is(&m["return_route"]))
                    {
                        return Err("Automatic delivery is no longer eligible".into());
                    }
                    if !owned
                        || !m["route"]["channel"].is_null()
                        || m["body_expired"] == true
                        || expired(m, seconds())
                        || m.get("close_request").is_some()
                        || !self.current_route_is(&m["route"])
                    {
                        return Err("Antigravity sidecar delivery is no longer eligible".into());
                    }
                }
                m["route"].clone()
            } else {
                let project = ident(req(a, "project")?)?;
                let name = ident(req(a, "name")?)?;
                let session = req(a, "session")?;
                let cwd = req(a, "cwd")?;
                if !exact_uuid(session) || !Path::new(cwd).is_absolute() {
                    return Err("Expected exact session and workspace".into());
                }
                let Ok(route) = self.route(project, Some(name), None) else {
                    return Ok(json!({"registered":false}));
                };
                if route["session"] != session || route["cwd"] != cwd {
                    return Ok(json!({"registered":false}));
                }
                route
            };
            return Ok(if let Some(s) = self.enrolled_hook(&route) {
                if a["sidecar"] == true && a.get("id").is_some() {
                    json!({"registered":true,"id":a["id"],"route":route})
                } else {
                    json!({"registered":true,"model":s.model})
                }
            } else {
                json!({"registered":false})
            });
        }
        let sid = req(a, "session")?;
        if !exact_uuid(sid) {
            return Err("Expected the exact Antigravity session UUID".into());
        }
        if op == "agy-hook-read" {
            let id = req(a, "id")?;
            let m = self.message(id)?.clone();
            if m["route"]["transport"] != "agy"
                || m["route"]["session"] != sid
                || self.dropped(&m["route"])
            {
                return Err("No correspondence matches this Antigravity session".into());
            }
            if !matches!(
                m["state"].as_str(),
                Some("dispatching" | "submitted" | "uncertain" | "received" | "in_progress")
            ) || m["body_expired"] == true
                || m.get("close_request").is_some()
            {
                return Err("The addressed correspondence is unavailable".into());
            }
            let marked = if m["state"] == "submitted" {
                self.action(&json!({"op":"ack","id":id}))?["state"] == "received"
            } else {
                false
            };
            return Ok(json!({"message":public(m),"marked_received":marked}));
        }
        let project = ident(req(a, "project")?)?;
        let name = if a["by_session"] == true && a["name"].is_null() {
            // MCP-created names are opaque. Resolve only one exact endpoint
            // under the same broker lock used for the subsequent claim.
            let mut matches = self.routes.endpoints.iter().filter(|r| {
                r["project"] == project && r["transport"] == "agy" && r["session"] == sid
            });
            let row = matches.next().ok_or("No matching Antigravity route")?;
            if matches.next().is_some() {
                return Err("Ambiguous Antigravity route".into());
            }
            req(row, "name")?.to_owned()
        } else {
            ident(req(a, "name")?)?.to_owned()
        };
        let route = self.route(project, Some(&name), None)?;
        if route["transport"] != "agy"
            || route["session"] != sid
            || !a["workspaces"].as_array().is_some_and(|paths| {
                paths.len() <= 128 && paths.iter().any(|path| path == &route["cwd"])
            })
        {
            return Err(
                "Hook does not match the registered Antigravity session and workspace".into(),
            );
        }
        let key = (project.to_owned(), name);
        if op == "agy-hook-stop" || op == "agy-hook-reserve" {
            return self.agy_stop(op, a, &key, &route);
        }
        let turn = self
            .agy_hooks
            .failure_delay
            .and_then(|_| stop::Turn::new(self, &route, a));
        let hooks = &mut self.agy_hooks.routes;
        if hooks.len() >= 256
            && !hooks.contains_key(&key)
            && let Some(oldest) = hooks
                .iter()
                .min_by_key(|(_, s)| s.at)
                .map(|(k, _)| k.clone())
        {
            hooks.remove(&oldest);
        }
        let attempt = hooks
            .get_mut(&key)
            .filter(|seen| seen.route == route)
            .and_then(|seen| seen.attempt.take());
        hooks.insert(
            key,
            Seen {
                turn,
                attempt,
                route: route.clone(),
                at: Instant::now(),
                observed_at: now(),
                model: a["model"]
                    .as_str()
                    .filter(|s| crate::hook::printable(s, 256))
                    .map(str::to_owned),
            },
        );
        // A local failure receipt is for the operator, never a new task
        // or a reason to wake a conversation.
        let notices = self.provider_ids();
        let current = seconds();
        let Some(id) = self
            .mail
            .messages
            .values()
            .find(|m| {
                m["state"] == "pending"
                    && !(m["return_route"]["session"] == sid
                        && m["return_route"]["transport"] == "agy"
                        && m["id"].as_str().is_some_and(|id| notices.contains(id)))
                    && m.get("close_request").is_none()
                    && m["body_expired"] != true
                    && !expired(m, current)
                    && same(
                        &m["route"],
                        &route,
                        &["project", "name", "cwd", "session", "transport"],
                    )
                    && !self.dropped(&m["route"])
            })
            .and_then(|m| m["id"].as_str())
            .map(str::to_owned)
        else {
            return Ok(Value::Null);
        };
        self.action(&json!({"op":"claim","id":id}))?;
        Ok(json!({"id":id,"session":sid}))
    }
}
