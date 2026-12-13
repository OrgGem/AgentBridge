use super::*;

pub(super) fn endpoint_key<'a>(rows: &'a [Value], project: &str, name: &str) -> Option<&'a Value> {
    rows.iter()
        .find(|r| r["project"] == project && r["name"] == name)
}
fn put(rows: &mut Vec<Value>, v: Value) {
    if let Some(current) = rows
        .iter_mut()
        .find(|r| r["project"] == v["project"] && r["name"] == v["name"])
    {
        *current = v;
    } else {
        rows.push(v);
    }
}
impl State {
    pub(super) fn route(
        &self,
        project: &str,
        name: Option<&str>,
        channel: Option<&str>,
    ) -> Result<Value> {
        let route = if let Some(c) = channel.filter(|s| !s.is_empty()) {
            &endpoint_key(&self.routes.channels, project, c)
                .filter(|r| r["active"] == true)
                .ok_or("Channel is missing or closed")?["route"]
        } else {
            endpoint_key(&self.routes.endpoints, project, name.unwrap_or(""))
                .ok_or("Unregistered endpoint")?
        };
        self.require_open(route)?;
        Ok(route.clone())
    }
    pub(super) fn require_open(&self, r: &Value) -> Result<()> {
        if r["transport"] == "agy"
            && r["session"]
                .as_str()
                .and_then(|sid| self.agy_archives.get(sid))
                .is_some_and(|(_, until)| *until > Instant::now())
        {
            return Err("Antigravity archive in progress".into());
        }
        if r["transport"] == "codex"
            && self.routes.endpoints.iter().any(|e| {
                e.get("closing").is_some()
                    && e["transport"] == "codex"
                    && e["session"] == r["session"]
            })
        {
            Err("Codex route is closing".into())
        } else {
            Ok(())
        }
    }
    pub(super) fn dropped(&self, r: &Value) -> bool {
        self.route(
            r["project"].as_str().unwrap_or(""),
            r["name"].as_str(),
            r["channel"].as_str(),
        )
        .map_or(true, |v| !same(&v, r, ROUTE_KEYS))
    }
    pub(super) fn subscriber_count(&self, r: &Value) -> usize {
        self.subscribers
            .iter()
            .filter(|s| same(s, r, ROUTE_KEYS))
            .count()
    }
    pub(super) fn update_route(&mut self, op: &str, a: &Value) -> Result<Value> {
        let project = ident(req(a, "project")?)?;
        let name = ident(req(a, "name")?)?;
        let existing = endpoint_key(&self.routes.endpoints, project, name);
        match op {
            "register" => {
                let transport = a["transport"].as_str().unwrap_or("realtime");
                if !matches!(
                    transport,
                    "realtime" | "codex" | "agy" | "claude" | "claude-peer"
                ) {
                    return Err("Unknown transport".into());
                }
                let raw = Path::new(req(a, "cwd")?);
                let expanded = if let Ok(s) = raw.strip_prefix("~") {
                    std::env::home_dir()
                        .ok_or("Home directory unavailable")?
                        .join(s)
                } else {
                    raw.into()
                };
                let cwd = expanded.canonicalize().map_err(|e| e.to_string())?;
                if !cwd.is_dir() {
                    return Err("Working directory must be a directory".into());
                }
                let session = if transport == "realtime" && a["session"].is_null() {
                    Value::Null
                } else {
                    json!(
                        Uuid::parse_str(req(a, "session")?)
                            .map_err(|_| "Invalid session UUID")?
                            .to_string()
                    )
                };
                if !a["executable"].is_null() && !a["executable"].is_string() {
                    return Err("Executable must be a string".into());
                }
                let mut route = json!({"name":name,"project":project,"transport":transport,"cwd":cwd,"session":session,"executable":a["executable"]});
                self.require_open(&route)?;
                if let Some(current) = existing {
                    self.require_open(current)?;
                    if !same(current, &route, &["transport", "cwd", "session"])
                        || !a["executable"].is_null() && current["executable"] != a["executable"]
                    {
                        return Err("Route name is already in use; use a different name".into());
                    }
                    route = current.clone();
                } else {
                    self.routes.endpoints.push(route.clone());
                    self.routes
                        .initialized
                        .insert((project.into(), name.into()));
                }

                Ok(route)
            }
            "channel-bind" | "channel-close" => {
                let prev = endpoint_key(&self.routes.channels, project, name);
                let generation = prev.and_then(|v| v["generation"].as_u64()).unwrap_or(0);
                let next = generation
                    .checked_add(1)
                    .ok_or("Channel generation exhausted")?;
                let item = if op == "channel-close" {
                    if prev.is_none() || a["expect_generation"] != generation {
                        return Err("Channel missing or generation changed".into());
                    }
                    let mut v = prev.unwrap().clone();
                    v["active"] = json!(false);
                    v["generation"] = json!(next);
                    v
                } else {
                    if a.get("expect_generation").is_some_and(|v| *v != generation) {
                        return Err(format!(
                            "Channel generation changed; current generation is {generation}"
                        ));
                    }
                    let description = req(a, "description")?;
                    if description.trim().is_empty() {
                        return Err("Channel description is required".into());
                    }
                    let owner = req(a, "owner")?;
                    let mut route = self.route(project, Some(owner), None)?;
                    route["channel"] = json!(name);
                    route["generation"] = json!(next);
                    json!({"project":project,"name":name,"owner":owner,"description":description,"route":route,"generation":next,"active":true})
                };
                put(&mut self.routes.channels, item.clone());
                Ok(item)
            }
            _ => {
                if op == "unregister-archived"
                    && (a["archived"] != true || existing != a.get("expected_route"))
                {
                    return Err("Confirmed archive endpoint is missing or changed".into());
                }
                let current = existing.ok_or_else(|| {
                    format!("No participant '{name}' is registered in project '{project}'")
                })?;
                self.require_open(current)?;
                if op == "unregister-if-current" && current != &a["expected_route"] {
                    return Err("Endpoint changed during close; its current route was kept".into());
                }
                let mut owned: Vec<_> = self
                    .routes
                    .channels
                    .iter()
                    .filter(|c| {
                        c["project"] == project && c["active"] == true && c["owner"] == name
                    })
                    .filter_map(|c| c["name"].as_str())
                    .collect();
                if !owned.is_empty() {
                    owned.sort_unstable();
                    return Err(format!(
                        "'{name}' owns active channel(s) {}; close or hand them off first",
                        owned.join(", ")
                    ));
                }
                let v = current.clone();
                self.routes
                    .endpoints
                    .retain(|r| r["project"] != project || r["name"] != name);
                Ok(v)
            }
        }
    }
    pub(super) fn list(&self, op: &str, a: &Value) -> Result<Value> {
        let p = req(a, "project")?;
        match op {
            "routes" => Ok(Value::Array(
                self.routes
                    .endpoints
                    .iter()
                    .filter(|r| r["project"] == p)
                    .map(|r| self.route_with_error(r, a["include_turn_errors"] == true))
                    .collect(),
            )),
            "channels" => Ok(Value::Array(
                self.routes
                    .channels
                    .iter()
                    .filter(|r| r["project"] == p)
                    .map(|r| {
                        let mut v = r.clone();
                        v["subscribers"] = json!(self.subscriber_count(&v["route"]));
                        v
                    })
                    .collect(),
            )),
            _ => {
                if a["name"].as_str().unwrap_or("").is_empty()
                    && a["channel"].as_str().unwrap_or("").is_empty()
                {
                    return Err("Select a recipient or channel".into());
                }
                let mut rows = Vec::new();
                for m in self.mail.messages.values() {
                    if m["project"] != p
                        || !a["name"].is_null() && m["recipient"] != a["name"]
                        || !a["channel"].is_null() && m["channel"] != a["channel"]
                        || !a["session"].is_null() && m["route"]["session"] != a["session"]
                        || a["all"] != true
                            && matches!(m["state"].as_str(), Some("done" | "answered"))
                    {
                        continue;
                    }
                    let mut row = select(
                        m,
                        &[
                            "id",
                            "sender",
                            "recipient",
                            "state",
                            "channel",
                            "sender_channel",
                            "reply_to",
                            "created",
                        ],
                    );
                    row["session"] = m["route"]["session"].clone();
                    row["generation"] = m["route"]["generation"].clone();
                    row["route_dropped"] = json!(self.dropped(&m["route"]));
                    if m["state"] == "pending"
                        && let Some((blocker, note)) = self.blocker(&m["route"])
                    {
                        row["blocked_by"] = blocker;
                        row["note"] = json!(note);
                    }
                    rows.push(row);
                }
                Ok(Value::Array(rows))
            }
        }
    }
}

impl State {
    pub(super) fn readdress(&mut self, mut route: Value) -> Result<Value> {
        let cwd = Path::new(req(&route, "cwd")?);
        let candidates: Vec<_> = self
            .mail
            .messages
            .iter()
            .filter_map(|(id, m)| {
                let old = &m["route"];
                let unreachable = m["wakes"].as_array().is_some_and(|wakes| {
                    wakes.iter().any(|w| {
                        w["state"] == "unsupported"
                            || matches!(
                                w["code"].as_str(),
                                Some(
                                    "no_desktop_session"
                                        | "live_unreachable"
                                        | "inbox_off"
                                        | "archived"
                                )
                            )
                    })
                });
                let same_dir = old["cwd"]
                    .as_str()
                    .is_some_and(|p| Path::new(p).canonicalize().is_ok_and(|old| old == cwd));
                (unreachable
                    && same_dir
                    && m["state"] == "pending"
                    && m["channel"].is_null()
                    && old["channel"].is_null()
                    && same(&route, old, &["transport", "project", "name"])
                    && route["session"] != old["session"])
                    .then(|| id.clone())
            })
            .collect();
        if !candidates.is_empty() {
            // Routing already committed. A retry on this same binding will
            // find the same pending messages if the separate mail commit fails.
            let previous = self.mail.clone();
            let outcome = (|| -> Result<()> {
                for id in &candidates {
                    let m = self.message_mut(id)?;
                    let note = format!(
                        "readdressed from Claude session {} to {} on register",
                        req(&m["route"], "session")?,
                        req(&route, "session")?
                    );
                    remove(m, "auto_delivery");
                    remove(m, "wakes");
                    m["route"] = route.clone();
                    self.status(id, "pending", json!(note), None, None)?;
                }
                self.save_mail()
            })();
            if let Err(e) = outcome {
                self.mail = previous;
                self.pending.clear();
                return Err(e);
            }
            self.commit_events();
        }
        route["readdressed"] = json!(candidates.len());
        route["readdressed_ids"] = json!(candidates);
        Ok(route)
    }
}
