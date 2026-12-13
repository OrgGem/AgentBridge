//! Workspace-scoped session metadata. Grants contain opaque handles and an exact backend UUID.
use super::*;
use chrono::Utc;

impl Inbox {
    fn workspace_match<'a>(
        &'a self,
        cwd: &Path,
        project: Option<&str>,
    ) -> Option<(&'a str, &'a Value)> {
        let workspaces = self.config["workspaces"].as_object()?;
        let mut best = None;
        // Sorting makes equal ranks independent of JSON object insertion order.
        for name in self.aliases() {
            let w = &workspaces[name];
            let root = Path::new(w["root"].as_str()?);
            let exact = cwd == Path::new(w["cwd"].as_str()?);
            if !root.canonicalize().is_ok_and(|p| p == root) || !cwd.starts_with(root) {
                continue;
            }
            let rank = (
                exact,
                project.is_some_and(|p| w["project"] == p),
                root.as_os_str().len(),
            );
            if best.as_ref().is_none_or(|(r, _, _)| rank > *r) {
                best = Some((rank, name, w));
            }
        }
        best.map(|(_, name, w)| (name, w))
    }
    pub(super) fn discover(&self) -> BTreeMap<String, Value> {
        let mut candidates: BTreeMap<(String, String), Value> = BTreeMap::new();
        let mut routes = BTreeMap::new();
        let mut latest = BTreeMap::new();
        let mut agy_ids = BTreeSet::new();
        let projects: BTreeSet<_> = self.config["workspaces"]
            .as_object()
            .unwrap()
            .values()
            .filter_map(|w| w["project"].as_str())
            .collect();
        for project in projects {
            let Ok(rows) = self.rpc(&json!({"op":"routes","project":project})) else {
                continue;
            };
            for r in rows.as_array().into_iter().flatten() {
                let Some(kind) = super::worker::agent(&r["transport"]) else {
                    continue;
                };
                let Some(id) = r["session"].as_str().and_then(|v| Uuid::parse_str(v).ok()) else {
                    continue;
                };
                let Some(name) = r["name"]
                    .as_str()
                    .filter(|s| !s.is_empty() && !s.starts_with("mcp-"))
                else {
                    continue;
                };
                let Some(cwd) = r["cwd"]
                    .as_str()
                    .and_then(|p| Path::new(p).canonicalize().ok())
                else {
                    continue;
                };
                let Some((alias, workspace)) = self.workspace_match(&cwd, Some(project)) else {
                    continue;
                };
                let key = (kind.to_owned(), id.to_string());
                let row = json!({"uuid":id,"agent_type":kind,"transport":r["transport"],"cwd":cwd,"alias":alias,"workspace":workspace,
                    "title":null,"route_name":name,"created_at":null,"last_activity_at":null,"observed_at":Utc::now().to_rfc3339()});
                if kind == "agy" {
                    // Only the original named endpoint has a PreInvocation hook.
                    // Never choose between aliases for the same conversation.
                    if workspace["project"] != project || r["project"] != project {
                        continue;
                    }
                    if agy_ids.insert(id) {
                        candidates.insert(key, row);
                    } else {
                        candidates.remove(&key);
                    }
                    continue;
                }
                latest.insert((alias.to_owned(), kind.to_owned()), (key.clone(), row));
                routes.insert(key, name.to_owned());
            }
        }
        candidates.extend(latest.into_values());
        let mut idle = BTreeMap::<(String, String), usize>::new();
        // The Claude peer registry already carries UUIDs and working directories. A
        // metadata-only reader is sufficient: admission revalidates the exact session.
        let claude = crate::adapters::claude_live_records()
            .unwrap_or_default()
            .into_iter()
            .filter_map(|row| {
                let sid = row["sessionId"].as_str()?;
                crate::adapters::claude_peer_session(sid).ok()
            })
            .collect::<Vec<_>>();
        let codex = crate::sessions::list("codex", None, None, 25, "auto", "codex", "claude")
            .ok()
            .and_then(|v| v["sessions"].as_array().cloned())
            .unwrap_or_default();
        let mut owner_probes = 0;
        for (kind, rows) in [("claude", claude), ("codex", codex)] {
            for r in rows {
                let Some(id) = r["id"].as_str().and_then(|v| Uuid::parse_str(v).ok()) else {
                    continue;
                };
                let Some(cwd) = r["cwd"]
                    .as_str()
                    .and_then(|p| Path::new(p).canonicalize().ok())
                else {
                    continue;
                };
                let Some((alias, w)) = self.workspace_match(&cwd, None) else {
                    continue;
                };
                let key = (kind.to_owned(), id.to_string());
                if kind == "codex"
                    && !matches!(
                        r["status"].as_str(),
                        Some("idle" | "ready" | "running" | "busy" | "active")
                    )
                {
                    if owner_probes >= 3 {
                        continue;
                    }
                    owner_probes += 1;
                    let route = json!({"transport":"codex","session":id,"cwd":cwd});
                    let live = crate::adapters::probe_codex(
                        &self.socket,
                        &route,
                        Duration::from_millis(500),
                        false,
                    )
                    .is_ok_and(|p| {
                        p["sent"] == false
                            && p["session"] == id.to_string()
                            && p["owner"].is_string()
                    });
                    if !live {
                        continue;
                    }
                }
                if !matches!(r["status"].as_str(), Some("running" | "busy" | "active")) {
                    let count = idle.entry((alias.to_owned(), kind.to_owned())).or_default();
                    if *count >= 3 && !candidates.contains_key(&key) {
                        continue;
                    }
                    *count += 1;
                }
                let title = r["name"].as_str().map(str::trim).filter(|v| !v.is_empty());
                let row = json!({"uuid":id,"agent_type":kind,"transport":super::worker::transport(kind),"cwd":cwd,"alias":alias,"workspace":w,"title":title,
                        "route_name":routes.get(&key),"created_at":timestamp(&r["created_at"]),"last_activity_at":timestamp(&r["updated_at"]),
                        "observed_at":timestamp(&r["observed_at"]).unwrap_or_else(||Utc::now().to_rfc3339())});
                candidates.insert(key, row);
            }
        }
        candidates
            .into_iter()
            .map(|((kind, uuid), mut s)| {
                let hash = digest(&json!([
                    self.config["principal"],
                    self.config["tunnel_id"],
                    "discovered",
                    s["alias"],
                    kind,
                    uuid
                ]));
                let sid = format!("as_{}", &hash[..32]);
                s["id"] = json!(sid);
                s["route"] = if kind == "agy" {
                    s["route_name"].clone()
                } else {
                    json!(format!("mcp-{}", &hash[32..48]))
                };
                s["sender"] = json!(format!("mcp-{}", &hash[48..64]));
                s["principal"] = self.config["principal"].clone();
                s["registered"] = json!(false);
                s["discovered"] = json!(true);
                (sid, s)
            })
            .collect()
    }
}

fn timestamp(v: &Value) -> Option<String> {
    if let Some(raw) = v.as_str() {
        return chrono::DateTime::parse_from_rfc3339(raw)
            .ok()
            .map(|t| t.to_rfc3339());
    }
    let mut epoch = v.as_f64()?.max(0.);
    if epoch == 0. {
        return None;
    }
    if epoch > 1e12 {
        epoch /= 1000.
    }
    chrono::DateTime::from_timestamp_millis((epoch * 1000.) as i64).map(|t| t.to_rfc3339())
}
