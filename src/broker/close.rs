//! A Codex archive handoff stays bound to its target, operator session, and
//! close generation. A route can be removed only after independent archive proof.
use super::routes::endpoint_key;
use super::*;

const ROUTE_FIELDS: &[&str] = &[
    "project",
    "name",
    "transport",
    "cwd",
    "session",
    "executable",
];
fn endpoint_equal(a: &Value, b: &Value) -> bool {
    same(a, b, &["transport", "session", "cwd"])
}
impl State {
    fn enrolled_operator(&self, prefer_native: bool) -> Result<Option<Value>> {
        let settings = checkpoint::read(&self.directory.join("close-operator.json"), 4096)
            .map_err(|_| "Codex close operator configuration is unavailable")?;
        let Some(v) = settings else { return Ok(None) };
        let result = (|| -> Result<Option<Value>> {
            let config = v.as_object().ok_or("Invalid config")?;
            if !["project", "name", "session", "sender"]
                .iter()
                .all(|k| config.contains_key(*k))
                || config.keys().any(|k| {
                    !matches!(
                        k.as_str(),
                        "project" | "name" | "session" | "sender" | "prefer_native_for_direct"
                    )
                })
                || v.get("prefer_native_for_direct")
                    .is_some_and(|x| !x.is_boolean())
            {
                return Err("Invalid config".into());
            }
            if prefer_native && v["prefer_native_for_direct"] != true {
                return Ok(None);
            }
            let project = ident(req(&v, "project")?)?;
            let route = self.route(project, Some(ident(req(&v, "name")?)?), None)?;
            let sender = self.route(project, Some(ident(req(&v, "sender")?)?), None)?;
            if route["transport"] != "codex"
                || sender["transport"] != "realtime"
                || route["session"]
                    != Uuid::parse_str(req(&v, "session")?)
                        .map_err(|_| "Invalid UUID")?
                        .to_string()
            {
                return Err("Enrollment differs".into());
            }
            Ok(Some(json!({"route":route,"sender":sender})))
        })();
        result.map_err(|_| "Codex close operator configuration or enrolled route is invalid".into())
    }
    fn open_target(&self, expected: &Value) -> Result<Value> {
        let route = endpoint_key(
            &self.routes.endpoints,
            req(expected, "project")?,
            req(expected, "name")?,
        )
        .filter(|r| select(r, ROUTE_FIELDS) == *expected)
        .ok_or("Endpoint is missing or changed")?;
        if route["transport"] != "codex" {
            return Err("Close handoff requires a Codex endpoint".into());
        }
        Ok(route.clone())
    }
    fn scope(&mut self, r: &Value, operator: Option<&Value>) -> Result<()> {
        self.require_open(r)?;
        let thread = |v: &Value| same(r, v, &["transport", "session"]);
        if operator.is_some_and(|o| thread(&o["route"])) {
            return Err("The Codex close operator cannot archive itself".into());
        }
        if self.routes.endpoints.iter().any(|v| v != r && thread(v)) {
            return Err(
                "This Codex thread has another registered route; detach that alias before closing"
                    .into(),
            );
        }
        if self.routes.channels.iter().any(|c| {
            c["active"] == true
                && ((c["project"] == r["project"] && c["owner"] == r["name"])
                    || thread(&c["route"]))
        }) {
            return Err(
                "Close or hand off active channels before closing this Codex thread".into(),
            );
        }
        self.archive(
            &json!({"expected_route":r,"check_only":true}),
            &mut HashSet::new(),
        )?;
        let mut held = Vec::new();
        for (id, m) in &self.mail.messages {
            if terminal(m) {
                continue;
            }
            let reply = !m["reply_to"].is_null();
            let recipient = &m["route"];
            let sender = &m["return_route"];
            if m["state"] == "received" && (m["one_way"] == true || reply)
                || m.get("codex_error_notice").is_some() && endpoint_equal(r, sender)
                || m["state"] == "submitted"
                    && reply
                    && matches!(recipient["transport"].as_str(), Some("claude-peer" | "agy"))
                    && endpoint_equal(r, sender)
                || m["state"] == "uncertain"
                    && (endpoint_equal(r, sender) || endpoint_equal(r, recipient))
            {
                continue;
            }
            if thread(recipient) || thread(sender) {
                held.push(id.as_str());
            }
        }
        if !held.is_empty() {
            held.sort_unstable();
            return Err(format!(
                "This Codex thread has unfinished correspondence; reconcile it before closing (IDs: {})",
                held.join(", ")
            ));
        }
        Ok(())
    }
    pub(super) fn operator_status(&mut self, a: &Value) -> Result<Value> {
        let explicit = a
            .get("explicit")
            .map(|v| v.as_bool().ok_or("explicit must be a boolean"))
            .transpose()?
            .unwrap_or(false);
        let op = self.enrolled_operator(!explicit)?;
        if let (Some(operator), Some(expected)) = (op.as_ref(), a.get("expected_route")) {
            let target = self.open_target(expected)?;
            self.scope(&target, Some(operator))?;
        }
        Ok(json!({"operator":op}))
    }
    fn close_message(&self, id: &str) -> Result<Option<Value>> {
        let Some(k) = self.mail.keys.get(&format!("agent-bridge-close:{id}")) else {
            return Ok(None);
        };
        let m = self.message(k[1].as_str().ok_or(NO_MESSAGE)?)?;
        if m["close_request"]["close_id"] != id {
            return Err("Codex close key conflicts with existing correspondence".into());
        }
        Ok(Some(m.clone()))
    }
    fn check_subtree(&self, target: &Value, digest: &str) -> Result<()> {
        let (ids, scope) = crate::cli::archive::operator_subtree(target, false)?;
        if scope != digest {
            return Err("Codex native close subtree or saved profile changed".into());
        }
        self.check_protected(target, &ids)
    }
    pub(super) fn check_protected(&self, target: &Value, ids: &[String]) -> Result<()> {
        let protected: HashSet<_> = ids
            .iter()
            .map(String::as_str)
            .chain(target["session"].as_str())
            .collect();
        let others = self.routes.endpoints.iter().filter(|r| *r != target).chain(
            self.routes
                .channels
                .iter()
                .filter(|c| c["active"] == true)
                .map(|c| &c["route"]),
        );
        if others.into_iter().any(|r| {
            r["transport"] == "codex"
                && r["session"]
                    .as_str()
                    .is_some_and(|id| protected.contains(id))
        }) {
            return Err(
                "A registered Codex route or active channel protects the native close subtree"
                    .into(),
            );
        }
        Ok(())
    }
    pub(super) fn prepare_close(&mut self, a: &Value) -> Result<Value> {
        self.reserve_close(a, false)
    }

    pub(super) fn reserve_close(&mut self, a: &Value, queued: bool) -> Result<Value> {
        let mut r = self.open_target(&a["expected_route"])?;
        if a["project"] != r["project"] || a["name"] != r["name"] {
            return Err("Endpoint is missing or changed".into());
        }
        let digest = a
            .get("native_scope")
            .filter(|v| !v.is_null())
            .map(|v| v.as_str().ok_or("Invalid Codex native close guard"))
            .transpose()?;
        if let Some(close_id) = r["closing"].as_str() {
            if queued || r["closing_self_archive"] == true {
                return Err(
                    "Codex self-archive is already reserved; inspect the route and use --finish"
                        .into(),
                );
            }
            if a["check_only"] == true
                || digest.is_some() && r["closing_native_scope"] != a["native_scope"]
            {
                return Err("Codex route is closing; inspect the existing archive handoff".into());
            }
            return Ok(json!({"route":r,"message":self.close_message(close_id)?}));
        }
        let operator = self.enrolled_operator(digest.is_some())?;
        if queued && (operator.is_some() || digest.is_none() || a.get("check_only").is_some()) {
            return Err(
                "Codex self-archive requires a reviewed subtree without a preferred operator"
                    .into(),
            );
        }
        if !queued
            && digest.is_some()
            && (operator.is_none() || operator.as_ref() != a.get("expected_operator"))
        {
            return Err(
                "Enrolled Codex close operator changed before native archive preparation".into(),
            );
        }
        self.scope(&r, operator.as_ref())?;
        if let Some(s) = digest {
            if queued && let Some(review) = a.get("cascade") {
                let ids = crate::cli::archive::check_archive_review(&r, review, s)?;
                self.check_protected(&r, &ids)?;
            } else {
                self.check_subtree(&r, s)?;
            }
        }
        if a["check_only"] == true {
            return Ok(json!({"ready":true}));
        }
        r["closing"] = json!(uuid());
        if let Some(s) = digest {
            r["closing_native_scope"] = json!(s);
        }
        if queued {
            r["closing_self_archive"] = json!(true);
            if let Some(cascade) = a.get("cascade") {
                r["closing_reviewed_descendants"] = cascade["reviewed"].clone();
                r["closing_cascade_deferred"] = cascade["deferred"].clone();
            }
            if let Some(retro) = a.get("retro") {
                use std::os::unix::fs::DirBuilderExt;
                crate::admin::retro::validate_prepared(retro, &r)?;
                let staged = self.staged_retro(&r)?;
                let dir = staged.parent().ok_or("Invalid staged retro directory")?;
                std::fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(dir)
                    .map_err(|e| e.to_string())?;
                checkpoint::secure_directory(dir)?;
                checkpoint::write(&staged, retro, 2 * 1024 * 1024)?;
            }
        }
        self.save_closing(&r)?;
        Ok(json!({"route":r,"operator":operator}))
    }
    fn staged_retro(&self, r: &Value) -> Result<PathBuf> {
        Ok(self
            .directory
            .join("pending-close-retros")
            .join(format!("{}.json", req(r, "closing")?)))
    }
    pub(super) fn save_closing(&mut self, r: &Value) -> Result<()> {
        checkpoint::validate_route(r, false, true)?;
        evidence::validate_guards(r, 7)?;
        let mut updated = self.routes.clone();
        let record = updated
            .endpoints
            .iter_mut()
            .find(|v| same(v, r, &["name", "project"]))
            .ok_or("Endpoint is missing or changed")?;
        *record = r.clone();
        checkpoint::save_routes(&self.directory, &updated)?;
        self.routes = updated;
        self.route_epoch = self.route_epoch.wrapping_add(1);
        self.diagnostics
            .remove(&(req(r, "project")?.to_owned(), req(r, "name")?.to_owned()));
        Ok(())
    }
    pub(super) fn queue_outcome(
        &mut self,
        r: &Value,
        reason: &str,
        release: bool,
    ) -> Result<Value> {
        let (path, note) = if release {
            self.save_closing(&select(r, ROUTE_FIELDS))?;
            let _ = std::fs::remove_file(self.staged_retro(r)?);
            ("not_archived", reason)
        } else {
            (
                "pending_self_archive",
                "Self-archive acceptance was not confirmed. Verify with --finish",
            )
        };
        let mut output = r.clone();
        output["archive_path"] = json!(path);
        output["note"] = json!(note);
        output["reason"] = json!(reason);
        output["route_removed"] = json!(false);
        output["wake_requested"] = json!(false);
        output["wake_reason"] = json!("Self-archive queue acceptance was not confirmed");
        self.pending.push(json!({"type":"close_archive","route":select(r,ROUTE_FIELDS),"archive_path":path,"note":note,"reason":reason}));
        self.commit_events();
        Ok(output)
    }
    fn closing(&self, a: &Value) -> Result<Value> {
        endpoint_key(&self.routes.endpoints, req(a, "project")?, req(a, "name")?)
            .filter(|r| {
                r.get("closing").is_some()
                    && r["closing"] == a["close_id"]
                    && r["session"] == a["session"]
            })
            .cloned()
            .ok_or_else(|| {
                "Codex close generation or session does not match the closing route".into()
            })
    }
    pub(super) fn dispatch_close(&mut self, a: &Value) -> Result<Value> {
        let r = self.closing(a)?;
        if r["closing_self_archive"] == true {
            return Err("Codex self-archive does not use a close operator".into());
        }
        let close = req(&r, "closing")?;
        if let Some(m) = self.close_message(close)? {
            return Ok(json!({"message":public(m),"created":false}));
        }
        let op = self
            .enrolled_operator(r.get("closing_native_scope").is_some())?
            .filter(|v| v == &a["operator"] && !same(&v["route"], &r, &["transport", "session"]))
            .ok_or("Enrolled Codex close operator changed; closing route kept")?;
        let args = json!({"project":op["route"]["project"],"recipient":op["route"]["name"],"sender":op["sender"]["name"],"key":format!("agent-bridge-close:{close}"),"body":"Verify this Agent Bridge native archive request using close-operator."});
        let request = json!({"close_id":close,"target":select(&r,ROUTE_FIELDS)});
        let m = self.post_addressed(&args, None, false, Some(&request), None)?;
        Ok(json!({"message":m,"created":true}))
    }
    pub(super) fn verify_operator(&self, m: &Value) -> Result<Value> {
        let mut request = m["close_request"].clone();
        let close = req(&request, "close_id")?;
        let expected = &request["target"];
        let target = self.open_target(expected)?;
        if target["closing"] != close || self.close_message(close)?.as_ref() != Some(m) {
            return Err("Codex close request does not match a closing route".into());
        }
        let scope = target["closing_native_scope"].as_str();
        if self.enrolled_operator(scope.is_some())?
            != Some(json!({"route":m["route"],"sender":m["return_route"]}))
        {
            return Err("Enrolled Codex close operator changed; closing route kept".into());
        }
        if let Some(d) = scope {
            self.check_subtree(&target, d)?;
            request["native_scope"] = json!(d);
        }
        Ok(request)
    }
    pub(super) fn claim_close(&mut self, a: &Value) -> Result<Value> {
        let id = req(a, "id")?;
        let m = self.message(id)?;
        if m["close_request"].is_null() || m["route"]["session"] != a["operator_session"] {
            return Err(
                "This Codex chat is not the enrolled close operator for the request".into(),
            );
        }
        let request = self.verify_operator(m)?;
        if request.get("native_scope").is_some() && a["native_guard_version"].as_u64() != Some(1) {
            return Err(
                "Guarded Codex close requires an updated close-operator CLI. Closing route kept."
                    .into(),
            );
        }
        if !matches!(
            m["state"].as_str(),
            Some("dispatching" | "submitted" | "uncertain")
        ) {
            return Err("Codex close request cannot be claimed again".into());
        }
        self.status(
            id,
            "in_progress",
            json!("Enrolled Codex operator accepted the native archive handoff"),
            None,
            None,
        )?;
        Ok(request)
    }
    pub(super) fn closing_for_finish(&self, a: &Value) -> Result<Value> {
        let r = self.closing(a)?;
        if a.get("saved_state").is_some() {
            return Err("Agent Bridge never writes Codex saved state".into());
        }
        if a.get("timeout")
            .is_some_and(|t| !t.as_f64().is_some_and(|n| n > 0. && n <= 600.))
        {
            return Err("Timeout must be between 0 and 600 seconds".into());
        }
        Ok(r)
    }
    pub(super) fn finish_self_archive_readback(
        &mut self,
        a: &Value,
        r: &Value,
        observed: Option<&Value>,
    ) -> Result<Value> {
        if self.closing_for_finish(a)? != *r || r["closing_self_archive"] != true {
            return Err("Endpoint changed during archive verification".into());
        }
        // Reopen the native store under this guard before any irreversible local change.
        let fresh;
        let report =
            if observed.is_some_and(|v| v["complete"] == true || !v["late_blocker"].is_null()) {
                fresh = crate::cli::archive::self_archive_readback(r).ok();
                fresh.as_ref()
            } else {
                observed
            };
        let mut out = r.clone();
        out["route_removed"] = json!(false);
        let mut path = "pending_self_archive".to_owned();
        let mut note = "Codex self-archive is not yet verified; verify with --finish".to_owned();
        let mut reason = Some("archive_readback_unavailable".to_owned());
        if let Some(data) = report {
            let rows = data["results"]
                .as_array()
                .ok_or("Missing archive verification rows")?;
            let root = rows
                .last()
                .filter(|row| row["id"] == r["session"])
                .ok_or("Missing root archive proof")?;
            let complete = rows
                .iter()
                .all(|v| v["archived"] == true && v["verified"] == true);
            let blocker = &data["late_blocker"];
            let first = rows.iter().find(|row| row["archived"] != true);
            reason = Some(
                first
                    .and_then(|v| v["reason"].as_str())
                    .unwrap_or("archive_unverified")
                    .to_owned(),
            );
            if complete || !blocker.is_null() {
                let ids: Vec<String> = rows
                    .iter()
                    .filter_map(|row| row["id"].as_str().map(str::to_owned))
                    .collect();
                if self.check_protected(r, &ids).is_err() {
                    reason = Some("native_close_subtree_protected".into());
                    note="A registered Codex route or active channel protects the native close subtree. Closing route kept.".into();
                } else if blocker["status"] == "not_archived" {
                    let sid = req(blocker, "id")?;
                    reason = Some("late_descendant_not_archived".into());
                    out["descendant"] = json!(sid);
                    out["descendant_state"] = json!("not_archived");
                    note = format!(
                        "Archive Codex thread {sid} natively in Codex Desktop first, then run the finish command. Closing route kept."
                    );
                } else if complete {
                    out = self.retire_verified(r, &Value::Null)?;
                    path = root["method"].as_str().unwrap_or("self_archive").to_owned();
                    note = if path == "root_cascade" {
                        "Native root cascade and all reviewed archives verified"
                    } else if r.get("closing_reviewed_descendants").is_some()
                        && r["closing_self_archive_enqueued"] != true
                    {
                        "Native archives for the reviewed subtree verified"
                    } else {
                        "Queued self-archive verified"
                    }
                    .into();
                    reason = None;
                }
            }
            for key in ["root_archived", "count", "results"] {
                out[key] = data[key].clone();
            }
        } else {
            out["readback"] = json!("unavailable");
            out["root_archived"] = Value::Null;
        }
        out["archive_path"] = json!(path);
        out["note"] = json!(note);
        out["wake_requested"] = json!(false);
        out["wake_reason"] = json!(if reason.is_some() {
            "Native archive verification is pending"
        } else {
            "Thread was already natively archived"
        });
        let mut event = json!({"type":"close_archive","route":select(r,ROUTE_FIELDS),"archive_path":path,"note":note});
        if let Some(why) = reason {
            out["reason"] = json!(why);
            event["reason"] = json!(why);
        }
        self.pending.push(event);
        self.commit_events();
        Ok(out)
    }
    pub(super) fn commit_verified_close(
        &mut self,
        a: &Value,
        r: &Value,
        proof: &Value,
    ) -> Result<Value> {
        let current = self.closing_for_finish(a)?;
        if &current != r {
            return Err("Endpoint changed during archive verification".into());
        }
        if r["closing_self_archive"] == true || proof["verified"] != true {
            return Err("Independent Codex archive proof is required".into());
        }
        if let Some(d) = r["closing_native_scope"].as_str() {
            self.check_subtree(r, d)?;
        }
        self.retire_verified(r, proof)
    }
    fn retire_verified(&mut self, r: &Value, proof: &Value) -> Result<Value> {
        let mut out = r.clone();
        out["route_removed"] = json!(false);
        for k in ["rollout_format", "identity"] {
            if let Some(v) = proof.get(k) {
                out[k] = v.clone();
            }
        }
        let mut notice = None;
        let staged = self.staged_retro(r)?;
        if r["closing_self_archive"] == true {
            let record = checkpoint::read(&staged, 2 * 1024 * 1024).and_then(|staged| {
                let Some(prepared) = staged else {
                    return Ok(());
                };
                let result = crate::admin::retro::append_prepared_once(&prepared, r)?;
                for field in ["retro_id", "store", "notification"] {
                    out[field] = result[field].clone();
                }
                if let Some(args) =
                    crate::admin::retro::notice(&prepared["row"], prepared["target"].as_str())
                {
                    let original = self.mail.clone();
                    let result = self
                        .post_addressed(&args, None, false, None, Some(&select(r, ROUTE_FIELDS)))
                        .and_then(|m| {
                            self.save_mail()?;
                            Ok(m)
                        });
                    match result {
                        Ok(m) => {
                            out["notification"] = select(&m, &["id", "state"]);
                            notice = Some(m);
                            self.commit_events();
                        }
                        Err(e) => {
                            self.mail = original;
                            self.pending.clear();
                            out["notification"] = json!({"error":e,"retry":false});
                        }
                    }
                }
                Ok(())
            });
            if let Err(e) = record {
                out["retro_recorded"] = json!(false);
                out["retro_error"] = json!(e);
            }
        }
        let old = self.mail.clone();
        let mut ids = HashSet::new();
        let cleanup = self
            .cleanup_archived(&json!({"expected_route":r,"archived":true,"close_retro_id":notice.as_ref().and_then(|m|m["id"].as_str())}), &mut ids, true)
            .and_then(|v| {
                if !ids.is_empty() {
                    self.save_mail()?;
                }
                Ok(v)
            });
        match cleanup {
            Err(e) => {
                self.mail = old;
                out["cleanup_error"] = json!(e);
                out["correspondence_cleanup"] = json!({"confirmed":false,"state":"rejected"});
                return Ok(out);
            }
            Ok(v) => {
                if v["active_retained"].as_u64().unwrap_or(0) > 0 {
                    out["cleanup_error"] =
                        json!("Archive confirmed; active correspondence remains");
                }
                out["correspondence_cleanup"] = v;
            }
        }
        self.events.retain(|e| {
            e["message"]["id"]
                .as_str()
                .is_none_or(|id| !ids.contains(id))
        });
        self.archived_ids.extend(ids);
        let message = self.close_message(req(r, "closing")?)?;
        let mut routes = self.routes.clone();
        routes.endpoints.retain(|v| v != r);
        if let Err(e) = checkpoint::save_routes(&self.directory, &routes) {
            out["route_error"] = json!(e);
            if out["cleanup_error"].is_null() {
                out["cleanup_error"] = json!("Archive confirmed; route removal was not confirmed");
            }
            return Ok(out);
        }
        self.routes = routes;
        self.route_epoch = self.route_epoch.wrapping_add(1);
        out["route_removed"] = json!(true);
        if r["closing_self_archive"] == true {
            if let Err(e) = std::fs::remove_file(&staged)
                && e.kind() != std::io::ErrorKind::NotFound
            {
                out["retro_error"] = json!(e.to_string());
            }
            if let Some(m) = notice {
                out["retro_message"] = m;
            }
        }
        if let Some(m) = message {
            let old = self.mail.clone();
            let result = self
                .status(
                    req(&m, "id")?,
                    "done",
                    json!("Native Codex archive verified and route removed"),
                    None,
                    None,
                )
                .and_then(|_| self.save_mail());
            if result.is_err() {
                self.mail = old;
                self.pending.clear();
                out["operator_receipt"] = json!("needs_reconciliation");
                out["operator_error"] =
                    json!("Archive confirmed; close operator receipt needs reconciliation");
            } else {
                self.commit_events();
                out["operator_receipt"] = json!("done");
            }
        }
        Ok(out)
    }
}
