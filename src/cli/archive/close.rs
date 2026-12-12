use super::*;
use crate::adapters;
use crate::admin::retro::Prepared;

pub(crate) fn operator(socket: &Path, id: &str) -> Result<Value, String> {
    let sid = env::var("CODEX_THREAD_ID")
        .ok()
        .and_then(|s| Uuid::parse_str(&s).ok())
        .ok_or("Run close-operator from the enrolled Codex Desktop chat")?;
    let mid = Uuid::parse_str(id).map_err(|_| "Invalid close handoff message ID")?;
    let request = wire::request(
        socket,
        &json!({"op":"close-operator","id":mid,"operator_session":sid,"native_guard_version":1}),
        Duration::from_secs(10),
    )?;
    let target = &request["target"];
    let mut row = json!({});
    for key in ["project", "name", "cwd", "session"] {
        row[key] = json!(text(target, key)?);
    }
    row["close_id"] = json!(uuid(text(&request, "close_id")?)?);
    if let Some(scope) = request.get("native_scope")
        && operator_subtree(target, true)?.1 != *scope
    {
        return Err(
            "Codex native close subtree or saved profile changed. Closing route kept.".into(),
        );
    }
    Ok(row)
}

fn checked_operator(
    socket: &Path,
    route: &Value,
    explicit: bool,
    timeout: Duration,
) -> Result<Value, String> {
    let result = wire::request(
        socket,
        &json!({"op":"close-operator-status","expected_route":route,"explicit":explicit}),
        timeout,
    )?;
    let op = result
        .get("operator")
        .ok_or("Could not verify the Codex close operator preference")?;
    if !op.is_null() {
        adapters::probe_close_operator(socket, &op["route"], timeout, !explicit)?;
    }
    Ok(op.clone())
}

fn prepare(
    socket: &Path,
    target: &Value,
    scope: Option<&str>,
    operator: &Value,
    check_only: bool,
    timeout: Duration,
) -> Result<Value, String> {
    let mut expected = target
        .as_object()
        .ok_or("Missing Codex close target")?
        .clone();
    expected.remove("closing");
    expected.remove("closing_native_scope");
    let mut request = json!({"op":"close-prepare","expected_route":expected,"project":target["project"],"name":target["name"]});
    if let Some(scope) = scope {
        request["native_scope"] = json!(scope);
        request["expected_operator"] = operator.clone();
    }
    if check_only {
        request["check_only"] = json!(true);
    }
    let prepared = wire::request(socket, &request, timeout)?;
    if check_only {
        return if prepared == json!({"ready":true}) {
            Ok(prepared)
        } else {
            Err("Broker did not confirm native archive preparation checks".into())
        };
    }
    let row = &prepared["route"];
    let close_id = uuid(text(row, "closing")?)?;
    if ["project", "name", "session", "transport", "cwd"]
        .iter()
        .any(|k| row[k] != target[k])
    {
        return Err("Broker returned a different close target".into());
    }
    let mut result = json!({"name":row["name"],"project":row["project"],"transport":"codex","session":row["session"],
        "cwd":row["cwd"],"closed":false,"route_removed":false,"close_id":close_id,"status":"awaiting_native_archive"});
    let mut msg = prepared["message"].clone();
    if prepared["operator"].is_object() {
        let dispatch = wire::request(
            socket,
            &json!({"op":"close-dispatch","name":row["name"],"project":row["project"],"session":row["session"],
            "close_id":close_id,"operator":prepared["operator"]}),
            timeout,
        );
        if let Ok(d) = dispatch
            && d["created"].is_boolean()
            && d["message"]["close_request"]["close_id"] == close_id
        {
            msg = d["message"].clone();
            if d["created"] == true {
                match adapters::deliver_close(
                    socket,
                    &msg,
                    timeout,
                    row["closing_native_scope"].is_string(),
                ) {
                    Ok(m) => msg = m,
                    Err(e) => result["operator_error"] = json!(e),
                }
            }
        } else {
            result["operator_error"] =
                json!("Codex close handoff could not be dispatched; inspect the closing route");
        }
    }
    if msg.is_object() {
        result["operator_message_id"] = msg["id"].clone();
        result["operator_delivery"] = msg["state"].clone();
        if let Some(path) = msg.get("delivery_path") {
            result["operator_delivery_path"] = path.clone();
        }
        if matches!(
            msg["state"].as_str(),
            Some("pending" | "uncertain" | "failed")
        ) && result["operator_error"].is_null()
        {
            result["operator_error"] = json!("Codex close handoff has no confirmed delivery");
        }
        // The durable finish endpoint, not a peer receipt, verifies closure.
    } else if row.get("closing_native_scope").is_some() {
        result["operator_error"] =
            json!("No dispatcher was confirmed for the native archive handoff");
    }
    Ok(result)
}

pub(crate) fn resume_handoff(
    socket: &Path,
    target: &Value,
    timeout: Duration,
) -> Result<Value, String> {
    prepare(socket, target, None, &Value::Null, false, timeout)
}

pub(crate) fn start(
    socket: &Path,
    dir: &Path,
    target: &Value,
    explicit_timeout: Option<Duration>,
    handoff: bool,
    keep_route: bool,
    retro: Prepared,
) -> Result<Value, String> {
    let timeout = explicit_timeout.unwrap_or(Duration::from_secs(10));
    if target["transport"] != "codex" {
        return Err("This route requires its own provider's archive verifier".into());
    }
    let root = uuid(text(target, "session")?)?;
    wire::request(
        socket,
        &json!({"op":"archive-correspondence","expected_route":target,"check_only":true}),
        timeout,
    )?;
    if handoff {
        if keep_route {
            return Err(
                "--handoff removes the verified route and cannot be combined with --keep-route"
                    .into(),
            );
        }
        let op = checked_operator(socket, target, true, timeout)?;
        // Check active channels and unfinished close correspondence before a retrospective is committed.
        prepare(socket, target, None, &op, true, timeout)?;
        let receipt = admin::retro::record(socket, retro)?;
        let mut result = prepare(socket, target, None, &op, false, timeout)?;
        result
            .as_object_mut()
            .unwrap()
            .extend(receipt.as_object().unwrap().clone());
        return Ok(result);
    }
    let path = store()?;
    let snap = Snapshot::read(&path, true)?;
    let row = snap.rows.get(root).ok_or("Codex native thread missing")?;
    if absolute(Path::new(text(row, "cwd")?))? != absolute(Path::new(text(target, "cwd")?))? {
        return Err("Codex native thread workspace or identity does not match the route".into());
    }
    let guard = Guard::load(dir, None, Some(target))?;
    let item = group(&snap, &guard, root, "explicit_close")?;
    let mut result = json!({"name":target["name"],"project":target["project"],"session":root,"transport":"codex","host":"codex",
        "method":"archive","archived":false,"closed":false,"route_removed":false,"resumable":true,"archive_incomplete":true});
    if item["refusals"] != json!([]) {
        result["results"] = json!([{"id":root,"status":"refused","refusals":item["refusals"]}]);
        return Ok(result);
    }
    let op = if keep_route {
        Value::Null
    } else {
        checked_operator(socket, target, false, timeout)?
    };
    let mut all = Vec::new();
    let descendants = snap.descendants(root)?;
    if !op.is_null() {
        // With an enrolled operator the saved client may touch only reviewed
        // descendants. The operator's live Desktop remains the owner of the root.
        if !descendants.is_empty() {
            let (rows, stopped) = apply::apply_group(
                apply::executable()?,
                &path,
                dir,
                None,
                &item,
                timeout,
                apply::Target::Descendants(target),
            )?;
            let complete = !stopped
                && rows
                    .iter()
                    .all(|r| matches!(r["status"].as_str(), Some("already_archived" | "archived")));
            all.extend(rows);
            if !complete {
                result["results"] = json!(all);
                return Ok(result);
            }
        }
        let (current, scope) = operator_subtree(target, true)?;
        if current != descendants.into_iter().collect::<Vec<_>>() {
            result["status"] = json!("descendants_changed");
            result["results"] = json!(all);
            return Ok(result);
        }
        prepare(socket, target, Some(&scope), &op, true, timeout)?;
        let receipt = admin::retro::record(socket, retro)?;
        let mut result = prepare(socket, target, Some(&scope), &op, false, timeout)?;
        result["results"] = json!(all);
        result["archive_incomplete"] = json!(true);
        result
            .as_object_mut()
            .unwrap()
            .extend(receipt.as_object().unwrap().clone());
        return Ok(result);
    }
    let policy = admin::policy::load(dir)?;
    let verified = || -> Result<Value, String> {
        let current = Snapshot::read(&path, true)?;
        if current.descendants(root)? != descendants
            || descendants.iter().any(|id| current.proof(id).is_err())
        {
            return Err("Descendant archive proof missing or subtree changed".into());
        }
        verify_close(target)
    };
    if verified().is_err() {
        if !keep_route && policy["codex_self_archive"].as_bool().unwrap_or(true) {
            let review = self_archive::prepare_review(&path, dir, target, &item, &snap, timeout)?;
            if review.get("scope").is_none() {
                result["status"] = json!("not_archived");
                result["reason"] = json!("Codex descendant archive was not confirmed");
                result["results"] = review["results"].clone();
                return Ok(result);
            }
            let (store, row, notify) = retro.into_parts();
            let store = std::path::absolute(store).map_err(|e| e.to_string())?;
            let budget = explicit_timeout.unwrap_or(Duration::from_secs(120));
            let request = json!({"op":"close-self-archive","expected_route":target,"project":target["project"],"name":target["name"],
                "native_scope":review["scope"], "cascade":review["cascade"],"timeout":budget.as_secs_f64(),
                "retro":{"row":row,"store":store,"target":notify}});
            let reply = match wire::request(socket, &request, budget + Duration::from_secs(40)) {
                Ok(r) => r,
                Err(error) => {
                    // Reconcile a lost reply, never submit the instruction again.
                    let current =
                        lifecycle::route(socket, text(target, "project")?, text(target, "name")?);
                    if let Ok(route) = current
                        && route["closing_self_archive"] == true
                        && [
                            "project",
                            "name",
                            "transport",
                            "cwd",
                            "session",
                            "executable",
                        ]
                        .iter()
                        .all(|k| route[k] == target[k])
                    {
                        return lifecycle::reservation(socket, &route, true);
                    }
                    return Err(error);
                }
            };
            return lifecycle::archive_view(socket, target, &reply);
        }
        let (rows, stopped) = apply::apply_group(
            apply::executable()?,
            &path,
            dir,
            None,
            &item,
            timeout,
            apply::Target::Close(target),
        )?;
        let complete = !stopped
            && rows
                .iter()
                .all(|r| matches!(r["status"].as_str(), Some("already_archived" | "archived")));
        result["results"] = json!(rows);
        result["stopped"] = json!(stopped);
        if !complete {
            return Ok(result);
        }
    }
    let proof = verified()?;
    result["archive_incomplete"] = json!(false);
    result["archived"] = json!(true);
    result["closed"] = json!(true);
    result["identity"] = proof["identity"].clone();
    result["rollout_format"] = proof["rollout_format"].clone();
    match admin::retro::record(socket, retro) {
        Ok(receipt) => result
            .as_object_mut()
            .unwrap()
            .extend(receipt.as_object().unwrap().clone()),
        Err(e) => {
            result["retro_recorded"] = json!(false);
            result["retro_error"] = json!(e);
        }
    }
    cleanup(socket, target, timeout, keep_route, &mut result);
    Ok(result)
}

pub(crate) fn cleanup(
    socket: &Path,
    target: &Value,
    timeout: Duration,
    keep_route: bool,
    result: &mut Value,
) {
    let cleanup = wire::request(
        socket,
        &json!({"op":"archive-correspondence","expected_route":target,"archived":true}),
        timeout,
    );
    match cleanup {
        Ok(data) => {
            let done = data["complete"] == true || data["active_retained"] == 0;
            result["correspondence_cleanup"] = data;
            if !done {
                result["cleanup_error"] =
                    json!("Archive confirmed; protected correspondence remains");
                return;
            }
        }
        Err(e) => {
            result["cleanup_error"] = json!(e);
            result["cleanup_uncertain"] = json!(true);
            return;
        }
    }
    if !keep_route {
        match wire::request(
            socket,
            &json!({"op":"unregister-archived","expected_route":target,"project":target["project"],"name":target["name"],"archived":true}),
            timeout,
        ) {
            Ok(_) => result["route_removed"] = json!(true),
            Err(e) => {
                result["route_error"] = json!(e);
                result["cleanup_error"] =
                    json!("Archive confirmed; route removal was not confirmed");
            }
        }
    }
}
