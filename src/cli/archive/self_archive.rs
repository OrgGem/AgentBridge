//! Exact subtree review for a Codex root's queued self-archive.
use super::*;

fn list(v: &Value, key: &str) -> Result<Vec<String>, String> {
    v[key]
        .as_array()
        .ok_or("Missing reviewed descendant list")?
        .iter()
        .map(|x| {
            x.as_str()
                .ok_or("Invalid reviewed descendant ID")
                .and_then(|s| {
                    if Uuid::parse_str(s).is_ok_and(|u| u.to_string() == s) {
                        Ok(s.to_owned())
                    } else {
                        Err("Invalid reviewed descendant ID")
                    }
                })
                .map_err(str::to_owned)
        })
        .collect()
}

pub(super) fn cascade_digest(
    path: &Path,
    route: &Value,
    s: &Snapshot,
    reviewed: &[String],
    deferred: &[String],
) -> Result<String, String> {
    let mut binding = json!({});
    for key in [
        "project",
        "name",
        "transport",
        "cwd",
        "session",
        "executable",
    ] {
        binding[key] = route.get(key).ok_or("Incomplete Codex route")?.clone();
    }
    let members = std::iter::once(text(route, "session")?)
        .chain(reviewed.iter().map(String::as_str))
        .map(|sid| {
            Ok(json!([
                sid,
                s.parents.get(sid),
                s.rows.get(sid).ok_or("Codex native descendant missing")?["cwd"]
            ]))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(digest(
        &json!({"store":path,"route":binding,"members":members,"deferred":deferred}),
    ))
}

fn reviewed_snapshot(
    route: &Value,
    reviewed: Option<&[String]>,
    deferred: &[String],
    scope: &str,
    allow_late: bool,
) -> Result<(Snapshot, BTreeSet<String>), String> {
    let path = store()?;
    let s = Snapshot::read(&path, true)?;
    let root = uuid(text(route, "session")?)?;
    let kids = s.descendants(root)?;
    let invalid = "Codex native close subtree or saved profile changed";
    let row = s.rows.get(root).ok_or(invalid)?;
    if route["transport"] != "codex"
        || absolute(Path::new(text(row, "cwd")?))? != absolute(Path::new(text(route, "cwd")?))?
        || !kids.iter().all(|id| s.rows.contains_key(id))
    {
        return Err(invalid.into());
    }
    if let Some(reviewed) = reviewed {
        let expected: BTreeSet<_> = reviewed.iter().cloned().collect();
        let held: BTreeSet<_> = deferred.iter().cloned().collect();
        if expected.iter().ne(reviewed)
            || held.iter().ne(deferred)
            || !held.is_subset(&expected)
            || !expected.is_subset(&kids)
            || (!allow_late && kids != expected)
            || cascade_digest(&path, route, &s, reviewed, deferred)? != scope
        {
            return Err(invalid.into());
        }
    } else if !deferred.is_empty() || digest(&json!({"store":path,"descendants":kids})) != scope {
        return Err(invalid.into());
    }
    Ok((s, kids))
}

pub(crate) fn self_archive_readback(route: &Value) -> Result<Value, String> {
    let rev = route
        .get("closing_reviewed_descendants")
        .map(|_| list(route, "closing_reviewed_descendants"))
        .transpose()?;
    let deferred = if route.get("closing_cascade_deferred").is_some() {
        list(route, "closing_cascade_deferred")?
    } else {
        Vec::new()
    };
    let (s, kids) = reviewed_snapshot(
        route,
        rev.as_deref(),
        &deferred,
        text(route, "closing_native_scope")?,
        true,
    )?;
    let root = text(route, "session")?;
    let enqueued = route["closing_self_archive_enqueued"] == true && !deferred.is_empty();
    let mut rows = Vec::new();
    for sid in kids.iter().map(String::as_str).chain(std::iter::once(root)) {
        let method = if sid == root {
            if enqueued {
                "root_cascade"
            } else {
                "self_archive"
            }
        } else if rev.as_ref().is_some_and(|r| !r.iter().any(|i| i == sid)) {
            "late_native_readback"
        } else if deferred.iter().any(|i| i == sid) {
            if enqueued {
                "root_cascade"
            } else {
                "deferred_native_readback"
            }
        } else {
            "saved_or_previously_archived"
        };
        let mut proof = s
            .proof(sid)
            .unwrap_or_else(|e| json!({"verified":false,"reason":e}));
        let yes = proof["verified"] == true;
        proof["archived"] = json!(yes);
        proof["id"] = json!(sid);
        proof["method"] = json!(method);
        proof["status"] = json!(if yes {
            "archived"
        } else if s.rows[sid]["archived"] == true {
            "archive_unverified"
        } else {
            "not_archived"
        });
        rows.push(proof);
    }
    let count = rows.iter().filter(|r| r["archived"] == true).count();
    let blocker = rows
        .iter()
        .filter(|r| r["method"] == "late_native_readback" && r["archived"] != true)
        .min_by_key(|r| r["status"] != "not_archived")
        .cloned();
    Ok(
        json!({"root_archived":rows.last().unwrap()["archived"],"complete":count==rows.len(),"count":count,"late_blocker":blocker,"results":rows}),
    )
}

/// Recompute the review from native state for reservation. The caller cannot
/// turn an arbitrary list into a deferred cascade by adding IDs to the request.
pub(crate) fn check_archive_review(
    route: &Value,
    review: &Value,
    scope: &str,
) -> Result<Vec<String>, String> {
    if review.as_object().is_none_or(|o| o.len() != 3) {
        return Err("Invalid Codex self-archive review".into());
    }
    let reviewed = list(review, "reviewed")?;
    let deferred = list(review, "deferred")?;
    let held = list(review, "held")?;
    let (s, _) = reviewed_snapshot(route, Some(&reviewed), &deferred, scope, false)?;
    let mut leaves = Vec::new();
    let pending: BTreeSet<_> = deferred.iter().cloned().collect();
    for sid in &reviewed {
        if pending.contains(sid) {
            if s.rows[sid]["archived"] != false {
                return Err("Deferred Codex descendants changed".into());
            }
            if s.descendants(sid)?.is_disjoint(&pending) {
                leaves.push(sid.clone());
            }
        } else {
            s.proof(sid)?;
        }
    }
    if held != leaves {
        return Err("Codex held descendants differ from the reviewed cascade".into());
    }
    Ok(reviewed)
}

fn terminal_turn(bytes: &[u8], deadline: Instant) -> Result<(), String> {
    let mut active = None;
    let mut terminal = false;
    let unknown = "descendant_turn_unknown";
    for line in bytes.split_inclusive(|c| *c == b'\n') {
        if Instant::now() >= deadline {
            return Err(unknown.into());
        }
        let row: Value = serde_json::from_slice(line).map_err(|_| unknown)?;
        if row["type"].as_str().ok_or(unknown)? != "event_msg" {
            continue;
        }
        let event = &row["payload"];
        let kind = event["type"].as_str().ok_or(unknown)?;
        if !matches!(kind, "task_started" | "task_complete" | "turn_aborted") {
            continue;
        }
        let id = event["turn_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or(unknown)?;
        if kind == "task_started" {
            active = Some(id.to_owned());
            terminal = false;
        } else if active.as_deref().is_none_or(|a| a == id) {
            active = None;
            terminal = true;
        }
    }
    if terminal {
        Ok(())
    } else if active.is_some() {
        Err("descendant_turn_open".into())
    } else {
        Err(unknown.into())
    }
}

fn empty_queue(ids: &[String], deadline: Instant) -> Result<(), String> {
    use rusqlite::{Connection, OpenFlags};
    let err = "descendant_queue_unknown";
    let path = home()?.join("queue_1.sqlite");
    snapshot::with_private_copy(&path, Some(deadline), |copy| {
        let db =
            Connection::open_with_flags(copy, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|_| err)?;
        let mut stmt = db
            .prepare("SELECT EXISTS(SELECT 1 FROM queued_items WHERE thread_id=?1)")
            .map_err(|_| err)?;
        for sid in ids {
            if stmt
                .query_row([sid], |row| row.get::<_, bool>(0))
                .map_err(|_| err)?
            {
                return Err("descendant_queue_pending".into());
            }
        }
        Ok(())
    })
}

pub(crate) fn check_quiescence(route: &Value, deadline: Instant) -> Result<Vec<String>, String> {
    let reviewed = route
        .get("closing_reviewed_descendants")
        .map(|_| list(route, "closing_reviewed_descendants"))
        .transpose()?;
    let deferred = if reviewed.is_some() {
        list(route, "closing_cascade_deferred")?
    } else {
        vec![]
    };
    let scope = text(route, "closing_native_scope")?;
    let snapshot = || {
        let (s, kids) = reviewed_snapshot(route, reviewed.as_deref(), &deferred, scope, false)?;
        if s.rows[text(route, "session")?]["archived"] != false {
            return Err("Root archive bit is already set".to_owned());
        }
        let mut pending = Vec::new();
        for id in &kids {
            if s.rows[id]["archived"] == false && deferred.contains(id) {
                pending.push(id.clone());
            } else {
                s.proof(id)?;
            }
        }
        Ok((s, kids, pending))
    };
    let (s, kids, pending) = snapshot()?;
    if !pending.is_empty() {
        let stamps = |s: &Snapshot| -> Result<Vec<_>, String> {
            pending
                .iter()
                .map(|sid| {
                    let row = &s.rows[sid];
                    let bytes = read_bound_rollout(
                        &json!({"transport":"codex","session":sid,"cwd":row["cwd"]}),
                    )
                    .map_err(|_| "descendant_turn_unknown")?;
                    terminal_turn(&bytes, deadline)?;
                    Ok((row["rollout"].clone(), Sha256::digest(&bytes)))
                })
                .collect()
        };
        empty_queue(&pending, deadline)?;
        let before = stamps(&s)?;
        let settle = Duration::from_secs(1);
        if deadline.saturating_duration_since(Instant::now()) <= settle {
            return Err(
                "Self-archive deadline would expire during the descendant settle wait".into(),
            );
        }
        std::thread::sleep(settle);
        let (latest, _, still_pending) = snapshot()?;
        if pending != still_pending || stamps(&latest)? != before {
            return Err("Deferred Codex descendant changed during the settle wait".into());
        }
        empty_queue(&pending, deadline)?;
    }
    Ok(kids.into_iter().collect())
}

pub(super) fn prepare_review(
    path: &Path,
    dir: &Path,
    target: &Value,
    item: &Value,
    snapshot: &Snapshot,
    timeout: Duration,
) -> Result<Value, String> {
    let root = text(target, "session")?;
    let reviewed: Vec<_> = snapshot.descendants(root)?.into_iter().collect();
    let mut held = Vec::new();
    let mut deferred = Vec::new();
    if reviewed.iter().any(|id| snapshot.proof(id).is_err()) {
        let (rows, stopped) = apply::apply_group(
            apply::executable()?,
            path,
            dir,
            None,
            item,
            timeout,
            apply::Target::Queued(target),
        )?;
        if stopped {
            return Ok(json!({"results":rows}));
        }
        for row in &rows {
            let id = text(row, "id")?.to_owned();
            if row["status"] == "deferred_cascade_ancestor" {
                deferred.push(id);
            } else if row["status"] == "not_archived"
                && row["stable_writer"] == true
                && row["reason"] == "desktop_holds_thread"
            {
                held.push(id.clone());
                deferred.push(id);
            } else if row["archived"] != true || row.get("provider_error").is_some() {
                return Ok(json!({"results":rows}));
            }
        }
    }
    held.sort();
    deferred.sort();
    let scope = cascade_digest(path, target, snapshot, &reviewed, &deferred)?;
    let cascade = json!({"reviewed":reviewed,"held":held,"deferred":deferred});
    check_archive_review(target, &cascade, &scope)?;
    // Process checks belong to the requesting CLI so its own cwd is exempt.
    let current = Snapshot::read(path, true)?;
    let guard = Guard::load(dir, None, Some(target))?;
    let checked = group(&current, &guard, root, "explicit_close")?;
    if checked["refusals"] != json!([]) || checked["descendants"] != item["descendants"] {
        return Err("Codex reviewed subtree changed or is protected".into());
    }
    Ok(json!({"scope":scope,"cascade":cascade}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cascade_requires_a_matching_terminal_turn() {
        let check = |kinds: &[(&str, &str)]| {
            let mut output = String::new();
            for &(kind, id) in kinds {
                output.push_str(&format!(
                    "{}\n",
                    json!({"type":"event_msg","payload":{"type":kind,"turn_id":id}})
                ));
            }
            terminal_turn(output.as_bytes(), Instant::now() + Duration::from_secs(1))
        };
        assert!(check(&[]).is_err());
        assert!(check(&[("task_started", "a"), ("task_complete", "b")]).is_err());
        assert!(check(&[("task_started", "a"), ("turn_aborted", "a")]).is_ok());
        assert!(check(&[("task_complete", "a"), ("task_started", "b")]).is_err());
    }
}
