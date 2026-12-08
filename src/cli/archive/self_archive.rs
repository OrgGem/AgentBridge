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
