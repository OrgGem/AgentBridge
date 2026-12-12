use super::*;
use crate::sessions::codex::Client;

const BUNDLED: [&str; 2] = [
    "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex",
    "/Applications/Codex.app/Contents/Resources/codex",
];

pub(super) fn executable() -> Result<&'static str, String> {
    use std::os::unix::fs::PermissionsExt;
    BUNDLED
        .into_iter()
        .find(|p| fs::metadata(p).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0))
        .ok_or_else(|| "Bundled Codex executable unavailable".into())
}

fn client(exe: &str, path: &Path, timeout: Duration) -> Result<(Client, Instant), String> {
    let deadline = Instant::now() + timeout;
    let mut client = Client::start_until(exe, false, true, deadline)?;
    let config = client.call_until("config/read", json!({"includeLayers":false}), deadline)?;
    let requirements = client.call_until("configRequirements/read", json!({}), deadline)?;
    if !config["config"].is_object()
        || !(requirements["requirements"].is_null() || requirements["requirements"].is_object())
    {
        return Err("Unsupported Codex configuration response".into());
    }
    let mut root = env::var_os("CODEX_HOME")
        .filter(|e| !e.is_empty())
        .map(PathBuf::from)
        .unwrap_or(home()?);
    if let Some(s) = config["config"]["sqlite_home"].as_str() {
        root = s.into();
    }
    if let Some(s) = env::var_os("CODEX_SQLITE_HOME").filter(|v| !v.is_empty()) {
        root = s.into();
    }
    if let Some(s) = requirements["requirements"]["sqliteHome"].as_str() {
        root = s.into();
    }
    let root = absolute(&root)?;
    let mut versions = BTreeSet::new();
    for entry in fs::read_dir(&root).map_err(|e| e.to_string())? {
        let name = entry.map_err(|e| e.to_string())?.file_name();
        if let Some(s) = name
            .to_str()
            .filter(|s| s.starts_with("state_") && s.ends_with(".sqlite"))
        {
            versions.insert(s.to_owned());
        }
    }
    if versions != BTreeSet::from(["state_5.sqlite".to_owned()])
        || root.join("state_5.sqlite") != path
    {
        return Err("Bundled Codex state directory differs from reviewed store".into());
    }
    Ok((client, deadline))
}

fn ids(row: &Value, key: &str) -> Result<BTreeSet<String>, String> {
    let mut ids = BTreeSet::new();
    for v in row[key]
        .as_array()
        .ok_or("Missing archive descendant set")?
    {
        let id = uuid(v.as_str().ok_or("Invalid archive descendant ID")?)?.to_owned();
        if !ids.insert(id) {
            return Err("Duplicate archive descendant".into());
        }
    }
    if json!(ids) != row[key] {
        return Err("Unsorted archive descendant IDs".into());
    }
    Ok(ids)
}

fn reviewed(
    path: &Path,
    dir: &Path,
    prefix: Option<&Path>,
    manifest: &Value,
) -> Result<Option<PathBuf>, String> {
    let mut body = manifest
        .as_object()
        .ok_or("Invalid archive manifest")?
        .clone();
    body.remove("digest");
    if manifest["digest"] != digest(&Value::Object(body)) {
        return Err("Archive manifest digest mismatch".into());
    }
    let scope = if manifest["cwd_prefix"].is_null() {
        None
    } else {
        Some(absolute(Path::new(text(manifest, "cwd_prefix")?))?)
    };
    if manifest["version"] != 1
        || manifest["store"].as_str() != path.to_str()
        || manifest["routing_directory"].as_str() != dir.to_str()
        || prefix.is_some_and(|p| Some(p) != scope.as_deref())
    {
        return Err("Archive manifest store or scope mismatch".into());
    }
    let mut seen = BTreeSet::new();
    for item in manifest["candidates"]
        .as_array()
        .ok_or("Invalid archive manifest candidates")?
    {
        let root = uuid(text(item, "id")?)?;
        let members = item["members"]
            .as_array()
            .ok_or("Invalid archive group members")?;
        let descendants = ids(item, "descendants")?;
        let member_ids = members
            .iter()
            .map(|m| uuid(text(m, "id")?).map(str::to_owned))
            .collect::<Result<BTreeSet<_>, _>>()?;
        if descendants != member_ids
            || descendants.len() != members.len()
            || descendants.contains(root)
            || item["refusals"] != json!([])
            || !seen.insert(root.to_owned())
            || !seen.is_disjoint(&descendants)
        {
            return Err("Invalid or overlapping archive manifest candidates".into());
        }
        seen.extend(descendants.iter().cloned());
        for member in members {
            let ids = ids(member, "descendants")?;
            if !ids.is_subset(&descendants) || ids.contains(text(member, "id")?) {
                return Err("Invalid descendant set in archive manifest".into());
            }
        }
    }
    Ok(scope)
}

fn recheck(
    snap: &Snapshot,
    expected: &BTreeMap<String, &Value>,
    root: &str,
    guard: &Guard,
    explicit: bool,
) -> Result<Option<Value>, String> {
    for (id, reviewed) in expected {
        if snap.descendants(id)? != ids(reviewed, "descendants")? {
            return Ok(Some(json!({"status":"descendants_changed","blocked":id})));
        }
        if let Some(reason) = guard.reason(snap.rows.get(id))? {
            return Ok(Some(
                json!({"status":"refused","blocked":id,"reason":reason}),
            ));
        }
        if snap.rows[id]["cwd"] != reviewed["cwd"] {
            return Ok(Some(
                json!({"status":"refused","blocked":id,"reason":"workspace_changed"}),
            ));
        }
    }
    if !explicit && snap.root_reason(&snap.rows[root])?.is_none() {
        return Ok(Some(
            json!({"status":"refused","blocked":root,"reason":"existing_cwd_without_archived_parent"}),
        ));
    }
    Ok(None)
}

fn restore_late(
    exe: &str,
    path: &Path,
    timeout: Duration,
    mut before: Snapshot,
    mut late: BTreeSet<String>,
) -> Result<(Snapshot, Vec<String>), String> {
    let mut restored = Vec::new();
    while !late.is_empty() {
        let id = late
            .iter()
            .map(|id| {
                before
                    .descendants(id)
                    .map(|d| (std::cmp::Reverse(d.len()), id))
            })
            .collect::<Result<BTreeSet<_>, _>>()?
            .first()
            .ok_or("Missing unreviewed descendant")?
            .1
            .clone();
        let mut subtree = before.descendants(&id)?;
        subtree.insert(id.clone());
        let target: BTreeSet<_> = subtree.intersection(&late).cloned().collect();
        let (mut c, deadline) = client(exe, path, timeout)?;
        let current = Snapshot::read(path, false)?;
        if current.descendants(&id)? != before.descendants(&id)?
            || !subtree.iter().all(|i| {
                current.rows.get(i).is_some_and(|v| {
                    before
                        .rows
                        .get(i)
                        .is_some_and(|b| b["archived"] == v["archived"])
                })
            })
        {
            return Err("Subtree changed before collateral restore".into());
        }
        let _ = c.call_until("thread/unarchive", json!({"threadId":id}), deadline);
        drop(c);
        let after = Snapshot::read(path, false)?;
        let affected: BTreeSet<_> = subtree.union(&after.descendants(&id)?).cloned().collect();
        if affected.iter().any(|key| {
            after.rows.get(key).is_none_or(|r| {
                if target.contains(key) {
                    r["archived"] != false
                } else {
                    before
                        .rows
                        .get(key)
                        .is_none_or(|b| b["archived"] != r["archived"])
                }
            })
        }) {
            return Err("Unreviewed archive restoration was not confirmed".into());
        }
        for id in target {
            late.remove(&id);
            restored.push(id);
        }
        before = after;
    }
    Ok((before, restored))
}

pub(super) enum Target<'a> {
    Sweep,
    Close(&'a Value),
    Descendants(&'a Value),
    Queued(&'a Value),
}
pub(super) fn apply_group(
    exe: &str,
    path: &Path,
    dir: &Path,
    scope: Option<&Path>,
    item: &Value,
    timeout: Duration,
    target: Target<'_>,
) -> Result<(Vec<Value>, bool), String> {
    let closing = match target {
        Target::Sweep => None,
        Target::Close(r) | Target::Descendants(r) | Target::Queued(r) => Some(r),
    };
    let root = text(item, "id")?;
    let mut expected = BTreeMap::new();
    expected.insert(root.to_owned(), item);
    for member in item["members"].as_array().ok_or("Invalid archive group")? {
        expected.insert(text(member, "id")?.into(), member);
    }
    let mut order = Vec::new();
    for (id, row) in &expected {
        order.push((ids(row, "descendants")?.len(), id.clone()));
    }
    order.sort();
    let group = ReviewedGroup {
        exe,
        path,
        dir,
        scope,
        timeout,
        closing,
        root,
        expected,
    };
    let mut receipts = Vec::new();
    let mut failed = BTreeSet::new();
    let mut deferred = BTreeSet::new();
    for (_, id) in order {
        if id == root && matches!(target, Target::Descendants(_) | Target::Queued(_)) {
            continue;
        }
        let subtree = ids(group.expected[&id], "descendants")?;
        let (receipt, stopped) = if !subtree.is_disjoint(&deferred) && subtree.is_disjoint(&failed)
        {
            // A parent archive would cascade through a held child. Only the
            // reviewed root may perform that action after the broker checks.
            (
                json!({"id":id,"archived":false,"status":"deferred_cascade_ancestor"}),
                false,
            )
        } else if subtree.is_disjoint(&failed) {
            group.archive_one(&id, &subtree).unwrap_or_else(|reason| {
                (json!({"id":id,"archived":false,"status":"safety_or_readback_failed","reason":reason}), true)
            })
        } else {
            (
                json!({"id":id,"archived":false,"status":"descendant_not_archived"}),
                false,
            )
        };
        if receipt["status"] == "deferred_cascade_ancestor"
            || (matches!(target, Target::Queued(_))
                && receipt["reason"] == "desktop_holds_thread"
                && receipt["status"] == "not_archived"
                && receipt["stable_writer"] == true)
        {
            deferred.insert(id);
        } else if receipt["archived"] != true
            || (matches!(target, Target::Queued(_)) && receipt.get("provider_error").is_some())
        {
            failed.insert(id);
        }
        receipts.push(receipt);
        if stopped {
            return Ok((receipts, true));
        }
    }
    Ok((receipts, false))
}

struct ReviewedGroup<'a> {
    exe: &'a str,
    path: &'a Path,
    dir: &'a Path,
    scope: Option<&'a Path>,
    timeout: Duration,
    closing: Option<&'a Value>,
    root: &'a str,
    expected: BTreeMap<String, &'a Value>,
}

impl ReviewedGroup<'_> {
    fn archive_one(&self, id: &str, subtree: &BTreeSet<String>) -> Result<(Value, bool), String> {
        let mut receipt = json!({"id":id,"archived":false});
        // Initialize the exact saved-profile client first. All mutable selection,
        // holder and routing checks follow initialization immediately before RPC.
        let (mut c, deadline) = client(self.exe, self.path, self.timeout)?;
        let before = Snapshot::read(self.path, false)?;
        let guard = Guard::load(self.dir, self.scope, self.closing)?;
        if let Some(reason) = recheck(
            &before,
            &self.expected,
            self.root,
            &guard,
            self.closing.is_some(),
        )? {
            receipt
                .as_object_mut()
                .unwrap()
                .extend(reason.as_object().unwrap().clone());
            return Ok((receipt, false));
        }
        if subtree.iter().any(|child| before.proof(child).is_err()) {
            receipt["status"] = json!("descendant_not_archived");
            return Ok((receipt, false));
        }
        let was_archived = before.rows[id]["archived"] == true;
        let after = if !was_archived {
            let response = c.archive_until(id, deadline);
            drop(c);
            match response {
                Ok(crate::sessions::codex::ArchiveReply::Accepted) => {}
                Ok(crate::sessions::codex::ArchiveReply::ActiveWriter) => {
                    receipt["provider_error"] =
                        json!({"kind":"rpc_rejected","code":-32600,"active_writer":true});
                    receipt["reason"] = json!("desktop_holds_thread");
                }
                Err(_) => receipt["provider_error"] = json!({"kind":"rpc_uncertain"}),
            }
            match Snapshot::read(self.path, false) {
                Ok(after) => after,
                Err(_) => {
                    receipt["status"] = json!("readback_unavailable");
                    return Ok((receipt, true));
                }
            }
        } else {
            drop(c);
            Snapshot::read(self.path, false)?
        };
        if !after.rows.contains_key(id) {
            receipt["status"] = json!("readback_unavailable");
            return Ok((receipt, true));
        }
        let after_desc = after.descendants(id)?;
        let late = after_desc
            .difference(subtree)
            .filter(|child| {
                after
                    .rows
                    .get(*child)
                    .is_some_and(|v| v["archived"] == true)
                    && before
                        .rows
                        .get(*child)
                        .is_none_or(|v| v["archived"] != true)
            })
            .cloned()
            .collect::<BTreeSet<_>>();
        let after = if late.is_empty() {
            after
        } else {
            receipt["unlisted"] = json!(late);
            match restore_late(self.exe, self.path, self.timeout, after, late) {
                Ok((after, restored)) => {
                    receipt["restored_unlisted"] = json!(restored);
                    after
                }
                Err(_) => {
                    receipt["status"] = json!("restore_failed");
                    return Ok((receipt, true));
                }
            }
        };
        receipt["archived_at"] = after.rows[id]["archived_at"].clone();
        let verified = after.proof(id);
        let missing: Vec<_> = subtree.iter().filter(|s| after.proof(s).is_err()).collect();
        if !missing.is_empty() {
            receipt["not_archived_descendants"] = json!(missing);
        }
        if receipt["reason"] == "desktop_holds_thread"
            && after.rows[id]["archived"] == false
            && missing.is_empty()
            && receipt.get("unlisted").is_none()
            && after_desc == *subtree
            && after.descendants(self.root)? == before.descendants(self.root)?
            && after.rows[id]["rollout"] == before.rows[id]["rollout"]
        {
            receipt["stable_writer"] = json!(true);
        }
        match verified {
            Ok(proof) if missing.is_empty() => {
                receipt["archived"] = json!(true);
                receipt["status"] = if was_archived {
                    json!("already_archived")
                } else {
                    json!("archived")
                };
                receipt["identity"] = proof["identity"].clone();
                receipt["rollout_format"] = proof["rollout_format"].clone();
                receipt["undo"] = json!(format!(
                    "'{}' unarchive {id}",
                    self.exe.replace('\'', "'\\''")
                ));
            }
            proof => {
                receipt["status"] = json!("not_archived");
                if after.rows[id]["archived"] == true {
                    receipt["reason"] = json!("rollout_not_archived");
                    if let Err(reason) = proof {
                        receipt["proof_reason"] = json!(reason);
                    }
                }
            }
        }
        Ok((receipt, false))
    }
}

pub(super) fn apply(
    path: &Path,
    dir: &Path,
    prefix: Option<&Path>,
    manifest: Value,
    timeout: Duration,
) -> Result<Value, String> {
    let scope = reviewed(path, dir, prefix, &manifest)?;
    let mut results = Vec::new();
    let mut stopped = false;
    for item in manifest["candidates"]
        .as_array()
        .ok_or("Missing archive candidates")?
    {
        let exe = executable()?;
        match apply_group(
            exe,
            path,
            dir,
            scope.as_deref(),
            item,
            timeout,
            Target::Sweep,
        ) {
            Ok((rows, stop)) => {
                results.extend(rows);
                stopped = stop;
            }
            Err(e) => {
                results
                    .push(json!({"id":item["id"],"status":"safety_or_readback_failed","reason":e}));
                stopped = true;
            }
        }
        if stopped {
            break;
        }
    }
    let count = results.iter().filter(|r| r["archived"] == true).count();
    let complete = !stopped
        && results
            .iter()
            .all(|r| matches!(r["status"].as_str(), Some("archived" | "already_archived")));
    Ok(
        json!({"digest":manifest["digest"],"results":results,"stopped":stopped,"count":count,"complete":complete}),
    )
}
