//! Read the user's saved Codex profile, protect registered sessions and in-use
//! workspaces, and send reviewed archival operations via Codex app-server.
mod apply;
pub(crate) mod close;
mod self_archive;
mod snapshot;
use super::{lifecycle, transcripts};
use crate::{admin, wire};
pub(crate) use self_archive::{check_archive_review, check_quiescence, self_archive_readback};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
pub(crate) use snapshot::read_bound_rollout;
use snapshot::{Snapshot, absolute, home, store, uuid};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::Read,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use uuid::Uuid;

fn text<'a>(v: &'a Value, k: &str) -> Result<&'a str, String> {
    v[k].as_str()
        .ok_or_else(|| format!("Missing archive field {k}"))
}

fn canonical(v: &Value, s: &mut String) {
    match v {
        Value::Object(o) => {
            s.push('{');
            for (i, (k, v)) in o.iter().collect::<BTreeMap<_, _>>().into_iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                canonical(&json!(k), s);
                s.push(':');
                canonical(v, s);
            }
            s.push('}');
        }
        Value::Array(a) => {
            s.push('[');
            for (i, v) in a.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                canonical(v, s);
            }
            s.push(']');
        }
        Value::String(_) => {
            for ch in v.to_string().chars() {
                if (' '..='~').contains(&ch) {
                    s.push(ch);
                } else {
                    for unit in ch.encode_utf16(&mut [0; 2]) {
                        use std::fmt::Write;
                        let _ = write!(s, "\\u{unit:04x}");
                    }
                }
            }
        }
        _ => s.push_str(&v.to_string()),
    }
}
fn digest(v: &Value) -> String {
    let mut text = String::new();
    canonical(v, &mut text);
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

pub(crate) fn verify_close(route: &Value) -> Result<Value, String> {
    let error = "Native Codex archive could not be verified; closing route kept";
    let path = store().map_err(|_| error)?;
    let snap = Snapshot::read(&path, false).map_err(|_| error)?;
    let sid = text(route, "session")?;
    let row = snap.rows.get(sid).ok_or(error)?;
    if route["transport"] != "codex"
        || absolute(Path::new(text(row, "cwd")?))? != absolute(Path::new(text(route, "cwd")?))?
    {
        return Err(error.into());
    }
    snap.proof(sid).map_err(|_| error.into())
}

pub(crate) fn operator_subtree(
    route: &Value,
    check_processes: bool,
) -> Result<(Vec<String>, String), String> {
    let path = store()?;
    let snap = Snapshot::read(&path, true)?;
    let root = text(route, "session")?;
    let row = snap.rows.get(root).ok_or("Codex native thread missing")?;
    if route["transport"] != "codex"
        || absolute(Path::new(text(row, "cwd")?))? != absolute(Path::new(text(route, "cwd")?))?
    {
        return Err("Codex native thread workspace or identity differs".into());
    }
    let descendants = snap.descendants(root)?;
    let holders = if check_processes {
        admin::worktrees::process_cwds(true)?
    } else {
        Vec::new()
    };
    for sid in descendants
        .iter()
        .map(String::as_str)
        .chain(std::iter::once(root))
    {
        let row = snap
            .rows
            .get(sid)
            .ok_or("Codex native descendant missing")?;
        if sid != root {
            snap.proof(sid)
                .map_err(|_| "Codex close requires every reviewed descendant already archived")?;
        }
        if check_processes {
            let workspace = absolute(Path::new(text(row, "cwd")?))?;
            for p in &holders {
                if absolute(p)?.starts_with(&workspace) {
                    return Err("A running process uses the Codex native close workspace".into());
                }
            }
        }
    }
    let descendants: Vec<_> = descendants.into_iter().collect();
    let scope = digest(&json!({"store":path,"descendants":descendants}));
    Ok((descendants, scope))
}

struct Guard {
    registered: BTreeSet<String>,
    holders: BTreeSet<PathBuf>,
    prefix: Option<PathBuf>,
    cutoff: Option<f64>,
}
impl Guard {
    fn load(
        directory: &Path,
        prefix: Option<&Path>,
        closing: Option<&Value>,
    ) -> Result<Self, String> {
        let path = directory.join("routes.json");
        let mut registered = BTreeSet::new();
        let mut found = false;
        let exists = match fs::symlink_metadata(&path) {
            Ok(_) => true,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(e.to_string()),
        };
        if exists {
            let file = transcripts::protected(&path, false)?;
            if file.metadata().map_err(|e| e.to_string())?.len() > 4 * 1024 * 1024 {
                return Err("Routing snapshot exceeds limit".into());
            }
            let data: Value = serde_json::from_reader(file.take(4 * 1024 * 1024 + 1))
                .map_err(|_| "Invalid routing snapshot")?;
            let endpoints = data["endpoints"]
                .as_array()
                .ok_or("Invalid routing snapshot endpoints")?;
            let channels = data["channels"]
                .as_array()
                .ok_or("Invalid routing snapshot channels")?;
            if !data["version"]
                .as_u64()
                .is_some_and(|v| (1..=7).contains(&v))
            {
                return Err("Unsupported routing snapshot version".into());
            }
            let mut guard_route = |r: &Value, endpoint: bool| -> Result<(), String> {
                crate::broker::validate_snapshot_route(r, !endpoint, endpoint)?;
                let transport = text(r, "transport")?;
                if transport == "codex" {
                    let sid = uuid(text(r, "session")?)?;
                    if endpoint
                        && closing.is_some_and(|c| {
                            [
                                "project",
                                "name",
                                "transport",
                                "session",
                                "cwd",
                                "executable",
                            ]
                            .iter()
                            .all(|k| c[k] == r[k])
                        })
                    {
                        found = true;
                    } else {
                        registered.insert(sid.into());
                    }
                }
                Ok(())
            };
            let mut seen = BTreeSet::new();
            for r in endpoints {
                if !seen.insert((text(r, "project")?, text(r, "name")?)) {
                    return Err("Duplicate routing snapshot endpoint".into());
                }
                guard_route(r, true)?;
            }
            seen.clear();
            for channel in channels {
                let active = channel["active"]
                    .as_bool()
                    .ok_or("Invalid channel in routing snapshot")?;
                let r = &channel["route"];
                let generation = channel["generation"]
                    .as_u64()
                    .ok_or("Invalid channel generation")?;
                let pinned = r["generation"].as_u64().ok_or("Invalid channel binding")?;
                if !seen.insert((text(channel, "project")?, text(channel, "name")?))
                    || pinned > generation
                    || active && pinned != generation
                    || r["project"] != channel["project"]
                    || r["channel"] != channel["name"]
                    || r["name"] != channel["owner"]
                    || text(channel, "description")?.trim().is_empty()
                {
                    return Err("Invalid channel in routing snapshot".into());
                }
                if active {
                    guard_route(r, false)?;
                } else {
                    crate::broker::validate_snapshot_route(r, true, false)?;
                }
            }
        }
        if closing.is_some() && !found {
            return Err("Closing route differs from routing snapshot; check --state-dir".into());
        }
        let holders = admin::worktrees::process_cwds(closing.is_some())?
            .iter()
            .map(|p| absolute(p))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            registered,
            holders,
            prefix: prefix.map(Path::to_owned),
            cutoff: closing
                .is_none()
                .then(|| chrono::Utc::now().timestamp_millis() as f64 / 1000.0 - 86400.0),
        })
    }
    fn reason(&self, row: Option<&Value>) -> Result<Option<&'static str>, String> {
        let Some(row) = row else {
            return Ok(Some("missing_thread"));
        };
        let cwd = absolute(Path::new(text(row, "cwd")?))?;
        Ok(
            if self.prefix.as_ref().is_some_and(|p| !cwd.starts_with(p)) {
                Some("outside_cwd_prefix")
            } else if self.registered.contains(text(row, "id")?) {
                Some("registered_route")
            } else if self.holders.iter().any(|p| p.starts_with(&cwd)) {
                Some("running_process_cwd")
            } else if self.cutoff.is_some_and(|t| {
                row["archived"] != true && row["activity"].as_f64().is_none_or(|a| a > t)
            }) {
                Some("recent_activity")
            } else {
                None
            },
        )
    }
}

fn describe(row: &Value, why: &str) -> Value {
    json!({"id":row["id"],"title":row["title"],"cwd":row["cwd"],"activity":row["activity"],"reason":why})
}
fn group(snap: &Snapshot, guard: &Guard, root: &str, reason: &str) -> Result<Value, String> {
    let mut item = describe(&snap.rows[root], reason);
    let children = snap.descendants(root)?;
    let mut refuses = Vec::new();
    let mut members = Vec::new();
    for sid in children
        .iter()
        .cloned()
        .chain(std::iter::once(root.to_owned()))
        .collect::<BTreeSet<_>>()
    {
        let row = snap.rows.get(&sid);
        if let Some(reason) = guard.reason(row)? {
            refuses.push(json!({"id":sid,"reason":reason}));
        }
        if sid != root
            && let Some(row) = row
        {
            let mut member = describe(row, "descendant");
            member["descendants"] = json!(snap.descendants(&sid)?);
            members.push(member);
        }
    }
    item["descendants"] = json!(children);
    item["members"] = json!(members);
    item["refusals"] = json!(refuses);
    Ok(item)
}

pub(super) fn plan(path: &Path, dir: &Path, prefix: Option<&Path>) -> Result<Value, String> {
    let snap = Snapshot::read(path, true)?;
    let guard = Guard::load(dir, prefix, None)?;
    let mut candidates = BTreeMap::new();
    let mut refuses = Vec::new();
    for (id, row) in &snap.rows {
        let cwd = absolute(Path::new(text(row, "cwd")?))?;
        if row["archived"] == true || prefix.is_some_and(|p| !cwd.starts_with(p)) {
            continue;
        }
        if let Some(why) = guard.reason(Some(row))? {
            refuses.push(describe(row, why));
            continue;
        }
        if let Some(reason) = snap.root_reason(row)? {
            let item = group(&snap, &guard, id, reason)?;
            if item["refusals"] == json!([]) {
                candidates.insert(id.clone(), item);
            } else {
                refuses.push(item);
            }
        } else {
            refuses.push(describe(row, "existing_cwd_without_archived_parent"));
        }
    }
    let mut covered = BTreeSet::new();
    for k in candidates.keys() {
        covered.extend(snap.descendants(k)?);
    }
    let selected: Vec<_> = candidates
        .into_iter()
        .filter(|(id, _)| !covered.contains(id))
        .map(|(_, v)| v)
        .collect();
    refuses.retain(|v| !covered.contains(v["id"].as_str().unwrap_or("")));
    let mut body = json!({"version":1,"store":path,"routing_directory":dir,"cwd_prefix":prefix,"candidates":selected,"refusals":refuses});
    body["digest"] = json!(digest(&body));
    Ok(body)
}

#[derive(clap::Args)]
pub struct Sweep {
    #[arg(long)]
    cwd_prefix: Option<PathBuf>,
    #[arg(long)]
    apply: bool,
    #[arg(long)]
    manifest: Option<PathBuf>,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 10.0)]
    timeout: f64,
}
pub(super) fn sweep(socket: &Path, args: Sweep) -> Result<i32, String> {
    if args.apply != args.manifest.is_some() {
        return Err("--apply and --manifest FILE must be supplied together".into());
    }
    let timeout = lifecycle::seconds(args.timeout, 600)?;
    let path = store()?;
    let dir = absolute(
        &std::path::absolute(admin::state(socket, args.state_dir)?).map_err(|e| e.to_string())?,
    )?;
    let prefix = args.cwd_prefix.as_deref().map(absolute).transpose()?;
    let result = if let Some(manifest) = args.manifest {
        let file = fs::File::open(wire::expand_home(&manifest)).map_err(|e| e.to_string())?;
        if file.metadata().map_err(|e| e.to_string())?.len() > 64 * 1024 * 1024 {
            return Err("Archive manifest exceeds limit".into());
        }
        let manifest: Value = serde_json::from_reader(file.take(64 * 1024 * 1024 + 1))
            .map_err(|_| "Invalid archive manifest")?;
        apply::apply(&path, &dir, prefix.as_deref(), manifest, timeout)?
    } else {
        plan(&path, &dir, prefix.as_deref())?
    };
    wire::output(&result)?;
    Ok(i32::from(result["complete"] == false))
}

#[cfg(test)]
mod tests;
