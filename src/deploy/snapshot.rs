use super::*;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
fn copy_optional(source: &Path, dest: &Path) -> Result<()> {
    match fs::symlink_metadata(source) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(err(e)),
        Ok(_) => {}
    }
    let mut f = private(source)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dest.parent().ok_or("Missing backup directory")?)
        .map_err(err)?;
    io::copy(&mut f, &mut tmp).map_err(err)?;
    tmp.as_file().sync_all().map_err(err)?;
    tmp.persist(dest).map_err(err)?;
    Ok(())
}
pub(super) fn create(layout: &Layout, live: &Live, id: &str) -> Result<PathBuf> {
    let folder = tempfile::Builder::new()
        .prefix(&format!("deploy-{}-", &id[..7]))
        .tempdir_in(&layout.runtime)
        .map_err(err)?;
    fs::set_permissions(folder.path(), fs::Permissions::from_mode(0o700)).map_err(err)?;
    let copy = |p: &Path| {
        copy_optional(
            p,
            &folder
                .path()
                .join(p.file_name().ok_or("Invalid backup name")?),
        )
    };
    copy(&layout.plist())?;
    layout.broker(&folder.path().join(layout.plist().file_name().unwrap()))?;
    for p in [
        "routes.json",
        "correspondence.json",
        "correspondence-index.json",
        "policy.json",
    ] {
        copy(&layout.state.join(p))?
    }
    write_json(&folder.path().join("cli-pins.json"), &json!(live.pins))?;
    if let Some(f) = &live.facade {
        copy(&f.plist)?;
        copy(&layout.facade.join("state/events.json"))?;
        let ledger = layout.facade.join("state/ledger.sqlite3");
        if ledger.try_exists().map_err(err)? {
            let dest = folder.path().join("ledger.sqlite3");
            let expected = private(&ledger)?.metadata().map_err(err)?;
            let db = rusqlite::Connection::open_with_flags(
                &ledger,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )
            .map_err(err)?;
            let actual = fs::symlink_metadata(&ledger).map_err(err)?;
            if expected.ino() != actual.ino() || expected.dev() != actual.dev() {
                return Err("Ledger path changed".into());
            }
            let handle = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&dest)
                .map_err(err)?;
            db.execute("VACUUM INTO ?1", [path(&dest)?]).map_err(err)?;
            handle.sync_all().map_err(err)?;
        }
        write_json(
            &folder.path().join("facade.json"),
            &json!({"release":f.sha}),
        )?;
    }
    File::open(folder.path())
        .and_then(|f| f.sync_all())
        .map_err(err)?;
    Ok(folder.keep())
}
type Route = [String; 4];
fn identity(row: &Value) -> Route {
    ["project", "name", "transport", "session"].map(|k| row[k].as_str().unwrap_or("").to_owned())
}
pub(super) struct Log {
    offset: u64,
    inode: Option<(u64, u64)>,
    rows: Vec<Route>,
}
const REASON: &str = "Claude Desktop session archived";
impl Log {
    pub(super) fn position(layout: &Layout) -> Option<Self> {
        let path = layout.state.join("service.stderr.log");
        let m = fs::symlink_metadata(path);
        let (offset, inode) = match m {
            Ok(m) if m.is_file() => (m.len(), Some((m.dev(), m.ino()))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => (0, None),
            _ => return None,
        };
        Some(Self {
            offset,
            inode,
            rows: Snapshot::read(layout)
                .ok()?
                .rows
                .iter()
                .map(identity)
                .collect(),
        })
    }
    pub(super) fn archived(&self, layout: &Layout) -> Option<BTreeSet<Route>> {
        let mut f = private(&layout.state.join("service.stderr.log")).ok()?;
        let m = f.metadata().ok()?;
        if self.inode.is_some_and(|i| i != (m.dev(), m.ino())) || m.len() < self.offset {
            return None;
        }
        let mut ignore = false;
        if self.offset > 0 {
            f.seek(SeekFrom::Start(self.offset - 1)).ok()?;
            let mut b = [0];
            f.read_exact(&mut b).ok()?;
            ignore = b[0] != b'\n';
        }
        let mut reader = BufReader::new(f.take(8 * 1024 * 1024));
        let mut line = String::new();
        let mut found = BTreeSet::new();
        while reader.read_line(&mut line).ok()? != 0 {
            if !ignore
                && line.ends_with('\n')
                && let Ok(v) = serde_json::from_str::<Value>(&line)
                && v["reason"] == REASON
                && v["routing_drop"] == "endpoint"
                && let Some(r) = v["index"]
                    .as_u64()
                    .and_then(|i| usize::try_from(i).ok())
                    .and_then(|i| self.rows.get(i))
                && r[0] == v["project"]
                && r[1] == v["name"]
                && r[2] == "claude-peer"
            {
                found.insert(r.clone());
            }
            ignore = false;
            line.clear();
        }
        Some(found)
    }
}
pub(super) fn compare(
    before: &Snapshot,
    after: &Snapshot,
    archived: &BTreeSet<Route>,
    result: &mut Value,
) -> Result<()> {
    let prior: BTreeMap<_, _> = before.rows.iter().map(|v| (identity(v), v)).collect();
    let current: BTreeSet<_> = after.rows.iter().map(identity).collect();
    let mut expected = vec![];
    let mut missing = 0;
    let mut other = 0;
    for (r, v) in &prior {
        if current.contains(r) {
            continue;
        }
        let reason = if v["cwd"].as_str().is_some_and(|s| {
            let p = Path::new(s);
            p.is_absolute()
                && match fs::metadata(p) {
                    Ok(m) => !m.is_dir(),
                    Err(e) => e.kind() == io::ErrorKind::NotFound,
                }
        }) {
            missing += 1;
            "workspace missing"
        } else if archived.contains(r) {
            REASON
        } else {
            other += 1;
            continue;
        };
        expected.push(json!({"project":r[0],"name":r[1],"reason":reason}));
    }
    let preserved = other == 0
        && current.iter().all(|r| prior.contains_key(r))
        && after.channels.len() == before.channels.len();
    let protected = |v: &Value| matches!(v["state"].as_str(), Some("pending" | "uncertain"));
    let after_ids: BTreeSet<_> = after
        .messages
        .iter()
        .filter(|m| protected(m))
        .filter_map(|m| m["id"].as_str())
        .collect();
    let counts_preserved = ["pending", "uncertain"].iter().all(|k| {
        after.counts.get(*k).copied().unwrap_or(0) >= before.counts.get(*k).copied().unwrap_or(0)
    });
    let messages = counts_preserved
        && before
            .messages
            .iter()
            .filter(|m| protected(m))
            .all(|m| m["id"].as_str().is_some_and(|id| after_ids.contains(id)));
    result["endpoint_count"] = json!(after.rows.len());
    result["channel_count"] = json!(after.channels.len());
    result["correspondence"] = json!(after.counts);
    result["routes_dropped_expected"] = json!(expected);
    result["routes_dropped_workspace_missing"] = json!(missing);
    result["routes_preserved"] = json!(preserved);
    result["protected_correspondence_preserved"] = json!(messages);
    if !preserved {
        return Err("Unexpected routing changes after restart".into());
    }
    if !messages {
        return Err("A pending or uncertain correspondence record is missing".into());
    }
    Ok(())
}
