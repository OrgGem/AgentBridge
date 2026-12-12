use super::*;
use rusqlite::{Connection, OpenFlags, types::ValueRef};
use std::{
    ffi::OsString,
    fs::Metadata,
    io::{BufRead, BufReader, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
};

fn trusted_dir(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .is_ok_and(|m| m.is_dir() && m.uid() == unsafe { libc::getuid() } && m.mode() & 0o022 == 0)
}
pub(super) fn absolute(path: &Path) -> Result<PathBuf, String> {
    let path = wire::expand_home(path);
    if !path.is_absolute() {
        return Err("Expected an absolute path".into());
    }
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            std::path::Component::ParentDir => {
                out.pop();
            }
            part => {
                out.push(part.as_os_str());
                match fs::canonicalize(&out) {
                    Ok(p) => out = p,
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                        ) => {}
                    Err(e) => return Err(e.to_string()),
                }
            }
        }
    }
    Ok(out)
}

pub(super) fn home() -> Result<PathBuf, String> {
    let p = env::var_os("CODEX_HOME")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| env::home_dir().map(|v| v.join(".codex")))
        .ok_or("Codex home unavailable")?;
    absolute(&p)
}

pub(super) fn store() -> Result<PathBuf, String> {
    let dir = env::var_os("CODEX_SQLITE_HOME")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or(home()?);
    Ok(absolute(&dir)?.join("state_5.sqlite"))
}

pub(super) fn uuid(id: &str) -> Result<&str, String> {
    if !Uuid::parse_str(id).is_ok_and(|u| u.to_string() == id) {
        return Err("Invalid Codex thread UUID".into());
    }
    Ok(id)
}

fn sig(m: &Metadata) -> (u64, u64, u64, i64, i64, i64, i64) {
    (
        m.dev(),
        m.ino(),
        m.len(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
    )
}
fn stamp(path: &Path) -> Result<Option<Metadata>, String> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Ok(m) if m.is_file() && m.uid() == unsafe { libc::getuid() } && m.mode() & 0o022 == 0 => {
            Ok(Some(m))
        }
        _ => Err("Codex preview source is not owned and protected".into()),
    }
}

fn append(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    PathBuf::from(name)
}

fn private_copy(source: &Path, target: &Path, deadline: Option<Instant>) -> Result<(), String> {
    let mut src = transcripts::protected(source, false)?;
    let mut dest = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(target)
        .map_err(|e| e.to_string())?;
    let size = src.metadata().map_err(|e| e.to_string())?.len();
    if deadline.is_some() && size > 512 * 1024 * 1024 {
        return Err("Codex observation exceeds state-copy budget".into());
    }
    let mut limited = (&mut src).take(size);
    let mut block = [0; 64 * 1024];
    loop {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Err("Codex observation timed out".into());
        }
        let n = limited.read(&mut block).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        dest.write_all(&block[..n]).map_err(|e| e.to_string())?;
    }
    dest.flush().map_err(|e| e.to_string())
}

pub(super) fn with_private_copy<T>(
    path: &Path,
    deadline: Option<Instant>,
    query: impl FnOnce(&Path) -> Result<T, String>,
) -> Result<T, String> {
    if !path.parent().is_some_and(trusted_dir) {
        return Err("Codex native store is not owned and protected".into());
    }
    let wal = append(path, "-wal");
    let journal = append(path, "-journal");
    for _ in 0..3 {
        let status = || {
            [path, &wal, &journal]
                .map(|p| stamp(p).map(|s| s.as_ref().map(sig)))
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
        };
        let before = status()?;
        if before[0].is_none() || before[2].is_some() {
            return Err("Codex preview source missing or rollback journal present".into());
        }
        let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
        let copy = dir.path().join("state_5.sqlite");
        private_copy(path, &copy, deadline)?;
        if before[1].is_some() {
            private_copy(&wal, &append(&copy, "-wal"), deadline)?;
        }
        if status()? == before {
            return query(&copy);
        }
    }
    Err("Codex state changed during preview; manifest not generated".into())
}

pub(super) struct Snapshot {
    pub rows: BTreeMap<String, Value>,
    pub children: BTreeMap<String, Vec<String>>,
    pub parents: BTreeMap<String, String>,
}

impl Snapshot {
    pub fn read(path: &Path, preview: bool) -> Result<Self, String> {
        if preview {
            return with_private_copy(path, None, Self::query);
        }
        if !path.parent().is_some_and(trusted_dir) {
            return Err("Codex native store is not owned and protected".into());
        }
        transcripts::protected(path, false)?;
        Self::query(path)
    }

    fn query(path: &Path) -> Result<Self, String> {
        let err =
            |_: rusqlite::Error| "Codex thread or spawn-edge metadata unavailable".to_string();
        let mut db =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(err)?;
        db.busy_timeout(Duration::from_millis(150)).map_err(err)?;
        let db = db.transaction().map_err(err)?;
        let has = |col: &str| {
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('threads') WHERE name=?1)",
                [col],
                |r| r.get::<_, bool>(0),
            )
            .map_err(err)
        };
        let activity = if has("updated_at_ms")? {
            "MAX(updated_at,COALESCE(updated_at_ms / 1000.0,updated_at))"
        } else {
            "updated_at"
        };
        let rollout = if has("rollout_path")? {
            "rollout_path"
        } else {
            "NULL"
        };
        let mut stmt = db
            .prepare(&format!(
                "SELECT id,title,cwd,{activity},archived,archived_at,{rollout} FROM threads"
            ))
            .map_err(err)?;
        let mut cursor = stmt.query([]).map_err(err)?;
        let mut rows = BTreeMap::new();
        while let Some(r) = cursor.next().map_err(err)? {
            let id: String = r.get(0).map_err(err)?;
            uuid(&id)?;
            let title: String = r.get(1).map_err(err)?;
            let cwd: String = r.get(2).map_err(err)?;
            let activity = match r.get_ref(3).map_err(err)? {
                ValueRef::Integer(i) => json!(i),
                ValueRef::Real(x) if x.is_finite() => json!(x),
                _ => return Err("Invalid Codex native thread metadata".into()),
            };
            let archived: i64 = r.get(4).map_err(err)?;
            let archived_at: Option<i64> = r.get(5).map_err(err)?;
            let rollout: Option<String> = r.get(6).map_err(err)?;
            if !Path::new(&cwd).is_absolute() || !matches!(archived, 0 | 1) {
                return Err("Invalid Codex native thread metadata".into());
            }
            if rows.insert(id.clone(),json!({"id":id,"title":title,"cwd":cwd,"activity":activity,"archived":archived==1,"archived_at":archived_at,"rollout":rollout})).is_some(){return Err("Duplicate Codex thread UUID".into());}
        }
        let mut parents = BTreeMap::new();
        let mut children = BTreeMap::<_, Vec<_>>::new();
        let mut edges = db
            .prepare("SELECT parent_thread_id,child_thread_id FROM thread_spawn_edges")
            .map_err(err)?;
        let mut cursor = edges.query([]).map_err(err)?;
        while let Some(row) = cursor.next().map_err(err)? {
            let p: String = row.get(0).map_err(err)?;
            let c: String = row.get(1).map_err(err)?;
            uuid(&p)?;
            uuid(&c)?;
            if parents.insert(c.clone(), p.clone()).is_some() {
                return Err("Ambiguous Codex spawn parent".into());
            }
            children.entry(p).or_default().push(c);
        }
        Ok(Self {
            rows,
            parents,
            children,
        })
    }

    pub fn descendants(&self, id: &str) -> Result<BTreeSet<String>, String> {
        let mut seen = BTreeSet::new();
        let mut stack = vec![id.to_owned()];
        while let Some(s) = stack.pop() {
            if !seen.insert(s.clone()) {
                return Err("Cycle in Codex spawn edges".into());
            }
            if let Some(kids) = self.children.get(&s) {
                stack.extend(kids.iter().cloned());
            }
        }
        seen.remove(id);
        Ok(seen)
    }

    pub fn root_reason(&self, row: &Value) -> Result<Option<&'static str>, String> {
        let p = Path::new(text(row, "cwd")?);
        match p.metadata() {
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(Some("missing_cwd"));
            }
            Err(e) => return Err(e.to_string()),
            _ => {}
        }
        let mut seen = BTreeSet::new();
        let mut next = text(row, "id")?;
        while let Some(parent) = self.parents.get(next) {
            if !seen.insert(next) {
                return Err("Cycle in Codex spawn edges".into());
            }
            if self.rows.get(parent).is_some_and(|r| r["archived"] == true) {
                return Ok(Some("archived_parent"));
            }
            next = parent;
        }
        Ok(None)
    }

    pub fn proof(&self, id: &str) -> Result<Value, String> {
        let row = self.rows.get(id).ok_or("missing_thread")?;
        if row["archived"] != true {
            return Err("archive_bit_unset".into());
        }
        let path = Path::new(row["rollout"].as_str().ok_or("rollout_missing")?);
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or("rollout_location_differs")?;
        let archived = home()?.join("archived_sessions");
        if !path.is_absolute()
            || path.extension().and_then(|s| s.to_str()) != Some("jsonl")
            || absolute(path.parent().ok_or("rollout_location_differs")?)? != archived
            || !trusted_dir(&archived)
        {
            return Err("rollout_location_differs".into());
        }
        let path = archived.join(name);
        let plain = stamp(&path)?;
        let (source_path, format, stamp_before) = if let Some(m) = plain {
            (path.clone(), "jsonl", m)
        } else {
            let compressed = append(&path, ".zst");
            if !name.starts_with("rollout-") || !name.ends_with(&format!("-{id}.jsonl")) {
                return Err("rollout_identity_differs".into());
            }
            let m = stamp(&compressed)?.ok_or("rollout_missing")?;
            (compressed, "zstd", m)
        };
        let file = transcripts::protected(&source_path, false)?;
        if sig(&file.metadata().map_err(|_| "rollout_changed")?) != sig(&stamp_before) {
            return Err("rollout_changed".into());
        }
        const PREFIX: u64 = 1024 * 1024;
        let input: Box<dyn Read> = if format == "zstd" {
            let mut decoder = zstd::stream::read::Decoder::new(file.take(PREFIX))
                .map_err(|_| "rollout_zstd_invalid")?;
            decoder
                .window_log_max(23)
                .map_err(|_| "rollout_zstd_invalid")?;
            Box::new(decoder)
        } else {
            Box::new(file)
        };
        let mut line = Vec::new();
        BufReader::new(input)
            .take(PREFIX + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| "rollout_record_invalid")?;
        if line.len() > PREFIX as usize || !line.ends_with(b"\n") {
            return Err("rollout_record_invalid".into());
        }
        let meta: Value = serde_json::from_slice(&line).map_err(|_| "rollout_record_invalid")?;
        if meta["type"] != "session_meta"
            || meta["payload"]["id"] != id
            || meta["payload"].get("cwd").is_some_and(|c| c != &row["cwd"])
        {
            return Err("rollout_identity_differs".into());
        }
        if stamp(&source_path)?.as_ref().map(sig) != Some(sig(&stamp_before))
            || (format == "zstd" && stamp(&path)?.is_some())
        {
            return Err("rollout_changed".into());
        }
        Ok(json!({"verified":true,"rollout_format":format,"identity":"session_meta"}))
    }
}

/// Read an exact rollout for the broker's turn-error observer. An observation
/// never runs a provider command, writes native state or accepts peer-supplied text.
pub(crate) fn read_bound_rollout(route: &Value) -> Result<Vec<u8>, String> {
    const LIMIT: usize = 64 * 1024 * 1024;
    const LINE_LIMIT: usize = 8 * 1024 * 1024;
    let deadline = Instant::now() + Duration::from_secs(3);
    if route["transport"] != "codex" {
        return Err("rollout_identity_differs".into());
    }
    let sid = uuid(text(route, "session")?)?;
    let cwd = absolute(Path::new(text(route, "cwd")?))?;
    let db = store()?;
    let binding = || {
        with_private_copy(&db, Some(deadline), |path| {
            let err = |_: rusqlite::Error| "rollout_binding_unavailable".to_string();
            let conn =
                Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(err)?;
            let mut stmt = conn
                .prepare("SELECT cwd,archived,rollout_path FROM threads WHERE id=?1 LIMIT 2")
                .map_err(err)?;
            let mut rows = stmt.query([sid]).map_err(err)?;
            let row = rows
                .next()
                .map_err(err)?
                .ok_or("rollout_binding_unavailable")?;
            let current: String = row.get(0).map_err(err)?;
            let archived: i64 = row.get(1).map_err(err)?;
            let stored: String = row.get(2).map_err(err)?;
            if absolute(Path::new(&current))? != cwd
                || !matches!(archived, 0 | 1)
                || rows.next().map_err(err)?.is_some()
            {
                return Err("rollout_identity_differs".into());
            }
            Ok((current, archived == 1, PathBuf::from(stored)))
        })
    };
    let before = binding()?;
    let (bound_cwd, archived, recorded) = &before;
    let base = home()?.join(if *archived {
        "archived_sessions"
    } else {
        "sessions"
    });
    let parent = recorded.parent().ok_or("rollout_location_differs")?;
    let parent = absolute(parent)?;
    if !parent.starts_with(&base) || (*archived && parent != base) {
        return Err("rollout_location_differs".into());
    }
    // Each directory below the profile root must be controlled by this user.
    for directory in parent.ancestors().take_while(|p| p.starts_with(&base)) {
        if !trusted_dir(directory) {
            return Err("rollout_unprotected".into());
        }
    }
    let mut path = parent.join(recorded.file_name().ok_or("rollout_location_differs")?);
    let compressed_binding = path.extension().is_some_and(|s| s == "zst");
    if compressed_binding {
        path.set_extension("");
    }
    if path.extension().is_none_or(|ext| ext != "jsonl") {
        return Err("rollout_location_differs".into());
    }
    let plain = stamp(&path)?;
    let compressed = plain.is_none() && *archived;
    if compressed_binding && !compressed {
        return Err("rollout_location_differs".into());
    }
    let (opened, initial) = if compressed {
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or("rollout_identity_differs")?;
        if !name.starts_with("rollout-") || !name.ends_with(&format!("-{sid}.jsonl")) {
            return Err("rollout_identity_differs".into());
        }
        let zst = append(&path, ".zst");
        let m = stamp(&zst)?.ok_or("rollout_missing")?;
        (zst, m)
    } else {
        (path.clone(), plain.ok_or("rollout_missing")?)
    };
    let mut f = transcripts::protected(&opened, false)?;
    let signature = sig(&initial);
    if initial.len() > LIMIT as u64
        || sig(&f.metadata().map_err(|_| "rollout_changed")?) != signature
    {
        return Err("rollout_observation_budget".into());
    }
    let mut input: Box<dyn Read> = if compressed {
        let mut decoder =
            zstd::stream::read::Decoder::new(&mut f).map_err(|_| "rollout_zstd_invalid")?;
        decoder
            .window_log_max(26)
            .map_err(|_| "rollout_zstd_invalid")?;
        Box::new(decoder)
    } else {
        Box::new(&mut f)
    };
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 64 * 1024];
    while Instant::now() < deadline {
        let n = input
            .read(&mut chunk)
            .map_err(|_| "rollout_record_invalid")?;
        if n == 0 {
            break;
        }
        if bytes.len() + n > LIMIT {
            return Err("rollout_observation_budget".into());
        }
        bytes.extend_from_slice(&chunk[..n]);
    }
    drop(input);
    if Instant::now() >= deadline {
        return Err("rollout_observation_budget".into());
    }
    if !bytes.ends_with(b"\n") {
        return Err("rollout_record_incomplete".into());
    }
    let mut lines = bytes.split_inclusive(|x| *x == b'\n');
    let first = lines.next().ok_or("rollout_record_invalid")?;
    if first.len() > 1024 * 1024 || lines.any(|l| l.len() > LINE_LIMIT) {
        return Err("rollout_record_too_large".into());
    }
    let meta: Value = serde_json::from_slice(first).map_err(|_| "rollout_record_invalid")?;
    if meta["type"] != "session_meta"
        || meta["payload"]["id"] != sid
        || meta["payload"]["cwd"] != bound_cwd.as_str()
    {
        return Err("rollout_identity_differs".into());
    }
    if stamp(&opened)?.as_ref().map(sig) != Some(signature)
        || sig(&f.metadata().map_err(|_| "rollout_changed")?) != signature
        || (compressed && stamp(&path)?.is_some())
        || absolute(&opened)? != opened
        || binding()? != before
    {
        return Err("rollout_binding_changed".into());
    }
    if Instant::now() >= deadline {
        return Err("rollout_observation_budget".into());
    }
    Ok(bytes)
}
