//! Change the archive flag of exactly one owner-selected Claude Desktop session.
//! Swap with an intact private copy and retain both versions on a concurrent write.
use super::transcripts;
use fs2::FileExt;
use serde::de::IgnoredAny;
use serde_json::Value;
use std::{
    collections::BTreeSet,
    ffi::CString,
    fs::{self, File},
    io::{Read, Write},
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const MAX: usize = 16 * 1024 * 1024;

pub(super) struct Target {
    session: String,
    host: String,
    cwd: PathBuf,
    path: PathBuf,
    directory: PathBuf,
}

fn bytes(path: &Path) -> Result<Vec<u8>, String> {
    let f = transcripts::protected(path, false)?;
    let stat = f.metadata().map_err(|_| "Claude metadata is unreadable")?;
    if stat.nlink() != 1 || stat.len() > MAX as u64 {
        return Err("Claude metadata is linked or exceeds the size limit".into());
    }
    let mut raw = Vec::new();
    f.take(MAX as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| "Claude metadata is unreadable")?;
    if raw.len() > MAX {
        return Err("Claude metadata exceeds the size limit".into());
    }
    Ok(raw)
}

fn space(raw: &[u8], pos: &mut usize) {
    while raw.get(*pos).is_some_and(|b| b.is_ascii_whitespace()) {
        *pos += 1;
    }
}

impl Target {
    pub(super) fn find(route: &Value) -> Result<Self, String> {
        let session = route["session"]
            .as_str()
            .ok_or("Missing Claude session UUID")?;
        let directory = transcripts::desktop_root()?;
        let s = transcripts::desktop_session_at(session, &directory)?
            .ok_or("No exact Claude Desktop metadata was found for this session")?;
        if s.paths.len() != 1 || !s.has_workspace(route) {
            return Err("Claude Desktop metadata or workspace is ambiguous".into());
        }
        let target = Self {
            session: session.to_owned(),
            host: s.host,
            cwd: Path::new(route["cwd"].as_str().ok_or("Missing Claude workspace")?)
                .canonicalize()
                .map_err(|_| "Claude workspace unavailable")?,
            path: s.paths.into_iter().next().unwrap(),
            directory,
        };
        target.update(bytes(&target.path)?)?;
        Ok(target)
    }

    // Stream the top-level object so nested flags, whitespace and numeric
    // precision stay byte-for-byte unchanged, including new provider fields.
    fn update(&self, mut raw: Vec<u8>) -> Result<Option<Vec<u8>>, String> {
        let invalid = "Unrecognized Claude Desktop metadata";
        let data: Value = serde_json::from_slice(&raw).map_err(|_| invalid)?;
        if !data.is_object()
            || data["cliSessionId"] != self.session
            || data["sessionId"] != self.host
            || data["cwd"]
                .as_str()
                .and_then(|p| Path::new(p).canonicalize().ok())
                .as_ref()
                != Some(&self.cwd)
        {
            return Err("Claude Desktop metadata identity changed".into());
        }
        let mut pos = 0;
        space(&raw, &mut pos);
        if raw.get(pos) != Some(&b'{') {
            return Err(invalid.into());
        }
        pos += 1;
        let mut fields = BTreeSet::new();
        let mut flag = None;
        let close = loop {
            space(&raw, &mut pos);
            if raw.get(pos) == Some(&b'}') {
                break pos;
            }
            let mut key = serde_json::Deserializer::from_slice(&raw[pos..]).into_iter::<String>();
            let k = key.next().ok_or(invalid)?.map_err(|_| invalid)?;
            pos += key.byte_offset();
            if !fields.insert(k.clone()) {
                return Err("Duplicate Claude Desktop metadata field".into());
            }
            space(&raw, &mut pos);
            if raw.get(pos) != Some(&b':') {
                return Err(invalid.into());
            }
            pos += 1;
            space(&raw, &mut pos);
            let mut value =
                serde_json::Deserializer::from_slice(&raw[pos..]).into_iter::<IgnoredAny>();
            value.next().ok_or(invalid)?.map_err(|_| invalid)?;
            let end = pos + value.byte_offset();
            if k == "isArchived" {
                if !matches!(&raw[pos..end], b"true" | b"false") {
                    return Err(invalid.into());
                }
                flag = Some(pos..end);
            }
            pos = end;
            space(&raw, &mut pos);
            match raw.get(pos) {
                Some(b',') => pos += 1,
                Some(b'}') => break pos,
                _ => return Err(invalid.into()),
            }
        };
        if let Some(range) = flag {
            if &raw[range.clone()] == b"true" {
                return Ok(None);
            }
            raw.splice(range, b"true".iter().copied());
        } else {
            raw.splice(close..close, br#","isArchived":true"#.iter().copied());
        }
        Ok(Some(raw))
    }

    /// Verify the same registered Desktop target still owns the on-disk file.
    pub(super) fn check_host(&self, live: &Value) -> Result<(), String> {
        if live["entrypoint"] != "claude-desktop" || live["hostSessionId"] != self.host {
            return Err("Live Claude host and saved Desktop session differ".into());
        }
        Ok(())
    }

    fn exact_path(&self) -> Result<(), String> {
        let same =
            transcripts::desktop_session_at(&self.session, &self.directory)?.is_some_and(|s| {
                s.host == self.host && s.paths.len() == 1 && s.paths.contains(&self.path)
            });
        if same {
            Ok(())
        } else {
            Err("Claude Desktop metadata binding changed".into())
        }
    }
    pub(super) fn apply(&self, settle: Duration) -> Result<(), String> {
        self.exact_path()?;
        let p = &self.path;
        let original_file = transcripts::protected(p, false)?;
        original_file
            .try_lock_exclusive()
            .map_err(|_| "Claude Desktop metadata is busy")?;
        let source = original_file
            .metadata()
            .map_err(|_| "Claude metadata changed")?;
        let original = bytes(p)?;
        let proposal = self.update(original.clone())?;
        let staged = if let Some(ref next) = proposal {
            let parent = p.parent().ok_or("Claude metadata parent is missing")?;
            let mut tmp = tempfile::Builder::new()
                .prefix(".agent-bridge-archive-")
                .tempfile_in(parent)
                .map_err(|_| "Cannot stage Claude archive flag")?;
            tmp.write_all(next)
                .and_then(|_| tmp.as_file().sync_all())
                .map_err(|_| "Cannot stage Claude archive flag")?;
            let current = fs::symlink_metadata(p).map_err(|_| "Claude metadata changed")?;
            if (source.dev(), source.ino()) != (current.dev(), current.ino())
                || bytes(p)? != original
            {
                return Err("Claude metadata changed before the archive flag write".into());
            }
            fs::set_permissions(
                tmp.path(),
                fs::Permissions::from_mode(source.mode() & 0o777),
            )
            .map_err(|_| "Cannot preserve Claude metadata permissions")?;
            swap(tmp.path(), p)?;
            Some(tmp.into_temp_path())
        } else {
            None
        };

        let deadline = Instant::now() + settle;
        loop {
            if let Some(tmp) = &staged
                && (bytes(tmp).as_ref() != Ok(&original)
                    || !fs::symlink_metadata(tmp)
                        .is_ok_and(|m| m.ino() == source.ino() && m.dev() == source.dev()))
            {
                // A writer changed the old document. If our exact proposal is
                // still installed, swap the newer original back before returning.
                let restored = bytes(p).ok().as_ref() == proposal.as_ref()
                    && swap(tmp, p).is_ok()
                    && bytes(tmp).ok().as_ref() == proposal.as_ref();
                if !restored {
                    let mut recovery = staged.expect("staged original");
                    recovery.disable_cleanup(true);
                    let path = recovery.keep().map_err(
                        |_| "Concurrent Claude metadata write; inspect its private recovery copy",
                    )?;
                    return Err(format!(
                        "Concurrent Claude metadata write. Original preserved at {}",
                        path.display()
                    ));
                }
                return Err("Claude metadata changed during archive; original restored".into());
            }
            if !matches!(bytes(p).and_then(|b| self.update(b)), Ok(None)) {
                return Err("Claude Desktop did not retain the archive flag; route kept".into());
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                self.exact_path()?;
                File::open(p.parent().unwrap())
                    .and_then(|f| f.sync_all())
                    .map_err(|_| "Archive flag durability was not confirmed")?;
                return Ok(());
            }
            std::thread::sleep(left.min(Duration::from_millis(250)));
        }
    }
}

fn swap(a: &Path, b: &Path) -> Result<(), String> {
    let a = CString::new(a.as_os_str().as_bytes()).map_err(|_| "Invalid Claude metadata path")?;
    let b = CString::new(b.as_os_str().as_bytes()).map_err(|_| "Invalid Claude metadata path")?;
    #[cfg(target_os = "linux")]
    let rc = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            a.as_ptr(),
            libc::AT_FDCWD,
            b.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    #[cfg(target_os = "macos")]
    let rc = unsafe { libc::renamex_np(a.as_ptr(), b.as_ptr(), libc::RENAME_SWAP) };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let rc = -1;
    if rc != 0 {
        return Err("Atomic Claude metadata exchange unavailable; route kept".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(dir: &Path) -> (Target, String) {
        let id = uuid::Uuid::new_v4().to_string();
        let host = String::from("local_abc");
        let p = dir.join(format!("{host}.json"));
        let body = format!(
            r#"{{ "nested":{{"isArchived":false}},"unknown":1.234567890123456789012,"sessionId":"{host}","cliSessionId":"{id}","cwd":{},"isArchived" :false }}"#,
            serde_json::json!(dir)
        );
        fs::write(&p, &body).unwrap();
        (
            Target {
                session: id,
                host,
                cwd: dir.into(),
                path: p,
                directory: dir.into(),
            },
            body,
        )
    }

    #[test]
    fn exact_flag_roundtrip_preserves_other_data_and_refuses_ambiguous_files() {
        let dir = tempfile::tempdir().unwrap();
        let (t, body) = fixture(dir.path());
        t.apply(Duration::ZERO).unwrap();
        assert_eq!(
            fs::read_to_string(&t.path).unwrap(),
            body.replace(r#""isArchived" :false"#, r#""isArchived" :true"#)
        );
        assert!(
            t.update(
                body.replace(
                    r#""isArchived" :false"#,
                    r#""isArchived":true,"isArchived":false"#
                )
                .into_bytes()
            )
            .is_err()
        );
        let nested = dir.path().join("second");
        fs::create_dir(&nested).unwrap();
        fs::write(nested.join(t.path.file_name().unwrap()), &body).unwrap();
        assert!(t.apply(Duration::ZERO).is_err());
    }

    #[test]
    fn concurrent_desktop_write_leaves_newer_file_and_refuses_confirmation() {
        let dir = tempfile::tempdir().unwrap();
        let (target, body) = fixture(dir.path());
        let p = target.path.clone();
        let expect = body.replace("1.234567890123456789012", "42");
        let update = expect.clone();
        let old = body.clone();
        let editor = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(2);
            while fs::read_to_string(&p).unwrap() == old {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(5));
            }
            fs::write(p, update).unwrap();
        });
        let result = target.apply(Duration::from_millis(350));
        editor.join().unwrap();
        assert!(result.is_err());
        assert_eq!(fs::read_to_string(&target.path).unwrap(), expect);
    }
}
