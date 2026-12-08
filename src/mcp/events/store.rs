use super::{EventError, backend};
use serde_json::Value;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

const LIMIT: u64 = 1024 * 1024;
fn failed() -> EventError {
    EventError::new(-32603, "storage_failed")
}
pub(super) fn private(meta: &fs::Metadata) -> bool {
    meta.is_file() && meta.uid() == unsafe { libc::getuid() } && meta.mode() & 0o7777 == 0o600
}
pub(super) fn directory(root: &Path) -> io::Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(root)?;
    let m = f.metadata()?;
    if m.uid() != unsafe { libc::getuid() } || m.mode() & 0o7777 != 0o700 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "Private directory required",
        ));
    }
    Ok(f)
}
fn only(val: &Value, keys: &[&str]) -> bool {
    val.as_object()
        .is_some_and(|o| o.keys().all(|k| keys.contains(&k.as_str())))
}
fn hexdigest(s: &Value) -> bool {
    s.as_str().is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f'))
    })
}
fn validate(doc: &Value) -> Result<(), EventError> {
    let refs = doc["retired_keys"].as_array();
    if !only(
        doc,
        &[
            "binding",
            "policy",
            "subscriptions",
            "retired_keys",
            "last_lease_expired_at",
        ],
    ) || !hexdigest(&doc["binding"])
        || !hexdigest(&doc["policy"])
        || (doc.get("retired_keys").is_some() && refs.is_none())
        || refs.is_some_and(|a| a.iter().any(|v| !v.as_str().is_some_and(backend::key_ref)))
    {
        return Err(failed());
    }
    if !doc["last_lease_expired_at"].is_null()
        && !doc["last_lease_expired_at"].as_str().is_some_and(|s| {
            s.len() <= 40 && s.ends_with('Z') && chrono::DateTime::parse_from_rfc3339(s).is_ok()
        })
    {
        return Err(failed());
    }
    let subs = doc["subscriptions"].as_object().ok_or_else(failed)?;
    if subs.len() > 64 {
        return Err(EventError::new(-32603, "subscription_capacity"));
    }
    for (id, s) in subs {
        if !only(
            s,
            &[
                "name",
                "arguments",
                "url",
                "expires",
                "key_ref",
                "since",
                "previous_key_ref",
                "rotation_until",
            ],
        ) || s["name"] != "bridge.inbox.message.created"
            || !only(&s["arguments"], &["agent_session_id"])
            || !s["expires"].is_number()
            || !s["since"].is_number()
            || !s["url"]
                .as_str()
                .is_some_and(|u| backend::valid_url(u).is_ok())
            || s.get("rotation_until").is_some_and(|v| !v.is_number())
            || s.get("previous_key_ref").is_some() != s.get("rotation_until").is_some()
        {
            return Err(failed());
        }
        if let Some(slot) = s["arguments"].get("agent_session_id")
            && !slot.as_str().is_some_and(|s| {
                (s.starts_with("as_") || s.starts_with("ar_"))
                    && s.len() <= 128
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            })
        {
            return Err(failed());
        }
        let bound = |v: &Value| {
            v.as_str().is_some_and(|r| {
                backend::key_ref(r) && r.rsplit_once('_').is_some_and(|(base, _)| base == id)
            })
        };
        if !bound(&s["key_ref"]) || s.get("previous_key_ref").is_some_and(|v| !bound(v)) {
            return Err(failed());
        }
    }
    Ok(())
}
pub(super) fn load(root: &Path) -> Result<Option<Value>, EventError> {
    directory(root).map_err(|_| failed())?;
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(root.join("events.json"))
    {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(failed()),
    };
    let m = file.metadata().map_err(|_| failed())?;
    if !private(&m) || m.len() > LIMIT {
        return Err(failed());
    }
    let mut bytes = vec![];
    file.take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| failed())?;
    if bytes.len() as u64 > LIMIT {
        return Err(failed());
    }
    let doc = serde_json::from_slice(&bytes).map_err(|_| failed())?;
    validate(&doc)?;
    Ok(Some(doc))
}
pub(super) fn save(root: &Path, doc: &Value) -> Result<(), EventError> {
    validate(doc)?;
    let dir = directory(root).map_err(|_| failed())?;
    let path = root.join("events.json");
    match fs::symlink_metadata(&path) {
        Ok(m) if !private(&m) => return Err(failed()),
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(failed()),
        _ => (),
    }
    let mut v = doc.clone();
    v.sort_all_objects();
    let bytes = serde_json::to_vec(&v).map_err(|_| failed())?;
    if bytes.len() as u64 > LIMIT {
        return Err(EventError::new(-32603, "subscription_capacity"));
    }
    let mut tmp = tempfile::NamedTempFile::new_in(root).map_err(|_| failed())?;
    tmp.write_all(&bytes)
        .and_then(|()| tmp.as_file().sync_all())
        .map_err(|_| failed())?;
    tmp.persist(path).map_err(|_| failed())?;
    dir.sync_all().map_err(|_| failed())
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;
    #[test]
    fn events_metadata_is_private_and_rejects_unexpected_persistent_fields() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        let mut doc = json!({"binding":"a".repeat(64),"policy":"b".repeat(64),"subscriptions":{},"retired_keys":[]});
        assert!(save(root, &doc).is_ok());
        assert_eq!(load(root).ok().unwrap().unwrap(), doc);
        doc["secret"] = json!("not-for-disk");
        assert!(save(root, &doc).is_err());
        let metadata = root.join("events.json");
        assert!(
            !fs::read_to_string(&metadata)
                .unwrap()
                .contains("not-for-disk")
        );
        assert_eq!(fs::metadata(&metadata).unwrap().mode() & 0o777, 0o600);
        fs::set_permissions(metadata, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(load(root).is_err());
    }
}
