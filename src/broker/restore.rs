use super::*;
use std::fs;
use std::io::ErrorKind;
use std::path::Component;

// A canonical registration may outlive a checkout. Resolve only a genuinely
// missing suffix; a dangling or replacement symlink cannot stand in for it.
fn workspace(path: &Path) -> Result<(PathBuf, bool)> {
    match path.canonicalize() {
        Ok(p) if p.is_dir() => return Ok((p, false)),
        Ok(_) => return Err("workspace is not a directory".into()),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(_) => return Err("workspace unavailable".into()),
    };
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("workspace unavailable".into());
    }
    for prefix in path.ancestors() {
        match fs::symlink_metadata(prefix) {
            Ok(_) => {
                let dir = prefix.canonicalize().map_err(|_| "workspace unavailable")?;
                if !dir.is_dir() {
                    return Err("workspace unavailable".into());
                }
                return Ok((
                    dir.join(
                        path.strip_prefix(prefix)
                            .map_err(|_| "workspace unavailable")?,
                    ),
                    true,
                ));
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(_) => return Err("workspace unavailable".into()),
        }
    }
    Err("workspace unavailable".into())
}
pub(super) fn verify(r: &Value) -> Result<Option<&'static str>> {
    let saved = Path::new(req(r, "cwd")?);
    let (cwd, missing) = workspace(saved)?;
    let transport = req(r, "transport")?;
    if missing && (transport != "codex" || cwd != saved) {
        return Err("workspace unavailable".into());
    }
    if matches!(transport, "realtime" | "claude") {
        return Ok(None);
    }
    let sid = req(r, "session")?;
    if transport == "claude-peer" {
        let actual = match crate::adapters::claude_peer_session(sid) {
            Ok(live) => Some(PathBuf::from(req(&live, "cwd")?)),
            Err(_) => {
                if crate::adapters::claude_live_records()
                    .unwrap_or_default()
                    .iter()
                    .any(|r| r["sessionId"] == sid)
                {
                    return Err("Peer socket unavailable".into());
                }
                let parked = crate::cli::saved_claude_peer_cwd(sid)
                    .map_err(|_| "Claude Desktop session metadata unavailable")?;
                return match parked {
                    Some(p) if p.canonicalize().is_ok_and(|dir| dir == cwd) => Ok(Some(
                        "Claude session not live; saved Desktop session retained for wake",
                    )),
                    Some(_) => Err("session workspace differs".into()),
                    None => Err("Claude session not live and no saved Desktop session".into()),
                };
            }
        };
        if actual.is_none_or(|p| p.canonicalize().map_or(true, |d| d != cwd)) {
            return Err("session workspace differs".into());
        }
        return Ok(None);
    }
    let unverified = |reason: &'static str| -> Result<Option<&'static str>> {
        if missing {
            Err(format!("workspace unavailable ({reason})"))
        } else {
            Ok(Some(reason))
        }
    };
    let observation = crate::sessions::inspect(transport, sid, r["executable"].as_str(), "auto");
    let item = match observation {
        Ok(v) => v,
        Err(_) => {
            return unverified(if transport == "codex" {
                "Codex metadata unavailable; saved identity retained unverified"
            } else {
                "Antigravity metadata unavailable; saved identity retained unverified"
            });
        }
    };
    let item = &item["session"];
    let found = item["id"].as_str().filter(|id| exact_uuid(id));
    let path = item["cwd"]
        .as_str()
        .map(Path::new)
        .filter(|p| p.is_absolute());
    let (Some(found), Some(path)) = (found, path) else {
        return unverified(if transport == "codex" {
            "Codex metadata incomplete; saved identity retained unverified"
        } else {
            "Antigravity metadata incomplete; saved identity retained unverified"
        });
    };
    if found != sid {
        return Err("session UUID differs".into());
    }
    let Ok((actual, _)) = workspace(path) else {
        return unverified("session workspace unavailable; saved identity retained unverified");
    };
    if actual != cwd {
        return Err("session workspace differs".into());
    }
    Ok(None)
}
