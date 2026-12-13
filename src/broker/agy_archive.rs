//! Keep a single conversation stable while the CLI contacts the local App.
//! Reservations are volatile, bounded and expire if the client disappears.
use super::*;
use std::time::Duration;

impl State {
    pub(super) fn agy_archive_guard(&mut self, op: &str, a: &Value) -> Result<Value> {
        let sid = req(a, "session")?;
        if !exact_uuid(sid) {
            return Err("Invalid Antigravity session UUID".into());
        }
        let now = Instant::now();
        self.agy_archives.retain(|_, (_, until)| *until > now);
        if op != "agy-archive-reserve" {
            if !self
                .agy_archives
                .get(sid)
                .is_some_and(|(token, _)| a["reservation"] == *token)
            {
                return Err("Antigravity archive reservation expired or changed".into());
            }
            if op == "agy-archive-release" {
                self.agy_archives.remove(sid);
                return Ok(json!({"released":true}));
            }
        }
        if let Some(dir) = a["state_dir"].as_str()
            && self.directory.canonicalize().ok().as_deref() != Some(Path::new(dir))
        {
            return Err("Routing snapshot could not be read: check --state-dir".into());
        }
        checkpoint::confirm_routes(&self.directory, &self.routes)
            .map_err(|e| format!("Routing snapshot could not be read: {e}"))?;
        if op == "agy-archive-check" {
            return Ok(json!({"reserved":true}));
        }
        if self.agy_archives.contains_key(sid) || self.agy_archives.len() >= 256 {
            return Err("Antigravity archive already reserved or at capacity".into());
        }
        let expected = &a["expected_route"];
        let matches = |r: &Value| r["transport"] == "agy" && r["session"] == sid;
        if self
            .routes
            .channels
            .iter()
            .any(|c| c["active"] == true && matches(&c["route"]))
        {
            return Err(
                "Antigravity session owns an active channel. Close or hand it off first.".into(),
            );
        }
        for r in self.routes.endpoints.iter().filter(|r| matches(r)) {
            if r != expected {
                let (name, project) = (req(r, "name")?, req(r, "project")?);
                return Err(format!(
                    "Antigravity session is registered as route '{name}' in project '{project}'. Remove aliases or use close {name} --project {project} --archive"
                ));
            }
        }
        if !expected.is_null() {
            if !matches(expected) {
                return Err("Archive route does not match this Antigravity session".into());
            }
            self.archive(
                &json!({"expected_route":expected,"check_only":true}),
                &mut HashSet::new(),
            )?;
        }
        let seconds = a["timeout"]
            .as_u64()
            .filter(|n| (1..=600).contains(n))
            .ok_or("Invalid archive timeout")?;
        let token = uuid();
        self.agy_archives.insert(
            sid.to_owned(),
            (token.clone(), now + Duration::from_secs(seconds + 10)),
        );
        Ok(json!({"reservation":token,"session":sid}))
    }
}
