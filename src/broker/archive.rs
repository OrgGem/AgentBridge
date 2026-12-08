use super::routes::endpoint_key;
use super::*;

impl State {
    pub(super) fn archive(&mut self, a: &Value, removed: &mut HashSet<String>) -> Result<Value> {
        self.cleanup_archived(a, removed, false)
    }
    pub(super) fn cleanup_archived(
        &mut self,
        a: &Value,
        removed: &mut HashSet<String>,
        verified: bool,
    ) -> Result<Value> {
        let expected = &a["expected_route"];
        let p = req(expected, "project")?;
        let n = req(expected, "name")?;
        if endpoint_key(&self.routes.endpoints, p, n) != Some(expected) {
            return Err("Archive route is missing or changed".into());
        }
        if !verified {
            self.require_open(expected)?;
        }
        if !pushed(expected)
            || !expected["session"].as_str().is_some_and(exact_uuid)
            || expected["cwd"].as_str().is_none_or(str::is_empty)
        {
            return Err("Archive cleanup requires a provider session UUID and workspace".into());
        }
        let mut selected = HashSet::new();
        let mut active = HashSet::new();
        let mut uncertain = HashSet::new();
        for (id, m) in self.mail.messages.iter().chain(&self.mail.compact) {
            if !(verified && a["close_retro_id"].as_str() == Some(id.as_str()))
                && ["route", "return_route"]
                    .iter()
                    .any(|k| same(&m[*k], expected, &["transport", "session", "cwd"]))
            {
                selected.insert(id.clone());
            }
            let parent = m["reply_to"].as_str();
            if m["state"] == "dispatching" || parent.is_some_and(|p| self.waiters.contains_key(p)) {
                active.insert(id.clone());
            }
            if self.waiters.contains_key(id) {
                active.insert(id.clone());
                if let Some(p) = parent {
                    active.insert(p.into());
                }
            }
            let ctl = &m["provider_retry"];
            let protected = match ctl["status"].as_str() {
                Some("reserved" | "accepted") => Some(&mut active),
                Some("uncertain") => Some(&mut uncertain),
                _ => None,
            };
            if let Some(set) = protected {
                set.insert(id.clone());
                for k in ["source_message_id", "event_id"] {
                    if let Some(s) = ctl[k].as_str() {
                        set.insert(s.into());
                    }
                }
            }
            if m["state"] == "uncertain" {
                uncertain.insert(id.clone());
            }
        }
        let active_count = selected.intersection(&active).count();
        let retained = selected
            .iter()
            .filter(|id| active.contains(*id) || uncertain.contains(*id))
            .count();
        if a["check_only"] == true {
            if active_count > 0 {
                let mut ids: Vec<_> = selected.intersection(&active).map(String::as_str).collect();
                ids.sort_unstable();
                return Err(format!(
                    "Archive cleanup blocked by an active delivery, provider continuation or wait: {}",
                    ids.join(", ")
                ));
            }
            return Ok(json!({"supported":true,"matched":selected.len(),"retained":retained}));
        }
        if a["archived"] != true {
            return Err("Archive cleanup requires confirmed provider archival".into());
        }
        removed.extend(
            selected
                .into_iter()
                .filter(|id| !active.contains(id) && !uncertain.contains(id)),
        );
        for id in removed.iter() {
            self.mail.messages.shift_remove(id);
            self.mail.compact.shift_remove(id);
        }
        self.mail
            .keys
            .retain(|_, row| row[1].as_str().is_none_or(|id| !removed.contains(id)));
        self.mail
            .receipts
            .retain(|row| row[0][2].as_str().is_none_or(|id| !removed.contains(id)));
        self.mail.snapshots.retain(|_, s| {
            s["items"].as_array().is_none_or(|items| {
                !items
                    .iter()
                    .any(|m| m["id"].as_str().is_some_and(|id| removed.contains(id)))
            })
        });
        let mut result =
            json!({"removed":removed.len(),"retained":retained,"complete":retained==0});
        if retained > 0 {
            result["active_retained"] = json!(active_count);
        }
        Ok(result)
    }
}
