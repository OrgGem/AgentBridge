use super::correspondence::fingerprint;
use super::*;
use crate::admin::retention::{compact_message, plan};

pub(crate) fn offline_retention(dir: &Path, max: usize) -> Result<Value> {
    if !(1..=2048).contains(&max) {
        return Err("TTL active-message limit must be 1..2048".into());
    }
    checkpoint::secure_directory(dir)?;
    let (mail, version) =
        checkpoint::read_mail(dir, max)?.ok_or("Correspondence checkpoint missing")?;
    let result = plan(
        &mail.messages.into_values().collect::<Vec<_>>(),
        &mail.compact.into_values().collect::<Vec<_>>(),
        &HashSet::new(),
        seconds(),
        max,
        None,
    )?;
    let mut counts = result["counts"].clone();
    counts["dry_run"] = json!(true);
    counts["live_waiters_visible"] = json!(false);
    counts["counts_are_upper_bound"] = json!(true);
    counts["checkpoint_version"] = json!(version);
    Ok(counts)
}
impl State {
    fn retention_plan(&self, parent: Option<&str>) -> Result<Value> {
        plan(
            &self.mail.messages.values().cloned().collect::<Vec<_>>(),
            &self.mail.compact.values().cloned().collect::<Vec<_>>(),
            &self
                .waiters
                .iter()
                .filter(|(_, n)| **n > 0)
                .map(|(s, _)| s.clone())
                .collect(),
            seconds(),
            self.max,
            parent,
        )
    }
    pub(super) fn plan_counts(&self) -> Result<Value> {
        let mut counts = self.retention_plan(None)?["counts"].clone();
        counts["live_waiters_visible"] = json!(true);
        counts["dry_run"] = json!(true);
        counts["active_waits"] = json!(self.waiters.values().sum::<usize>());
        counts["retention_prepare_enabled"] = json!(self.prepare);
        counts["retention_ttl_enabled"] = json!(self.ttl);
        counts["retention_mode"] = json!(if self.ttl {
            "ttl"
        } else if self.prepare {
            "prepare"
        } else {
            "legacy"
        });
        Ok(counts)
    }
    pub(super) fn sweep(&mut self, parent: Option<&str>) -> Result<bool> {
        if !self.prepare && !self.ttl {
            return Ok(false);
        }
        let p = self.retention_plan(parent)?;
        let mut changed = false;
        for (id, t) in p["adopt"].as_object().ok_or("Invalid retention plan")? {
            self.message_mut(id)?["retention_adopted_at"] = t.clone();
            changed = true;
        }
        if !self.ttl {
            return Ok(changed);
        }
        let current = seconds();
        let mut compacted = HashSet::new();
        for field in ["remove", "drop", "compact"] {
            for v in p[field].as_array().ok_or("Invalid retention plan")? {
                let id = v.as_str().ok_or("Invalid retention plan")?;
                match field {
                    "drop" => {
                        self.mail.compact.shift_remove(id);
                    }
                    "remove" => {
                        self.mail.messages.shift_remove(id);
                    }
                    _ => {
                        let m = self.mail.messages.shift_remove(id).ok_or(NO_MESSAGE)?;
                        let anchor = p["anchors"][id]
                            .as_f64()
                            .ok_or("Missing compaction anchor")?;
                        self.mail
                            .compact
                            .insert(id.into(), compact_message(&m, current, anchor)?);
                        compacted.insert(id.to_owned());
                    }
                }
                changed = true;
            }
        }
        if changed {
            self.mail.keys.retain(|_, entry| {
                let Some(mid) = entry[1].as_str().map(str::to_owned) else {
                    return false;
                };
                if compacted.contains(&mid) {
                    entry[0] = json!({"fingerprint":fingerprint(&entry[0])});
                }
                self.mail.messages.contains_key(&mid) || self.mail.compact.contains_key(&mid)
            });
        }
        Ok(changed)
    }
    pub(super) fn make_room(&mut self, parent: Option<&str>) -> Result<()> {
        if self.ttl || self.prepare {
            self.sweep(parent)?;
        }
        if self.ttl && self.mail.messages.len() >= self.max {
            return Err("Active-message limit reached: TTL or protected work prevents safe cleanup; inspect retention --live; no messages evicted before TTL".into());
        }
        self.trim_legacy(self.max - 1, parent, false)?;
        Ok(())
    }
    pub(super) fn trim_legacy(
        &mut self,
        target: usize,
        parent: Option<&str>,
        restoring: bool,
    ) -> Result<Vec<Value>> {
        let mut lost = Vec::new();
        while self.mail.messages.len() > target {
            let parents: HashSet<_> = if restoring {
                self.mail
                    .messages
                    .values()
                    .filter_map(|m| m["reply_to"].as_str())
                    .collect()
            } else {
                HashSet::new()
            };
            let evict = self.mail.messages.iter().find_map(|(id, m)| {
                let held = m["reply_to"]
                    .as_str()
                    .and_then(|p| {
                        self.mail
                            .messages
                            .get(p)
                            .map(|r| !terminal(r) || self.waiters.contains_key(p))
                    })
                    .unwrap_or(false);
                (!parents.contains(id.as_str())
                    && Some(id.as_str()) != parent
                    && !self.waiters.contains_key(id)
                    && terminal(m)
                    && !held
                    && (m["provider_retry"].is_null()
                        || m["provider_retry"]["status"] == "recovered"))
                    .then(|| id.clone())
            });
            let Some(evict) = evict else {
                if restoring {
                    break;
                }
                return Err(CAPACITY.into());
            };
            if let Some(m) = self.mail.messages.shift_remove(&evict)
                && restoring
            {
                lost.push(select(&m, &["id", "sender", "recipient", "created"]));
            }
            self.mail.keys.retain(|_, row| row[1] != evict);
        }
        Ok(lost)
    }
}
