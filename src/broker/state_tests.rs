use super::*;
use std::fs::{self, Permissions};
use std::os::unix::fs::PermissionsExt;

fn directory() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), Permissions::from_mode(0o700)).unwrap();
    dir
}
fn register(s: &mut State, path: &Path, name: &str) {
    s.action(
        &json!({"op":"register","project":"demo","name":name,"cwd":path,"transport":"realtime"}),
    )
    .unwrap();
}
fn send() -> Value {
    json!({"op":"send","project":"demo","sender":"first","recipient":"second","key":"one","body":"question"})
}

#[test]
fn failed_commit_publishes_nothing_and_leaves_an_idempotent_retry() {
    let dir = directory();
    let mut s = State::load(dir.path(), 5, false, false).unwrap();
    for n in ["first", "second"] {
        register(&mut s, dir.path(), n);
    }
    // Force the final rename to fail while the old valid payload is kept elsewhere.
    let payload = dir.path().join("correspondence.json");
    let saved = dir.path().join("saved");
    fs::rename(&payload, &saved).unwrap();
    fs::create_dir(&payload).unwrap();
    let bytes = s.checkpoint_bytes;
    s.checkpoint_last = None;
    s.checkpoint_max = 0.;
    assert!(s.action(&send()).is_err());
    assert_eq!(s.checkpoint_bytes, bytes);
    assert!(s.checkpoint_last.unwrap() > 0.);
    assert_eq!(s.checkpoint_last, Some(s.checkpoint_max));
    assert!(s.events.is_empty());
    assert!(s.mail.messages.is_empty());
    assert!(s.mail.keys.is_empty());
    fs::remove_dir(&payload).unwrap();
    fs::rename(saved, payload).unwrap();
    let first = s.action(&send()).unwrap();
    let again = s.action(&send()).unwrap();
    assert_eq!(first, again);
    assert_eq!(s.sequence, 1);
}
#[test]
fn restore_preserves_pins_dedup_and_blocks_repeat_after_ambiguous_dispatch() {
    let dir = directory();
    let mut s = State::load(dir.path(), 8, false, false).unwrap();
    for n in ["first", "second", "replacement"] {
        register(&mut s, dir.path(), n);
    }
    let bind = json!({"op":"channel-bind","project":"demo","name":"work","owner":"second","description":"Work"});
    s.action(&bind).unwrap();
    let mut req = send();
    remove(&mut req, "recipient");
    req["channel"] = json!("work");
    let sent = s.action(&req).unwrap();
    s.action(&json!({"op":"claim-guarded","id":sent["id"],"admit_until":crate::wire::monotonic().unwrap()+4.0,"claim_token":uuid()})).unwrap();
    drop(s);
    let mut s = State::load(dir.path(), 8, false, false).unwrap();
    let old = s.action(&req).unwrap();
    assert_eq!(sent["id"], old["id"]);
    assert_eq!(old["state"], "uncertain");
    assert!(s.action(&json!({"op":"claim","id":old["id"]})).is_err());
    s.action(&json!({"op":"channel-bind","project":"demo","name":"work","owner":"replacement","description":"New","expect_generation":1})).unwrap();
    let reply = s
        .action(&json!({"op":"reply","id":sent["id"],"key":"answer","body":"ok"}))
        .unwrap();
    assert_eq!(reply["return_route"], sent["route"]);
    assert_eq!(reply["route"], sent["return_route"]);
    let disk = fs::read_to_string(dir.path().join("correspondence.json")).unwrap();
    assert!(!disk.contains("dispatch_claim"));
}
#[test]
fn reject_unsafe_or_future_checkpoints_without_overwriting() {
    let dir = directory();
    let path = dir.path().join("correspondence.json");
    let raw = br#"{"version":17}"#;
    fs::write(&path, raw).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o644)).unwrap();
    assert!(State::load(dir.path(), 8, false, false).is_err());
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    assert!(State::load(dir.path(), 8, false, false).is_err());
    assert_eq!(fs::read(path).unwrap(), raw);
}

#[test]
fn new_automatic_delivery_requires_both_original_routes_and_consumes_attempt() {
    let dir = directory();
    let mut s = State::load(dir.path(), 10, false, false).unwrap();
    register(&mut s, dir.path(), "first");
    let registration = json!({"op":"register","project":"demo","name":"second","transport":"codex","session":uuid(),"cwd":dir.path(),"executable":dir.path().join("missing-provider")});
    s.action(&registration).unwrap();
    let sent = s.action(&send()).unwrap();
    let mid = sent["id"].as_str().unwrap();
    assert!(s.auto_candidate(false).is_none());
    s.message_mut(mid).unwrap()["created"] =
        json!((Utc::now() - chrono::Duration::minutes(2)).to_rfc3339());
    assert_eq!(s.auto_candidate(false).unwrap()["id"], mid);
    s.action(&json!({"op":"unregister","project":"demo","name":"first"}))
        .unwrap();
    assert!(s.auto_candidate(false).is_none());
    assert!(
        s.action(
            &json!({"op":"claim","id":mid,"guarded":true,"auto_delivery_instance":s.instance})
        )
        .is_err()
    );
    register(&mut s, dir.path(), "first");
    let claim = s
        .action(&json!({"op":"claim","id":mid,"guarded":true,"auto_delivery_instance":s.instance}))
        .unwrap();
    assert!(s.auto_candidate(false).is_none());
    s.action(&json!({"op":"finish","id":mid,"state":"pending","event":"push_failed","note":"receiver unavailable","expect_dispatch_claim":claim["dispatch_claim"]})).unwrap();
    assert!(s.auto_candidate(false).is_none());
}
#[test]
fn native_failure_reservations_refuse_intervening_input_and_survive_restart() {
    let dir = directory();
    let mut s = State::load(dir.path(), 10, false, false).unwrap();
    register(&mut s, dir.path(), "first");
    let route=s.action(&json!({"op":"register","project":"demo","name":"second","transport":"codex","session":uuid(),"cwd":dir.path(),"executable":dir.path().join("missing-provider")})).unwrap();
    let sent = s.action(&send()).unwrap();
    let id = sent["id"].clone();
    s.action(&json!({"op":"resolve","id":id,"state":"submitted","note":"received by desktop"}))
        .unwrap();
    let report = json!({"op":"provider-failure","expected_route":route,"source_message_id":id,"failure":{"kind":"internalServerError","turn_id":"turn-1","failed_at":null}});
    let notice = s.action(&report).unwrap();
    let n = notice["id"].clone();
    assert_eq!(s.action(&report).unwrap()["id"], n);
    let fingerprint = "a".repeat(64);
    let armed=s.action(&json!({"op":"provider-retry","id":n,"action":"arm","at":10,"backoff":[3],"cap":1,"fingerprint":fingerprint})).unwrap();
    assert_eq!(armed["provider_retry"]["next_at"], 13.0);
    let reserve =
        json!({"op":"provider-retry","id":n,"action":"reserve","at":13,"fingerprint":fingerprint});
    let reserved = s.action(&reserve).unwrap();
    assert_eq!(reserved["provider_retry"]["status"], "reserved");
    assert!(s.action(&reserve).is_err());
    drop(s);
    let mut s = State::load(dir.path(), 10, false, false).unwrap();
    assert!(s.action(&reserve).is_err());
    assert_eq!(
        s.message(n.as_str().unwrap()).unwrap()["provider_retry"]["status"],
        "reserved"
    );
}

#[test]
fn pinned_send_requires_current_named_recipient_even_on_idempotent_replay() {
    let dir = directory();
    let mut state = State::load(dir.path(), 5, false, false).unwrap();
    for runner in ["first", "second"] {
        register(&mut state, dir.path(), runner);
    }
    let mut request = send();
    let pin = state.route("demo", Some("second"), None).unwrap();
    request["op"] = json!("send-if-current");
    request["expected_recipient"] = pin;
    let sent = state.action(&request).unwrap();
    assert_eq!(state.action(&request).unwrap()["id"], sent["id"]);
    state
        .action(&json!({"op":"unregister","project":"demo","name":"second"}))
        .unwrap();
    assert!(state.action(&request).is_err());
    assert_eq!(state.mail.messages.len(), 1);
}

#[test]
fn terminal_error_requires_exact_delivery_and_sanitizes_diagnostics_before_publish() {
    let dir = directory();
    let mut s = State::load(dir.path(), 10, false, false).unwrap();
    register(&mut s, dir.path(), "first");
    let route=s.action(&json!({"op":"register","project":"demo","name":"second","transport":"codex","session":uuid(),"cwd":dir.path(),"executable":dir.path().join("missing-provider")})).unwrap();
    let m = s.action(&send()).unwrap();
    let mid = m["id"].clone();
    s.action(&json!({"op":"claim","id":mid})).unwrap();
    s.action(&json!({"op":"finish","id":mid,"state":"submitted","event":"pushed","codex_turn_id":"one","note":"Codex active tool output accepted by turn one"})).unwrap();
    let failure = json!({"type":"event_msg","timestamp":now(),"payload":{"type":"task_complete","turn_id":"one","error":{"codex_error_info":"internal_server_error","message":"private provider diagnostic"}}});
    let line = format!("{failure}\n");
    let parse = || turn_errors::scan(line.as_bytes(), route["session"].as_str().unwrap()).unwrap();
    let epoch = s.route_epoch;
    assert!(
        s.observe_scan(&route, epoch + 1, parse())
            .unwrap()
            .is_none()
    );
    let notice = s.observe_scan(&route, epoch, parse()).unwrap().unwrap();
    assert_eq!(notice["conversation"], m["conversation"]);
    assert_eq!(notice["one_way"], true);
    assert!(
        !notice["body"]
            .as_str()
            .unwrap()
            .contains("private provider")
    );
    assert!(s.observe_scan(&route, epoch, parse()).unwrap().is_none());
    let show = s.action(&json!({"op":"show","id":mid})).unwrap();
    assert_eq!(show["last_turn_error"]["code"], "internal_server_error");
    let disk = fs::read_to_string(dir.path().join("correspondence.json")).unwrap();
    assert!(!disk.contains("private provider"));
    let mut restored = State::load(dir.path(), 10, false, false).unwrap();
    assert_eq!(
        restored
            .action(&json!({"op":"show","id":notice["id"]}))
            .unwrap()["one_way"],
        true
    );
    assert!(
        restored
            .observe_scan(&route, restored.route_epoch, parse())
            .unwrap()
            .is_none()
    );
}

#[test]
fn compact_idempotency_fingerprint_matches_python_for_a_fractional_deadline() {
    let intent = json!({"reply_deadline_seconds":1e-6,"key":"t","body":"Málaga 🦀"});
    assert_eq!(
        correspondence::fingerprint(&intent),
        "04e6bdd2c1fe3ba9a95d7d792b97a2144e602e53f930db2ff78dc3e18d5fdc13"
    );
}

#[test]
fn agy_hook_skips_expired_requests_without_claiming_them() {
    let dir = directory();
    let mut s = State::load(dir.path(), 5, false, false).unwrap();
    register(&mut s, dir.path(), "first");
    let sid = uuid();
    s.action(&json!({"op":"register","project":"demo","name":"second",
        "cwd":dir.path(),"transport":"agy","session":sid}))
        .unwrap();
    let mut request = send();
    request["op"] = json!("send-with-retention");
    request["reply_deadline_seconds"] = json!(1);
    let old = s.action(&request).unwrap()["id"].clone();
    s.message_mut(old.as_str().unwrap()).unwrap()["reply_deadline_at"] = json!(seconds() - 1.);
    let mut next = send();
    next["key"] = json!("two");
    let fresh = s.action(&next).unwrap();
    let hook = json!({"op":"agy-hook-next","name":"second","project":"demo",
        "workspaces":[dir.path()],"session":sid});
    assert_eq!(s.action(&hook).unwrap()["id"], fresh["id"]);
    assert!(s.action(&hook).unwrap().is_null());
    assert!(
        s.action(&json!({"op":"claim","id":old}))
            .unwrap_err()
            .contains("expired")
    );
}

#[test]
fn agy_automatic_claim_is_single_use_and_keeps_the_hook_path() {
    let dir = directory();
    let mut s = State::load(dir.path(), 8, false, false).unwrap();
    register(&mut s, dir.path(), "first");
    let sid = uuid();
    s.action(&json!({"op":"register","project":"demo","name":"second",
        "cwd":dir.path(),"transport":"agy","session":sid}))
        .unwrap();
    let hook = json!({"op":"agy-hook-next","name":"second","project":"demo",
        "workspaces":[dir.path()],"session":sid});
    assert!(s.action(&hook).unwrap().is_null());
    let msg = s.action(&send()).unwrap();
    let id = msg["id"].as_str().unwrap();
    let claim = json!({"op":"claim","id":id,"guarded":true,"auto_delivery_instance":s.instance});
    assert!(s.action(&claim).is_err());
    s.message_mut(id).unwrap()["created"] =
        json!((Utc::now() - chrono::Duration::seconds(90)).to_rfc3339());
    assert!(s.auto_candidate(false).is_none());
    assert_eq!(s.auto_candidate(true).unwrap()["id"], id);
    let mut stale = claim.clone();
    stale["auto_delivery_instance"] = json!(uuid());
    assert!(s.action(&stale).is_err());
    let token = s.action(&claim).unwrap()["dispatch_claim"].clone();
    assert!(token.is_string());
    assert!(s.action(&hook).unwrap().is_null());
    s.action(&json!({"op":"finish","id":id,"state":"pending","event":"push_failed","note":"before write","expect_dispatch_claim":token})).unwrap();
    assert!(s.action(&claim).is_err());
    assert!(s.auto_candidate(true).is_none());
    assert_eq!(s.action(&hook).unwrap()["id"], id);
}

#[test]
fn hook_only_and_expired_agy_mail_do_not_starve_other_destinations() {
    let dir = directory();
    let mut s = State::load(dir.path(), 10, false, false).unwrap();
    register(&mut s, dir.path(), "first");
    for (name, transport) in [("second", "agy"), ("third", "codex")] {
        s.action(&json!({"op":"register","project":"demo","name":name,
            "cwd":dir.path(),"transport":transport,"session":uuid()}))
            .unwrap();
    }
    let old = s.action(&send()).unwrap();
    let mut other = send();
    other["key"] = json!("other");
    other["recipient"] = json!("third");
    let next = s.action(&other).unwrap();
    for msg in [&old, &next] {
        s.message_mut(msg["id"].as_str().unwrap()).unwrap()["created"] =
            json!((Utc::now() - chrono::Duration::seconds(90)).to_rfc3339());
    }
    assert_eq!(s.auto_candidate(true).unwrap()["id"], next["id"]);
    let hook = json!({"op":"agy-hook-next","name":"second","project":"demo",
        "workspaces":[dir.path()],"session":old["route"]["session"]});
    // Enroll with no eligible hook mail, then check that both deadline
    // and age exclusions still hold for the automatic path.
    let id = old["id"].as_str().unwrap();
    s.message_mut(id).unwrap()["reply_deadline_at"] = json!(seconds() - 1.);
    assert!(s.action(&hook).unwrap().is_null());
    assert_eq!(s.auto_candidate(true).unwrap()["id"], next["id"]);
    let m = s.message_mut(id).unwrap();
    remove(m, "reply_deadline_at");
    m["created"] = json!((Utc::now() - chrono::Duration::hours(1)).to_rfc3339());
    assert_eq!(s.auto_candidate(true).unwrap()["id"], next["id"]);
}
