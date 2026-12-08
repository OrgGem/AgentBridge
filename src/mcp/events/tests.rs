use super::*;
use base64::Engine;
use std::{fs, os::unix::fs::PermissionsExt, time::Instant};

#[derive(Clone)]
struct Fixture {
    keys: Arc<Mutex<BTreeMap<String, String>>>,
    calls: mpsc::Sender<(String, Value, bool)>,
}
impl Backend for Fixture {
    fn signed(
        &self,
        _: &str,
        _: &str,
        _: &str,
        old: Option<&str>,
        body: &Value,
        id: &str,
    ) -> Result<(u16, Vec<u8>)> {
        self.calls
            .send((id.to_string(), body.clone(), old.is_some()))
            .unwrap();
        if body["type"] == "verification" {
            Ok((
                200,
                json!({"challenge":body["challenge"]})
                    .to_string()
                    .into_bytes(),
            ))
        } else {
            Ok((202, Vec::new()))
        }
    }
    fn put(&self, k: &str, s: &str) -> Result<()> {
        self.keys.lock().unwrap().insert(k.into(), s.into());
        Ok(())
    }
    fn get(&self, k: &str) -> Result<String> {
        self.keys
            .lock()
            .unwrap()
            .get(k)
            .cloned()
            .ok_or_else(|| failed("keychain_unavailable"))
    }
    fn remove(&self, k: &str) -> Result<()> {
        self.keys.lock().unwrap().remove(k);
        Ok(())
    }
}
struct Broker(
    PathBuf,
    Option<thread::JoinHandle<std::result::Result<(), String>>>,
);
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = crate::wire::request(&self.0, &json!({"op":"shutdown"}), Duration::from_secs(1));
        let _ = self.1.take().unwrap().join();
    }
}

#[test]
fn lease_verification_watch_rotation_revocation_and_secret_free_checkpoint() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let path = root.join("broker.sock");
    let side = path.clone();
    let server = thread::spawn(move || {
        crate::broker::serve(
            &side,
            &[
                "--usage-interval".into(),
                "0".into(),
                "--no-claude-live".into(),
            ],
        )
    });
    let broker = Broker(path, Some(server));
    let rpc = |args: Value| crate::wire::request(&broker.0, &args, Duration::from_secs(2));
    let deadline = Instant::now() + Duration::from_secs(5);
    while rpc(json!({"op":"ping"})).is_err() {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10))
    }
    for name in ["sender", "inbox"] {
        rpc(
            json!({"op":"register","project":"demo","name":name,"cwd":root,"transport":"realtime"}),
        )
        .unwrap();
    }
    let state = root.join("private");
    let cfg = root.join("config.json");
    fs::write(&cfg,json!({"principal":"test-owner","tunnel_id":"test-tunnel","writes_enabled":true,
        "scopes":["bridge:read","bridge:session:create","bridge:message:send"],"workspaces":{"demo":{"root":root,"cwd":root,"ide":"vscode","project":"demo"}},
        "state_dir":state,"inbox_enabled":true,"events_enabled":true,"inbox_route_prefixes":{"demo":["inbox"]}}).to_string()).unwrap();
    fs::set_permissions(&cfg, fs::Permissions::from_mode(0o600)).unwrap();
    let mut engine = Inbox::open(&cfg, broker.0.clone()).unwrap();
    let (tx, rx) = mpsc::channel();
    let keys = Arc::new(Mutex::new(BTreeMap::new()));
    let real = engine.events.take().unwrap();
    let service = Events::with_backend(
        &state,
        &real.binding,
        &real.policy,
        Box::new(Fixture {
            keys: keys.clone(),
            calls: tx,
        }),
    )
    .unwrap();
    engine.events = Some(service.clone());
    let runtime = service.start(&engine).unwrap();
    let secret = |b| {
        format!(
            "whsec_{}",
            base64::engine::general_purpose::STANDARD.encode([b; 32])
        )
    };
    let subscribe = |b| json!({"name":NAME,"arguments":{},"delivery":{"mode":"webhook","url":"https://example.org/hook","secret":secret(b)}});
    let s = service
        .call(&engine, "events/subscribe", &subscribe(1))
        .unwrap();
    assert!(s["id"].as_str().unwrap().starts_with("sub_"));
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(1)).unwrap().1["type"],
        "verification"
    );
    service
        .call(&engine, "events/subscribe", &subscribe(2))
        .unwrap();
    rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let message=rpc(json!({"op":"send","project":"demo","sender":"sender","recipient":"inbox","key":"event-key","body":"private-message-fixture"})).unwrap();
    let (id, body, rotating) = rx.recv_timeout(Duration::from_secs(6)).unwrap();
    assert!(rotating && id.starts_with("evt_"));
    assert_eq!(body["name"], NAME);
    assert_eq!(body["data"].as_object().unwrap().len(), 1);
    assert!(
        body["data"]["agent_session_id"]
            .as_str()
            .unwrap()
            .starts_with("ar_")
    );
    let receipt = rpc(json!({"op":"show","id":message["id"]})).unwrap();
    assert_eq!(receipt["state"], "pending");
    let sub_file = state.join("events.json");
    let saved = fs::read_to_string(&sub_file).unwrap();
    for forbidden in [secret(1), secret(2), "private-message-fixture".into(), id] {
        assert!(!saved.contains(&forbidden))
    }
    assert_eq!(
        sub_file.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    let mut cancel = subscribe(2);
    cancel["delivery"].as_object_mut().unwrap().remove("secret");
    service
        .call(&engine, "events/unsubscribe", &cancel)
        .unwrap();
    assert!(keys.lock().unwrap().is_empty());
    assert_eq!(service.health()["active_subscriptions"], 0);
    drop(runtime);
}

#[test]
fn enrolled_recipient_preflight_and_captured_reply_publish_only_operation_metadata() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let path = root.join("broker.sock");
    let side = path.clone();
    let server = thread::spawn(move || {
        crate::broker::serve(
            &side,
            &[
                "--usage-interval".into(),
                "0".into(),
                "--no-claude-live".into(),
            ],
        )
    });
    let broker = Broker(path, Some(server));
    let rpc = |a: Value| crate::wire::request(&broker.0, &a, Duration::from_secs(2));
    let deadline = Instant::now() + Duration::from_secs(5);
    while rpc(json!({"op":"ping"})).is_err() {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10))
    }
    let sid = Uuid::new_v4().to_string();
    let observed = stamp(private::now());
    let grant = json!({"uuid":sid,"project":"demo","cwd":root,"route":"recipient","agent_type":"agy","authorized_at":observed});
    let state = root.join("private");
    let file = root.join("config");
    fs::write(&file,json!({"principal":"test-owner","tunnel_id":"test-tunnel","writes_enabled":true,"scopes":["bridge:read","bridge:message:send","bridge:session:create"],
        "state_dir":state,"workspaces":{"demo":{"cwd":root,"root":root,"project":"demo","agent_type":"agy"}},"pinned_sessions":{"worker":grant},
        "inbox_enabled":true,"events_enabled":true}).to_string()).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    let identity = private::digest(&json!(["test-owner", "test-tunnel", "worker", grant]));
    let slot = format!("as_{}", &identity[..32]);
    let sender = format!("mcp-{}", &identity[32..]);
    rpc(json!({"op":"register","project":"demo","name":"recipient","session":sid,"cwd":root,"transport":"agy"})).unwrap();
    let mut engine = Inbox::open(&file, broker.0.clone()).unwrap();
    let old = engine.events.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let service = Events::with_backend(
        &state,
        &old.binding,
        &old.policy,
        Box::new(Fixture {
            keys: Arc::default(),
            calls: tx,
        }),
    )
    .unwrap();
    engine.events = Some(service.clone());
    let runtime = service.start(&engine).unwrap();
    let worker = engine.start_worker().unwrap();
    let args = json!({"agent_session_id":slot,"idempotency_key":"native-fixture-request","message":"private fixture content"});
    assert_eq!(
        engine.call("bridge_message_send", &args).unwrap_err(),
        "BACKEND_UNAVAILABLE"
    );
    let next = json!({"op":"agy-hook-next","project":"demo","name":"recipient","session":sid,"workspaces":[root]});
    assert_eq!(rpc(next.clone()).unwrap(), Value::Null);
    let secret = format!(
        "whsec_{}",
        base64::engine::general_purpose::STANDARD.encode([4u8; 32])
    );
    service.call(&engine,"events/subscribe",&json!({"name":NAME,"arguments":{"agent_session_id":slot},"delivery":{"mode":"webhook","url":"https://example.org/hook","secret":secret}})).unwrap();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(1)).unwrap().1["type"],
        "verification"
    );
    let op = engine.call("bridge_message_send", &args).unwrap();
    assert_eq!(
        engine.call("bridge_message_send", &args).unwrap()["operation_id"],
        op["operation_id"]
    );
    let deadline = Instant::now() + Duration::from_secs(6);
    let notice = loop {
        let m = rpc(next.clone()).unwrap();
        if !m.is_null() {
            break m;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    };
    rpc(json!({"op":"agy-hook-read","session":sid,"id":notice["id"]})).unwrap();
    loop {
        if service.health()["watching_routes"] == 1 {
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(40));
    }
    let parent = rpc(json!({"op":"show","id":notice["id"]})).unwrap();
    assert_eq!(parent["sender"], sender);
    rpc(json!({"op":"reply","id":notice["id"],"key":"fixture-private-answer","body":"answer 👏"}))
        .unwrap();
    let (_, body, _) = rx.recv_timeout(Duration::from_secs(7)).unwrap();
    assert_eq!(
        body["data"],
        json!({"agent_session_id":slot,"operation_id":op["operation_id"]})
    );
    assert!(!body.to_string().contains("answer"));
    let stored = engine
        .call(
            "bridge_operation_get",
            &json!({"operation_id":op["operation_id"]}),
        )
        .unwrap();
    assert_eq!(stored["status"], "succeeded");
    assert_eq!(stored["result"]["text"], "answer 👏");
    drop(worker);
    drop(runtime);
}
