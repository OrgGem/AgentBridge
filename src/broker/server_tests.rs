use super::*;
use tempfile::tempdir;

fn client(shared: Arc<Shared>, request: Value) -> (BufReader<UnixStream>, JoinHandle<Result<()>>) {
    let (mut socket, mut peer) = UnixStream::pair().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    send_frame(&mut socket, &request).unwrap();
    let worker = thread::spawn(move || handle(&shared, &mut peer));
    (BufReader::new(socket), worker)
}

fn next(reader: &mut BufReader<UnixStream>) -> Value {
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn rpc(shared: &Arc<Shared>, value: Value) -> Value {
    let (mut reader, worker) = client(shared.clone(), value);
    let frame = next(&mut reader);
    worker.join().unwrap().unwrap();
    frame["result"].clone()
}

#[test]
fn streams_pin_routes_replay_committed_events_and_wait_for_exact_replies() {
    let temp = tempdir().unwrap();
    let state = State::load(temp.path(), 8, false, false).unwrap();
    let shared = Arc::new(Shared {
        instance: state.instance.clone(),
        committed_ping: Mutex::new(state.ping()),
        hub: Mutex::new(Hub {
            state,
            watchers: vec![],
            next_id: 0,
            stopping: false,
        }),
        changed: Condvar::new(),
    });
    for name in ["alpha", "beta"] {
        rpc(
            &shared,
            json!({"op":"register", "project":"demo", "name":name, "transport":"realtime", "cwd":temp.path()}),
        );
    }
    let watch_req = json!({"op":"watch", "project":"demo", "name":"beta"});
    let (mut watch, watch_worker) = client(shared.clone(), watch_req.clone());
    let ready = next(&mut watch);
    assert_eq!(ready["type"], "subscribed");
    let sent = rpc(
        &shared,
        json!({"op":"send", "project":"demo", "sender":"alpha", "recipient":"beta", "key":"question", "body":"Question"}),
    );
    {
        // A writer holds the transaction lock with an uncommitted change.
        let mut hub = shared.lock().unwrap();
        let saved = std::mem::take(&mut hub.state.mail.messages);
        let status = rpc(&shared, json!({"op":"ping"}));
        assert_eq!(status["messages"], 1);
        assert_eq!(status["subscribers"], 1);
        assert_eq!(status["checkpoint_bytes"], hub.state.checkpoint_bytes);
        hub.state.mail.messages = saved;
    }
    let event = next(&mut watch);
    assert_eq!(event["message"]["id"], sent["id"]);
    drop(watch);
    watch_worker.join().unwrap().unwrap();
    let replay_request = json!({"after":ready["seq"], "instance":ready["instance"], "op":"watch", "project":"demo", "name":"beta"});
    let (mut replay, replay_worker) = client(shared.clone(), replay_request);
    assert_eq!(next(&mut replay)["type"], "subscribed");
    assert_eq!(next(&mut replay), event);
    let (mut wait, wait_worker) = client(
        shared.clone(),
        json!({"op":"wait", "id":sent["id"], "timeout":2}),
    );
    let answer = rpc(
        &shared,
        json!({"op":"reply", "id":sent["id"], "body":"Answer", "key":"response"}),
    );
    let result = next(&mut wait);
    assert_eq!(result["result"]["timed_out"], false);
    assert_eq!(result["result"]["replies"][0]["id"], answer["id"]);
    wait_worker.join().unwrap().unwrap();
    drop(replay);
    replay_worker.join().unwrap().unwrap();
    let hub = shared.lock().unwrap();
    assert!(hub.state.waiters.is_empty());
    assert!(hub.state.subscribers.is_empty());
}

#[test]
fn guarded_socket_cleanup_preserves_replacement_and_refuses_regular_files() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bridge.sock");
    let (listener, guard) = bind(&path).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    assert!(bind(&path).is_err());
    fs::remove_file(&path).unwrap();
    fs::write(&path, b"keep").unwrap();
    drop(listener);
    drop(guard);
    assert!(bind(&path).is_err());
    assert_eq!(fs::read(path).unwrap(), b"keep");
}

#[test]
fn state_lock_refuses_parallel_owner_and_symbolic_link() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("routes.lock");
    let first = lock_file(&path, "busy").unwrap();
    assert_eq!(lock_file(&path, "busy").unwrap_err(), "busy");
    drop(first);
    assert!(lock_file(&path, "busy").is_ok());
    let link = dir.path().join("alias.lock");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    assert!(lock_file(&link, "busy").is_err());
}
