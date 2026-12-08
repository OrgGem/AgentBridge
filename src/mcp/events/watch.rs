use super::*;
use socket2::{Domain, SockAddr, Socket, Type};
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::time::Instant;

pub(super) struct Watcher {
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Watcher {
    pub(super) fn live(&self) -> bool {
        self.thread.as_ref().is_some_and(|t| !t.is_finished())
    }
}
impl Drop for Watcher {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Events {
    pub(super) fn ensure_watchers(
        self: &Arc<Self>,
        engine: &Inbox,
        request: Option<&Value>,
    ) -> Result<()> {
        let mut selectors: Vec<Value> = self
            .inner
            .lock()
            .unwrap()
            .subscriptions
            .values()
            .filter(|s| s["expires"].as_f64().is_some_and(|n| n > private::now()))
            .map(|s| s["arguments"]["agent_session_id"].clone())
            .collect();
        if let Some(r) = request {
            selectors.push(r["agent_session_id"].clone());
        }
        let mut seen = BTreeSet::new();
        let mut entries = BTreeMap::new();
        for selector in selectors {
            if !seen.insert(selector.to_string()) {
                continue;
            }
            match engine.routes(&selector) {
                Ok(found) => {
                    for entry in found {
                        entries.insert(private::digest(&entry), entry);
                    }
                }
                Err("NOT_FOUND")
                    if selector.as_str().is_some_and(|s| s.starts_with("ar_"))
                        && !request.is_some_and(|r| r["agent_session_id"] == selector) =>
                {
                    self.note("inbox_route_changed", false)
                }
                Err(_) => return Err(invalid("owner_or_route_unavailable")),
            }
        }
        let mut current = BTreeMap::new();
        let mut desired = BTreeMap::new();
        let mut uninitialized = Vec::new();
        for (key, entry) in entries {
            let target = &entry["route"];
            let project = target["project"]
                .as_str()
                .ok_or_else(|| invalid("inbox_route_changed"))?;
            if !current.contains_key(project) {
                let rows = engine
                    .rpc(&json!({"op":"routes","project":project}))
                    .map_err(|_| failed("inbox_watch_unavailable"))?;
                current.insert(
                    project.to_owned(),
                    rows.as_array()
                        .cloned()
                        .ok_or_else(|| failed("inbox_watch_unavailable"))?,
                );
            }
            match current[project]
                .iter()
                .find(|r| r["name"] == target["name"])
            {
                None => uninitialized.push(entry["slot"].as_str().unwrap_or_default().to_owned()),
                Some(row) if same_route(target, row) => {
                    desired.insert(key, entry);
                }
                _ if request.is_some() => return Err(invalid("inbox_route_changed")),
                _ => self.note("inbox_route_changed", false),
            }
        }
        self.inner.lock().unwrap().uninitialized = uninitialized;
        let mut watches = self.watchers.lock().unwrap();
        watches.retain(|key, w| desired.contains_key(key) && w.live());
        for (key, entry) in desired {
            if watches.contains_key(&key) {
                continue;
            }
            let (tx, rx) = mpsc::sync_channel(1);
            let service = self.clone();
            let stop = Arc::new(AtomicBool::new(false));
            let flag = stop.clone();
            let socket = engine.socket.clone();
            let thread = thread::Builder::new()
                .name("mcp-broker-watch".into())
                .spawn(move || {
                    if service.watch(&socket, &entry, &flag, tx).is_err()
                        && !flag.load(Ordering::Acquire)
                        && !service.stop.load(Ordering::Acquire)
                    {
                        service.note("inbox_watch_disconnected", false);
                    }
                })
                .map_err(|_| failed("inbox_watch_unavailable"))?;
            let w = Watcher {
                stop,
                thread: Some(thread),
            };
            rx.recv_timeout(Duration::from_secs(4))
                .map_err(|_| failed("inbox_watch_unavailable"))?;
            watches.insert(key, w);
        }
        Ok(())
    }
    fn watch(
        &self,
        path: &Path,
        entry: &Value,
        stop: &AtomicBool,
        ready: SyncSender<()>,
    ) -> std::io::Result<()> {
        let sock = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        sock.connect_timeout(
            &SockAddr::unix(crate::wire::expand_home(path))?,
            Duration::from_secs(3),
        )?;
        let mut socket: UnixStream = sock.into();
        socket.set_write_timeout(Some(Duration::from_secs(3)))?;
        socket.set_read_timeout(Some(Duration::from_millis(250)))?;
        writeln!(
            socket,
            "{}",
            json!({"op":"watch","project":entry["route"]["project"],"name":entry["route"]["name"]})
        )?;
        let mut chunk = [0u8; 32768];
        let mut frame = Vec::new();
        let mut seen = false;
        let initial = Instant::now() + Duration::from_secs(3);
        while !stop.load(Ordering::Acquire) && !self.stop.load(Ordering::Acquire) {
            if !seen && Instant::now() > initial {
                return Err(std::io::ErrorKind::TimedOut.into());
            }
            let n = match socket.read(&mut chunk) {
                Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => n,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            };
            for data in chunk[..n].split_inclusive(|&b| b == b'\n') {
                if frame.len() + data.len() > crate::wire::MAX_FRAME {
                    return Err(std::io::ErrorKind::InvalidData.into());
                }
                frame.extend_from_slice(data);
                if frame.last() != Some(&b'\n') {
                    continue;
                }
                let event: Value = serde_json::from_slice(&frame).map_err(std::io::Error::other)?;
                frame.clear();
                if event.get("error").is_some() {
                    return Err(std::io::ErrorKind::InvalidData.into());
                }
                if !seen {
                    if event["type"] != "subscribed"
                        || !same_route(&event["route"], &entry["route"])
                    {
                        return Err(std::io::ErrorKind::InvalidData.into());
                    }
                    seen = true;
                    ready.send(()).map_err(std::io::Error::other)?;
                    continue;
                }
                if event["type"] == "message"
                    && same_route(&event["message"]["route"], &entry["route"])
                {
                    let m = &event["message"];
                    let correlated = !m["reply_to"].is_null() && m["independent_reply"] != true;
                    self.audit.observed(correlated);
                    let marker = json!({"instance":event["instance"],"message":{"id":m["id"],"reply_to":m["reply_to"],"independent_reply":m["independent_reply"],
                        "created":m["created"],"route":m["route"]}});
                    self.enqueue(Signal::Arrival(entry.clone(), marker));
                }
            }
        }
        Ok(())
    }
}
