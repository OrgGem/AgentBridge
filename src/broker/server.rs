//! Unix socket transport. The mutex orders registration, mutation, and publication.
//! No client socket I/O takes place under that mutex.
#[path = "observer.rs"]
mod observer;
#[path = "rollout.rs"]
mod rollout;
#[path = "self_archive.rs"]
mod self_archive;
use super::{ROUTE_KEYS, State, same};
use crate::wire::MAX_FRAME;
use clap::{Parser, error::ErrorKind};
use fs2::FileExt;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::net::Shutdown;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, String>;
const MAX_SUBSCRIBERS: usize = 256;
const QUEUE_LIMIT: usize = 128;
const DISCONNECT_CHECK: Duration = Duration::from_millis(250);

#[derive(Parser)]
#[command(
    name = "agent-bridge serve",
    about = "Run the local Unix socket broker"
)]
struct Options {
    /// Maximum number of active messages
    #[arg(long, default_value_t = 2048)]
    max_messages: usize,
    /// Private state directory (defaults to the socket path with a .state extension)
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long, conflicts_with = "retention_prepare")]
    retention_ttl: bool,
    #[arg(long)]
    retention_prepare: bool,
    /// Minutes between Codex, Antigravity and cached Claude usage readings (0 disables sampling)
    #[arg(long, default_value_t = 15)]
    usage_interval: u64,
    /// Seconds between observations of registered Codex sessions (0 disables observation)
    #[arg(long, default_value_t = 10)]
    codex_failure_interval: u64,
    /// Registered Antigravity session observer interval (0 disables observation)
    #[arg(long, default_value_t = 0)]
    agy_failure_interval: u64,
    #[arg(long)]
    no_claude_live: bool,
    #[arg(long)]
    codex_executable: Option<String>,
    #[arg(long)]
    provider_retry_backoff: Option<String>,
    #[arg(long)]
    provider_retry_cap: Option<u32>,
}

struct Subscription {
    id: u64,
    route: Value,
    queue: VecDeque<Arc<Value>>,
    replay: VecDeque<Arc<Value>>,
    overflow: bool,
}

fn matches(route: &Value, event: &Value) -> bool {
    if event["type"] == "close_archive" {
        return same(route, &event["route"], ROUTE_KEYS);
    }
    let message = &event["message"];
    same(route, &message["route"], ROUTE_KEYS)
        || (event["type"] == "status" && same(route, &message["return_route"], ROUTE_KEYS))
}

struct Hub {
    state: State,
    watchers: Vec<Subscription>,
    next_id: u64,
    stopping: bool,
}

impl Hub {
    fn publish_since(&mut self, last_seq: u64) {
        if self.watchers.is_empty() || self.state.sequence == last_seq {
            return;
        }
        // A single large operation may produce more events than the replay ring can retain.
        if self
            .state
            .events
            .front()
            .and_then(|e| e["seq"].as_u64())
            .is_some_and(|n| n > last_seq.saturating_add(1))
        {
            for watcher in &mut self.watchers {
                watcher.queue.clear();
                watcher.overflow = true;
            }
            return;
        }
        let first = self
            .state
            .events
            .partition_point(|event| event["seq"].as_u64().is_some_and(|n| n <= last_seq));
        for event in self.state.events.range(first..) {
            for watcher in &mut self.watchers {
                if watcher.overflow || !matches(&watcher.route, event) {
                    continue;
                }
                if watcher.queue.len() == QUEUE_LIMIT {
                    watcher.queue.clear();
                    watcher.overflow = true;
                } else {
                    watcher.queue.push_back(Arc::clone(event));
                }
            }
        }
    }

    fn subscribe(&mut self, req: &Value) -> Result<(u64, Value)> {
        if self.watchers.len() >= MAX_SUBSCRIBERS {
            return Err("Subscriber limit reached".into());
        }
        let project = req["project"].as_str().ok_or("Expected a project")?;
        let route = self
            .state
            .route(project, req["name"].as_str(), req["channel"].as_str())?;
        let mut replay = VecDeque::new();
        if !req["after"].is_null() {
            if req["instance"].as_str() != Some(&self.state.instance) {
                return Err("Broker instance changed; register and resynchronize".into());
            }
            let outside = "Event cursor is outside retained history; inspect inbox";
            let cursor = req["after"].as_u64().ok_or(outside)?;
            let first = self.state.events.front().and_then(|e| e["seq"].as_u64());
            if cursor > self.state.sequence || first.is_some_and(|n| cursor.saturating_add(1) < n) {
                return Err(outside.into());
            }
            replay.extend(
                self.state
                    .events
                    .iter()
                    .filter(|e| e["seq"].as_u64().is_some_and(|n| n > cursor) && matches(&route, e))
                    .cloned(),
            );
        }
        self.next_id += 1;
        let id = self.next_id;
        let ready = json!({"type":"subscribed","seq":self.state.sequence,"instance":self.state.instance,"route":route});
        self.state.subscribers.push(route.clone());
        self.watchers.push(Subscription {
            id,
            route,
            queue: VecDeque::new(),
            replay,
            overflow: false,
        });
        Ok((id, ready))
    }
    fn unsubscribe(&mut self, id: u64) {
        if let Some(i) = self.watchers.iter().position(|w| w.id == id) {
            self.watchers.remove(i);
            self.state.subscribers.remove(i);
        }
    }
    fn committed(&mut self, previous: u64) {
        if !self.state.archived_ids.is_empty() {
            let removed = std::mem::take(&mut self.state.archived_ids);
            let keep = |event: &Arc<Value>| {
                event["message"]["id"]
                    .as_str()
                    .is_none_or(|id| !removed.contains(id))
            };
            for w in &mut self.watchers {
                w.queue.retain(keep);
                w.replay.retain(keep);
            }
        }
        self.publish_since(previous);
    }
}
struct Shared {
    hub: Mutex<Hub>,
    // Never take the hub lock while holding this snapshot lock.
    committed_ping: Mutex<Value>,
    changed: Condvar,
    instance: String,
}
impl Shared {
    fn lock(&self) -> Result<MutexGuard<'_, Hub>> {
        self.hub
            .lock()
            .map_err(|_| "Broker state unavailable".into())
    }
    fn ping(&self) -> Result<Value> {
        match self.hub.try_lock() {
            Ok(hub) => Ok(hub.state.ping()),
            Err(std::sync::TryLockError::WouldBlock) => Ok(self
                .committed_ping
                .lock()
                .map_err(|_| "Broker status unavailable")?
                .clone()),
            Err(_) => Err("Broker state unavailable".into()),
        }
    }
    fn with_state<T>(&self, work: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        let mut hub = self.lock()?;
        if hub.stopping {
            return Err("Broker is stopping".into());
        }
        let previous = hub.state.sequence;
        let before = (hub.state.checkpoint_last, hub.state.route_epoch);
        let result = work(&mut hub.state);
        // Includes failed attempts, after the staged state has rolled back.
        if previous != hub.state.sequence
            || before != (hub.state.checkpoint_last, hub.state.route_epoch)
        {
            let snapshot = hub.state.ping();
            *self
                .committed_ping
                .lock()
                .map_err(|_| "Broker status unavailable")? = snapshot;
        }
        hub.committed(previous);
        if previous != hub.state.sequence {
            self.changed.notify_all();
        }
        result
    }
    fn changed<'a>(
        &self,
        hub: MutexGuard<'a, Hub>,
        timeout: Duration,
    ) -> Result<MutexGuard<'a, Hub>> {
        self.changed
            .wait_timeout(hub, timeout)
            .map(|(h, _)| h)
            .map_err(|_| "Broker state unavailable".into())
    }
    fn stopping_after(&self, delay: Duration) -> Result<bool> {
        let (hub, _) = self
            .changed
            .wait_timeout_while(self.lock()?, delay, |h| !h.stopping)
            .map_err(|_| "Broker state unavailable")?;
        Ok(hub.stopping)
    }
}
fn readable(fd: &impl AsRawFd, timeout_ms: i32) -> io::Result<bool> {
    let mut p = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // The borrowed descriptor and pollfd storage remain valid until poll returns.
    let n = unsafe { libc::poll(&mut p, 1, timeout_ms) };
    if n >= 0 {
        return Ok(n > 0);
    }
    let e = io::Error::last_os_error();
    if e.kind() == io::ErrorKind::Interrupted {
        Ok(false)
    } else {
        Err(e)
    }
}
fn closed(socket: &UnixStream) -> bool {
    readable(socket, 0).unwrap_or(true)
}
fn send_frame(socket: &mut UnixStream, frame: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(frame).map_err(|e| e.to_string())?;
    bytes.push(b'\n');
    if bytes.len() > MAX_FRAME {
        return Err("Response exceeds frame limit; use a smaller query".into());
    }
    socket.write_all(&bytes).map_err(|e| e.to_string())
}
fn read_request(socket: &UnixStream) -> Result<Value> {
    let mut reader = BufReader::new(socket);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut bytes = Vec::new();
    loop {
        let left = deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or("Broker request timed out")?;
        socket
            .set_read_timeout(Some(left))
            .map_err(|e| e.to_string())?;
        let chunk = reader.fill_buf().map_err(|e| e.to_string())?;
        if chunk.is_empty() {
            break;
        }
        let end = chunk.iter().position(|b| *b == b'\n');
        let count = end.map_or(chunk.len(), |n| n + 1);
        if bytes.len() + count > MAX_FRAME {
            return Err("Request exceeds frame limit".into());
        }
        bytes.extend_from_slice(&chunk[..count]);
        reader.consume(count);
        if end.is_some() {
            break;
        }
    }
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| "Invalid JSON request")?;
    if !value.is_object() {
        return Err("Request must be an object".into());
    }
    Ok(value)
}
fn watch(shared: &Shared, req: &Value, socket: &mut UnixStream) -> Result<()> {
    let (id, ready) = {
        let mut hub = shared.lock()?;
        let ready = hub.subscribe(req)?;
        shared
            .committed_ping
            .lock()
            .map_err(|_| "Broker status unavailable")?["subscribers"] = json!(hub.watchers.len());
        ready
    };
    let result = (|| {
        send_frame(socket, &ready)?;
        let mut hub = shared.lock()?;
        loop {
            if hub.stopping || closed(socket) {
                return Ok(());
            }
            let w = hub
                .watchers
                .iter_mut()
                .find(|w| w.id == id)
                .ok_or("Subscription closed")?;
            if w.overflow {
                return Err("Subscriber fell behind; reconnect and inspect inbox".into());
            }
            if let Some(event) = w.replay.pop_front().or_else(|| w.queue.pop_front()) {
                drop(hub);
                send_frame(socket, &event)?;
                hub = shared.lock()?;
            } else {
                hub = shared.changed(hub, DISCONNECT_CHECK)?;
            }
        }
    })();
    let mut hub = shared.lock()?;
    hub.unsubscribe(id);
    shared
        .committed_ping
        .lock()
        .map_err(|_| "Broker status unavailable")?["subscribers"] = json!(hub.watchers.len());
    result
}
fn wait_answer(shared: &Shared, req: &Value, socket: &UnixStream) -> Result<Option<Value>> {
    let id = req["id"].as_str().ok_or("Expected a message id")?;
    let timeout = req
        .get("timeout")
        .map_or(Some(60.), Value::as_f64)
        .filter(|t| *t > 0. && *t <= 3600.)
        .ok_or("Timeout must be between 0 and 3600 seconds")?;
    let show = json!({"op":"show","id":id});
    let mut hub = shared.lock()?;
    let parent = hub.state.action(&show)?;
    let is_close = parent.get("close_request").is_some();
    *hub.state.waiters.entry(id.into()).or_default() += 1;
    drop(hub);
    let result = (|| {
        let deadline = Instant::now() + Duration::from_secs_f64(timeout);
        let mut hub = shared.lock()?;
        loop {
            if hub.stopping || closed(socket) {
                return Ok(None);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if is_close {
                let current = hub.state.action(&show)?;
                let done = current["state"] == "done";
                if done || left.is_zero() {
                    return Ok(Some(
                        json!({"id":id,"timed_out":!done,"close_status":current["state"],"replies":[]}),
                    ));
                }
            } else {
                let replies = hub.state.replies(id)?;
                if !replies.is_empty() || left.is_zero() {
                    let mut value =
                        json!({"id":id,"timed_out":replies.is_empty(),"replies":replies});
                    if parent["body_expired"] == true {
                        value["body_expired"] = true.into();
                    }
                    return Ok(Some(value));
                }
            }
            hub = shared.changed(hub, left.min(DISCONNECT_CHECK))?;
        }
    })();
    let mut hub = shared.lock()?;
    if let Some(n) = hub.state.waiters.get_mut(id) {
        *n -= 1;
        if *n == 0 {
            hub.state.waiters.remove(id);
        }
    }
    result
}
fn finish_close(shared: &Shared, req: &Value) -> Result<Value> {
    let timeout = req
        .get("timeout")
        .map_or(Some(10.0), Value::as_f64)
        .filter(|t| *t > 0. && *t <= 600.)
        .ok_or("Timeout must be between 0 and 600 seconds")?;
    let route = shared.lock()?.state.closing_for_finish(req)?;
    let deadline = Instant::now() + Duration::from_secs_f64(timeout);
    if route["closing_self_archive"] == true {
        return self_archive::finish(shared, req, &route, deadline);
    }
    let proof = crate::cli::archive::verify_close(&route)?;
    shared.with_state(|state| {
        if Instant::now() >= deadline {
            return Err("Codex archive verification timed out; closing route kept".into());
        }
        state.commit_verified_close(req, &route, &proof)
    })
}
fn handle(shared: &Shared, socket: &mut UnixStream) -> Result<()> {
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .map_err(|e| e.to_string())?;
    let req = read_request(socket)?;
    let result = match req["op"].as_str() {
        Some("watch") => return watch(shared, &req, socket),
        Some("wait") => wait_answer(shared, &req, socket)?,
        Some("close-finish") => Some(finish_close(shared, &req)?),
        Some("close-self-archive" | "close-requeue-self-archive") => Some(self_archive::start(
            shared,
            &req,
            &crate::adapters::DesktopQueue,
        )?),
        Some("shutdown") => {
            send_frame(
                socket,
                &json!({"result":{"stopping":true},"instance":shared.instance}),
            )?;
            shared.lock()?.stopping = true;
            shared.changed.notify_all();
            return Ok(());
        }
        Some("codex_turn_error") => return Err("Unknown operation".into()),
        Some("ping") => Some(shared.ping()?),
        _ => Some(shared.with_state(|state| state.action(&req))?),
    };
    if let Some(result) = result {
        send_frame(socket, &json!({"result":result,"instance":shared.instance}))?;
    }
    Ok(())
}
fn absolute(p: &Path) -> io::Result<PathBuf> {
    std::path::absolute(crate::wire::expand_home(p))
}
fn create_directory(p: &Path) -> io::Result<()> {
    DirBuilder::new().mode(0o700).recursive(true).create(p)
}
fn lock_file(p: &Path, conflict: &str) -> Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(p)
        .map_err(|e| e.to_string())?;
    let m = f.metadata().map_err(|e| e.to_string())?;
    if !m.is_file() || m.uid() != unsafe { libc::getuid() } || m.mode() & 0o022 != 0 {
        return Err("Broker lock must be a regular file owned by this user".into());
    }
    f.try_lock_exclusive().map_err(|e| {
        if e.kind() == io::ErrorKind::WouldBlock {
            conflict.into()
        } else {
            e.to_string()
        }
    })?;
    Ok(f)
}
struct BoundSocket {
    path: PathBuf,
    dev: u64,
    ino: u64,
}
impl Drop for BoundSocket {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.dev() == self.dev && m.ino() == self.ino)
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}
fn bind(path: &Path) -> Result<(UnixListener, BoundSocket)> {
    match fs::symlink_metadata(path) {
        Ok(m) => {
            if !m.file_type().is_socket() {
                return Err("Refusing to replace a non-socket file".into());
            }
            if m.uid() != unsafe { libc::getuid() } {
                return Err("Socket belongs to a different user".into());
            }
            let probe = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)
                .map_err(|e| e.to_string())?;
            let addr = socket2::SockAddr::unix(path).map_err(|e| e.to_string())?;
            match probe.connect_timeout(&addr, Duration::from_millis(200)) {
                Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
                    fs::remove_file(path).map_err(|e| e.to_string())?
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e.to_string()),
                Ok(()) => return Err("Broker is already running for this socket".into()),
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.to_string()),
    }
    // Bind without listening. Until the permissions have been set no client can
    // connect. This also keeps the process-wide umask untouched in other threads.
    let sock = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)
        .map_err(|e| e.to_string())?;
    let addr = socket2::SockAddr::unix(path).map_err(|e| e.to_string())?;
    sock.bind(&addr).map_err(|e| e.to_string())?;
    let m = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    let guard = BoundSocket {
        path: path.into(),
        dev: m.dev(),
        ino: m.ino(),
    };
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|e| e.to_string())?;
    sock.listen(128).map_err(|e| e.to_string())?;
    sock.set_nonblocking(true).map_err(|e| e.to_string())?;
    Ok((sock.into(), guard))
}
struct Client {
    control: UnixStream,
    worker: JoinHandle<()>,
}
fn run(
    listener: &UnixListener,
    shared: &Arc<Shared>,
    clients: &mut Vec<Client>,
    signal: &AtomicBool,
) -> Result<()> {
    loop {
        // Keep accepting status requests even during durable writes.
        let stopping = match shared.hub.try_lock() {
            Ok(hub) => hub.stopping,
            Err(std::sync::TryLockError::WouldBlock) => false,
            Err(_) => return Err("Broker state unavailable".into()),
        };
        if signal.load(Ordering::Relaxed) || stopping {
            return Ok(());
        }
        clients.retain(|c| !c.worker.is_finished());
        if !readable(listener, 100).map_err(|e| e.to_string())? {
            continue;
        }
        let (mut socket, _) = match listener.accept() {
            Ok(c) => c,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => return Err(e.to_string()),
        };
        if clients.len() >= 512 {
            socket
                .set_write_timeout(Some(Duration::from_millis(100)))
                .map_err(|e| e.to_string())?;
            let _ = send_frame(
                &mut socket,
                &json!({"error":"Broker connection limit reached","instance":shared.instance}),
            );
            continue;
        }
        let control = socket.try_clone().map_err(|e| e.to_string())?;
        let shared = shared.clone();
        let worker = thread::Builder::new()
            .name("bridge-client".into())
            .spawn(move || {
                if let Err(e) = handle(&shared, &mut socket) {
                    let _ = send_frame(&mut socket, &json!({"error":e,"instance":shared.instance}));
                }
                let _ = socket.shutdown(Shutdown::Both);
            })
            .map_err(|e| e.to_string())?;
        clients.push(Client { control, worker });
    }
}
fn maintenance(shared: Arc<Shared>) -> Result<()> {
    while !shared.stopping_after(Duration::from_secs(30))? {
        if shared.with_state(State::tick).is_err() {
            eprintln!("{}", json!({"event":"maintenance_failed"}));
        }
    }
    Ok(())
}
fn auto_delivery(shared: Arc<Shared>, path: PathBuf) -> Result<()> {
    while !shared.stopping_after(Duration::from_secs(30))? {
        let sidecar_enabled = crate::adapters::agy_sidecar().is_some();
        let candidate = shared.lock()?.state.auto_candidate(sidecar_enabled);
        if let Some(m) = candidate {
            let _ = crate::adapters::auto_deliver(&path, &m, &shared.instance);
        }
    }
    Ok(())
}
fn collect_usage(
    shared: Arc<Shared>,
    dir: PathBuf,
    exe: String,
    provider: &str,
    interval: Duration,
) -> Result<()> {
    let max = interval.max(Duration::from_secs(4 * 3600));
    let mut delay = interval;
    loop {
        if shared.lock()?.stopping {
            return Ok(());
        }
        let ok = crate::usage::sample(provider, &dir, &exe).unwrap_or_else(|_| {
            eprintln!(
                "{}",
                json!({"usage_sample":provider,"status":"store_failed"})
            );
            false
        });
        delay = if ok {
            interval
        } else {
            delay.saturating_mul(2).min(max)
        };
        if shared.stopping_after(delay)? {
            return Ok(());
        }
    }
}
struct Signals(Vec<signal_hook::SigId>);
impl Drop for Signals {
    fn drop(&mut self) {
        for id in &self.0 {
            signal_hook::low_level::unregister(*id);
        }
    }
}
pub fn serve(socket: &Path, args: &[String]) -> Result<()> {
    let options = match Options::try_parse_from(
        std::iter::once("agent-bridge serve").chain(args.iter().map(String::as_str)),
    ) {
        Ok(o) => o,
        Err(e) if e.kind() == ErrorKind::DisplayHelp => {
            print!("{e}");
            return Ok(());
        }
        Err(e) => return Err(e.to_string()),
    };
    if options.max_messages == 0 {
        return Err("Message limit must be positive".into());
    }
    if options.retention_ttl && options.max_messages > 2048 {
        return Err("TTL active-message limit must be 1..2048".into());
    }
    if options.usage_interval != 0 && options.usage_interval < 5 {
        return Err("Usage interval must be 0 (off) or at least 5 minutes".into());
    }
    let policy = observer::Policy::parse(
        options.provider_retry_backoff.as_deref(),
        options.provider_retry_cap,
    )?;
    if options.agy_failure_interval > 0 {
        return Err(
            "Antigravity's public conversation inventory does not expose terminal turn failures"
                .into(),
        );
    }
    let path = absolute(socket).map_err(|e| e.to_string())?;
    create_directory(
        path.parent()
            .ok_or("Socket path needs a parent directory")?,
    )
    .map_err(|e| e.to_string())?;
    let _socket_lock = lock_file(
        &path.with_extension("lock"),
        "Broker is already running for this socket",
    )?;
    let state_dir = absolute(
        &options
            .state_dir
            .unwrap_or_else(|| path.with_extension("state")),
    )
    .map_err(|e| e.to_string())?;
    create_directory(&state_dir).map_err(|e| e.to_string())?;
    let m = fs::symlink_metadata(&state_dir).map_err(|e| e.to_string())?;
    if !m.is_dir() || m.uid() != unsafe { libc::getuid() } || m.mode() & 0o077 != 0 {
        return Err("Routing state directory must be owner-private (0700)".into());
    }
    let _state_lock = lock_file(
        &state_dir.join("routes.lock"),
        "Routing state directory is already in use",
    )?;
    let (listener, _bound) = bind(&path)?;
    let mut state = State::load(
        &state_dir,
        options.max_messages,
        options.retention_ttl,
        options.retention_prepare,
    )?;
    state.stops.socket = Some(path.clone());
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
    let stopping = Arc::new(AtomicBool::new(false));
    let mut signals = Signals(vec![]);
    for sig in [libc::SIGINT, libc::SIGTERM] {
        signals
            .0
            .push(signal_hook::flag::register(sig, stopping.clone()).map_err(|e| e.to_string())?);
    }
    let mut clients = Vec::new();
    let mut workers = Vec::new();
    let status = (|| {
        let ticker = Arc::clone(&shared);
        workers.push(
            thread::Builder::new()
                .name("bridge-maintenance".into())
                .spawn(move || maintenance(ticker))
                .map_err(|e| e.to_string())?,
        );
        let delivery_shared = Arc::clone(&shared);
        let delivery_path = path.clone();
        workers.push(
            thread::Builder::new()
                .name("bridge-auto-delivery".into())
                .spawn(move || auto_delivery(delivery_shared, delivery_path))
                .map_err(|e| e.to_string())?,
        );
        if options.codex_failure_interval != 0 {
            let shared = Arc::clone(&shared);
            let interval = Duration::from_secs(options.codex_failure_interval);
            workers.push(
                thread::Builder::new()
                    .name("codex-failure-observer".into())
                    .spawn(move || observer::run(shared, interval, policy))
                    .map_err(|e| e.to_string())?,
            );
        }
        if options.usage_interval > 0 {
            let interval = Duration::from_secs(
                options
                    .usage_interval
                    .checked_mul(60)
                    .ok_or("Invalid usage interval")?,
            );
            for provider in ["codex", "claude", "agy"] {
                let shared = Arc::clone(&shared);
                let dir = state_dir.join("usage");
                let exe = options
                    .codex_executable
                    .clone()
                    .unwrap_or_else(|| "codex".into());
                workers.push(
                    thread::Builder::new()
                        .name(format!("usage-collector-{provider}"))
                        .spawn(move || collect_usage(shared, dir, exe, provider, interval))
                        .map_err(|e| e.to_string())?,
                );
            }
        }
        let ready = json!({"ready":true,"instance":shared.instance,"socket":path});
        {
            let mut stdout = io::stdout().lock();
            writeln!(stdout, "{ready}")
                .and_then(|_| stdout.flush())
                .map_err(|e| e.to_string())?;
        }
        run(&listener, &shared, &mut clients, &stopping)
    })();
    drop(listener);
    if let Ok(mut hub) = shared.lock() {
        hub.stopping = true;
    }
    shared.changed.notify_all();
    for client in &clients {
        let _ = client.control.shutdown(Shutdown::Both);
    }
    for client in clients {
        let _ = client.worker.join();
    }
    for worker in workers {
        let _ = worker.join();
    }
    status
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
