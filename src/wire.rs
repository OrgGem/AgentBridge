//! One JSON object per line over the broker's local Unix socket.
use serde_json::Value;
use socket2::{Domain, SockAddr, Socket, Type};
use std::fmt;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const MAX_FRAME: usize = 1024 * 1024;

pub fn default_socket() -> PathBuf {
    std::env::home_dir()
        .expect("Unix home directory unavailable")
        .join(".local/share/agent-bridge/bridge.sock")
}

pub fn expand_home(path: &Path) -> PathBuf {
    if let Ok(rest) = path.strip_prefix("~")
        && let Some(home) = std::env::home_dir()
    {
        return home.join(rest);
    }
    path.to_path_buf()
}

#[derive(Debug)]
pub enum Error {
    Connect(String),
    Protocol(String),
    Io(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect(e) | Self::Protocol(e) => f.write_str(e),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

fn budget(deadline: Option<Instant>) -> io::Result<Option<Duration>> {
    deadline
        .map(|d| {
            d.checked_duration_since(Instant::now())
                .filter(|t| !t.is_zero())
                .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "Broker request timed out"))
        })
        .transpose()
}

fn connect(
    path: &Path,
    args: &Value,
    deadline: Option<Instant>,
) -> Result<BufReader<UnixStream>, Error> {
    let mut bytes = serde_json::to_vec(args).map_err(|e| Error::Protocol(e.to_string()))?;
    bytes.push(b'\n');
    if bytes.len() > MAX_FRAME {
        return Err(Error::Protocol(
            "Response exceeds frame limit; use a smaller query".into(),
        ));
    }
    let socket = Socket::new(Domain::UNIX, Type::STREAM, None)?;
    let addr = SockAddr::unix(expand_home(path)).map_err(|e| Error::Connect(e.to_string()))?;
    match budget(deadline)? {
        Some(remaining) => socket.connect_timeout(&addr, remaining),
        None => socket.connect(&addr),
    }
    .map_err(|e| Error::Connect(e.to_string()))?;
    let mut socket = UnixStream::from(std::os::fd::OwnedFd::from(socket));
    let mut remaining = &bytes[..];
    while !remaining.is_empty() {
        socket.set_write_timeout(budget(deadline)?)?;
        match socket.write(remaining) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
            Ok(n) => remaining = &remaining[n..],
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(BufReader::new(socket))
}

fn read_frame(
    reader: &mut BufReader<UnixStream>,
    deadline: Option<Instant>,
) -> Result<Value, Error> {
    let mut bytes = Vec::new();
    loop {
        reader.get_ref().set_read_timeout(budget(deadline)?)?;
        let part = match reader.fill_buf() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => other?,
        };
        if part.is_empty() {
            return Err(Error::Protocol(
                "Broker disconnected; delivery outcome may be unknown".into(),
            ));
        }
        let end = part.iter().position(|&b| b == b'\n');
        let n = end.map_or(part.len(), |p| p + 1);
        if bytes.len() + n > MAX_FRAME {
            return Err(Error::Protocol("Broker frame exceeds limit".into()));
        }
        bytes.extend_from_slice(&part[..n]);
        reader.consume(n);
        if end.is_some() {
            break;
        }
    }
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| Error::Protocol("Broker sent an unreadable response".into()))?;
    if !value.is_object() {
        return Err(Error::Protocol("Broker sent an invalid response".into()));
    }
    if let Some(message) = value.get("error") {
        return Err(Error::Protocol(
            message
                .as_str()
                .unwrap_or("Broker returned an invalid error")
                .into(),
        ));
    }
    Ok(value)
}

pub fn request_detailed(path: &Path, args: &Value, timeout: Duration) -> Result<Value, Error> {
    let deadline = Some(
        Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Protocol("Invalid request timeout".into()))?,
    );
    let mut reader = connect(path, args, deadline)?;
    read_frame(&mut reader, deadline)?
        .as_object_mut()
        .and_then(|m| m.remove("result"))
        .ok_or_else(|| Error::Protocol("Broker reply has no result".into()))
}

pub fn request(path: &Path, args: &Value, timeout: Duration) -> Result<Value, String> {
    request_detailed(path, args, timeout).map_err(|e| e.to_string())
}

pub fn stream(
    path: &Path,
    args: &Value,
    timeout: Option<Duration>,
    mut consume: impl FnMut(Value) -> Result<(), String>,
) -> Result<(), String> {
    let deadline = || {
        timeout
            .map(|t| {
                Instant::now()
                    .checked_add(t)
                    .ok_or("Invalid stream timeout")
            })
            .transpose()
    };
    let mut reader = connect(path, args, deadline()?).map_err(|e| e.to_string())?;
    loop {
        consume(read_frame(&mut reader, deadline()?).map_err(|e| e.to_string())?)?;
    }
}

pub fn output(value: &Value) -> Result<(), String> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, value).map_err(|e| e.to_string())?;
    out.write_all(b"\n")
        .and_then(|()| out.flush())
        .map_err(|e| e.to_string())
}

pub(crate) fn monotonic() -> Result<f64, String> {
    let mut stamp = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // Use the same system clock as Python time.monotonic() for cross-process deadlines.
    #[cfg(target_os = "macos")]
    let clock = libc::CLOCK_UPTIME_RAW;
    #[cfg(not(target_os = "macos"))]
    let clock = libc::CLOCK_MONOTONIC;
    if unsafe { libc::clock_gettime(clock, &mut stamp) } != 0 {
        return Err("Monotonic clock unavailable".into());
    }
    Ok(stamp.tv_sec as f64 + stamp.tv_nsec as f64 / 1e9)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Read;
    use std::os::unix::net::UnixListener;
    use std::thread;

    fn request_from(send: impl FnOnce(UnixStream) + Send + 'static) -> Result<Value, Error> {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("broker.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let peer = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            let mut request = String::new();
            BufReader::new(&socket).read_line(&mut request).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&request).unwrap(),
                json!({"op":"ping"})
            );
            send(socket);
        });
        let result = request_detailed(&path, &json!({"op":"ping"}), Duration::from_secs(1));
        peer.join().unwrap();
        result
    }

    #[test]
    fn reads_fragmented_frames_and_rejects_truncation() {
        let value = request_from(|mut s| {
            s.write_all(b"{\"result\":").unwrap();
            s.write_all(b"42}\n").unwrap();
        })
        .unwrap();
        assert_eq!(value, 42);
        for bytes in [&b"{\"result\":true}"[..], b"[]\n", b"{}\n"] {
            let result = request_from(move |mut s| s.write_all(bytes).unwrap());
            assert!(matches!(result, Err(Error::Protocol(_))));
        }
    }

    #[test]
    fn rejects_oversized_response_and_keeps_broker_refusal() {
        let result = request_from(|mut s| {
            let _ = s.write_all(&vec![b' '; MAX_FRAME + 1]);
            let mut unused = [0];
            let _ = s.read(&mut unused);
        });
        assert!(matches!(result,Err(Error::Protocol(e)) if e.contains("exceeds limit")));
        assert!(
            matches!(request_from(|mut s|s.write_all(b"{\"error\":\"busy\"}\n").unwrap()),Err(Error::Protocol(e)) if e=="busy")
        );
    }
}
