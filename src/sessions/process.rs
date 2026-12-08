//! Bounded provider metadata reads. Each child owns its own process group.
use std::io::{self, BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};
use wait_timeout::ChildExt;

const LIMIT: usize = 8 * 1024 * 1024;

fn readable(fd: RawFd, deadline: Instant) -> Result<(), String> {
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err("Provider metadata read timed out".into());
        }
        let mut handle = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // The caller holds the pipe for this call. poll never takes ownership of it.
        let n = unsafe {
            libc::poll(
                &mut handle,
                1,
                left.as_millis().clamp(1, i32::MAX as u128) as i32,
            )
        };
        if n > 0 {
            return Ok(());
        }
        if n == 0 {
            continue;
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e.to_string());
        }
    }
}

pub(crate) struct Reader {
    child: Child,
    reaped: bool,
    stdout: BufReader<ChildStdout>,
}

impl Reader {
    pub fn spawn(exe: &str, args: &[&str], input: bool) -> Result<Self, String> {
        Self::spawn_command(Command::new(exe).args(args), input)
    }

    pub fn spawn_command(cmd: &mut Command, input: bool) -> Result<Self, String> {
        let mut child = cmd
            .stdin(if input { Stdio::piped() } else { Stdio::null() })
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .map_err(|e| {
                format!(
                    "Could not start {}: {e}",
                    cmd.get_program().to_string_lossy()
                )
            })?;
        let stdout = BufReader::new(child.stdout.take().expect("child stdout piped"));
        Ok(Self {
            child,
            stdout,
            reaped: false,
        })
    }

    pub fn write(&mut self, obj: &serde_json::Value) -> Result<(), String> {
        let input = self.child.stdin.as_mut().ok_or("No provider input pipe")?;
        let mut line = serde_json::to_vec(obj).map_err(|e| e.to_string())?;
        line.push(b'\n');
        // Metadata requests are small. A nonblocking write avoids stalling against a hung provider.
        if line.len() > 16384 {
            return Err("Provider request exceeds size limit".into());
        }
        let fd = input.as_raw_fd();
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags == -1 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } == -1
        {
            return Err(io::Error::last_os_error().to_string());
        }
        input.write_all(&line).map_err(|e| e.to_string())
    }

    fn read_until(&mut self, line: bool, deadline: Instant) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        loop {
            if self.stdout.buffer().is_empty() {
                readable(self.stdout.get_ref().as_raw_fd(), deadline)?;
            }
            let part = self.stdout.fill_buf().map_err(|e| e.to_string())?;
            if part.is_empty() {
                return if line {
                    Err("Provider closed before replying".into())
                } else {
                    Ok(out)
                };
            }
            let end = if line {
                part.iter().position(|b| *b == b'\n')
            } else {
                None
            };
            let n = end.map_or(part.len(), |pos| pos + 1);
            if n > LIMIT - out.len() {
                return Err("Provider metadata response exceeds 8 MiB".into());
            }
            out.extend_from_slice(&part[..n]);
            self.stdout.consume(n);
            if end.is_some() {
                return Ok(out);
            }
        }
    }

    pub fn line(&mut self, deadline: Instant) -> Result<Vec<u8>, String> {
        self.read_until(true, deadline)
    }

    pub fn finish(&mut self, timeout: Duration) -> Result<Vec<u8>, String> {
        let deadline = Instant::now() + timeout;
        let out = self.read_until(false, deadline)?;
        let status = self
            .child
            .wait_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|e| e.to_string())?
            .ok_or("Provider process timed out")?;
        self.reaped = true;
        if !status.success() {
            return Err(format!("Provider discovery failed ({status})"));
        }
        Ok(out)
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.child.stdin.take();
        if !self.reaped {
            // process_group(0) creates a private group with the child's PID as its PGID.
            unsafe {
                libc::kill(-(self.child.id() as i32), libc::SIGKILL);
            }
            let _ = self.child.wait();
        }
    }
}
