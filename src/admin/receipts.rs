use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};

#[derive(clap::Args)]
pub struct Run {
    #[arg(long)]
    label: String,
    #[arg(long)]
    cwd: Option<PathBuf>,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(trailing_var_arg=true,num_args=1..,allow_hyphen_values=true)]
    command: Vec<OsString>,
}
#[derive(clap::Args)]
pub struct Handover {
    #[arg(value_parser=["check"])]
    action: Option<String>,
    #[arg(long)]
    rows: PathBuf,
    #[arg(long)]
    head: String,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long)]
    project: Option<String>,
    #[arg(long = "from")]
    sender: Option<String>,
    #[arg(long = "to")]
    recipient: Option<String>,
    #[arg(long)]
    card: Option<String>,
    #[arg(long)]
    note_file: Option<PathBuf>,
}
fn sha(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}
fn local_id(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}
fn git_snapshot(cwd: &Path) -> (Option<String>, Option<bool>) {
    let read = |args: &[&str]| super::worktrees::git(cwd, args).ok();
    let head = read(&["rev-parse", "HEAD"]).filter(|s| sha(s));
    if head.is_none() {
        return (None, None);
    }
    (
        head,
        read(&["status", "--porcelain", "--untracked-files=normal"]).map(|s| !s.is_empty()),
    )
}
struct Pipe {
    read: File,
    write: File,
    target: RawFd,
    tty: bool,
}
impl Pipe {
    fn new(target: RawFd) -> io::Result<Self> {
        let tty = unsafe { libc::isatty(target) } == 1;
        let mut fds = [-1; 2];
        if tty {
            let mut term = std::mem::MaybeUninit::uninit();
            let mut size = std::mem::MaybeUninit::uninit();
            let status = unsafe { libc::tcgetattr(target, term.as_mut_ptr()) };
            if status < 0 {
                return Err(io::Error::last_os_error());
            }
            let status = unsafe { libc::ioctl(target, libc::TIOCGWINSZ, size.as_mut_ptr()) };
            if status < 0 {
                return Err(io::Error::last_os_error());
            }
            let mut term: libc::termios = unsafe { term.assume_init() };
            term.c_oflag &= !libc::OPOST;
            let status = unsafe {
                libc::openpty(
                    &mut fds[0],
                    &mut fds[1],
                    std::ptr::null_mut(),
                    std::ptr::addr_of_mut!(term),
                    size.as_mut_ptr(),
                )
            };
            if status < 0 {
                return Err(io::Error::last_os_error());
            }
        } else if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
            return Err(io::Error::last_os_error());
        }
        // Both descriptors now belong to Files, including on fcntl failure.
        let read = unsafe { File::from_raw_fd(fds[0]) };
        let write = unsafe { File::from_raw_fd(fds[1]) };
        for fd in fds {
            if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(Self {
            read,
            write,
            target,
            tty,
        })
    }
}
fn same_terminal() -> bool {
    if (unsafe { libc::isatty(1) } != 1) || (unsafe { libc::isatty(2) } != 1) {
        return false;
    }
    let mut a = std::mem::MaybeUninit::<libc::stat>::uninit();
    let mut b = std::mem::MaybeUninit::<libc::stat>::uninit();
    unsafe {
        libc::fstat(1, a.as_mut_ptr()) == 0
            && libc::fstat(2, b.as_mut_ptr()) == 0
            && a.assume_init().st_rdev == b.assume_init().st_rdev
    }
}
fn execute<F>(argv: &[OsString], cwd: &Path, shared: bool, mut emit: F) -> Result<i32, String>
where
    F: FnMut(&[u8], RawFd) -> Result<(), String>,
{
    let mut outputs = vec![Pipe::new(1).map_err(err)?];
    if !shared {
        outputs.push(Pipe::new(2).map_err(err)?);
    }
    let sigs = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP, libc::SIGWINCH];
    let mut signals = signal_hook::iterator::Signals::new(sigs).map_err(err)?;
    let separate = unsafe { libc::isatty(0) } != 1;
    let mut proc = Command::new(&argv[0]);
    proc.args(&argv[1..])
        .current_dir(cwd)
        .stdin(Stdio::inherit())
        .stdout(outputs[0].write.try_clone().map_err(err)?)
        .stderr(outputs.last().unwrap().write.try_clone().map_err(err)?);
    if separate {
        unsafe {
            proc.pre_exec(|| {
                if libc::setsid() < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            })
        };
    }
    let mut child = match proc.spawn() {
        Ok(c) => c,
        Err(e) => {
            emit(
                format!("{}: {e}\n", argv[0].to_string_lossy()).as_bytes(),
                2,
            )?;
            return Ok(if e.kind() == io::ErrorKind::NotFound {
                127
            } else {
                126
            });
        }
    };
    drop(proc);
    let pid = child.id() as libc::pid_t;
    let mut readers: Vec<_> = outputs
        .into_iter()
        .map(|p| (p.read, p.target, p.tty))
        .collect();
    let capture = (|| -> Result<i32, String> {
        let mut buf = [0; 65536];
        loop {
            for sig in signals.pending() {
                if sig == libc::SIGWINCH {
                    for (f, dest, tty) in &readers {
                        if *tty {
                            let mut size = std::mem::MaybeUninit::<libc::winsize>::uninit();
                            unsafe {
                                if libc::ioctl(*dest, libc::TIOCGWINSZ, size.as_mut_ptr()) == 0 {
                                    libc::ioctl(f.as_raw_fd(), libc::TIOCSWINSZ, size.as_ptr());
                                }
                            }
                        }
                    }
                } else if separate || sig != libc::SIGINT {
                    unsafe {
                        libc::kill(if separate { -pid } else { pid }, sig);
                    }
                }
            }
            if readers.is_empty()
                && let Some(status) = child.try_wait().map_err(err)?
            {
                return Ok(status
                    .code()
                    .unwrap_or_else(|| 128 + status.signal().unwrap_or(0)));
            }
            let mut polls: Vec<_> = readers
                .iter()
                .map(|(f, _, _)| libc::pollfd {
                    fd: f.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                })
                .collect();
            if unsafe { libc::poll(polls.as_mut_ptr(), polls.len() as _, 50) } < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                } else {
                    return Err(err(e));
                }
            }
            let mut closed = vec![];
            for (i, ((f, target, tty), poll)) in readers.iter_mut().zip(polls).enumerate() {
                if poll.revents == 0 {
                    continue;
                }
                match f.read(&mut buf) {
                    Ok(0) => closed.push(i),
                    Ok(n) => emit(&buf[..n], *target)?,
                    Err(e) if *tty && e.raw_os_error() == Some(libc::EIO) => closed.push(i),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
                    Err(e) => return Err(err(e)),
                }
            }
            for i in closed.into_iter().rev() {
                readers.remove(i);
            }
        }
    })();
    if capture.is_err() {
        unsafe {
            libc::kill(if separate { -pid } else { pid }, libc::SIGKILL);
        }
        let _ = child.wait();
    }
    capture
}
pub(super) fn capture(socket: &Path, o: Run) -> Result<i32, String> {
    let args = o
        .command
        .strip_prefix(&[OsString::from("--")])
        .unwrap_or(&o.command);
    if args.is_empty() || o.label.trim().is_empty() {
        return Err("RUN_INVALID: nonempty label and command required".into());
    }
    let cwd = expand(o.cwd.as_deref().unwrap_or(Path::new(".")))?
        .canonicalize()
        .map_err(err)?;
    if !cwd.is_dir() {
        return Err("RUN_INVALID: cwd must be a directory".into());
    }
    let root = absolute(&state(socket, o.state_dir)?)?.join("receipts");
    mkdir(&root)?;
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(&root)
        .map_err(err)?;
    if directory.metadata().map_err(err)?.uid() != unsafe { libc::getuid() } {
        return Err("Receipt directory must be owned by current user".into());
    }
    directory
        .set_permissions(fs::Permissions::from_mode(0o700))
        .map_err(err)?;
    let id = uuid::Uuid::new_v4().simple().to_string();
    let name = format!("{id}.log");
    let path = root.join(&name);
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(err)?;
    fs2::FileExt::lock_exclusive(&f).map_err(err)?;
    let (head, dirty) = git_snapshot(&cwd);
    let mut size = 0u64;
    let mut digest = Sha256::new();
    let mut stderr_open = false;
    let shared = same_terminal();
    let started = now();
    let code = execute(args, &cwd, shared, |bytes, target| {
        f.write_all(bytes).map_err(err)?;
        digest.update(bytes);
        size += bytes.len() as u64;
        if target == 2 {
            io::stderr().lock().write_all(bytes).map_err(err)?
        } else {
            let mut stdout = io::stdout().lock();
            stdout
                .write_all(bytes)
                .and_then(|_| stdout.flush())
                .map_err(err)?;
        }
        if target == 2 || shared {
            stderr_open = !bytes.ends_with(b"\n");
        }
        Ok(())
    })?;
    f.sync_all().map_err(err)?;
    let args: Vec<_> = args.iter().map(|v| v.to_string_lossy()).collect();
    let row = json!({"schema":"agent-bridge-run/1","id":id,"label":o.label,"argv":args,"cwd":cwd,"started":started,"finished":now(),
        "exit_code":code,"log":name,"log_sha256":format!("{:x}",digest.finalize()),"log_bytes":size,"capture":"routed",
        "log_order":if shared{"shared-pty"}else{"observed-read-order"},"head":head,"dirty":dirty});
    append(&root.join(format!("{id}.json")), &row)?;
    directory.sync_all().map_err(err)?;
    eprintln!("{}RUN_RECEIPT: {id}", if stderr_open { "\n" } else { "" });
    Ok(code)
}
struct Receipt {
    code: i64,
    head: Option<String>,
    kind: &'static str,
    log: Vec<u8>,
}
fn receipt(dir: &Path, reference: &str) -> Result<Receipt, String> {
    if reference.is_empty() {
        return Err("receipt must be a nonempty id or JSON path".into());
    }
    let local = local_id(reference);
    let path = if local {
        dir.join("receipts").join(format!("{reference}.json"))
    } else {
        expand(Path::new(reference))?
    };
    let source = locked(&path, local)?;
    let data: Value = serde_json::from_reader(&source).map_err(err)?;
    let (kind, logpath, code, head) = if data["schema"] == "agent-bridge-run/1" {
        let rid = data["id"]
            .as_str()
            .filter(|id| local_id(id))
            .ok_or("invalid bridge log reference")?;
        if data["log"] != format!("{rid}.log") {
            return Err("invalid bridge log reference".into());
        }
        check_regular(&source, true)?;
        (
            "bridge",
            path.with_file_name(format!("{rid}.log")),
            &data["exit_code"],
            &data["head"],
        )
    } else if data.get("exitCode").is_some()
        && path.file_name().and_then(|v| v.to_str()) == Some("result.json")
    {
        (
            "pool",
            path.with_file_name("command.log"),
            &data["exitCode"],
            &data["sourceCommit"],
        )
    } else if !local
        && data.get("exit_code").is_some()
        && data["log"].as_str().is_some_and(|s| !s.is_empty())
    {
        let lp = expand(Path::new(data["log"].as_str().unwrap()))?;
        (
            "external",
            path.parent().unwrap_or(Path::new(".")).join(lp),
            &data["exit_code"],
            &data["head"],
        )
    } else {
        return Err("unsupported receipt shape".into());
    };
    let mut log = vec![];
    locked(&logpath, kind == "bridge")?
        .read_to_end(&mut log)
        .map_err(err)?;
    if kind == "bridge" {
        if data["log_bytes"].as_u64() != Some(log.len() as u64) {
            return Err("log byte size mismatch".into());
        }
        if data["log_sha256"] != format!("{:x}", Sha256::digest(&log)) {
            return Err("log sha256 mismatch".into());
        }
    }
    let code = code
        .as_i64()
        .ok_or("receipt exit code must be an integer")?;
    let head = if head.is_null() || head == "" {
        None
    } else {
        Some(
            head.as_str()
                .filter(|s| sha(s))
                .ok_or("receipt head must be a full SHA or unknown")?
                .to_owned(),
        )
    };
    Ok(Receipt {
        code,
        head,
        kind,
        log,
    })
}
fn check(dir: &Path, o: &Handover) -> Result<Vec<Value>, String> {
    if !sha(&o.head) {
        return Err("HANDOVER_UNVERIFIED: head must be a full SHA".into());
    }
    let rows = read_json(&expand(&o.rows)?)
        .map_err(|e| format!("HANDOVER_UNVERIFIED: rows unreadable: {e}"))?;
    let rows = rows
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or("HANDOVER_UNVERIFIED: rows must be a nonempty JSON list")?;
    rows.iter()
        .enumerate()
        .map(|(i, row)| {
            let verify = || -> Result<Value, String> {
                if !row["claim"].as_str().is_some_and(|s| !s.trim().is_empty()) {
                    return Err("claim must be nonempty text".into());
                }
                let expected = row["exit"].as_i64().ok_or("row exit must be an integer")?;
                let figures = row["figures"]
                    .as_array()
                    .filter(|a| a.iter().all(|v| v.as_str().is_some_and(|s| !s.is_empty())))
                    .ok_or("figures must be a list of nonempty strings")?;
                let head = match row.get("head") {
                    Some(v) => v
                        .as_str()
                        .filter(|s| sha(s))
                        .ok_or("row head must be a full SHA")?,
                    None => &o.head,
                };
                let got = receipt(
                    dir,
                    row["receipt"]
                        .as_str()
                        .ok_or("receipt must be a nonempty id or JSON path")?,
                )?;
                if expected != got.code {
                    return Err(format!(
                        "exit mismatch: row {expected}, receipt {}",
                        got.code
                    ));
                }
                if let Some(found) = &got.head
                    && !head.eq_ignore_ascii_case(found)
                {
                    return Err(format!("head mismatch: receipt {found}, stated {head}"));
                }
                for figure in figures {
                    let needle = figure.as_str().unwrap().as_bytes();
                    if !got.log.windows(needle.len()).any(|w| w == needle) {
                        return Err(format!("figure not in log: {figure}"));
                    }
                }
                let mut result = row.clone();
                result["head"] = json!(head);
                result["recorded_head"] = json!(got.head);
                result["receipt_kind"] = json!(got.kind);
                result["verified"] = json!(true);
                Ok(result)
            };
            verify().map_err(|e| format!("HANDOVER_UNVERIFIED: row {}: {e}", i + 1))
        })
        .collect()
}
fn python_json(v: &Value) -> String {
    match v {
        Value::Array(a) => format!(
            "[{}]",
            a.iter().map(python_json).collect::<Vec<_>>().join(", ")
        ),
        _ => v.to_string(),
    }
}
fn cell(v: &Value) -> String {
    python_json(v).replace('|', "\\u007c")
}
pub(super) fn handover(socket: &Path, o: Handover) -> Result<Value, String> {
    let checked = check(&state(socket, o.state_dir.clone())?, &o)?;
    if o.action.is_some() {
        return Ok(json!({"verified":true,"head":o.head,"rows":checked}));
    }
    let take = |v: Option<String>| {
        v.filter(|s| !s.trim().is_empty())
            .ok_or("HANDOVER_UNVERIFIED: send requires --project, --from, --to and --card")
    };
    let (project, from, to, card) = (
        take(o.project)?,
        take(o.sender)?,
        take(o.recipient)?,
        take(o.card)?,
    );
    let mut lines=vec!["Verified handover".into(),format!("Card: {}",cell(&json!(card))),format!("Head: {}",cell(&json!(o.head))),
        "Verified = exit, literal figures and known recorded HEAD checked locally; no provenance authentication.".into(),
        "| Claim | Exit | Figures | Receipt reference | Verification | HEAD |".into(),"| --- | --- | --- | --- | --- | --- |".into()];
    for row in checked {
        let head = row["head"].as_str().unwrap();
        let mark = format!(
            "{}: {head}; recorded HEAD: {}",
            if head.eq_ignore_ascii_case(&o.head) {
                "handover head"
            } else {
                "earlier/different head"
            },
            row["recorded_head"].as_str().unwrap_or("unknown")
        );
        lines.push(format!(
            "| {} | {} | {} | {} | verified ({}) | {} |",
            cell(&row["claim"]),
            row["exit"],
            cell(&row["figures"]),
            cell(&row["receipt"]),
            row["receipt_kind"].as_str().unwrap(),
            cell(&json!(mark))
        ));
    }
    if let Some(note) = o.note_file {
        lines.extend([
            String::new(),
            "--- Unverified free-text note (verbatim) ---".into(),
            fs::read_to_string(expand(&note)?).map_err(err)?,
        ]);
    }
    let body = lines.join("\n");
    if body.len() > 32768 {
        return Err("HANDOVER_UNVERIFIED: message exceeds 32768 UTF-8 bytes".into());
    }
    let key = format!(
        "handover-{:x}",
        Sha256::digest(python_json(&json!([project, from, to, body])).as_bytes())
    );
    let sent = rpc(
        socket,
        json!({"op":"send","project":project,"sender":from,"recipient":to,"body":body,"key":key}),
    )?;
    crate::cli::push_if_peer(socket, sent)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_receipt_hash_and_head_are_required_for_checked_figure() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let receipts = dir.join("receipts");
        mkdir(&receipts).unwrap();
        let id = uuid::Uuid::new_v4().simple().to_string();
        let head = "a".repeat(40);
        let log = receipts.join(format!("{id}.log"));
        let text = b"4 passed\n";
        fs::write(&log, text).unwrap();
        fs::set_permissions(&log, fs::Permissions::from_mode(0o600)).unwrap();
        append(&receipts.join(format!("{id}.json")),&json!({"id":id,"schema":"agent-bridge-run/1","head":head,"log":format!("{id}.log"),
                "log_bytes":text.len(),"log_sha256":format!("{:x}",Sha256::digest(text)),"exit_code":0})).unwrap();
        let rows = dir.join("rows.json");
        fs::write(
            &rows,
            json!([{"claim":"tests pass","exit":0,"figures":["4 passed"],"receipt":id}])
                .to_string(),
        )
        .unwrap();
        let opts = Handover {
            action: Some("check".into()),
            rows,
            head,
            state_dir: None,
            project: None,
            sender: None,
            recipient: None,
            card: None,
            note_file: None,
        };
        assert_eq!(check(dir, &opts).unwrap()[0]["receipt_kind"], "bridge");
        fs::write(log, b"9 passed\n").unwrap();
        assert!(check(dir, &opts).unwrap_err().contains("sha256 mismatch"));
    }
}
