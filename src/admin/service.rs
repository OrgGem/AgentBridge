use super::*;
use sha2::{Digest, Sha256};
use std::process::{Command, Stdio};
use wait_timeout::ChildExt;

#[derive(clap::Args)]
pub struct Common {
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long)]
    plist: Option<PathBuf>,
    #[arg(long)]
    generate_only: bool,
}
#[derive(clap::Args)]
pub struct Install {
    #[command(flatten)]
    common: Common,
    #[arg(long, default_value_t = 2048)]
    max_messages: usize,
    #[arg(long, conflicts_with = "retention_ttl")]
    retention_prepare: bool,
    #[arg(long)]
    retention_ttl: bool,
}
struct Service {
    label: String,
    path: PathBuf,
    dir: PathBuf,
    args: Vec<String>,
}
impl Service {
    fn new(socket: &Path, o: &Common) -> Result<Self, String> {
        if !cfg!(target_os = "macos") && !o.generate_only {
            return Err("Installing or uninstalling a launchd service requires macOS".into());
        }
        let socket = absolute(socket)?;
        let pathstr = |p: &Path| {
            p.to_str()
                .map(str::to_owned)
                .ok_or_else(|| "Service paths must be UTF-8".to_string())
        };
        let socket_text = pathstr(&socket)?;
        let digest = format!("{:x}", Sha256::digest(socket_text.as_bytes()));
        let label = format!("com.agent-bridge.broker.{}", &digest[..16]);
        let dir = absolute(&state(&socket, o.state_dir.clone())?)?;
        let path = if let Some(p) = &o.plist {
            absolute(p)?
        } else {
            home()?
                .join("Library/LaunchAgents")
                .join(format!("{label}.plist"))
        };
        let args = vec![
            pathstr(&std::env::current_exe().map_err(err)?)?,
            "--socket".into(),
            socket_text,
            "serve".into(),
            "--state-dir".into(),
            pathstr(&dir)?,
            "--max-messages".into(),
        ];
        Ok(Self {
            label,
            path,
            dir,
            args,
        })
    }
}
fn launchctl(args: &[&str]) -> Result<(), String> {
    let mut child = Command::new("launchctl")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(err)?;
    let status = child.wait_timeout(Duration::from_secs(15)).map_err(err)?;
    if status.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }
    if !status.is_some_and(|s| s.success()) {
        return Err(
            "launchctl failed; inspect the generated plist and per-user service state".into(),
        );
    }
    Ok(())
}
pub(super) fn install(socket: &Path, o: Install) -> Result<Value, String> {
    if o.max_messages == 0 || (o.retention_ttl && o.max_messages > 2048) {
        return Err("Invalid message retention limit".into());
    }
    let service = Service::new(socket, &o.common)?;
    if o.common.generate_only && o.common.plist.is_none() {
        return Err("--generate-only requires an explicit --plist review path".into());
    }
    let parent = service.path.parent().ok_or("Invalid plist path")?;
    mkdir(parent)?;
    if o.common.generate_only
        && home()?
            .join("Library/LaunchAgents")
            .canonicalize()
            .ok()
            .as_ref()
            == Some(&parent.canonicalize().map_err(err)?)
    {
        return Err("Generate review plists outside LaunchAgents to avoid login activation".into());
    }
    let mut args = service.args;
    args.push(o.max_messages.to_string());
    if o.retention_ttl {
        args.push("--retention-ttl".into())
    } else if o.retention_prepare {
        args.push("--retention-prepare".into())
    }
    let config = json!({"Label":service.label,"ProgramArguments":args,"RunAtLoad":true,"KeepAlive":true,
        "ThrottleInterval":10,"ProcessType":"Interactive","StandardOutPath":service.dir.join("service.stdout.log"),
        "StandardErrorPath":service.dir.join("service.stderr.log"),"Umask":63});
    let mut bytes = vec![];
    plist::to_writer_xml(&mut bytes, &config).map_err(err)?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&service.path)
        .map_err(err)?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(err)?;
    if o.common.generate_only {
        return Ok(json!({"plist":service.path,"installed":false,"generated":true}));
    }
    mkdir(&service.dir)?;
    let m = fs::symlink_metadata(&service.dir).map_err(err)?;
    if !m.is_dir() || m.uid() != unsafe { libc::getuid() } || m.mode() & 0o077 != 0 {
        return Err("Service state directory must be owner-private (0700); plist retained".into());
    }
    launchctl(&[
        "bootstrap",
        &format!("gui/{}", unsafe { libc::getuid() }),
        service.path.to_str().ok_or("Invalid plist path")?,
    ])?;
    Ok(json!({"plist":service.path,"installed":true,"label":service.label}))
}
pub(super) fn uninstall(socket: &Path, o: Common) -> Result<Value, String> {
    let service = Service::new(socket, &o)?;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&service.path)
        .map_err(err)?;
    check_regular(&file, false)?;
    let inode = file.metadata().map_err(err)?;
    let config: Value = plist::from_reader(file).map_err(err)?;
    let invalid = "Plist does not match this broker service";
    let args = config["ProgramArguments"].as_array().ok_or(invalid)?;
    let n = service.args.len();
    if config["Label"] != service.label
        || args.len() <= n
        || args.len() > n + 2
        || !args
            .iter()
            .zip(&service.args)
            .all(|(a, b)| a.as_str() == Some(b))
    {
        return Err(invalid.into());
    }
    let count = args[n].as_str().ok_or(invalid)?;
    if count.starts_with('0') || count.is_empty() || !count.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid.into());
    }
    if let Some(mode) = args.get(n + 1) {
        match mode.as_str() {
            Some("--retention-prepare") => (),
            Some("--retention-ttl") if count.parse::<usize>().is_ok_and(|v| v <= 2048) => (),
            _ => return Err(invalid.into()),
        }
    }
    if !o.generate_only {
        launchctl(&[
            "bootout",
            &format!("gui/{}/{}", unsafe { libc::getuid() }, service.label),
        ])?
    }
    let current = fs::symlink_metadata(&service.path).map_err(err)?;
    if current.ino() != inode.ino() || current.dev() != inode.dev() {
        return Err("Plist changed during uninstall".into());
    }
    fs::remove_file(&service.path).map_err(err)?;
    Ok(json!({"plist":service.path,"installed":false,"removed":true}))
}
