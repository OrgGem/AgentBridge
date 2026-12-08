use clap::Subcommand;
use serde_json::{Value, json};
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::wire::{output, request};
pub(crate) mod policy;
mod receipts;
pub mod retention;
pub(crate) mod retro;
mod service;
pub(crate) mod worktrees;

#[derive(Subcommand)]
pub enum Command {
    /// Read the owner's model defaults and denylist.
    Policy {
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Append and query owner-private project retrospectives.
    #[command(subcommand)]
    Retro(retro::Action),
    /// Verify receipt-backed claims and optionally send a handover.
    Handover(receipts::Handover),
    /// Capture child output and publish a verifiable local run receipt.
    Run(receipts::Run),
    /// Preview the effect of correspondence retention.
    Retention(retention::Args),
    /// Generate or install a per-user launchd service.
    InstallService(service::Install),
    /// Remove a matching per-user launchd service.
    UninstallService(service::Common),
    /// Manage local agent worktrees.
    #[command(subcommand)]
    Wt(worktrees::Action),
}
pub fn run(socket: &Path, cmd: Command) -> Result<i32, String> {
    let result = match cmd {
        Command::Policy { state_dir } => policy::load(&state(socket, state_dir)?)?,
        Command::Retro(action) => return retro::run(socket, action),
        Command::Retention(opts) => retention::run(socket, opts)?,
        Command::InstallService(opts) => service::install(socket, opts)?,
        Command::UninstallService(opts) => service::uninstall(socket, opts)?,
        Command::Run(opts) => return receipts::capture(socket, opts),
        Command::Handover(opts) => receipts::handover(socket, opts)?,
        Command::Wt(action) => return worktrees::run(action),
    };
    output(&result)?;
    Ok(0)
}
fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}
fn home() -> Result<PathBuf, String> {
    std::env::home_dir().ok_or_else(|| "Home directory unavailable".into())
}
fn expand(path: &Path) -> Result<PathBuf, String> {
    Ok(match path.strip_prefix("~") {
        Ok(rest) => home()?.join(rest),
        Err(_) => path.to_owned(),
    })
}
fn absolute(path: &Path) -> Result<PathBuf, String> {
    std::path::absolute(expand(path)?).map_err(err)
}
pub fn state(socket: &Path, path: Option<PathBuf>) -> Result<PathBuf, String> {
    match path {
        Some(p) => expand(&p),
        None => Ok(absolute(socket)?.with_extension("state")),
    }
}
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, false)
}
fn mkdir(path: &Path) -> Result<(), String> {
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .map_err(err)
}
fn check_regular(file: &File, private: bool) -> Result<(), String> {
    let m = file.metadata().map_err(err)?;
    if !m.is_file() {
        return Err("not a regular file".into());
    }
    if private && (m.uid() != unsafe { libc::getuid() } || m.mode() & 0o077 != 0) {
        return Err("file must be an owner-private regular file".into());
    }
    Ok(())
}
fn locked(path: &Path, private: bool) -> Result<File, String> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(err)?;
    check_regular(&f, private)?;
    fs2::FileExt::lock_shared(&f).map_err(err)?;
    Ok(f)
}
fn append(path: &Path, row: &Value) -> Result<(), String> {
    append_row(path, row, false)
}
fn append_row(path: &Path, row: &Value, once: bool) -> Result<(), String> {
    use std::io::{BufRead, BufReader};
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    mkdir(parent)?;
    let mut f = OpenOptions::new()
        .read(once)
        .append(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(err)?;
    check_regular(&f, false)?;
    if f.metadata().map_err(err)?.uid() != unsafe { libc::getuid() } {
        return Err("retro ledger must be owned by the current user".into());
    }
    fs2::FileExt::lock_exclusive(&f).map_err(err)?;
    let current = fs::symlink_metadata(path).map_err(err)?;
    let opened = f.metadata().map_err(err)?;
    if !current.is_file()
        || current.dev() != opened.dev()
        || current.ino() != opened.ino()
        || current.nlink() != 1
    {
        return Err("Ledger must have a single stable owner-controlled path".into());
    }
    f.set_permissions(fs::Permissions::from_mode(0o600))
        .map_err(err)?;
    if once {
        for line in BufReader::new(&f).lines() {
            let line = line.map_err(err)?;
            if line.trim().is_empty() {
                continue;
            }
            let saved: Value = serde_json::from_str(&line).map_err(err)?;
            if saved["id"] == row["id"] {
                return if &saved == row {
                    Ok(())
                } else {
                    Err("Retrospective ID collision".into())
                };
            }
        }
    }
    let mut bytes = serde_json::to_vec(row).map_err(err)?;
    bytes.push(b'\n');
    f.write_all(&bytes)
        .and_then(|()| f.sync_all())
        .map_err(err)?;
    File::open(parent).and_then(|f| f.sync_all()).map_err(err)
}
fn rpc(socket: &Path, query: Value) -> Result<Value, String> {
    request(socket, &query, Duration::from_secs(10))
}
fn read_json(path: &Path) -> Result<Value, String> {
    serde_json::from_reader(File::open(path).map_err(err)?).map_err(err)
}
