//! Subscription history and per-session token accounting from local records.
mod agy;
mod agy_quota;
mod analytics;
mod claude;
mod collector;
pub(crate) use collector::sample;
mod codex;
mod history;
mod session;
mod statusline;
mod store;
use crate::wire;
use clap::{Args, Subcommand};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

type Result<T> = std::result::Result<T, String>;
#[derive(Subcommand)]
pub enum Command {
    /// Read recorded subscription limits, reset events and burn rates
    Usage(Usage),
    /// Read the token counts of one exact session from its local records
    SessionUsage(SessionUsage),
}
#[derive(Args)]
pub struct Usage {
    #[arg(long, default_value="all", value_parser=["all","codex","claude","agy"])]
    provider: String,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long, default_value = "6h")]
    since: String,
    #[arg(long)]
    json: bool,
    #[arg(long)]
    events: bool,
    #[arg(long)]
    refresh: bool,
    #[arg(long)]
    seed_announcements: Option<PathBuf>,
    #[arg(long)]
    report_claude: Option<PathBuf>,
    /// Read a Claude Code statusLine event on stdin and display the recorded limits
    #[arg(long, conflicts_with_all = ["seed_announcements", "report_claude", "events", "refresh"])]
    report_claude_statusline: bool,
}
#[derive(Args)]
pub struct SessionUsage {
    name: Option<String>,
    #[arg(long)]
    project: Option<String>,
    #[arg(long,value_parser=["codex","claude","agy"])]
    provider: Option<String>,
    #[arg(long)]
    id: Option<String>,
    #[arg(long)]
    prices: Option<PathBuf>,
    #[arg(long)]
    json: bool,
}

pub fn run(socket: &Path, command: Command) -> Result<i32> {
    match command {
        Command::Usage(args) => history::run(socket, args)?,
        Command::SessionUsage(args) => {
            let (provider, id) = match (&args.name, &args.project, &args.provider, &args.id) {
                (Some(name), Some(project), None, None) => {
                    let routes = wire::request(
                        socket,
                        &json!({"op":"routes","project":project}),
                        Duration::from_secs(10),
                    )?;
                    let route = routes
                        .as_array()
                        .and_then(|all| all.iter().find(|r| r["name"] == name.as_str()))
                        .ok_or_else(|| {
                            format!("No participant {name:?} is registered in project {project:?}")
                        })?;
                    let provider = match route["transport"].as_str() {
                        Some("claude" | "claude-peer") => "claude",
                        Some("agy") => "agy",
                        Some("codex") => "codex",
                        _ => return Err("Registered transport has no session usage reader".into()),
                    };
                    (
                        provider.to_string(),
                        route["session"]
                            .as_str()
                            .ok_or("Missing route session")?
                            .into(),
                    )
                }
                (None, None, Some(provider), Some(sid)) => (provider.clone(), sid.clone()),
                _ => return Err("Use NAME --project P or --provider PROVIDER --id ID".into()),
            };
            let row = session::query(&provider, &id, args.prices.as_deref())?;
            if args.json {
                wire::output(&row)?;
            } else if let Some(obj) = row.as_object() {
                println!(
                    "{}",
                    obj.iter()
                        .map(|(k, v)| format!("{k}={}", crate::broker::python_json(v, false)))
                        .collect::<Vec<_>>()
                        .join(" ")
                );
            }
        }
    }
    Ok(0)
}

fn text(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}
fn time(v: &Value) -> Option<f64> {
    chrono::DateTime::parse_from_rfc3339(v.as_str()?)
        .ok()
        .map(|t| t.timestamp_micros() as f64 / 1e6)
}
fn home(variable: &str, default: &str) -> PathBuf {
    std::env::var_os(variable)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .map(|p| wire::expand_home(&p))
        .unwrap_or_else(|| wire::expand_home(Path::new(default)))
}

pub use history::brief;
pub(crate) use history::saved_codex_reset;
