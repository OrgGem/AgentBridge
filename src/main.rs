use agent_bridge::{admin, broker, cli, mcp, sessions, usage, wire};
use clap::{Parser, Subcommand};
use std::{path::PathBuf, process::ExitCode};

#[derive(Parser)]
#[command(
    version,
    about = "Local correspondence between explicitly registered agent sessions"
)]
struct Args {
    /// Unix socket used by the broker
    #[arg(long, default_value_os_t = wire::default_socket())]
    socket: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Plan, install or remove a cooperative Codex PreToolUse hook
    CodexHook {
        #[arg(value_parser=["status","install","uninstall"])]
        action: String,
        #[arg(long)]
        apply: bool,
    },
    /// Start the local Unix socket broker
    #[command(disable_help_flag = true)]
    Serve {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Start the MCP server
    #[command(disable_help_flag = true)]
    Mcp {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    #[command(flatten)]
    Client(cli::Command),
    #[command(flatten)]
    Admin(admin::Command),
    #[command(flatten)]
    Sessions(sessions::Command),
    #[command(flatten)]
    Usage(usage::Command),
}

fn run(args: Args) -> Result<i32, String> {
    let path = wire::expand_home(&args.socket);
    match args.command {
        Command::CodexHook { action, apply } => {
            wire::output(&agent_bridge::hook::config::configure(
                &path, &action, apply,
            )?)?;
            Ok(0)
        }
        Command::Serve { args } => broker::serve(&path, &args).map(|()| 0),
        Command::Mcp { args } => {
            let path = path.to_str().ok_or("MCP socket path must be UTF-8")?;
            let mut options = vec!["--socket".to_string(), path.to_string()];
            options.extend(args);
            mcp::run(&options).map(|()| 0)
        }
        Command::Client(cmd) => cli::run(&path, cmd),
        Command::Admin(cmd) => admin::run(&path, cmd),
        Command::Usage(cmd) => usage::run(&path, cmd),
        Command::Sessions(cmd) => sessions::run(&path, cmd),
    }
}

fn main() -> ExitCode {
    match run(Args::parse()) {
        Ok(code) => ExitCode::from(code as u8),
        Err(e) => {
            let _ = wire::output(&serde_json::json!({"error":e}));
            ExitCode::FAILURE
        }
    }
}
