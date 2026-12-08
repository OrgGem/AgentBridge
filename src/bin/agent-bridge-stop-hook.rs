use agent_bridge::{hook, wire};
use clap::Parser;
use std::{io, path::PathBuf};

#[derive(Parser)]
#[command(about = "Codex cooperative PreToolUse hook")]
struct Args {
    #[arg(long, default_value_os_t=wire::default_socket())]
    socket: PathBuf,
}
fn main() {
    let opts = Args::parse();
    let _ = hook::handle(&opts.socket, io::stdin().lock(), io::stdout().lock());
}
