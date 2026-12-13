use clap::{ArgGroup, Args, Subcommand};
use std::path::PathBuf;

#[derive(Subcommand)]
pub enum Command {
    /// Check broker readiness and the running build.
    Ping,
    /// Stop the broker, or request a cooperative stop for one registered Codex route.
    Stop {
        name: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        reason: Option<String>,
        #[arg(long)]
        channel: bool,
    },
    /// Bind a route to an exact transport, session and working directory.
    Register(Register),
    /// List the routes in a project.
    Routes {
        #[arg(long)]
        project: String,
        #[arg(long)]
        no_model: bool,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// List the channels in a project.
    Channels {
        #[arg(long)]
        project: String,
    },
    /// Bind a channel to an explicitly registered route.
    ChannelBind {
        name: String,
        #[arg(long)]
        project: String,
        #[arg(long)]
        owner: String,
        #[arg(long)]
        description: String,
        #[arg(long, default_value_t = 0)]
        expect_generation: i64,
    },
    /// Close one exact channel generation.
    ChannelClose {
        name: String,
        #[arg(long)]
        project: String,
        #[arg(long)]
        expect_generation: i64,
    },
    /// Post a message to a participant or channel.
    Send {
        #[command(flatten)]
        message: Addressed,
        #[arg(long, conflicts_with = "reply_deadline")]
        one_way: bool,
    },
    /// Post a request, print its ID immediately, and wait for a reply.
    Ask {
        #[command(flatten)]
        message: Addressed,
        #[arg(long, default_value_t = 60.0)]
        timeout: f64,
    },
    /// Post a reply pinned to the original return route.
    Reply {
        id: String,
        #[command(flatten)]
        content: Content,
    },
    /// Subscribe to a participant or channel event stream.
    Watch {
        #[command(flatten)]
        address: InboxAddress,
        #[arg(long)]
        after: Option<i64>,
        #[arg(long)]
        instance: Option<String>,
    },
    /// Inspect retained correspondence addressed to a route.
    Inbox {
        #[command(flatten)]
        address: InboxAddress,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        all: bool,
    },
    /// Wait for a reply to an existing message.
    Wait {
        id: String,
        #[arg(long, default_value_t = 60.0)]
        timeout: f64,
    },
    /// Read a retained message.
    Show { id: String },
    /// Read all retained messages in the conversation.
    Conversation { id: String },
    /// Mark a message as received.
    Ack { id: String },
    /// Record progress on a message.
    Progress {
        id: String,
        #[arg(long)]
        note: String,
    },
    /// Resolve a message with an explicit state and operator note.
    Resolve {
        id: String,
        #[arg(long, value_parser=["pending","submitted","done"])]
        state: String,
        #[arg(long)]
        note: String,
    },
    /// Dispatch one pending message to its registered route.
    Deliver {
        id: String,
        #[arg(long)]
        dry_run: bool,
        #[arg(long, default_value_t = 180.0)]
        timeout: f64,
    },
    /// Preview or apply a reviewed Codex archive manifest.
    ArchiveSweep(super::archive::Sweep),
    /// Claim an exact native archive handoff from the enrolled Codex chat.
    CloseOperator { id: String },
    /// Close or detach a registered session and record its retrospective.
    Close(Box<super::lifecycle::Close>),
    /// Label the transcript of a registered Claude peer.
    Title {
        name: String,
        #[arg(long)]
        project: String,
        #[arg(long)]
        force: bool,
    },
    /// Wake the exact registered Claude peer in its Desktop host.
    Wake {
        name: String,
        #[arg(long)]
        project: String,
        #[arg(long, default_value_t = 30.0)]
        timeout: f64,
    },
    /// Run agy acp for an editor with live model control for one named route.
    AgyAcp(super::agy_acp::Args),
    /// Read or change a registered participant's model.
    Model {
        name: String,
        #[arg(long)]
        project: String,
        #[arg(long = "set")]
        target: Option<String>,
        #[arg(long, default_value_t = 30.0)]
        timeout: f64,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Set the next-turn model of an explicitly registered Codex session by ID.
    CodexModel {
        id: String,
        #[arg(long)]
        model: String,
        #[arg(long, default_value_t = 10.0)]
        timeout: f64,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Retrieve a queued peer message from its exact addressed Codex thread.
    ReceiveCodex {
        id: String,
        #[arg(long)]
        reread: bool,
    },
}

#[derive(Args)]
pub struct Register {
    pub name: String,
    #[arg(long)]
    pub project: String,
    #[arg(long, default_value = "realtime", value_parser=["realtime","codex","claude","claude-peer","agy"])]
    pub transport: String,
    #[arg(long)]
    pub cwd: Option<PathBuf>,
    #[arg(long)]
    pub session: Option<String>,
    #[arg(long)]
    pub executable: Option<String>,
    #[arg(long)]
    pub discover: bool,
    #[arg(long)]
    pub new: bool,
    #[arg(long)]
    pub title: Option<String>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long, default_value_t = 180.0)]
    pub timeout: f64,
    #[arg(long, default_value="desktop", value_parser=["desktop","ide"])]
    pub host: String,
    #[arg(long,value_parser=["antigravity-ide","cursor","vscode"])]
    pub ide: Option<String>,
    #[arg(long, default_value="auto", value_parser=["auto","shared","saved"])]
    pub codex_mode: String,
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
}

#[derive(Args)]
#[command(group(ArgGroup::new("origin").required(true).args(["sender","sender_channel"])))]
#[command(group(ArgGroup::new("destination").required(true).args(["recipient","channel"])))]
pub struct Addressed {
    #[arg(long)]
    pub project: String,
    #[arg(long = "from")]
    pub sender: Option<String>,
    #[arg(long = "from-channel")]
    pub sender_channel: Option<String>,
    #[arg(long = "to")]
    pub recipient: Option<String>,
    #[arg(long)]
    pub channel: Option<String>,
    #[arg(long)]
    pub reply_deadline: Option<f64>,
    #[command(flatten)]
    pub content: Content,
}

#[derive(Args)]
pub struct Content {
    /// UTF-8 message file, or '-' to read standard input.
    #[arg(long)]
    pub file: PathBuf,
    #[arg(long)]
    pub key: String,
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
}

#[derive(Args)]
pub struct InboxAddress {
    pub name: Option<String>,
    #[arg(long)]
    pub project: String,
    #[arg(long)]
    pub channel: Option<String>,
}
