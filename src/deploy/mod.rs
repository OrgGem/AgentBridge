//! Move an existing owner-supervised native release between Git commits.
use clap::Parser;
use regex::Regex;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
mod release;
mod services;
mod snapshot;
type Result<T> = std::result::Result<T, String>;
const SKILL: &str = "skill/agent-bridge";
const CLI: &str = "bin/agent-bridge";
const MCP: &str = "bin/agent-bridge-mcp";
fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}
fn refused(code: &str, why: &str) -> String {
    format!("REFUSED {code}: {why}")
}
fn uid() -> u32 {
    unsafe { libc::getuid() }
}
fn path(p: &Path) -> Result<&str> {
    p.to_str()
        .ok_or_else(|| "Deployment paths must be UTF-8".into())
}
fn sha(s: &str) -> bool {
    s.len() == 40
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}
fn priv_dir(p: &Path) -> Result<()> {
    let m = fs::symlink_metadata(p).map_err(err)?;
    if !m.is_dir() || m.uid() != uid() || m.mode() & 0o7777 != 0o700 {
        return Err(refused(
            "PRIVATE_DIRECTORY",
            "an owner-private (0700) directory is required",
        ));
    }
    Ok(())
}
fn private(p: &Path) -> Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(p)
        .map_err(err)?;
    let m = f.metadata().map_err(err)?;
    if !m.is_file() || m.uid() != uid() || m.mode() & 0o077 != 0 {
        return Err(refused(
            "PRIVATE_FILE",
            "an owner-private regular file is required",
        ));
    }
    Ok(f)
}
fn read_json(p: &Path) -> Result<Value> {
    serde_json::from_reader(private(p)?).map_err(|_| {
        format!(
            "Invalid private JSON in {}",
            p.file_name().unwrap_or_default().to_string_lossy()
        )
    })
}
fn read_plist(p: &Path) -> Result<plist::Value> {
    plist::from_reader(private(p)?).map_err(|_| "Invalid broker plist".into())
}
fn args(pl: &plist::Value) -> Result<Vec<String>> {
    pl.as_dictionary()
        .and_then(|d| d.get("ProgramArguments"))
        .and_then(plist::Value::as_array)
        .and_then(|v| v.iter().map(|v| v.as_string().map(str::to_owned)).collect())
        .ok_or_else(|| refused("SERVICE_UNREADABLE", "invalid ProgramArguments"))
}
fn atomic(p: &Path, bytes: &[u8]) -> Result<()> {
    let parent = p.parent().ok_or("Path requires a parent directory")?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent).map_err(err)?;
    tmp.write_all(bytes)
        .and_then(|_| tmp.as_file().sync_all())
        .map_err(err)?;
    tmp.persist(p).map_err(err)?;
    File::open(parent).and_then(|f| f.sync_all()).map_err(err)
}
fn write_json(path: &Path, value: &Value) -> Result<()> {
    let mut data = serde_json::to_vec_pretty(value).map_err(err)?;
    data.push(b'\n');
    atomic(path, &data)
}
fn pin(link: &Path, target: &Path) -> Result<()> {
    let parent = link.parent().ok_or("Missing parent of skill pin")?;
    let tmp = tempfile::tempdir_in(parent).map_err(err)?;
    let staged = tmp.path().join("pin");
    std::os::unix::fs::symlink(target, &staged).map_err(err)?;
    fs::rename(staged, link).map_err(err)?;
    File::open(parent).and_then(|f| f.sync_all()).map_err(err)
}
#[derive(Parser)]
#[command(
    about = "Deploy or roll back an existing native launchd installation",
    long_about = "Deploy an existing native macOS launchd installation. Each release lives under <runtime>/<kind>-runtime/releases/<40-hex-commit>/skill/agent-bridge. The broker runs bin/agent-bridge and the facade runs bin/agent-bridge-mcp relative to that skill. The .agents, .codex and .claude skill pins name the facade release.\n\nTargets require Cargo.toml and Cargo.lock on origin/main. A dry run checks pins, Git ancestry and live broker activity. Rollback restores service definitions and pins while keeping live correspondence."
)]
struct Options {
    /// Revision to build and deploy.
    #[arg(
        long,
        required_unless_present = "rollback",
        conflicts_with = "rollback"
    )]
    commit: Option<String>,
    /// Restore a private snapshot created by an earlier deployment.
    #[arg(long, value_name = "SNAPSHOT")]
    rollback: Option<PathBuf>,
    /// Clean Git checkout used to resolve and build the target revision.
    #[arg(long, default_value = ".")]
    repo: PathBuf,
    /// Comma-separated subset of cli,broker,facade.
    #[arg(long,default_value="cli,broker,facade",value_delimiter=',',value_parser=["cli","broker","facade"])]
    components: Vec<String>,
    /// Check the installation and print the steps before making any changes.
    #[arg(long)]
    dry_run: bool,
    /// Allow a target missing commits deployed in a selected component.
    #[arg(long)]
    allow_non_ancestor: bool,
}
struct Layout {
    repo: PathBuf,
    runtime: PathBuf,
    facade: PathBuf,
    profile: PathBuf,
    agents: PathBuf,
    socket: PathBuf,
    state: PathBuf,
    broker_label: String,
    pins: Vec<PathBuf>,
}
impl Layout {
    fn new(repo: PathBuf, home: &Path) -> Result<Self> {
        let runtime = home.join(".local/share/agent-bridge");
        let socket = runtime.join("bridge.sock");
        let cfgpath = home.join(".config/agent-bridge/deploy.json");
        let config = if cfgpath.try_exists().map_err(err)? {
            read_json(&cfgpath)?
        } else {
            json!({})
        };
        let name = config
            .get("facade_runtime")
            .map(|v| v.as_str().ok_or("Invalid facade_runtime"))
            .transpose()?
            .unwrap_or("facade-runtime");
        if name.is_empty()
            || name == "."
            || name == ".."
            || name == "broker-runtime"
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        {
            return Err(refused(
                "DEPLOY_CONFIG_INVALID",
                "facade_runtime must be a distinct folder name",
            ));
        }
        let profile = config
            .get("tunnel_profile")
            .map(|v| v.as_str().ok_or("Invalid tunnel_profile"))
            .transpose()?
            .unwrap_or("~/.config/agent-bridge/facade/tunnel.yaml");
        let profile = profile
            .strip_prefix("~/")
            .map(|s| home.join(s))
            .unwrap_or_else(|| PathBuf::from(profile));
        if !profile.is_absolute() {
            return Err(refused(
                "DEPLOY_CONFIG_INVALID",
                "use an absolute tunnel profile path",
            ));
        }
        let prefix = format!("{:x}", Sha256::digest(path(&socket)?.as_bytes()));
        Ok(Self {
            repo,
            runtime: runtime.clone(),
            facade: runtime.join(name),
            profile,
            agents: home.join("Library/LaunchAgents"),
            state: socket.with_extension("state"),
            socket,
            broker_label: format!("com.agent-bridge.broker.{}", &prefix[..16]),
            pins: [".agents", ".codex", ".claude"]
                .iter()
                .map(|dir| home.join(dir).join("skills/agent-bridge"))
                .collect(),
        })
    }
    fn release(&self, kind: &str, sha: &str) -> PathBuf {
        let p = if kind == "broker" {
            self.runtime.join("broker-runtime")
        } else {
            self.facade.clone()
        };
        p.join("releases").join(sha)
    }
    fn plist(&self) -> PathBuf {
        self.agents.join(format!("{}.plist", self.broker_label))
    }
    fn release_id(&self, kind: &str, p: &Path, suffix: &str) -> Result<String> {
        let prefix = self.release(kind, "");
        let rel = p
            .strip_prefix(&prefix)
            .map_err(|_| refused("NATIVE_LAYOUT_REQUIRED", "expected a pinned native release"))?;
        let mut parts = rel.components();
        let id = parts
            .next()
            .and_then(|c| c.as_os_str().to_str())
            .ok_or("Missing release id")?;
        if !sha(id) || parts.as_path() != Path::new(suffix) {
            return Err(refused(
                "NATIVE_LAYOUT_REQUIRED",
                "the executable or skill is outside the native release layout",
            ));
        }
        Ok(id.into())
    }
    fn pins(&self) -> Result<BTreeMap<String, String>> {
        self.pins
            .iter()
            .map(|pin| {
                let s = fs::read_link(pin).map_err(|_| {
                    refused(
                        "PIN_NOT_A_LINK",
                        "all three skill pins must be symbolic links",
                    )
                })?;
                self.release_id("facade", &s, SKILL)?;
                Ok((path(pin)?.to_owned(), path(&s)?.to_owned()))
            })
            .collect()
    }
    fn broker(&self, p: &Path) -> Result<String> {
        let doc = read_plist(p)?;
        if doc
            .as_dictionary()
            .and_then(|v| v.get("Label"))
            .and_then(|v| v.as_string())
            != Some(&self.broker_label)
        {
            return Err(refused(
                "BROKER_SERVICE_UNREADABLE",
                "unexpected broker label",
            ));
        }
        let a = args(&doc)?;
        let socket = path(&self.socket)?;
        if a.len() < 4 || a[1..4] != ["--socket", socket, "serve"] {
            return Err(refused(
                "NATIVE_LAYOUT_REQUIRED",
                "broker must run a native executable with --socket PATH serve",
            ));
        }
        // The snapshot and quiet checks must observe the same state the job serves.
        let mut rest = a[4..].iter();
        while let Some(arg) = rest.next() {
            let value = if arg == "--state-dir" {
                Some(
                    rest.next()
                        .ok_or("Missing broker state directory")?
                        .as_str(),
                )
            } else {
                arg.strip_prefix("--state-dir=")
            };
            if value.is_some_and(|v| Path::new(v) != self.state)
                || arg == "--socket"
                || arg.starts_with("--socket=")
            {
                return Err(refused(
                    "NATIVE_LAYOUT_REQUIRED",
                    "broker must use this installation's socket and state directory",
                ));
            }
        }
        self.release_id("broker", Path::new(&a[0]), &format!("{SKILL}/{CLI}"))
    }
    fn profile_text(&self) -> Result<String> {
        let mut data = String::new();
        private(&self.profile)?
            .take(1024 * 1024 + 1)
            .read_to_string(&mut data)
            .map_err(|_| "Cannot read private tunnel profile")?;
        if data.len() > 1024 * 1024 {
            return Err(refused(
                "FACADE_PROFILE_UNREADABLE",
                "profile exceeds size limit",
            ));
        }
        Ok(data)
    }
    fn profile_id(&self, text: &str) -> Result<String> {
        let regex = Regex::new(&format!(
            "{}/([a-f0-9]{{40}})/{SKILL}/{MCP}(?:[[:space:]\"']|$)",
            regex::escape(path(&self.facade.join("releases"))?)
        ))
        .map_err(err)?;
        let ids: BTreeSet<_> = regex.captures_iter(text).map(|c| c[1].to_owned()).collect();
        // One revision across the profile. Never echo any original profile text.
        let references = Regex::new(&format!(
            "{}/([a-f0-9]{{40}})/",
            regex::escape(path(&self.facade.join("releases"))?)
        ))
        .map_err(err)?;
        let all: BTreeSet<_> = references
            .captures_iter(text)
            .map(|c| c[1].to_owned())
            .collect();
        if ids.len() != 1 || ids != all {
            return Err(refused(
                "NATIVE_LAYOUT_REQUIRED",
                "tunnel profile must select one native agent-bridge-mcp release",
            ));
        }
        Ok(ids.into_iter().next().unwrap())
    }
    fn point_profile(&self, old: &str, new: &str) -> Result<()> {
        let text = self.profile_text()?;
        if self.profile_id(&text)? != old {
            return Err("Tunnel profile changed during deployment".into());
        }
        let old = format!("{}/", self.release("facade", old).display());
        let new = format!("{}/", self.release("facade", new).display());
        atomic(&self.profile, text.replace(&old, &new).as_bytes())
    }
}
#[derive(Clone)]
struct Facade {
    sha: String,
    label: String,
    plist: PathBuf,
}
fn facade(layout: &Layout) -> Result<Facade> {
    let sha = layout.profile_id(&layout.profile_text()?)?;
    let mut found = None;
    for e in fs::read_dir(&layout.agents).map_err(err)? {
        let p = e.map_err(err)?.path();
        if p.extension().and_then(|v| v.to_str()) != Some("plist") {
            continue;
        }
        let Ok(file) = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&p)
        else {
            continue;
        };
        if !file.metadata().is_ok_and(|m| {
            m.is_file() && m.uid() == uid() && m.mode() & 0o022 == 0 && m.len() <= 1024 * 1024
        }) {
            continue;
        }
        let Ok(pl) = plist::Value::from_reader(file) else {
            continue;
        };
        if !args(&pl).is_ok_and(|a| a.iter().any(|s| Path::new(s) == layout.profile)) {
            continue;
        }
        let label = pl
            .as_dictionary()
            .and_then(|d| d.get("Label"))
            .and_then(|v| v.as_string())
            .ok_or("Facade plist is missing a label")?;
        if !label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || found.is_some()
        {
            return Err(refused(
                "FACADE_SERVICE_AMBIGUOUS",
                "expected one matching launchd job",
            ));
        }
        found = Some(Facade {
            sha: sha.clone(),
            label: label.into(),
            plist: p,
        });
    }
    found.ok_or_else(|| {
        refused(
            "FACADE_SERVICE_MISSING",
            "no launchd job runs this tunnel profile",
        )
    })
}
struct Live {
    pins: BTreeMap<String, String>,
    cli: String,
    broker: String,
    facade: Option<Facade>,
}
impl Live {
    fn read(layout: &Layout, with_facade: bool) -> Result<Self> {
        let pins = layout.pins()?;
        let ids: BTreeSet<_> = pins
            .values()
            .map(|p| layout.release_id("facade", Path::new(p), SKILL))
            .collect::<Result<_>>()?;
        if ids.len() != 1 {
            return Err(refused(
                "PINS_DISAGREE",
                "skill pins point at different revisions",
            ));
        }
        Ok(Self {
            cli: ids.into_iter().next().unwrap(),
            pins,
            broker: layout.broker(&layout.plist())?,
            facade: with_facade.then(|| facade(layout)).transpose()?,
        })
    }
    fn versions(&self) -> Value {
        json!({"cli":self.cli,"broker":self.broker,"facade":self.facade.as_ref().map(|f|&f.sha)})
    }
}
struct Snapshot {
    rows: Vec<Value>,
    messages: Vec<Value>,
    channels: Vec<Value>,
    counts: BTreeMap<String, usize>,
}
impl Snapshot {
    fn read(layout: &Layout) -> Result<Self> {
        let routes = read_json(&layout.state.join("routes.json"))?;
        let msg = read_json(&layout.state.join("correspondence.json"))?;
        let rows = routes["endpoints"]
            .as_array()
            .ok_or("Invalid endpoints")?
            .clone();
        let channels = routes["channels"]
            .as_array()
            .ok_or("Invalid channels")?
            .clone();
        let messages = msg["messages"]
            .as_array()
            .ok_or("Invalid correspondence")?
            .clone();
        let mut counts = BTreeMap::new();
        for m in &messages {
            *counts
                .entry(
                    m["state"]
                        .as_str()
                        .ok_or("Invalid message state")?
                        .to_owned(),
                )
                .or_default() += 1;
        }
        Ok(Self {
            rows,
            messages,
            channels,
            counts,
        })
    }
    fn quiet(&self) -> Result<usize> {
        if self.counts.get("dispatching").copied().unwrap_or(0) > 0 {
            return Err(refused("DELIVERIES_IN_FLIGHT", "a message is dispatching"));
        }
        let closing: BTreeSet<_> = self
            .rows
            .iter()
            .filter_map(|r| r["closing"].as_str())
            .collect();
        if self.messages.iter().any(|m| {
            m["close_request"]["close_id"]
                .as_str()
                .is_some_and(|id| closing.contains(id))
                && matches!(
                    m["state"].as_str(),
                    Some("dispatching" | "submitted" | "in_progress" | "uncertain")
                )
        }) {
            return Err(refused("CLOSE_HANDOFF_OPEN", "a close handoff is active"));
        }
        Ok(closing.len())
    }
}
fn quiet(layout: &Layout, services: bool) -> Result<(Value, Snapshot)> {
    let cli = layout.pins[0].join(CLI);
    let ping = services::cli(&cli, &layout.socket, &["ping"]).map_err(|_| {
        refused(
            "BROKER_UNREACHABLE",
            "the pinned CLI did not receive a ping",
        )
    })?;
    if ping["correspondence_lost"] != false {
        return Err(refused(
            "CORRESPONDENCE_LOST",
            "broker correspondence health is lost or unknown",
        ));
    }
    let snapshot = Snapshot::read(layout)?;
    if services {
        snapshot.quiet()?;
        let waits = services::cli(&cli, &layout.socket, &["retention", "--live"])?;
        match waits["active_waits"].as_u64() {
            Some(0) => (),
            Some(_) => return Err(refused("WAITS_ACTIVE", "one or more callers await a reply")),
            None => {
                return Err(refused(
                    "BROKER_UNREACHABLE",
                    "active wait count unavailable",
                ));
            }
        }
    }
    Ok((ping, snapshot))
}
fn point_broker(layout: &Layout, old: &str, id: &str) -> Result<()> {
    let p = layout.plist();
    if layout.broker(&p)? != old {
        return Err("Broker plist changed during deployment".into());
    }
    let mut doc = read_plist(&p)?;
    let d = doc.as_dictionary_mut().ok_or("Invalid broker plist")?;
    let a = d
        .get_mut("ProgramArguments")
        .and_then(|v| v.as_array_mut())
        .ok_or("Invalid broker arguments")?;
    a[0] = path(&layout.release("broker", id).join(SKILL).join(CLI))?.into();
    d.insert("ProcessType".into(), "Interactive".into());
    let mut data = vec![];
    plist::to_writer_xml(&mut data, &doc).map_err(err)?;
    atomic(&p, &data)
}
fn check_build(ping: &Value) -> Result<()> {
    if !ping["build"].is_string()
        || ping["build"] != ping["cli_build"]
        || ping["warning"].as_str().is_some_and(|s| !s.is_empty())
    {
        return Err("CLI and broker builds differ".into());
    }
    if ping["correspondence_lost"] != false {
        return Err("Broker correspondence health check failed".into());
    }
    Ok(())
}
fn apply(
    layout: &Layout,
    live: &Live,
    options: &Options,
    id: &str,
    before: &Snapshot,
    result: &mut Value,
) -> Result<()> {
    let selected = |name: &str| options.components.iter().any(|s| s == name);
    let mut archived = BTreeSet::new();
    if let Some(f) = &live.facade {
        services::stop(&f.label, &mut result["actions"], "stop facade")?
    }
    if selected("broker") {
        services::stop(&layout.broker_label, &mut result["actions"], "stop broker")?;
        point_broker(layout, &live.broker, id)?;
        let log = snapshot::Log::position(layout);
        services::start(&layout.plist(), &mut result["actions"], "start broker")?;
        services::ping(
            &layout.release("broker", id).join(SKILL).join(CLI),
            &layout.socket,
        )?;
        archived = log.and_then(|l| l.archived(layout)).unwrap_or_default();
    }
    if selected("cli") {
        let target = layout.release("facade", id).join(SKILL);
        for (p, old) in &live.pins {
            if fs::read_link(p).map_err(err)? != Path::new(old) {
                return Err("Skill pin changed during deployment".into());
            }
            pin(Path::new(p), &target)?;
        }
    }
    if let Some(f) = &live.facade {
        layout.point_profile(&f.sha, id)?;
        services::start(&f.plist, &mut result["actions"], "start facade")?
    }
    let after = Live::read(layout, live.facade.is_some())?;
    let versions = after.versions();
    if options.components.iter().any(|c| versions[c] != id) {
        return Err("Selected components do not all name the target".into());
    }
    let ping = services::ping(&layout.pins[0].join(CLI), &layout.socket)?;
    for (to, from) in [
        ("build", "build"),
        ("cli_build", "cli_build"),
        ("build_warning", "warning"),
        ("correspondence_lost", "correspondence_lost"),
        ("subscribers", "subscribers"),
    ] {
        result[to] = ping[from].clone()
    }
    result["cli_sha"] = json!(after.cli);
    result["broker_sha"] = json!(after.broker);
    result["facade_sha"] = versions["facade"].clone();
    result["broker_pid"] = json!(services::pid(&layout.broker_label));
    result["tunnel_pid"] = json!(after.facade.as_ref().and_then(|f| services::pid(&f.label)));
    result["pins"] = json!(after.pins.len());
    check_build(&ping)?;
    snapshot::compare(before, &Snapshot::read(layout)?, &archived, result)?;
    if live.facade.is_some() {
        result["facade_ready"] = json!(services::ready(layout));
        if result["facade_ready"] != true {
            return Err("Facade readiness check failed".into());
        }
    }
    Ok(())
}
fn deploy(layout: &Layout, options: &Options) -> Result<()> {
    let selected = |name: &str| options.components.iter().any(|s| s == name);
    let services = selected("broker") || selected("facade");
    let live = Live::read(layout, selected("facade"))?;
    let id = release::check(layout, options, &live)?;
    quiet(layout, services)?;
    let mut kinds = vec![];
    if selected("cli") || selected("facade") {
        kinds.push("facade")
    }
    if selected("broker") {
        kinds.push("broker")
    }
    println!("Current release pins {}", live.versions());
    println!("Target {id} for {}", options.components.join(", "));
    println!(
        "Build locked binaries in {} and snapshot existing pins and state.",
        kinds
            .iter()
            .map(|s| layout.release(s, &id).display().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    );
    if selected("facade") {
        println!("Stop the facade.")
    }
    if selected("broker") {
        println!("Stop the broker, update its plist, start it and verify its socket.")
    }
    if selected("cli") {
        println!("Move the three CLI skill pins.")
    }
    if selected("facade") {
        println!("Update the tunnel profile, start the facade and check readiness.")
    }
    println!("Verify installed revisions, builds, routing and correspondence.");
    if options.dry_run {
        return Ok(());
    }
    if !services::available() {
        return Err(refused(
            "LAUNCHD_REQUIRED",
            "service deployment requires macOS launchd",
        ));
    }
    let started = Instant::now();
    release::build(layout, &id, &kinds)?;
    let executable = layout.release(kinds[0], &id).join(SKILL).join(CLI);
    services::cli(&executable, &layout.socket, &["ping"])
        .map_err(|_| refused("RELEASE_UNUSABLE", "the built CLI did not receive a ping"))?;
    let current = Live::read(layout, selected("facade"))?;
    if current.versions() != live.versions() || current.pins != live.pins {
        return Err("Deployment changed during build".into());
    }
    let (ping, _) = quiet(layout, services)?;
    let folder = snapshot::create(layout, &live, &id)?;
    println!(
        "Snapshot {}\nRollback with agent-bridge-deploy --rollback {:?}",
        folder.display(),
        folder
    );
    let mut result = json!({"sha":id,"components":options.components,"previous":live.versions(),"actions":{},"previous_broker_pid":services::pid(&layout.broker_label),"previous_subscribers":ping["subscribers"]});
    let outcome = (|| {
        let (_, before) = quiet(layout, services)?;
        if services {
            result["in_flight"] =
                json!({"dispatching":0,"closing":0,"waits":0,"stranded_closing":before.quiet()?})
        }
        apply(layout, &live, options, &id, &before, &mut result)
    })();
    if let Err(e) = &outcome {
        result["error"] = json!(e);
        if let Some(f) = &live.facade
            && result["actions"]["stop facade"]["exit"] == 0
        {
            let recover = (|| -> Result<()> {
                if services::loaded(&f.label)? {
                    services::stop(&f.label, &mut result["actions"], "stop facade for recovery")?
                }
                let current = layout.profile_id(&layout.profile_text()?)?;
                if current == id {
                    layout.point_profile(&id, &f.sha)?
                } else if current != f.sha {
                    return Err("Facade profile changed during recovery".into());
                }
                services::start(&f.plist, &mut result["actions"], "restart previous facade")
            })();
            result["facade_recovery"] =
                json!({"release":f.sha,"restarted":recover.is_ok(),"error":recover.err()});
        }
    }
    result["elapsed_seconds"] = json!(started.elapsed().as_secs_f64());
    write_json(&folder.join("result.json"), &result)?;
    println!("Receipt {}", folder.join("result.json").display());
    outcome
}
fn read_bytes(p: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    private(p)?.read_to_end(&mut bytes).map_err(err)?;
    Ok(bytes)
}
fn rollback(layout: &Layout, folder: &Path, dry_run: bool) -> Result<()> {
    priv_dir(folder)?;
    let folder = folder.canonicalize().map_err(err)?;
    if folder.parent() != Some(layout.runtime.canonicalize().map_err(err)?.as_path())
        || !folder
            .file_name()
            .is_some_and(|s| s.to_string_lossy().starts_with("deploy-"))
    {
        return Err(refused(
            "SNAPSHOT_UNUSABLE",
            "expected a deployment snapshot in this runtime directory",
        ));
    }
    let plist = layout.plist();
    let stored = folder.join(plist.file_name().unwrap());
    let broker_id = layout.broker(&stored)?;
    let saved_pins: BTreeMap<String, String> =
        serde_json::from_value(read_json(&folder.join("cli-pins.json"))?).map_err(err)?;
    let current_pins = layout.pins()?;
    if !saved_pins.keys().eq(current_pins.keys()) {
        return Err(refused(
            "SNAPSHOT_UNUSABLE",
            "the pin set does not belong to this installation",
        ));
    }
    for target in saved_pins.values() {
        layout.release_id("facade", Path::new(target), SKILL)?;
        require_binary(&Path::new(target).join(CLI))?;
    }
    require_binary(&layout.release("broker", &broker_id).join(SKILL).join(CLI))?;
    let saved_facade = if folder.join("facade.json").try_exists().map_err(err)? {
        let data = read_json(&folder.join("facade.json"))?;
        let id = data["release"]
            .as_str()
            .filter(|id| sha(id))
            .ok_or("Invalid saved facade revision")?;
        require_binary(&layout.release("facade", id).join(SKILL).join(MCP))?;
        Some((facade(layout)?, id.to_owned()))
    } else {
        None
    };
    let saved = read_bytes(&stored)?;
    let changed = if plist.try_exists().map_err(err)? {
        read_bytes(&plist)? != saved
    } else {
        true
    };
    println!(
        "Restore {} skill pins and the broker definition for {broker_id}.",
        saved_pins.len()
    );
    if saved_facade.is_some() {
        println!("Restore the facade release and verify readiness.")
    }
    println!("Verify broker readiness and CLI build after restoring pins.");
    if dry_run {
        return Ok(());
    }
    if !services::available() {
        return Err(refused(
            "LAUNCHD_REQUIRED",
            "rollback requires macOS launchd",
        ));
    }
    let mut result = json!({"actions":{},"previous_pins":current_pins});
    let outcome = (|| -> Result<()> {
        let broker_loaded = services::loaded(&layout.broker_label)?;
        if let Some((f, _)) = &saved_facade
            && services::loaded(&f.label)?
        {
            services::stop(&f.label, &mut result["actions"], "stop facade")?
        }
        if changed {
            if broker_loaded {
                services::stop(&layout.broker_label, &mut result["actions"], "stop broker")?
            }
            atomic(&plist, &saved)?;
        }
        if changed || !broker_loaded {
            services::start(&plist, &mut result["actions"], "start broker")?
        }
        for (p, t) in &saved_pins {
            pin(Path::new(p), Path::new(t))?
        }
        if let Some((f, id)) = &saved_facade {
            if f.sha != *id {
                layout.point_profile(&f.sha, id)?
            }
            services::start(&f.plist, &mut result["actions"], "start facade")?;
        }
        let ping = services::ping(&layout.pins[0].join(CLI), &layout.socket)?;
        result["build"] = ping["build"].clone();
        result["cli_build"] = ping["cli_build"].clone();
        check_build(&ping)?;
        if saved_facade.is_some() && !services::ready(layout) {
            return Err("Facade failed rollback readiness check".into());
        }
        Ok(())
    })();
    result["ok"] = json!(outcome.is_ok());
    if let Err(e) = &outcome {
        result["error"] = json!(e)
    }
    write_json(&folder.join("rollback.json"), &result)?;
    println!(
        "Rollback receipt {}",
        folder.join("rollback.json").display()
    );
    outcome
}
fn require_binary(p: &Path) -> Result<()> {
    let m = fs::symlink_metadata(p).map_err(err)?;
    if !m.is_file() || m.uid() != uid() || m.mode() & 0o022 != 0 || m.mode() & 0o100 == 0 {
        return Err("Release contains an unsafe executable".into());
    }
    Ok(())
}
pub fn run() -> Result<()> {
    let options = Options::parse();
    let home = std::env::home_dir().ok_or("Home directory unavailable")?;
    let layout = Layout::new(options.repo.clone(), &home)?;
    priv_dir(&layout.runtime)?;
    let lock = File::open(&layout.runtime).map_err(err)?;
    if options.dry_run {
        fs2::FileExt::try_lock_shared(&lock)
    } else {
        fs2::FileExt::try_lock_exclusive(&lock)
    }
    .map_err(|_| refused("DEPLOY_BUSY", "another deployment owns the runtime lock"))?;
    if let Some(folder) = &options.rollback {
        rollback(&layout, folder, options.dry_run)
    } else {
        deploy(&layout, &options)
    }
}

#[cfg(test)]
mod tests;
