use super::*;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};

#[derive(clap::Args)]
pub struct Common {
    #[arg(long)]
    project: String,
    #[arg(long)]
    store: Option<PathBuf>,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long)]
    json: bool,
}
#[derive(clap::Args)]
pub struct Add {
    #[command(flatten)]
    common: Common,
    #[arg(long)]
    card: String,
    #[arg(long)]
    runner: String,
    #[arg(long)]
    model: String,
    #[arg(long)]
    from_file: PathBuf,
    #[arg(long,value_parser=["stop","repeat","note"])]
    urgency: String,
    #[arg(long)]
    tags: String,
    #[arg(long)]
    tower: Option<String>,
    #[arg(long)]
    session: Option<String>,
    #[arg(long)]
    notify: Option<String>,
}
#[derive(Subcommand)]
pub enum Action {
    Add(Add),
    List {
        #[command(flatten)]
        common: Common,
        #[arg(long)]
        tag: Option<String>,
        #[arg(long,value_parser=["stop","repeat","note"])]
        urgency: Option<String>,
        #[arg(long)]
        since: Option<String>,
    },
    Tally {
        #[command(flatten)]
        common: Common,
        #[arg(long)]
        since: Option<String>,
    },
}
pub fn valid_name(value: &str) -> bool {
    value
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
}
fn path(socket: &Path, c: &Common) -> Result<PathBuf, String> {
    if !valid_name(&c.project) {
        return Err("RETRO_PROJECT_INVALID: use a single project name, not a path".into());
    }
    match c.store.clone().or_else(|| {
        std::env::var_os("AGENT_BRIDGE_RETRO_STORE")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
    }) {
        Some(p) => expand(&p),
        None => Ok(state(socket, c.state_dir.clone())?
            .join("retros")
            .join(format!("{}.jsonl", c.project))),
    }
}
fn timestamp(s: &str) -> Result<DateTime<Utc>, String> {
    if let Ok(ts) = DateTime::parse_from_rfc3339(s) {
        return Ok(ts.to_utc());
    }
    if let Ok(ts) = s.parse::<NaiveDateTime>() {
        return Ok(ts.and_utc());
    }
    s.parse::<NaiveDate>()
        .map(|d| d.and_time(chrono::NaiveTime::MIN).and_utc())
        .map_err(err)
}
fn rows(
    socket: &Path,
    c: &Common,
    since: Option<&str>,
    tag: Option<&str>,
    urgency: Option<&str>,
) -> Result<Vec<Value>, String> {
    let path = path(socket, c)?;
    let cutoff = since.map(timestamp).transpose()?;
    if !path.try_exists().map_err(err)? {
        return Ok(vec![]);
    }
    let mut result = vec![];
    for line in BufReader::new(locked(&path, false)?).lines() {
        let line = line.map_err(err)?;
        if line.trim().is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(&line).map_err(err)?;
        if row["project"] != c.project
            || urgency.is_some_and(|u| row["urgency"] != u)
            || tag.is_some_and(|t| {
                !row["tags"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|v| v == t))
            })
        {
            continue;
        }
        if let Some(cutoff) = cutoff
            && timestamp(row["time"].as_str().ok_or("Invalid retro time")?)? < cutoff
        {
            continue;
        }
        result.push(row);
    }
    Ok(result)
}
fn target(dir: &Path, project: &str, explicit: Option<String>) -> Result<Option<String>, String> {
    if let Some(v) = explicit {
        return if v.trim().is_empty() {
            Err("RETRO_NOTIFY_INVALID: route must not be empty".into())
        } else {
            Ok(Some(v))
        };
    }
    let p = dir.join("policy.json");
    if !p.try_exists().map_err(err)? {
        return Ok(None);
    }
    let v = read_json(&p)?;
    if !v.is_object() {
        return Err("RETRO_NOTIFY_INVALID: policy must hold an object".into());
    }
    let Some(routes) = v.get("retro_notify") else {
        return Ok(None);
    };
    if !routes.as_object().is_some_and(|o| {
        o.values()
            .all(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
    }) {
        return Err(
            "RETRO_NOTIFY_INVALID: policy retro_notify must map projects to route names".into(),
        );
    }
    Ok(routes[project].as_str().map(str::to_owned))
}
fn add(socket: &Path, o: Add) -> Result<Value, String> {
    let c = &o.common;
    let store = path(socket, c)?;
    let text = fs::read_to_string(&o.from_file).map_err(err)?;
    if text.trim().is_empty() {
        return Err("RETRO_EMPTY: retro file must contain text".into());
    }
    let mut tags = vec![];
    for t in o.tags.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if !tags.contains(&t) {
            tags.push(t);
        }
    }
    let who = o
        .session
        .or_else(|| {
            std::env::var("CODEX_THREAD_ID")
                .ok()
                .filter(|s| !s.is_empty())
        })
        .or_else(|| std::env::var("CLAUDE_CODE_SESSION_ID").ok());
    let id = uuid::Uuid::new_v4().to_string();
    let row = json!({"id":id,"time":now(),"project":c.project,"tower":o.tower,"card":o.card,"runner":o.runner,
        "model":o.model,"session":who,"urgency":o.urgency,"tags":tags,"text":text,"no_retro":null});

    let prepared = prepare(socket, c, row, store, o.notify)?;
    record(socket, prepared)
}
pub(crate) struct Prepared {
    store: PathBuf,
    row: Value,
    target: Option<String>,
}
impl Prepared {
    pub(crate) fn into_parts(self) -> (PathBuf, Value, Option<String>) {
        (self.store, self.row, self.target)
    }
}
fn prepare(
    socket: &Path,
    c: &Common,
    row: Value,
    store: PathBuf,
    explicit: Option<String>,
) -> Result<Prepared, String> {
    let target = target(&state(socket, c.state_dir.clone())?, &c.project, explicit)?
        .filter(|_| row["urgency"] != "note");
    if let Some(ref to) = target {
        let routes = rpc(socket, json!({"op":"routes","project":c.project}))?;
        let routes = routes.as_array().ok_or("Invalid routes response")?;
        if !routes.iter().any(|r| r["name"] == *to)
            || !routes.iter().any(|r| r["name"] == row["runner"])
        {
            return Err("RETRO_NOTIFY_ROUTE_MISSING: notification needs registered runner and target routes".into());
        }
    }
    Ok(Prepared { row, store, target })
}
pub(crate) fn prepare_close(
    socket: &Path,
    route: &Value,
    o: &Value,
    model: Option<&str>,
) -> Result<Prepared, String> {
    let opt = |k: &str| o[k].as_str().map(str::to_owned);
    let (text, reason) = match (opt("retro_file"), opt("no_retro")) {
        (Some(file), None) => {
            let s = fs::read_to_string(file).map_err(err)?;
            if s.trim().is_empty() {
                return Err("RETRO_EMPTY: retro file must contain text".into());
            }
            (Some(s), None)
        }
        (None, Some(reason)) => {
            if reason.trim().is_empty() {
                return Err("RETRO_REASON_EMPTY: --no-retro needs a reason".into());
            }
            (None, Some(reason))
        }
        _ => return Err("RETRO_REQUIRED: provide a retro file or --no-retro reason".into()),
    };
    let common = Common {
        project: route["project"]
            .as_str()
            .ok_or("Missing route project")?
            .into(),
        store: opt("store").map(PathBuf::from),
        state_dir: opt("state_dir").map(PathBuf::from),
        json: true,
    };
    let store = path(socket, &common)?;
    let mut tags = vec![];
    for t in o["tags"]
        .as_str()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !tags.contains(&t) {
            tags.push(t)
        }
    }
    let row = json!({"id":uuid::Uuid::new_v4().to_string(),"time":now(),"project":common.project,"tower":o["tower"],"card":o["card"],
        "runner":route["name"],"model":model,"session":route["session"],"urgency":o["urgency"].as_str().unwrap_or("note"),"tags":tags,"text":text,"no_retro":reason});
    prepare(socket, &common, row, store, opt("notify"))
}
pub(crate) fn validate_prepared(prepared: &Value, route: &Value) -> Result<(), String> {
    let r = &prepared["row"];
    let id = r["id"].as_str().ok_or("Missing retro id")?;
    let text = r["text"].as_str().filter(|v| !v.trim().is_empty());
    let reason = r["no_retro"].as_str().filter(|v| !v.trim().is_empty());
    if !uuid::Uuid::parse_str(id).is_ok_and(|v| v.to_string() == id)
        || !prepared["store"]
            .as_str()
            .is_some_and(|s| Path::new(s).is_absolute())
        || !matches!(r["urgency"].as_str(), Some("note" | "stop" | "repeat"))
        || r["time"].as_str().is_none_or(|s| timestamp(s).is_err())
        || r["tags"]
            .as_array()
            .is_none_or(|ts| ts.iter().any(|v| !v.is_string()))
        || text.is_some() == reason.is_some()
        || ["project", "runner", "session"]
            .into_iter()
            .zip(["project", "name", "session"])
            .any(|(k, name)| {
                r[k].as_str()
                    .is_none_or(|s| s.is_empty() || route[name] != s)
            })
        || !(prepared["target"].is_null()
            || prepared["target"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err("Prepared retrospective does not match the closing route".into());
    }
    Ok(())
}
pub(crate) fn append_prepared_once(prepared: &Value, route: &Value) -> Result<Value, String> {
    validate_prepared(prepared, route)?;
    let row = &prepared["row"];
    let store = prepared["store"].as_str().ok_or("Missing retro store")?;
    append_row(Path::new(store), row, true)?;
    Ok(json!({"retro_id":row["id"],"store":store,"notification":null}))
}
pub(crate) fn notice(row: &Value, target: Option<&str>) -> Option<Value> {
    let to = target.filter(|s| !s.is_empty())?;
    let urgency = row["urgency"].as_str()?;
    if !matches!(urgency, "stop" | "repeat") {
        return None;
    }
    let snippet: String = row["text"]
        .as_str()
        .or_else(|| row["no_retro"].as_str())?
        .lines()
        .take(5)
        .collect::<Vec<_>>()
        .join("\n")
        .chars()
        .take(1000)
        .collect();
    let tags = row["tags"]
        .as_array()?
        .iter()
        .map(Value::as_str)
        .collect::<Option<Vec<_>>>()?
        .join(",");
    let id = row["id"].as_str()?;
    let runner = row["runner"].as_str()?;
    let card = row["card"].as_str().unwrap_or("None");
    let body = format!("Retro {urgency}: card={card} runner={runner} tags={tags}\n{snippet}");
    Some(
        json!({"op":"send","project":row["project"],"sender":runner,"recipient":to,"body":body,"key":format!("retro-{id}")}),
    )
}
pub(crate) fn record(socket: &Path, prepared: Prepared) -> Result<Value, String> {
    let (store, row, target) = prepared.into_parts();
    let id = &row["id"];
    append(&store, &row)?;
    let mut notification = Value::Null;
    if let Some(notice) = notice(&row, target.as_deref()) {
        let result = rpc(socket, notice).and_then(|sent| {
            notification = json!({"id":sent["id"],"state":sent["state"]});
            crate::cli::push_if_peer(socket, sent)
        });
        match result {
            Ok(sent) => notification["state"] = sent["state"].clone(),
            Err(e) => {
                notification["error"] = json!(e);
                notification["retry"] = json!(false);
            }
        }
    }
    Ok(json!({"retro_id":id,"store":store,"notification":notification}))
}
fn tally(rows: &[Value]) -> Result<Vec<Value>, String> {
    let mut totals = BTreeMap::new();
    for r in rows {
        let stamp = r["time"].as_str().ok_or("Invalid retro time")?;
        for tag in r["tags"].as_array().ok_or("Invalid retro tags")? {
            let tag = tag.as_str().ok_or("Invalid retro tag")?;
            let entry = totals.entry(tag).or_insert_with(
                || json!({"tag":tag,"count":0,"first":stamp,"last":stamp,"cards":[]}),
            );
            entry["count"] = json!(entry["count"].as_u64().unwrap_or(0) + 1);
            if Some(stamp) < entry["first"].as_str() {
                entry["first"] = json!(stamp)
            }
            if Some(stamp) > entry["last"].as_str() {
                entry["last"] = json!(stamp)
            }
            let cards = entry["cards"].as_array_mut().unwrap();
            if !cards.contains(&r["card"]) {
                cards.push(r["card"].clone());
            }
        }
    }
    Ok(totals.into_values().collect())
}
pub(super) fn run(socket: &Path, act: Action) -> Result<i32, String> {
    let (data, json, tallied) = match act {
        Action::Add(o) => {
            output(&add(socket, o)?)?;
            return Ok(0);
        }
        Action::List {
            common,
            since,
            tag,
            urgency,
        } => (
            rows(
                socket,
                &common,
                since.as_deref(),
                tag.as_deref(),
                urgency.as_deref(),
            )?,
            common.json,
            false,
        ),
        Action::Tally { common, since } => (
            tally(&rows(socket, &common, since.as_deref(), None, None)?)?,
            common.json,
            true,
        ),
    };
    if json {
        output(&Value::Array(data))?
    } else {
        for r in data {
            let s = |k: &str| r[k].as_str().unwrap_or("");
            let join = |k: &str, sep: &str| {
                r[k].as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(sep)
            };
            if tallied {
                println!(
                    "{}\t{}\t{}\t{}\t{}",
                    s("tag"),
                    r["count"],
                    s("first"),
                    s("last"),
                    join("cards", ", ")
                );
            } else {
                println!(
                    "{} {} {} {} [{}]\n{}",
                    s("time"),
                    s("urgency"),
                    s("card"),
                    s("runner"),
                    join("tags", ","),
                    r["text"].as_str().unwrap_or(s("no_retro"))
                );
            }
        }
    }
    Ok(0)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn self_archive_replays_one_bound_record_and_refuses_inode_aliases() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("history.jsonl");
        let route = json!({"project":"p","name":"runner","session":"s"});
        let row = json!({"id":"fb05d70f-b109-4a36-84a1-622d1ba52560","urgency":"stop","runner":"runner","session":"s","project":"p","time":"2026-09-01T01:02:03Z","tags":["test"],"card":"A","text":"first\nsecond","no_retro":null});
        let prepared = json!({"row":row,"store":store,"target":"tower"});
        append_prepared_once(&prepared, &route).unwrap();
        append_prepared_once(&prepared, &route).unwrap();
        assert_eq!(fs::read_to_string(&store).unwrap().lines().count(), 1);
        assert_eq!(
            notice(&row, Some("tower")).unwrap()["body"],
            "Retro stop: card=A runner=runner tags=test\nfirst\nsecond"
        );
        let mut wrong = route.clone();
        wrong["session"] = json!("moved");
        assert!(append_prepared_once(&prepared, &wrong).is_err());
        fs::hard_link(&store, dir.path().join("other-name")).unwrap();
        assert!(append_prepared_once(&prepared, &route).is_err());
    }
}
