//! A busy refusal means the current message was never claimed. Wait once
//! only for an explicitly identified, still-dispatching predecessor.
use super::*;

const BUSY: &str = "Recipient has an active or uncertain delivery";
const WRITE_BUDGET: Duration = Duration::from_secs(5);
const WAKE_AND_GRACE: Duration = Duration::from_secs(30 + 10);

pub(super) fn acquire(
    socket: &Path,
    mid: &str,
    deadline: Instant,
    auto: Option<&str>,
) -> Result<(Option<String>, Option<Value>), String> {
    let budget = || {
        remaining(deadline)
            .map(|d| d.min(BROKER_TIME))
            .map_err(|_| "Delivery timed out")
    };
    let claim = || claim_peer(socket, mid, budget()?, auto);
    match claim() {
        Err(e) if auto.is_none() && e.starts_with(BUSY) => (),
        result => return result.map(|token| (token, None)),
    }
    let waiting = rpc(socket, mid, "show", json!({}), budget()?)?;
    let blocker = &waiting["blocked_by"];
    let note = waiting["note"]
        .as_str()
        .unwrap_or("pending behind another delivery to this session");
    let mut state = blocker["state"]
        .as_str()
        .unwrap_or("finished before it could be read")
        .to_owned();
    if state == "dispatching" {
        let id = uuid_field(blocker, "id")?;
        let stop = Instant::now()
            + remaining(deadline)
                .unwrap_or_default()
                .saturating_sub(WRITE_BUDGET)
                .min(WAKE_AND_GRACE);
        while state == "dispatching" && Instant::now() < stop {
            std::thread::sleep(
                stop.saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(250)),
            );
            let previous = rpc(socket, &id, "show", json!({}), budget()?)?;
            if previous["id"] != id {
                return Err("Invalid delivery blocker".into());
            }
            state = previous["state"]
                .as_str()
                .ok_or("Missing blocker state")?
                .to_owned();
        }
        if matches!(
            state.as_str(),
            "submitted" | "received" | "in_progress" | "answered" | "done"
        ) {
            match claim() {
                Err(e) if e.starts_with(BUSY) => state = "superseded by another delivery".into(),
                result => return result.map(|token| (token, Some(json!({"id":id,"state":state})))),
            }
        }
    }
    let reason = format!("{note} ({state}); not sent. Deliver it once the session is live");
    match rpc(
        socket,
        mid,
        "note-pending",
        json!({"note":reason}),
        budget()?,
    ) {
        Err(e) if e != "Unknown operation" => Err(e),
        _ => Err(reason),
    }
}

fn claim_peer(
    socket: &Path,
    mid: &str,
    window: Duration,
    auto: Option<&str>,
) -> Result<Option<String>, String> {
    let token = Uuid::new_v4().to_string();
    let end = Instant::now() + window;
    let admit = wire::monotonic()? + window.as_secs_f64();
    let mut fields = json!({"id":mid,"op":"claim-guarded","admit_until":admit,"claim_token":token});
    if let Some(instance) = auto {
        fields["auto_delivery_instance"] = json!(instance);
    }
    match wire::request_detailed(socket, &fields, window) {
        Ok(claim) if claim["dispatch_claim"] == token => return Ok(Some(token)),
        Err(wire::Error::Protocol(e)) if e == "Unknown operation" && auto.is_none() => {
            let old = rpc(
                socket,
                mid,
                "claim",
                json!({"guarded":true}),
                remaining(end).map_err(|_| "Delivery timed out")?,
            )?;
            return confirmed_claim(&old, mid);
        }
        Err(wire::Error::Connect(e)) => return Err(e),
        Err(wire::Error::Protocol(e)) if !e.starts_with("Broker ") => return Err(e),
        _ => {}
    }
    // A disconnected RPC can still be admitted. Once the admission window has
    // closed, only the exact unconsumed token from this caller may be released.
    std::thread::sleep(end.saturating_duration_since(Instant::now()));
    let released = rpc(
        socket,
        mid,
        "release-claim",
        json!({"admit_until":admit,"claim_token":token}),
        Duration::from_secs(2),
    );
    if released.is_ok_and(|r| r["released"] == true) {
        return Err(format!(
            "Delivery claim for {mid} was released before any peer write"
        ));
    }
    Err(format!(
        "Delivery claim for {mid} was not confirmed; inspect its state"
    ))
}
