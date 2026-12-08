use super::*;
use std::io::{Seek, SeekFrom};
use std::process::{Command, Stdio};
use std::thread::sleep;
use wait_timeout::ChildExt;

pub(super) fn output(cmd: &mut Command, limit: Duration) -> Result<(i32, String)> {
    let mut stdout = tempfile::tempfile().map_err(err)?;
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(stdout.try_clone().map_err(err)?)
        .stderr(Stdio::null())
        .spawn()
        .map_err(err)?;
    let status = match child.wait_timeout(limit).map_err(err)? {
        Some(s) => s,
        None => {
            let _ = child.kill();
            let _ = child.wait();
            return Err("Timed out waiting for subprocess".into());
        }
    };
    stdout.seek(SeekFrom::Start(0)).map_err(err)?;
    let mut text = String::new();
    stdout
        .take(1024 * 1024 + 1)
        .read_to_string(&mut text)
        .map_err(err)?;
    if text.len() > 1024 * 1024 {
        return Err("Subprocess output exceeds the size limit".into());
    }
    Ok((status.code().unwrap_or(1), text))
}
pub(super) fn success(cmd: &mut Command, seconds: u64, operation: &str) -> Result<()> {
    if output(cmd, Duration::from_secs(seconds))?.0 == 0 {
        Ok(())
    } else {
        Err(format!("Failed to {operation}"))
    }
}
pub(super) fn cli(exe: &Path, socket: &Path, arguments: &[&str]) -> Result<Value> {
    require_binary(exe)?;
    let mut cmd = Command::new(exe);
    cmd.arg("--socket").arg(socket).args(arguments);
    let (code, data) = output(&mut cmd, Duration::from_secs(30))?;
    if code != 0 {
        return Err("Native CLI probe failed".into());
    }
    let mut decoder = serde_json::Deserializer::from_str(&data).into_iter::<Value>();
    decoder
        .next()
        .and_then(|r| r.ok())
        .filter(Value::is_object)
        .ok_or_else(|| "Invalid response to native CLI probe".into())
}
pub(super) fn ping(exe: &Path, socket: &Path) -> Result<Value> {
    let end = Instant::now() + Duration::from_secs(600);
    loop {
        if let Ok(v) = cli(exe, socket, &["ping"]) {
            return Ok(v);
        }
        if Instant::now() >= end {
            return Err("Broker failed its post-start ping".into());
        }
        sleep(Duration::from_millis(300));
    }
}
#[cfg(test)]
thread_local! {
    pub(super) static TEST_LAUNCH: std::cell::RefCell<Option<PathBuf>> =const {std::cell::RefCell::new(None)};
}
pub(super) fn available() -> bool {
    #[cfg(test)]
    if TEST_LAUNCH.with(|p| p.borrow().is_some()) {
        return true;
    }
    cfg!(target_os = "macos")
}
fn launch(arguments: &[&str]) -> Result<(i32, String)> {
    #[cfg(test)]
    if let Some(fake) = TEST_LAUNCH.with(|p| p.borrow().clone()) {
        return output(Command::new(fake).args(arguments), Duration::from_secs(5));
    }
    if !cfg!(target_os = "macos") {
        return Err(refused(
            "LAUNCHD_REQUIRED",
            "service control requires macOS launchd",
        ));
    }
    let mut cmd = Command::new("/bin/launchctl");
    cmd.args(arguments);
    output(&mut cmd, Duration::from_secs(30))
}
pub(super) fn loaded(label: &str) -> Result<bool> {
    match launch(&["print", &format!("gui/{}/{label}", uid())])?.0 {
        0 => Ok(true),
        // launchd reports ESRCH or its service-not-found status for an absent job.
        3 | 113 => Ok(false),
        _ => Err("Could not determine whether the launchd job is loaded".into()),
    }
}
pub(super) fn pid(label: &str) -> Option<u64> {
    let (code, text) = launch(&["list", label]).ok()?;
    if code != 0 {
        return None;
    }
    Regex::new(r#""PID"\s*=\s*(\d+)"#)
        .unwrap()
        .captures(&text)?[1]
        .parse()
        .ok()
}
pub(super) fn stop(label: &str, actions: &mut Value, name: &str) -> Result<()> {
    let since = Instant::now();
    let code = launch(&["bootout", &format!("gui/{}/{label}", uid())])?.0;
    let end = since + Duration::from_secs(30);
    while loaded(label)? && Instant::now() < end {
        sleep(Duration::from_millis(200))
    }
    let still_loaded = loaded(label)?;
    actions[name] = json!({"seconds":since.elapsed().as_secs_f64(),"exit":i32::from(still_loaded),"bootout_exit":code});
    if still_loaded {
        return Err(format!("Could not {name}"));
    }
    Ok(())
}
pub(super) fn start(plist: &Path, actions: &mut Value, name: &str) -> Result<()> {
    let since = Instant::now();
    let code = launch(&["bootstrap", &format!("gui/{}", uid()), path(plist)?])?.0;
    actions[name] = json!({"seconds":since.elapsed().as_secs_f64(),"exit":code});
    if code != 0 {
        return Err(format!("Could not {name}"));
    }
    Ok(())
}
pub(super) fn ready(layout: &Layout) -> bool {
    let probe = || -> Result<bool> {
        let mut address = String::new();
        private(&layout.facade.join("health.url"))?
            .take(2049)
            .read_to_string(&mut address)
            .map_err(err)?;
        if address.len() > 2048 {
            return Ok(false);
        }
        let mut url = reqwest::Url::parse(address.trim()).map_err(err)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.password().is_some()
            || !url.username().is_empty()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Ok(false);
        }
        url.set_path(&format!("{}/readyz", url.path().trim_end_matches('/')));
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(err)?;
        Ok(client
            .get(url)
            .send()
            .is_ok_and(|r| r.status().as_u16() == 200))
    };
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        if probe().unwrap_or(false) {
            return true;
        }
        if Instant::now() >= end {
            return false;
        }
        sleep(Duration::from_millis(500))
    }
}
