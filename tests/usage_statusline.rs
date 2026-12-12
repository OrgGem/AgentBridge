//! Exercise Claude Code statusLine input without a live account or provider.
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Output, Stdio},
};

fn usage(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_agent-bridge"));
    cmd.env_clear()
        .env("HOME", dir)
        .args(["usage", "--state-dir"])
        .arg(dir);
    cmd
}

fn report(dir: &Path, account: Option<&str>, input: &Value) -> Output {
    let mut cmd = usage(dir);
    if let Some(account) = account {
        cmd.env("CLAUDE_CODE_ACCOUNT_UUID", account);
    }
    let mut child = cmd
        .env("CLAUDE_CODE_SESSION_ID", "example-session")
        .arg("--report-claude-statusline")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.to_string().as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn statusline_records_only_quota_and_marks_the_current_account() {
    let dir = tempfile::tempdir().unwrap();
    let reset = chrono::Utc::now().timestamp() + 3600;
    let mut input = json!({
        "session_id": "example-session", "transcript_path": "private-path",
        "rate_limits": {
            "five_hour":{"used_percentage":23.5,"resets_at":reset},
            "seven_day":{"used_percentage":0,"resets_at":reset+86400},
            "spend_limit":{"used_usd":12345}
        }
    });
    for _ in 0..2 {
        let out = report(dir.path(), Some("example-account"), &input);
        assert!(out.status.success(), "{out:?}");
        assert_eq!(
            String::from_utf8(out.stdout).unwrap().trim(),
            "5h 23.5% | 7d 0%"
        );
    }
    let history = fs::read_to_string(dir.path().join("usage/claude.jsonl")).unwrap();
    assert_eq!(history.lines().count(), 2);
    for hidden in [
        "example-session",
        "example-account",
        "private-path",
        "used_usd",
    ] {
        assert!(!history.contains(hidden));
    }
    let primary: Value = serde_json::from_str(history.lines().next().unwrap()).unwrap();
    assert_eq!(primary["slot"], "primary");
    assert_eq!(primary["used_percent"], 23.5);
    assert_eq!(
        chrono::DateTime::parse_from_rfc3339(primary["resets_at"].as_str().unwrap())
            .unwrap()
            .timestamp(),
        reset
    );

    let weekly = input["rate_limits"]
        .as_object_mut()
        .unwrap()
        .remove("seven_day")
        .unwrap();
    let out = report(dir.path(), Some("another-account"), &input);
    assert!(out.status.success());
    let result = usage(dir.path())
        .args(["--provider", "claude", "--json"])
        .output()
        .unwrap();
    assert!(result.status.success());
    let result: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(result["claude_report"]["fresh"], true);
    assert_eq!(result["claude_report"]["hidden"][0]["slot"], "secondary");
    assert_eq!(result["buckets"].as_array().unwrap().len(), 1);
    assert_eq!(result["buckets"][0]["current"], true);

    // Switching back with only the unchanged weekly window is still a login change.
    input["rate_limits"] = json!({"seven_day": weekly});
    assert!(
        report(dir.path(), Some("example-account"), &input)
            .status
            .success()
    );
    let result = usage(dir.path())
        .args(["--provider", "claude", "--json"])
        .output()
        .unwrap();
    let result: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(result["claude_report"]["hidden"][0]["slot"], "primary");
    assert_eq!(result["buckets"][0]["slot"], "secondary");
}

#[test]
fn statusline_noops_before_first_response_and_rejects_invalid_reports_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let mut input = json!({"session_id":"example-session"});
    let out = report(dir.path(), None, &input);
    assert!(out.status.success() && out.stdout.is_empty());
    input["rate_limits"] =
        json!({"five_hour":{"used_percentage":1,"resets_at":chrono::Utc::now().timestamp()+3600}});
    assert!(!report(dir.path(), None, &input).status.success());
    let account = Some("example-account");
    input["session_id"] = "different-session".into();
    assert!(!report(dir.path(), account, &input).status.success());
    input["session_id"] = "example-session".into();
    for invalid in [
        json!({"used_percentage":101,"resets_at":1777777777}),
        json!({"used_percentage":"sensitive","resets_at":1777777777}),
        json!({"used_percentage":10,"resets_at":1777777777000_i64}),
        json!({"used_percentage":10}),
    ] {
        input["rate_limits"]["seven_day"] = invalid;
        let out = report(dir.path(), account, &input);
        assert!(!out.status.success());
        assert!(!String::from_utf8_lossy(&out.stdout).contains("sensitive"));
        assert!(!String::from_utf8_lossy(&out.stderr).contains("sensitive"));
    }
    assert!(!dir.path().join("usage").exists());
}
