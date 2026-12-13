//! End-to-end ACP relay with a disposable broker and simulated editor.
#[test]
fn changes_only_the_registered_live_session_and_reports_unverified_writes() {
    let status = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/native_agy_acp.py"
        ))
        .arg(env!("CARGO_BIN_EXE_agent-bridge"))
        .status()
        .expect("Python 3.10+ is required for the isolated ACP fixture");
    assert!(status.success(), "Antigravity ACP fixture failed");
}
