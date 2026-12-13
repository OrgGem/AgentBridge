//! Python is a development-time compatibility oracle for the published wire and checkpoint formats.
#[test]
fn cli_broker_and_checkpoint_interchange() {
    let status = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/native_interop.py"
        ))
        .args([
            env!("CARGO_BIN_EXE_agent-bridge"),
            env!("CARGO_BIN_EXE_agent-bridge-stop-hook"),
            env!("CARGO_BIN_EXE_agent-bridge-agy-hook"),
        ])
        .status()
        .expect("Python 3.10+ is required for the interoperability test");
    assert!(status.success(), "interoperability fixture failed");
}

#[test]
fn mcp_facade_python_broker_and_ledger_interchange() {
    let status = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/native_mcp_suite.py"
        ))
        .arg(env!("CARGO_BIN_EXE_agent-bridge-mcp"))
        .status()
        .expect("Python 3.10+ is required for the interoperability test");
    assert!(status.success(), "MCP interoperability fixture failed");
}

#[test]
fn codex_observer_reserves_before_writing_and_stops_after_a_lost_reply() {
    let status = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/native_observer.py"
        ))
        .arg(env!("CARGO_BIN_EXE_agent-bridge"))
        .status()
        .expect("Python 3.10+ is required for the isolated Desktop fixture");
    assert!(
        status.success(),
        "Codex observer interoperability fixture failed"
    );
}

#[test]
fn claude_waits_only_for_confirmed_predecessors() {
    let status = std::process::Command::new("python3")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/native_peer.py"))
        .arg(env!("CARGO_BIN_EXE_agent-bridge"))
        .status()
        .expect("Python 3.10+ is required for the isolated Claude fixture");
    assert!(status.success(), "Claude delivery fixture failed");
}

#[test]
fn mcp_sends_to_the_enrolled_antigravity_route() {
    let status = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/native_agy_mcp.py"
        ))
        .args([
            env!("CARGO_BIN_EXE_agent-bridge"),
            env!("CARGO_BIN_EXE_agent-bridge-mcp"),
        ])
        .status()
        .expect("Python 3.10+ is required for the isolated Antigravity fixture");
    assert!(status.success(), "Antigravity MCP fixture failed");
}

#[test]
fn antigravity_archive_requires_a_guard_and_confirmed_readback() {
    let status = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/native_agy_archive.py"
        ))
        .arg(env!("CARGO_BIN_EXE_agent-bridge"))
        .status()
        .expect("Python 3.10+ is required for the isolated Antigravity archive fixture");
    assert!(status.success(), "Antigravity archive fixture failed");
}

#[test]
fn antigravity_app_creation_and_mcp_replay() {
    let status = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/native_agy_create.py"
        ))
        .args([
            env!("CARGO_BIN_EXE_agent-bridge"),
            env!("CARGO_BIN_EXE_agent-bridge-mcp"),
            env!("CARGO_BIN_EXE_agent-bridge-agy-hook"),
        ])
        .status()
        .expect("Python 3.10+ is required for the isolated App fixture");
    assert!(status.success(), "Antigravity creation fixture failed");
}
