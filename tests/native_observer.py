"""Exercise the Rust Codex failure observer with an isolated Python Desktop fixture."""

import json
import os
from pathlib import Path
import selectors
import subprocess
import sys
import tempfile
import time

from test_codex_retries import RecoveryDesktop, fixture_turn, snapshot
import broker


def retry_notice(state):
    path = state / "correspondence.json"
    if path.exists():
        records = json.loads(path.read_text())
        for message in records["messages"]:
            if message.get("provider_retry"):
                return message["provider_retry"], records
    return {}, {}


def wait_for_notice(state, terminal_states):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        control, records = retry_notice(state)
        if control.get("status") in terminal_states:
            return control, records
        time.sleep(0.05)
    raise AssertionError("missing terminal observer receipt, last control=" + repr(control))


def exercise(binary, case, expected, count):
    observed = snapshot()
    if case == "pending_input":
        observed["requests"] = [{"id": "new-input"}]
    if case == "incomplete_tool":
        fixture_turn(observed)["items"][0] = {"type": "function_call", "call_id": "unresolved"}

    with tempfile.TemporaryDirectory(prefix="ab-observer-") as tmp:
        state = Path(tmp) / "state"
        path = str(Path(tmp) / "broker.sock")
        writes = []

        def before_write():
            # The owner receives the native submission only after the persistence barrier.
            control, _ = retry_notice(state)
            assert control["status"] == "reserved" and control["reservation_id"]
            writes.append(control["reservation_id"])
            if case == "lost_reply":
                desktop.behavior = "idle-disconnect"
            else:
                fixture_turn(desktop.state).update(status="completed", turnId="recovered")

        with RecoveryDesktop(observed, before_write=before_write) as desktop:
            os.chmod(desktop.path, 0o600)
            env = {"HOME": tmp, "PATH": os.defpath, "CODEX_HOME": tmp, "CODEX_SQLITE_HOME": tmp,
                   "AGENT_BRIDGE_CODEX_IPC": desktop.path}
            args = [str(binary), "--socket", path, "serve", "--state-dir", str(state),
                    "--usage-interval", "0", "--codex-failure-interval", "1", "--agy-failure-interval", "0",
                    "--provider-retry-backoff", "1", "--provider-retry-cap", "1"]
            proc = subprocess.Popen(args, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                with selectors.DefaultSelector() as ready:
                    ready.register(proc.stdout, selectors.EVENT_READ)
                    assert ready.select(10), "broker startup timed out"
                    line = proc.stdout.readline()
                    assert line and json.loads(line)["ready"], "broker did not start"
                broker.request(path, {"op": "register", "project": "demo", "name": "worker",
                                      "cwd": tmp, "transport": "codex", "session": observed["id"]})
                control, records = wait_for_notice(state, {"recovered", "unsafe", "uncertain"})
                assert control["status"] == expected, (case, control)
                assert len(writes) == count, (case, writes)
                calls = [r for r in desktop.calls if r.get("method") == "thread-follower-start-turn"]
                assert len(calls) == count, (case, calls)
                if calls:
                    assert calls[0]["targetClientId"] == desktop.owner
                    assert calls[0]["params"]["turnStart"]["request"] == {
                        "threadId": observed["id"], "input": [], "turnTrigger": "resume_interrupted_task"}
                assert "PRIVATE_PROVIDER_DIAGNOSTIC" not in json.dumps(records)
            finally:
                proc.terminate()
                try:
                    proc.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.communicate()
            print(f"{case}: {expected}, {count} native submissions", flush=True)


if __name__ == "__main__":
    binary = Path(sys.argv[1]).resolve(strict=True)
    for scenario in [("recovered", "recovered", 1), ("pending_input", "unsafe", 0),
                     ("incomplete_tool", "unsafe", 0), ("lost_reply", "uncertain", 1)]:
        exercise(binary, *scenario)
