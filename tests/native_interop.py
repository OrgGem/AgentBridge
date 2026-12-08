"""Exercise installed CLI entry points with both broker implementations, using only temp state."""
import contextlib
import json
import os
import re
import socket
from pathlib import Path
import selectors
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
RUST, HOOK, AGY_HOOK = sys.argv[1:]
PYTHON = [sys.executable, str(ROOT / "bridge.py")]


def invoke(command, sock, *args, body=None, code=0):
    p = subprocess.run([*command, "--socket", str(sock), *args], input=body, text=True,
                       capture_output=True, timeout=10)
    assert p.returncode == code, (args, p.stdout, p.stderr)
    return json.loads(p.stdout)


@contextlib.contextmanager
def serving(command, sock, state):
    proc = subprocess.Popen([*command, "--socket", str(sock), "serve", "--state-dir", str(state),
                             "--usage-interval", "0", "--no-claude-live", "--codex-failure-interval",
                             "0", "--agy-failure-interval", "0"], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True)
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(proc.stdout, selectors.EVENT_READ)
            assert sel.select(10), "broker startup timed out"
            line = proc.stdout.readline()
            assert line and json.loads(line)["instance"], "broker did not publish its instance"
        yield
        invoke([RUST], sock, "stop")
        assert proc.wait(timeout=5) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.communicate(timeout=5)


def claude_model_relay(sock, state, folder):
    registry = Path(os.environ["CLAUDE_CONFIG_DIR"]) / "sessions"
    registry.mkdir(mode=0o700, parents=True)
    post_id = "00000000-0000-4000-8000-000000000004"
    desk_id = "00000000-0000-4000-8000-000000000005"
    with contextlib.ExitStack() as stack:
        worker = subprocess.Popen(["sleep", "30"])
        stack.callback(worker.wait)
        stack.callback(worker.terminate)
        listeners = {}
        for name, pid, sid in (("post", os.getpid(), post_id), ("target", worker.pid, desk_id)):
            listener = stack.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM))
            address = folder / (name + ".sock")
            listener.bind(str(address))
            address.chmod(0o600)
            listener.listen(1)
            listener.settimeout(6)
            listeners[name] = listener
            record = {"pid": pid, "sessionId": sid, "cwd": str(folder),
                      "entrypoint": "claude-desktop", "hostSessionId": "local_" + name,
                      "peerProtocol": 1, "messagingSocketPath": str(address)}
            entry = registry / f"{pid}.json"
            entry.write_text(json.dumps(record))
            entry.chmod(0o600)
            invoke([RUST], sock, "register", name, "--project", "demo", "--cwd", str(folder),
                   "--transport", "claude-peer", "--session", sid)
        (state / "policy.json").write_text(json.dumps({"command_post": {"claude": "post"}}))
        change = subprocess.Popen([RUST, "--socket", str(sock), "model", "target", "--project",
                                   "demo", "--set", "fixture-model", "--state-dir", str(state),
                                   "--timeout", "5"], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True)
        stack.callback(change.communicate, timeout=6)
        stack.callback(change.terminate)
        conn, _ = listeners["post"].accept()
        with conn, conn.makefile("rb") as pipe:
            conn.settimeout(3)
            frame = json.load(pipe)
        assert frame["session_id"] == post_id and frame["from"] == "agent-bridge:demo/model-relay"
        content = frame["message"]["content"]
        assert desk_id in content and "bridge-model-request:" in content
        mid = re.search(r"Message: ([0-9a-f-]{36})", content)[1]
        until = time.monotonic() + 3
        while invoke([RUST], sock, "show", mid)["state"] == "dispatching" and time.monotonic() < until:
            time.sleep(.01)
        invoke([RUST], sock, "reply", mid, "--key", "receipt", "--file", "-",
               body='bridge-model-reply: {"model":"fixture-model","changed":true}')
        stdout, stderr = change.communicate(timeout=6)
        assert change.returncode == 0, (stdout, stderr)
        out = json.loads(stdout)
        assert out["changed"] and out["session"] == desk_id and out["request"] == mid
        target = registry / f"{worker.pid}.json"
        moved = json.loads(target.read_text())
        moved["cwd"] = str(state)
        target.write_text(json.dumps(moved))
        blocked = invoke([RUST], sock, "model", "target", "--project", "demo", "--set",
                         "fixture-model", "--state-dir", str(state), "--timeout", "1", code=1)
        assert not blocked["uncertain"] and "workspace" in blocked["error"]


def run():
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="ab-interop-") as temp:
        folder = Path(temp)
        sock = folder / "test.sock"
        state = folder / "state"
        # Never discover provider processes or load real provider credentials for these tests.
        home = folder / "home"
        home.mkdir(mode=0o700)
        os.environ.update(HOME=str(home), CODEX_HOME=str(home / "codex"),
                          CLAUDE_CONFIG_DIR=str(home / "claude"))
        provider_bin = home / "bin"
        provider_bin.mkdir(mode=0o700)
        agy_cli = provider_bin / "agy"
        agy_cli.write_text("#!/bin/sh\n[ \"$1\" = conversations ] && [ \"$2\" = list ] || exit 2\necho 'No saved conversations found.'\n")
        agy_cli.chmod(0o700)
        os.environ["PATH"] = str(provider_bin) + os.pathsep + os.environ["PATH"]
        hooks_path = home / "codex" / "hooks.json"
        hooks_path.parent.mkdir(mode=0o700)
        original = b' { "hooks" : { "Stop":[] } }\r\n'
        hooks_path.write_bytes(original)
        hooks_path.chmod(0o640)
        assert invoke([RUST], sock, "codex-hook", "install", "--apply")["applied"]
        assert invoke([RUST], sock, "codex-hook", "uninstall", "--apply")["applied"]
        assert hooks_path.read_bytes() == original
        assert hooks_path.stat().st_mode & 0o777 == 0o640
        send = ("send", "--project", "demo", "--from", "alpha", "--to", "beta",
                "--key", "request", "--file", "-")
        message = "Kiểm tra tương thích 🦀\n"
        with serving(PYTHON, sock, state):
            for name in ("alpha", "beta"):
                invoke([RUST], sock, "register", name, "--project", "demo", "--cwd", temp)
            first = invoke([RUST], sock, *send, body=message)
            mid = first["id"]
            assert invoke(PYTHON, sock, "show", mid)["body"] == message
            assert invoke([RUST], sock, "wait", mid, "--timeout", ".01", code=2)["timed_out"]
        with serving([RUST], sock, state):
            claude_model_relay(sock, state, folder)
            assert invoke(PYTHON, sock, *send, body=message)["id"] == mid
            answer = invoke(PYTHON, sock, "reply", mid, "--key", "answer", "--file", "-", body="Đã nhận")
            assert invoke([RUST], sock, "wait", mid)["replies"][0]["id"] == answer["id"]
            # A real hook denies once for the intended session. It ignores the other session.
            sid = "00000000-0000-4000-8000-000000000001"
            invoke([RUST], sock, "register", "desk", "--project", "demo", "--cwd", temp,
                   "--transport", "codex", "--session", sid)
            invoke([RUST], sock, "stop", "desk", "--project", "demo", "--reason", "pause")
            def hook(thread):
                event = json.dumps({"hook_event_name":"PreToolUse", "session_id":thread})
                return subprocess.run([HOOK, "--socket", str(sock)], text=True, input=event,
                                      capture_output=True, timeout=5, check=True).stdout
            assert hook("00000000-0000-4000-8000-000000000002") == ""
            denial = json.loads(hook(sid))["hookSpecificOutput"]
            assert denial["permissionDecision"] == "deny" and "pause" in denial["permissionDecisionReason"]
            assert hook(sid) == ""
            agy = "00000000-0000-4000-8000-000000000003"
            invoke([RUST], sock, "register", "editor", "--project", "demo", "--cwd", temp,
                   "--transport", "agy", "--session", agy)
            def invocation(session):
                event = json.dumps({"hookEventName":"PreInvocation","conversationId":session,
                                    "workspacePaths":[temp], "cwd":temp, "modelName":"fixture-model"})
                output = subprocess.run([AGY_HOOK, "--socket", str(sock), "--project", "demo",
                                         "--name", "editor"], input=event, text=True,
                                        capture_output=True, timeout=5, check=True).stdout
                return json.loads(output)
            assert invocation(agy) == {}
            assert invoke([RUST], sock, "model", "editor", "--project", "demo",
                          "--state-dir", str(state))["model"] == "fixture-model"
            info = invoke([RUST], sock, "session", "agy", agy)
            assert info["session"]["cwd"] == temp and info["session"]["id"] == agy
            text = "A peer's UTF-8 body. Đây là nội dung thư."
            sent = invoke([RUST], sock, "send", "--project", "demo", "--from", "alpha",
                          "--to", "editor", "--key", "editor-mail", "--file", "-", body=text)
            assert sent["state"] == "pending"
            assert invocation(sid) == {}
            notice = invocation(agy)["injectSteps"][0]["systemMessage"]["systemMessage"]
            assert sent["id"] in notice and text not in notice
            assert invocation(agy) == {}
            invoke([RUST], sock, "receive-agy", sent["id"], "--session", sid, code=1)
            read = invoke([RUST], sock, "receive-agy", sent["id"], "--session", agy)
            assert read["authorization"] == "none" and text in read["text"] and read["marked_received"]
        with serving(PYTHON, sock, state):
            assert invoke([RUST], sock, "show", mid)["state"] == "answered"
            assert invoke(PYTHON, sock, "conversation", mid)[1]["body"] == "Đã nhận"
        for checkpoint in ("routes.json","correspondence.json"):
            assert (state / checkpoint).stat().st_mode & 0o777 == 0o600


if __name__ == "__main__":
    run()
