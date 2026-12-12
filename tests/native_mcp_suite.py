"""Check native stdio, the Python broker and the shared private ledger in one disposable workspace."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import selectors
import socket
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "skill/agent-bridge/scripts"))
from support import RunningBroker
import mcp_phase1
import mcp_server


@contextmanager
def native(binary, broker, config):
    process = subprocess.Popen([binary, "--socket", broker.path, "--phase1-config", str(config)],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True)
    try:
        number = 0
        with selectors.DefaultSelector() as readable:
            readable.register(process.stdout, selectors.EVENT_READ)

            def rpc(method, params):
                nonlocal number
                number += 1
                request = {"jsonrpc": "2.0", "id": number, "method": method, "params": params}
                process.stdin.write(json.dumps(request) + "\n")
                process.stdin.flush()
                assert readable.select(12), f"Timeout waiting for {method}"
                reply = json.loads(process.stdout.readline())
                assert reply["id"] == number, reply
                return reply["result"]

            yield rpc
        process.stdin.close()
        assert process.wait(timeout=8) == 0, process.stderr.read()
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        for pipe in (process.stdin, process.stdout, process.stderr):
            pipe.close()


def call(rpc, name, **args):
    return rpc("tools/call", {"name": name, "arguments": args})["structuredContent"]


def success(reply):
    assert reply["ok"], reply
    return reply["data"]


def executable(path, source):
    path.write_text(source)
    path.chmod(0o700)


def receive(peer, broker, provider_id):
    client, _ = peer.accept()
    with client, client.makefile("rb") as pipe:
        client.settimeout(5)
        frame = json.load(pipe)
    assert frame["session_id"] == provider_id
    backend_id = re.search(r"Message: ([0-9a-f-]{36})", frame["message"]["content"])[1]
    deadline = time.monotonic() + 5
    while broker.call("show", id=backend_id)["state"] == "dispatching":
        assert time.monotonic() < deadline, "Delivery receipt timed out"
        time.sleep(.02)
    return backend_id


def run(binary, discover=False):
    with tempfile.TemporaryDirectory(prefix="ab-mcp-", dir="/tmp") as tmp:
        root = Path(tmp).resolve()
        home, commands = root / "home", root / "bin"
        sessions = home / "claude/sessions"
        sessions.mkdir(parents=True, mode=0o700)
        commands.mkdir(mode=0o700)
        # The native binary and the Python oracle can see only this synthetic provider.
        os.environ.clear()
        os.environ.update(PATH=str(commands), HOME=str(home), CODEX_HOME=str(home / "codex"),
                          CLAUDE_CONFIG_DIR=str(home / "claude"),
                          AGENT_BRIDGE_CODEX_URL=str(root / "no-codex.sock"))
        for name in ("codex", "claude"):
            executable(commands / name, "#!/bin/sh\nexit 1\n")
        model_report = {"status": "SUCCESS", "command": {"name": "models",
                        "data": {"models": [{"id": "agy-test", "label": "Fixture Model"}]}}}
        executable(commands / "agy", f"#!{sys.executable}\nimport os,sys\n"
                   f"assert os.getcwd() == {str(root)!r}\n"
                   "assert sys.argv[1:] == ['--output-format', 'json', 'models']\n"
                   f"print({json.dumps(model_report)!r})\n")
        executable(commands / "code", "#!/bin/sh\nexit 0\n")
        provider_id, peer_path = str(uuid4()), root / "peer.sock"
        record_path = sessions / f"{os.getpid()}.json"
        record = {"sessionId": provider_id, "pid": os.getpid(), "cwd": str(root),
                  "entrypoint": "claude-vscode", "peerProtocol": 1, "status": "idle",
                  "messagingSocketPath": str(peer_path), "name": "fixture"}
        desktop_id = str(uuid4())
        desktop = dict(record, sessionId=desktop_id, entrypoint="claude-desktop",
                       hostSessionId="local_fixture")
        log = root / "opened"
        opener = (f"#!{sys.executable}\nfrom pathlib import Path\nimport sys\n"
                  "is_ide = sys.argv[1] == 'vscode://anthropic.claude-code/open'\n"
                  "assert is_ide or sys.argv[1].startswith('claude://code/new?')\n"
                  f"Path({str(record_path)!r}).write_text({json.dumps(record)!r} if is_ide else {json.dumps(desktop)!r})\n"
                  f"with Path({str(log)!r}).open('a') as out: out.write('ide\\n' if is_ide else 'desktop\\n')\n")
        for name in ("xdg-open", "open"):
            executable(commands / name, opener)
        policy = {"principal": "fixture", "tunnel_id": "fixture", "writes_enabled": True,
                  "scopes": ["bridge:read", "bridge:session:create", "bridge:message:send"],
                  "workspaces": {"demo": {"cwd": str(root), "root": str(root), "project": "demo",
                                          "ide": "vscode"}},
                  "state_dir": str(root / "ledger"), "inbox_enabled": True,
                  "mcp_2026_enabled": True, "inbox_route_prefixes": {"demo": ["worker"]}}
        policy["workspaces"]["desk"] = dict(policy["workspaces"]["demo"], host="desktop")
        config = root / "config.json"
        config.write_text(json.dumps(policy))
        config.chmod(0o600)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer, RunningBroker() as broker:
            peer.bind(str(peer_path))
            peer.listen()
            peer.settimeout(8)
            for name in ("worker", "source"):
                broker.call("register", name=name, project="demo", cwd=str(root), transport="realtime")
            broker.call("send", sender="source", recipient="worker", project="demo",
                        key="fixture-inbound", body="Tiếng Việt 👋")
            creation = {"workspace_alias": "demo", "idempotency_key": "create-fixture-001"}
            with native(binary, broker, config) as rpc:
                meta = {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
                        "io.modelcontextprotocol/clientCapabilities": {}}
                assert rpc("server/discover", {"_meta": meta})["supportedVersions"][0] == "2026-07-28"
                tools = rpc("tools/list", {})["tools"]
                assert success(call(rpc, "bridge_status"))["tool_schema_revision"] == mcp_server.schema_revision(tools)
                models = success(call(rpc, "bridge_models_list", workspace_alias="demo", agent_type="agy"))
                assert models["models"] == [{"id": "agy-test", "label": "Fixture Model"}]
                assert models["supports_model_selection"] is False and models["default_model"] is None
                if discover:
                    record_path.write_text(json.dumps(record))
                    rows = success(call(rpc, "bridge_sessions_list"))["sessions"]
                    sid = next(r["agent_session_id"] for r in rows if r["agent_type"] == "claude")
                    sent = success(call(rpc, "bridge_message_send", agent_session_id=sid,
                                        idempotency_key="discovered-message-001", message="Hello"))
                    mid = receive(peer, broker, provider_id)
                    sender = broker.call("show", id=mid)["return_route"]["name"]
                    broker.call("reply", id=mid, body="Answered", key="reply-first")
                    result = success(call(rpc, "bridge_operation_get", operation_id=sent["operation_id"],
                                          wait_ms=5000))
                    assert result["status"] == "succeeded", result
                    broker.call("send", project="demo", sender="source", recipient=sender,
                                body="Independent", key="test-inbox-return")
                    for filters in ({"agent_session_id": sid}, {}):
                        inbox = success(call(rpc, "bridge_inbox_list", **filters))
                        row = next(r for r in inbox["messages"] if r["agent_session_id"] == sid)
                        body = success(call(rpc, "bridge_message_get", message_id=row["message_id"]))
                        assert body["body"] == "Independent"
                    return
                created = success(call(rpc, "bridge_session_create", **creation))
                assert success(call(rpc, "bridge_session_create", **creation))["replayed"]
                operation = success(call(rpc, "bridge_operation_get", operation_id=created["operation_id"], wait_ms=5000))
                assert operation["status"] == "succeeded", operation
                sid = operation["result"]["agent_session_id"]
                assert any(row["session"] == provider_id and row["cwd"] == str(root)
                           for row in broker.call("routes", project="demo"))
                message = {"agent_session_id": sid, "idempotency_key": "message-fixture-001",
                           "message": "Câu hỏi 👋"}
                sent = success(call(rpc, "bridge_message_send", **message))
                assert success(call(rpc, "bridge_message_send", **message))["replayed"]
                conflict = call(rpc, "bridge_message_send", **dict(message, message="Changed"))
                assert conflict["error"]["code"] == "IDEMPOTENCY_CONFLICT"
                backend_id = receive(peer, broker, provider_id)
                broker.call("reply", id=backend_id, body="Đồng ý 👋", key="answer-fixture")
                result = success(call(rpc, "bridge_operation_get", operation_id=sent["operation_id"],
                                      wait_ms=5000, max_chars=4))["result"]
                assert result["text"] == "Đồng"
                inbox = success(call(rpc, "bridge_inbox_list"))
                handle = next(row["message_id"] for row in inbox["messages"] if row["sender"]["name"] == "source")
                body = success(call(rpc, "bridge_message_get", message_id=handle, max_chars=3))
                assert body["body"] == "Tiế"
            oracle = mcp_phase1.Engine(policy, mcp_phase1.Backend(broker.path), start=False)
            try:
                replay = success(oracle.call("bridge_message_send", message))
                assert replay["replayed"] and replay["operation_id"] == sent["operation_id"]
                tail = oracle.get({"operation_id": sent["operation_id"], "cursor": result["next_cursor"]},
                                  policy["principal"])
                assert result["text"] + tail["result"]["text"] == "Đồng ý 👋"
                assert success(oracle.call("bridge_message_get", {"message_id": handle,
                               "cursor": body["next_cursor"]}))["body"] == "ng "
                success(oracle.call("bridge_message_ack", {"message_id": handle}))
                legacy = dict(message, idempotency_key="legacy-queued-001")
                accepted = success(oracle.call("bridge_message_send", legacy))
                queued = oracle.operation(accepted["operation_id"], policy["principal"])
                assert queued["stage"] == "queued"
                del queued["destination"], queued["downstream_key"]
                with oracle.transaction():
                    oracle.save(queued)
            finally:
                oracle.close()
            with native(binary, broker, config) as rpc:
                mid = receive(peer, broker, provider_id)
                assert broker.call("lookup-message-key", key=queued["key_hash"])["message"]["id"] == mid
                broker.call("reply", id=mid, body="OK", key="legacy-reply")
                result = success(call(rpc, "bridge_operation_get", operation_id=queued["operation_id"],
                                      wait_ms=5000))
                assert result["status"] == "succeeded", result
                assert success(call(rpc, "bridge_message_send", **legacy))["replayed"]
                replay = success(call(rpc, "bridge_session_create", **creation))
                assert replay["operation_id"] == created["operation_id"] and replay["replayed"]
                assert success(call(rpc, "bridge_message_send", **message))["operation_id"] == sent["operation_id"]
            # Compare both acceptance and queued dispatch against a changed route.
            oracle = mcp_phase1.Engine(policy, mcp_phase1.Backend(broker.path), start=False)
            try:
                queued = success(oracle.call("bridge_message_send", dict(message, idempotency_key="fixture-before-change-001")))
                session = oracle.session(sid, policy["principal"])
                broker.call("unregister", project="demo", name=session["route"])
                broker.call("register", project="demo", name=session["route"], cwd=str(root),
                            transport="claude-peer", session=str(uuid4()))
                changed = dict(message, idempotency_key="fixture-after-change-001")
                expected = oracle.call("bridge_message_send", changed)["error"]
                assert expected["message"].startswith("ROUTE_CHANGED:")
            finally:
                oracle.close()
            with native(binary, broker, config) as rpc:
                error = call(rpc, "bridge_message_send", **changed)["error"]
                assert error == expected, (error, expected)
                result = success(call(rpc, "bridge_operation_get", operation_id=queued["operation_id"],
                                      wait_ms=5000))
                assert result["status"] == "failed" and result["failure"]["message"] == expected["message"]
                assert result["failure"]["code"] == "BACKEND_UNAVAILABLE"
                desktop_op = success(call(rpc, "bridge_session_create", workspace_alias="desk",
                                          idempotency_key="create-fixture-desktop"))
                desktop_result = success(call(rpc, "bridge_operation_get",
                                              operation_id=desktop_op["operation_id"], wait_ms=5000))
                assert desktop_result["status"] == "succeeded", desktop_result
                assert any(row["session"] == desktop_id and row["cwd"] == str(root)
                           for row in broker.call("routes", project="demo"))
            assert log.read_text().splitlines() == ["ide", "desktop"]
            with selectors.DefaultSelector() as pending:
                pending.register(peer, selectors.EVENT_READ)
                assert not pending.select(.1), "A replay delivered a second peer frame"


if __name__ == "__main__":
    run(sys.argv[1])
    run(sys.argv[1], discover=True)
