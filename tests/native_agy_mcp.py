"""Exercise discovered Antigravity sessions using a native broker and a simulated hook."""
import os
from pathlib import Path
import json
import sys
import tempfile
import time
from unittest.mock import patch
from uuid import uuid4

from native_broker_suite import RunningBroker, start
from native_mcp_suite import native, call, success


def run(cli, mcp):
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, patch.dict(
        os.environ, {"HOME": tmp, "PATH": tmp}, clear=True
    ), patch.object(RunningBroker, "start", lambda server: start(server, cli)), RunningBroker() as broker:
        config = Path(tmp) / "config.json"
        config.write_text(json.dumps({
            "principal": "fixture", "tunnel_id": "fixture", "writes_enabled": True,
            "scopes": ["bridge:read", "bridge:session:create", "bridge:message:send"],
            "workspaces": {"demo": {"cwd": tmp, "root": tmp, "project": "demo", "ide": "vscode"}},
            "state_dir": str(Path(tmp) / "ledger"), "inbox_enabled": True,
        }))
        config.chmod(0o600)
        sid = str(uuid4())
        target = dict(project="demo", name="editor", session=sid)
        broker.call("register", **target, cwd=tmp, transport="agy")

        def hook():
            return broker.call("agy-hook-next", **target, workspaces=[tmp])

        def routes():
            return broker.call("routes", project="demo")

        with native(mcp, broker, config) as rpc:
            # Multiple names for an unbound conversation are ambiguous.
            broker.call("register", project="demo", name="alias", session=sid,
                        cwd=tmp, transport="agy")
            assert not success(call(rpc, "bridge_sessions_list"))["sessions"]
            broker.call("unregister", project="demo", name="alias")
            sessions = success(call(rpc, "bridge_sessions_list"))["sessions"]
            row = next(r for r in sessions if r["route_name"] == "editor")
            assert row["agent_type"] == "agy" and sid not in json.dumps(row)
            message = dict(agent_session_id=row["agent_session_id"], message="Hello",
                           idempotency_key="agy-discovery-message-001")
            assert call(rpc, "bridge_message_send", **message)["error"]["code"] == "BACKEND_UNAVAILABLE"
            assert len(routes()) == 1
            # Other sessions in the workspace must not replace this one.
            other = dict(project="demo", name="other", session=str(uuid4()))
            broker.call("register", **other, cwd=tmp, transport="agy")
            assert broker.call("agy-hook-next", **other, workspaces=[tmp]) is None
            sessions = success(call(rpc, "bridge_sessions_list"))["sessions"]
            assert {s["route_name"] for s in sessions} == {"editor", "other"}
            assert hook() is None
            sessions = success(call(rpc, "bridge_sessions_list"))["sessions"]
            assert all(s["state"] == "unavailable" for s in sessions)
            sent = success(call(rpc, "bridge_message_send", **message))
            deadline = time.monotonic() + 6
            while not broker.call("inbox", project="demo", name="editor"):
                assert time.monotonic() < deadline
                time.sleep(.02)
            offer = hook()
            assert offer["session"] == sid
            mid = offer["id"]
            broker.call("finish", id=mid, state="submitted", note="hook receipt")
            read = broker.call("agy-hook-read", id=mid, session=sid)["message"]
            assert read["body"] == "Hello" and read["recipient"] == "editor"
            assert len(routes()) == 3 and read["sender"].startswith("mcp-")
            broker.call("reply", id=mid, body="Answered", key="agy-answer-001")
            op = success(call(rpc, "bridge_operation_get", operation_id=sent["operation_id"], wait_ms=5000))
            assert op["status"] == "succeeded" and op["result"]["text"] == "Answered", op

        with native(mcp, broker, config) as rpc:
            replay = success(call(rpc, "bridge_message_send", **message))
            assert replay["replayed"] and replay["operation_id"] == sent["operation_id"]
            assert hook() is None
            assert not broker.call("inbox", project="demo", name="other")
            # A separately posted letter still maps to the generated return route.
            broker.call("send", project="demo", sender="other", recipient=read["sender"],
                        body="Independent", key="agy-return-001")
            inbox = success(call(rpc, "bridge_inbox_list", agent_session_id=row["agent_session_id"]))
            assert len(inbox["messages"]) == 1
            broker.call("unregister", project="demo", name="editor")
            message["idempotency_key"] = "agy-discovery-message-002"
            refused = call(rpc, "bridge_message_send", **message)
            assert refused["error"]["message"].startswith("ROUTE_CHANGED:"), refused
            assert len(routes()) == 2
            broker.call("register", project="demo", name="editor", transport="agy",
                        session=str(uuid4()), cwd=tmp)
            refused = call(rpc, "bridge_message_send", **message)
            assert refused["error"]["message"].startswith("ROUTE_CHANGED:"), refused
            assert not broker.call("inbox", project="demo", name="editor")


if __name__ == "__main__":
    run(*sys.argv[1:])
