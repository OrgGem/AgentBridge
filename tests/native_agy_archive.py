"""Exercise the App archive contract on loopback with a real Rust broker and CLI."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread
from unittest.mock import patch
from uuid import uuid4

from native_broker_suite import RunningBroker, start


def run(cli):
    sid = str(uuid4())
    calls = []
    mode = "idle"
    archived = False

    class App(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            nonlocal archived
            method = self.path.removeprefix("/product.v1.ConversationService/")
            calls.append(method)
            assert self.headers["Connect-Protocol-Version"] == "1"
            assert self.headers["x-antigravity-csrf-token"] == "fixture"
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if method == "UpdateConversation":
                assert body == {"conversationId": sid, "annotations": {"archived": True}}
                # A second client cannot bind the conversation mid-archive.
                try:
                    broker.call("register", project="other", name="alias", session=sid,
                                transport="agy", cwd=tmp)
                except ValueError as error:
                    assert "archive in progress" in str(error)
                else:
                    raise AssertionError("concurrent registration was accepted")
                if mode == "disconnect":
                    self.close_connection = True
                    return
                archived = mode != "ignore"
            else:
                assert method == "GetConversation" and body == {"conversationId": sid}
            run_state = "RUN_STATE_RUNNING" if mode == "busy" else "RUN_STATE_IDLE"
            answer = json.dumps({
                "id": str(uuid4()) if mode == "wrong" else sid,
                "state": {"runState": run_state}, "annotations": {"archived": archived}
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, patch.dict(
        os.environ, {"HOME": tmp, "PATH": tmp}, clear=True
    ), patch.object(RunningBroker, "start", lambda server: start(server, cli)), \
            RunningBroker() as broker, HTTPServer(("127.0.0.1", 0), App) as app:
        Thread(target=app.serve_forever, daemon=True).start()
        try:
            def close(*args, ok=False, socket=broker.path):
                calls.clear()
                out = subprocess.run(
                    [cli, "--socket", socket, "close", "--archive", *args],
                    env={**os.environ, "ANTIGRAVITY_LS_ADDRESS": f"127.0.0.1:{app.server_port}",
                         "ANTIGRAVITY_CSRF_TOKEN": "fixture"},
                    text=True, capture_output=True, timeout=8)
                assert out.returncode == (0 if ok else 1), out
                return json.loads(out.stdout or out.stderr)

            orphan = ("--provider", "agy", "--session", sid)
            named = ("editor", "--project", "demo", "--no-retro", "test")
            close(*orphan, socket=str(Path(tmp) / "absent.sock"))
            assert not calls
            close(*orphan, "--state-dir", tmp)
            assert not calls
            broker.call("register", project="demo", name="editor", session=sid, transport="agy", cwd=tmp)
            close(*orphan)
            assert not calls
            broker.call("register", project="other", name="alias", session=sid, transport="agy", cwd=tmp)
            close(*named)
            assert not calls
            broker.call("unregister", project="other", name="alias")
            broker.call("channel-bind", project="demo", name="work", owner="editor", description="test")
            close(*named)
            assert not calls
            broker.call("channel-close", project="demo", name="work", expect_generation=1)
            broker.call("register", project="demo", name="source", cwd=tmp)
            mid = broker.call("send", project="demo", sender="source", recipient="editor",
                              body="test", key="pending")["id"]
            claim = broker.call("claim", id=mid, guarded=True)
            close(*named)
            assert not calls
            broker.call("finish", id=mid, state="pending", event="push_failed", note="before write",
                        expect_dispatch_claim=claim["dispatch_claim"])
            for mode in ("busy", "wrong"):
                close(*named)
                assert calls == ["GetConversation"]
            for mode in ("disconnect", "ignore"):
                result = close(*named)
                assert result["uncertain"] and not result["route_removed"] and not result["archived"]
                assert calls.count("UpdateConversation") == 1
                assert broker.call("show", id=mid)["state"] == "pending"

            mode = "idle"
            result = close(*named, ok=True)
            assert result["archived"] and result["route_removed"] and result["closed"]
            assert result["correspondence_cleanup"]["removed"] == 1
            assert calls == ["GetConversation", "UpdateConversation", "GetConversation"]
            sid, archived = str(uuid4()), False
            orphan = ("--provider", "agy", "--session", sid)
            snapshot = Path(broker.state_dir) / "routes.json"
            saved = snapshot.read_bytes()
            snapshot.write_text("{")
            close(*orphan)
            assert not calls
            snapshot.write_bytes(saved)
            result = close(*orphan, "--state-dir", broker.state_dir, ok=True)
            assert result["session"] == sid and result["archived"] and not result["route_removed"]
            assert calls == ["GetConversation", "UpdateConversation", "GetConversation"]
            assert close(*orphan, ok=True)["already_archived"]
            assert calls == ["GetConversation"]
        finally:
            app.shutdown()


if __name__ == "__main__":
    run(str(Path(sys.argv[1]).resolve(strict=True)))
