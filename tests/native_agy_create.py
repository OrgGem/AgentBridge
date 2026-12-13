"""App ConversationService creation, registration and private MCP replay."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from threading import Thread
from unittest.mock import patch
from uuid import uuid4

from native_broker_suite import RunningBroker, start
from native_mcp_suite import native, call, success, executable


def run(cli, mcp, hook):
    created = []
    mode = "idle"

    class App(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            assert self.headers["Connect-Protocol-Version"] == "1"
            assert self.headers["x-antigravity-csrf-token"] == "fixture-auth"
            req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method = self.path.removeprefix("/product.v1.ConversationService/")
            if method == "CreateConversation":
                assert set(req) == {"title", "model", "projectId", "environmentId"}
                assert req["projectId"] == "app-project" and req["environmentId"] == "local"
                sid = str(uuid4())
                created.append((sid, req))
                if mode == "lost":
                    self.close_connection = True
                    return
                result = {"conversation": {"id": sid}}
            else:
                assert method == "GetConversation"
                sid, _ = created[-1]
                assert req == {"conversationId": sid}
                result = {
                    "id": str(uuid4()) if mode == "other" else sid,
                    "metadata": {"projectId": "app-project",
                                 "environmentId": "other" if mode == "moved" else "local"},
                    "state": {"runState": "RUN_STATE_RUNNING" if mode == "busy" else "RUN_STATE_IDLE"},
                    "annotations": {"archived": mode == "archived"},
                }
            data = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with tempfile.TemporaryDirectory(dir="/tmp") as td, patch.dict(
        os.environ, {"HOME": td, "PATH": td}, clear=True
    ), patch.object(RunningBroker, "start", lambda server: start(server, cli)), \
            RunningBroker() as broker, HTTPServer(("127.0.0.1", 0), App) as app:
        Thread(target=app.serve_forever, daemon=True).start()
        try:
            root = Path(td).resolve()
            os.environ.update(ANTIGRAVITY_LS_ADDRESS=f"127.0.0.1:{app.server_port}",
                              ANTIGRAVITY_CSRF_TOKEN="fixture-auth", ANTIGRAVITY_PROJECT_ID="app-project",
                              AGENT_BRIDGE_AGY_PROJECT_CWD=str(root), AGENT_BRIDGE_AGY_ENVIRONMENT_ID="local")

            def invoke(*args, ok=True):
                out = subprocess.run([cli, "--socket", broker.path, *args], text=True,
                                     capture_output=True, timeout=8)
                assert out.returncode == (0 if ok else 1), out
                assert "fixture-auth" not in out.stdout + out.stderr
                return json.loads(out.stdout or out.stderr)

            invoke("open", "--provider", "agy", "--cwd", root.parent, ok=False)
            assert not created
            opened = invoke("open", "--cwd", root, "--title", "Review", "--model", "pro")
            assert opened["session"]["id"] == created[-1][0]
            assert created[-1][1]["title"] == "Review" and created[-1][1]["model"] == "pro"
            register = ("register", "editor", "--project", "demo", "--transport", "agy",
                        "--new", "--cwd", root)
            for mode in ("lost", "other", "moved", "busy", "archived"):
                count = len(created)
                assert invoke(*register, ok=False)["uncertain"]
                assert len(created) == count + 1
                assert not broker.call("routes", project="demo")
            mode = "idle"
            assert invoke(*register)["session"] == created[-1][0]
            assert created[-1][1]["model"] == "flash"
            count = len(created)
            invoke(*register, ok=False)
            assert len(created) == count

            config = root / "config.json"
            config.write_text(json.dumps({
                "principal": "fixture", "tunnel_id": "fixture", "writes_enabled": True,
                "scopes": ["bridge:read", "bridge:session:create", "bridge:message:send"],
                "workspaces": {"demo": {"cwd": str(root), "root": str(root), "project": "demo",
                                         "agent_type": "agy"}},
                "state_dir": str(root / "ledger"),
            }))
            config.chmod(0o600)
            report = {"status": "SUCCESS", "command": {"name": "models",
                      "data": {"models": [{"id": "fixture-model"}]}}}
            executable(root / "agy", f"#!{sys.executable}\nprint({json.dumps(report)!r})\n")
            args = dict(workspace_alias="demo", agent_type="agy", model="fixture-model",
                        idempotency_key="create-unique-session")
            with native(mcp, broker, config) as rpc:
                models = success(call(rpc, "bridge_models_list", workspace_alias="demo"))
                assert models["supports_model_selection"]
                accepted = success(call(rpc, "bridge_session_create", **args))
                op = success(call(rpc, "bridge_operation_get", operation_id=accepted["operation_id"],
                                  wait_ms=5000))
                assert op["status"] == "succeeded", op
                assert len(created) == count + 1 and created[-1][1]["model"] == "fixture-model"
                sid = created[-1][0]
                assert sid not in json.dumps(op)
                route = next(r for r in broker.call("routes", project="demo") if r["session"] == sid)
                # The new route can enroll by UUID without exposing it to the MCP caller.
                event = dict(hookEventName="PreInvocation", conversationId=sid, workspacePaths=[str(root)])
                def pre_invocation():
                    result = subprocess.run([hook, "--socket", broker.path, "--project", "demo", "--by-session"],
                                            input=json.dumps(event), capture_output=True, text=True,
                                            timeout=5, check=True)
                    return json.loads(result.stdout)

                assert pre_invocation() == {}
                message = dict(agent_session_id=op["result"]["agent_session_id"], message="Review",
                               idempotency_key="created-session-message")
                sent = success(call(rpc, "bridge_message_send", **message))
                deadline = time.monotonic() + 6
                while not (mail := broker.call("inbox", project="demo", name=route["name"])):
                    assert time.monotonic() < deadline
                    time.sleep(.02)
                mid = mail[0]["id"]
                assert mid in json.dumps(pre_invocation())
                assert broker.call("agy-hook-read", id=mid, session=sid)["message"]["body"] == "Review"
                broker.call("reply", id=mid, body="Reviewed", key="reviewed")
                response = success(call(rpc, "bridge_operation_get", operation_id=sent["operation_id"],
                                        wait_ms=5000))
                assert response["status"] == "succeeded" and response["result"]["text"] == "Reviewed"

            with native(mcp, broker, config) as rpc:
                assert success(call(rpc, "bridge_session_create", **args))["replayed"]
                assert len(created) == count + 1
                mode = "lost"
                args["idempotency_key"] = "lost-session-reply"
                accepted = success(call(rpc, "bridge_session_create", **args))
                op = success(call(rpc, "bridge_operation_get", operation_id=accepted["operation_id"],
                                  wait_ms=5000))
                assert op["status"] == "unknown", op
                assert success(call(rpc, "bridge_session_create", **args))["replayed"]
                assert len(created) == count + 2

            # Recovery must not issue another create, even after losing the App environment.
            del os.environ["ANTIGRAVITY_PROJECT_ID"]
            with native(mcp, broker, config) as rpc:
                replayed = success(call(rpc, "bridge_session_create", **args))
                assert replayed["replayed"] and replayed["operation_id"] == accepted["operation_id"]
                args["idempotency_key"] = "no-app-environment"
                assert call(rpc, "bridge_session_create", **args)["error"]["code"] == "BACKEND_UNAVAILABLE"
                assert len(created) == count + 2
        finally:
            app.shutdown()


if __name__ == "__main__":
    run(*sys.argv[1:])
