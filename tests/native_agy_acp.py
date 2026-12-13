"""Run the actual native client, broker and relay against a simulated agy acp."""
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
from uuid import uuid4


def server():
    assert sys.argv[1:] == ["acp", "--process-per-session"]
    sid = os.environ["SESSION"]
    choices = [{"name": label, "value": key}
               for key, label in (("a", "First"), ("b", "Second"), ("c", "Blocked"),
                                  ("d", "Refused"), ("e", "Mismatch"), ("f", "Lost"))]
    option = {"id": "model", "type": "select", "name": "Model", "currentValue": "a",
              "options": [{"group": "demo", "name": "Demo", "options": choices}]}
    for line in sys.stdin:
        req = json.loads(line)
        params = req["params"]
        result = {"configOptions": [option]}
        if req["method"] == "session/new":
            result["sessionId"] = sid
        elif req["method"] == "session/load":
            pass
        elif req["method"] == "session/prompt":
            print(json.dumps({"jsonrpc": "2.0", "method": "session/request_permission",
                              "params": {"sessionId": sid}, "id": 42}), flush=True)
            # Until the editor itself responds, this turn must remain busy.
            continue
        elif req["method"] == "session/set_config_option":
            value = params["value"]
            assert params == {"sessionId": sid, "configId": "model", "value": value}
            with open(os.environ["LOG"], "a") as log:
                print(value, file=log)
            if value == "f":
                continue
            if value == "d":
                print(json.dumps({"jsonrpc": "2.0", "id": req["id"],
                                  "error": {"code": -32602, "message": "private"}}), flush=True)
                continue
            if value != "e":
                option["currentValue"] = value
        else:
            raise AssertionError(req)
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)


def run(cli, tmp):
    sid = str(uuid4())
    sock = tmp / "test.sock"
    log = tmp / "calls"
    fake = tmp / "mock"
    fake.write_text(f"#!{sys.executable}\n" + Path(__file__).read_text())
    fake.chmod(0o700)
    env = {"HOME": str(tmp), "SESSION": sid, "LOG": str(log)}
    cmd = [cli, "--socket", str(sock)]

    def start(*args):
        return subprocess.Popen([*cmd, *args], env=env, stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, text=True)

    def read(proc):
        assert select.select([proc.stdout], [], [], 5)[0], "missing response"
        return json.loads(proc.stdout.readline())

    def call(*args, expect=True):
        p = subprocess.run([*cmd, *args], env=env, capture_output=True, text=True, timeout=6)
        assert (p.returncode == 0) == expect, p
        return json.loads(p.stdout)

    def model(*args, expect=True):
        return call("model", "editor", "--project", "demo", *args, expect=expect)

    def send(proc, method, **params):
        print(json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}),
              file=proc.stdin, flush=True)
        return read(proc)

    relay = ["agy-acp", "--project", "demo", "--name", "editor", "--executable", str(fake),
             "--", "--process-per-session"]
    broker = start("serve", "--usage-interval", "0", "--codex-failure-interval", "0")
    try:
        read(broker)
        call("register", "editor", "--project", "demo", "--session", sid,
             "--cwd", str(tmp), "--transport", "agy")
        policy = sock.with_suffix(".state") / "policy.json"
        policy.write_text(json.dumps({"deny": {"agy": ["Blocked"]}}))
        assert not model("--set", "b", expect=False)["uncertain"]
        with start(*relay) as p:
            send(p, "session/load", sessionId=str(uuid4()), cwd=str(tmp))
            assert not model("--set", "b", expect=False)["uncertain"]
            send(p, "session/load", sessionId=sid, cwd=str(tmp.parent))
            assert not model("--set", "b", expect=False)["uncertain"]
            assert send(p, "session/new", cwd=str(tmp))["result"]["sessionId"] == sid
            assert model()["model"] == "a"
            assert not model("--set", "a")["changed"]
            assert "denylist" in model("--set", "c", expect=False)["error"]
            assert not model("--set", "invalid", expect=False)["uncertain"]
            assert not log.exists()
            switched = model("--set", "Second")
            assert switched["model"] == "b" and switched["previous_model"] == "a"
            assert switched["changed"] and model()["model"] == "b"
            event = read(p)
            assert event["method"] == "session/update" and event["params"]["sessionId"] == sid
            assert event["params"]["update"]["configOptions"][0]["currentValue"] == "b"
            rejected = model("--set", "d", expect=False)
            assert not rejected["uncertain"] and "private" not in str(rejected)
            assert model("--set", "e", expect=False)["uncertain"]
            assert read(p)["method"] == "session/update"
            assert model("--set", "f", "--timeout", "0.25", expect=False)["uncertain"]
            assert not model("--set", "a", expect=False)["uncertain"]
        with start(*relay) as p:
            send(p, "session/load", sessionId=sid, cwd=str(tmp))
            ask = send(p, "session/prompt", sessionId=sid, prompt=[])
            assert ask["method"] == "session/request_permission"
            assert "pending" in model("--set", "b", expect=False)["error"]
        assert log.read_text().splitlines() == ["b", "d", "e", "f"]
    finally:
        broker.terminate()
        broker.wait(timeout=5)


if __name__ == "__main__":
    if sys.argv[1] == "acp":
        server()
    else:
        with tempfile.TemporaryDirectory(dir="/tmp") as d:
            run(sys.argv[1], Path(d).resolve())
