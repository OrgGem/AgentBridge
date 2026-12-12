"""Bounded delivery to a synthetic local Claude recipient via the native CLI and broker."""
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from unittest.mock import patch
from uuid import uuid4

from native_broker_suite import RunningBroker, start
from test_peer import FakeClaude


def run(binary):
    with tempfile.TemporaryDirectory(dir="/tmp") as root, patch.dict(os.environ, {
        "HOME": root, "CLAUDE_CONFIG_DIR": root, "CLAUDE_DESKTOP_SESSIONS_DIR": root + "/desktop"
    }), patch.object(RunningBroker, "start", lambda server: start(server, binary)), RunningBroker() as broker:
        sid = str(uuid4())
        broker.call("register", project="demo", name="alpha", transport="realtime", cwd=root)
        broker.call("register", project="demo", name="beta", transport="claude-peer", cwd=root, session=sid)

        def cli(*args, code=0, path=broker.path):
            p = subprocess.run([binary, "--socket", path, *args], text=True, input="question",
                               capture_output=True, timeout=10)
            assert p.returncode == code, (p.stdout, p.stderr)
            return json.loads(p.stdout)

        def send():
            return broker.call("send", project="demo", sender="alpha", recipient="beta",
                               body="hello", key=str(uuid4()))["id"]

        with closing(FakeClaude(root, sid)) as peer:
            os.chmod(peer.sock, 0o600)
            first = send()
            broker.call("claim", id=first)
            settle = threading.Timer(1, lambda: broker.call("finish", id=first, state="submitted", note="ok"))
            settle.start()
            try:
                result = cli("send", "--project", "demo", "--from", "alpha", "--to", "beta",
                             "--key", "second", "--file", "-")
                assert result["state"] == "submitted"
                assert result["behind"] == {"id": first, "state": "submitted"}
                assert len(peer.received) == 1
            finally:
                settle.join()

            blocker, pending = send(), send()
            broker.call("claim", id=blocker)
            broker.call("finish", id=blocker, state="uncertain", note="unconfirmed")
            failed = cli("deliver", pending, code=1)
            assert "(uncertain); not sent" in failed["error"]
            assert broker.call("show", id=pending)["state"] == "pending"
            assert len(peer.received) == 1


if __name__ == "__main__":
    run(str(Path(sys.argv[1]).resolve()))
