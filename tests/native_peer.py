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
from test_peer import DelayedBrokerReply, FakeClaude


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

            for drop in [True, False]:
                mid = send()
                with DelayedBrokerReply(root, broker, "claim-guarded", True, delay=.55,
                                        drop_release_reply=drop) as proxy:
                    failed = cli("deliver", mid, "--timeout", ".35", path=proxy.path, code=1)
                    assert proxy.operations == ["show", "claim-guarded", "release-claim"]
                Path(proxy.path).unlink()
                assert failed["id"] == mid and "error" in failed
                assert broker.call("show", id=mid)["state"] == "pending"
                assert len(peer.received) == 1
                if drop:
                    assert failed["stage"] == "claim-release" and failed["uncertain"] is True
                    assert failed["state"] == "unknown" and "push_failed" not in failed
                else:
                    assert failed["state"] == "pending" and failed["push_failed"] is True
                    assert "uncertain" not in failed

            mid = send()
            with DelayedBrokerReply(root, broker, "finish", False, delay=.1) as proxy:
                failed = cli("deliver", mid, path=proxy.path, code=1)
            Path(proxy.path).unlink()
            assert failed["id"] == mid and failed["stage"] == "finish" and failed["uncertain"]
            assert len(peer.received) == 2
            assert broker.call("show", id=mid)["state"] == "dispatching"
            broker.call("resolve", id=mid, state="submitted", note="verified in test")

            mid = send()
            with DelayedBrokerReply(root, broker, "claim", True, delay=.55, legacy=True) as proxy:
                failed = cli("deliver", mid, "--timeout", ".35", path=proxy.path, code=1)
                assert proxy.operations == ["show", "claim-guarded", "claim"]
            assert failed["id"] == mid and failed["stage"] == "claim" and failed["uncertain"]
            assert broker.call("show", id=mid)["state"] == "dispatching"
            broker.call("resolve", id=mid, state="pending", note="no write in fixture")

            blocker, pending = send(), send()
            broker.call("claim", id=blocker)
            broker.call("finish", id=blocker, state="uncertain", note="unconfirmed")
            failed = cli("deliver", pending, code=1)
            assert "(uncertain); not sent" in failed["error"]
            assert failed["noted"] and failed["state"] == "pending"
            assert broker.call("show", id=pending)["state"] == "pending"
            assert len(peer.received) == 2


if __name__ == "__main__":
    run(str(Path(sys.argv[1]).resolve()))
