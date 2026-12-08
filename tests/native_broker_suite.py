"""Run upstream socket contracts against a compiled Rust broker.

Usage: python3 tests/native_broker_suite.py target/debug/agent-bridge
"""
import json
from pathlib import Path
import selectors
import subprocess
import sys
import unittest
from unittest.mock import patch

import test_00_codex_guard  # Installs the upstream no-live-vendor launch guards.
from support import RunningBroker

SUITES = (
    "test_bridge.SocketTests",
    "test_survival.SurvivalSocketTests",
    "test_mcp_inbox.InboxIntegrationTests",
    "test_codex_hook_mail.HookMailTests",
)


def start(server, binary):
    args = [binary, "--socket", server.path, "serve", "--state-dir", server.state_dir,
            "--max-messages", str(server.max_messages), *server.usage]
    server.process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                      text=True)
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(server.process.stdout, selectors.EVENT_READ)
            if not sel.select(10):
                raise RuntimeError("Rust broker did not start in time")
            line = server.process.stdout.readline()
            if not line:
                raise RuntimeError(server.process.stderr.read())
            server.instance = json.loads(line)["instance"]
    except BaseException:
        server.process.kill()
        server.process.communicate()
        raise


def main():
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    binary = str(Path(sys.argv[1]).resolve(strict=True))
    with patch.object(RunningBroker, "start", lambda server: start(server, binary)):
        cases = unittest.defaultTestLoader.loadTestsFromNames(SUITES)
        return not unittest.TextTestRunner(verbosity=2).run(cases).wasSuccessful()


if __name__ == "__main__":
    sys.exit(main())
