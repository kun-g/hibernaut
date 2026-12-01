"""方案 B 阶段 0 t3 as a Linux smoke test: handoff = "peer" through a real Orca terminal and the ccpeer receiver.

The session in the terminal trusts the receiver only when their pidDomain values match, as Claude Code does, so this
fails on Linux unless ccpeer writes Claude Code's "linux:<machine-id>:<pid ns>" form (方案 B L1).
"""
import asyncio
import json
import shutil
import socket
import sys
import threading
from pathlib import Path

from ccpeer import Receiver, ReceiverConfig
from agent_runtime.adapters.executor_cli.claude_code import ClaudeCodeLauncher, ClaudeCodeProfile
from agent_runtime.adapters.executor_cli.orca import OrcaVisibleRunner
from agent_runtime.adapters.executor_cli.peer_handoff import PeerHandoff, PeerHandoffConfig
from agent_runtime.adapters.executor_cli.sde import SDE_SCHEMA
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.peer_mailbox import SQLitePeerMailbox
from agent_runtime.adapters.storage_sqlite.terminals import SQLiteTerminalBindingStore
from tests.support.ccpeer_support import short_socket_dir
from tests.support.linux_orca import orca, requires_orca, sh, short_tmp

pytestmark = requires_orca
FAKE_PEER = Path(__file__).resolve().parents[2] / "support" / "fake_peer_claude.py"


def test_peer_handoff_round_trip_through_an_orca_terminal() -> None:
    root, socks = short_tmp("hb-peer-"), short_socket_dir()
    claude_dir = root / "claude"
    registry = claude_dir / "sessions"
    registry.mkdir(parents=True)
    work = root / "proj"
    sh("git", "init", "-q", str(work))
    (work / "a").write_text("a")
    sh("git", "add", ".", cwd=work)
    sh("git", "-c", "user.email=t@example.invalid", "-c", "user.name=t", "commit", "-qm", "i", cwd=work)
    orca("repo", "add", "--path", str(work))

    state = root / "ccpeer"
    receiver = Receiver(ReceiverConfig(name="hibernaut", config_dirs=(claude_dir,), state_root=state,
                                       socket_dir=socks), log=lambda _m: None)
    receiver.start()
    threading.Thread(target=receiver.serve_forever, daemon=True).start()
    log = root / "peer.log"
    wrapper = root / "claude-peer"
    wrapper.write_text("#!/bin/sh\n"
                       f"export B0_PEER_LOG='{log}' B0_PEER_REGISTRY='{registry}' B0_PEER_SOCKS='{socks}'\n"
                       f"exec '{sys.executable}' '{FAKE_PEER}' \"$@\"\n")
    wrapper.chmod(0o700)
    try:
        db = SQLiteDatabase(str(root / "hb.db"))
        cfg = PeerHandoffConfig(receiver="hibernaut", state_dir=state, config_dirs=(claude_dir,), max_resends=1,
                                register_timeout=20.0, exit_timeout=10.0)
        runner = OrcaVisibleRunner(bindings=SQLiteTerminalBindingStore(db), poll_interval=0.1, liveness_interval=1.0,
                                   handoff_root=root / "handoff",
                                   peer=PeerHandoff(cfg, SQLitePeerMailbox(db, "hibernaut")))
        profile = ClaudeCodeProfile(name="sde", launcher=ClaudeCodeLauncher(name="fake", command=str(wrapper)),
                                    timeout_seconds=60.0)
        reply = asyncio.run(runner.converse(
            profile, title="sde · task:9", workdir=work, prompt="## Task requirements\ndiv must reject zero",
            schema=SDE_SCHEMA, role_args=("--allowedTools", "Read,Bash"), is_interrupted=lambda: False,
            session_id="sess-9", schema_name="sde-report", inbox_id="proj:demo"))
        events = [json.loads(line)["event"] for line in log.read_text().splitlines()]
        assert "refused-foreign-pid-domain" not in events
        assert {"registered", "task", "replied"} <= set(events)
        assert reply.data["status"] == "done"
    finally:
        receiver.stop()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as wake:
            wake.connect(receiver.socket_path)
        receiver.close()
        shutil.rmtree(socks, ignore_errors=True)
        shutil.rmtree(root, ignore_errors=True)
