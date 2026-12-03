# What the standalone node services share (runner/service.py): the single-instance lock, reconnecting to a Relay that
# restarts, stopping on SIGTERM, and surviving a Relay that hangs up mid-handshake.
from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from runner.daemon import RunnerDaemon
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.runner_remote import _fake_claude, agent_toml
from tests.support.runner_safety import _config, _init_repo
from tests.support.runner_support import ROOT, free_port, seed_repo, start_service, write_token


def test_service_process_reconnects_after_the_relay_restarts_and_stops_on_sigterm(tmp_path: Path) -> None:
    seed_repo(tmp_path / "repo")
    token = write_token(tmp_path / "relay.token")
    port = free_port()
    config = agent_toml(
        tmp_path / "agent-runner.toml", repo=tmp_path / "repo", port=port, token_file=tmp_path / "relay.token",
        command=_fake_claude(tmp_path / "bin", tmp_path / "cli.log"),
    )
    log = tmp_path / "service.log"
    proc = start_service(config, log, module="runner.agent_service")

    async def scenario() -> None:
        for _ in range(2):
            affinity = WorkspaceAffinityStore(Path(":memory:"))
            hub = RunnerRelayHub(shared_token=token, affinity=affinity)
            await hub.start("127.0.0.1", port)
            deadline = time.monotonic() + 20
            while not hub.registry.list_online():
                assert time.monotonic() < deadline and proc.poll() is None, log.read_text()
                await asyncio.sleep(0.05)
            await hub.stop()
            affinity.close()

    try:
        second = subprocess.run(
            [sys.executable, "-m", "runner.agent_service", "--config", str(config)],
            env={**os.environ, "PYTHONPATH": str(ROOT / "src")}, capture_output=True, text=True, timeout=30,
        )
        asyncio.run(scenario())
        assert second.returncode == 2 and "another runner service" in second.stderr
    finally:
        proc.send_signal(signal.SIGTERM)
        code = proc.wait(timeout=20)
    assert code == 0
    assert token not in log.read_text() and "synthetic-service-token" not in log.read_text()


def test_agent_survives_a_relay_that_hangs_up_in_every_stage_of_the_handshake(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    daemon = RunnerDaemon(_config(tmp_path, repo), drivers={})
    affinity = WorkspaceAffinityStore(tmp_path / "a.db")
    port = free_port()
    stages: list[int] = []

    async def scenario() -> None:
        async def broken(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            stage = len(stages)
            stages.append(stage)
            await reader.readuntil(b"\r\n\r\n")  # unread bytes would turn the close into a reset
            if stage == 1:
                writer.write(b"HTTP/1.1 101 Switching")
            elif stage == 2:
                writer.write(b"HTTP/1.1 101 ok\r\nbad\r\n\r\n")
            writer.close()

        server = await asyncio.start_server(broken, "127.0.0.1", port)
        agent = RunnerRelayAgent(
            daemon=daemon, hub_url=f"ws://127.0.0.1:{port}/ws/runner", token="t" * 32, reconnect_delays=(0.02,)
        )
        await agent.start()
        while len(stages) < 4:
            await asyncio.sleep(0.02)
        server.close()
        await server.wait_closed()
        hub = RunnerRelayHub(shared_token="t" * 32, affinity=affinity)
        await hub.start("127.0.0.1", port)
        try:
            await agent.wait_connected(5.0)
        finally:
            await agent.stop()
            await hub.stop()

    try:
        asyncio.run(asyncio.wait_for(scenario(), timeout=20))
    finally:
        daemon.close()
        affinity.close()
