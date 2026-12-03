# With writable relay nodes the daemon reclaims a task's node worktree when the task ends: the SDE records where it
# developed, the worker's close, the MCP close and abandon queue the reclaim, a reconnecting node wakes it, and the
# look-around sees what still waits. Without [runner] none of it exists.
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.runner_composition import INBOX, TOKEN_ENV, raw_config, relay


def _config(tmp_path: Path, runner: dict[str, Any] | None) -> dict[str, Any]:
    raw = raw_config(tmp_path, runner)
    raw["executors"]["sde"] = {"role": "sde", "review": False, "interactive": False}
    raw["projects"]["hibernaut"]["delivery"] = {"open_pr": True}
    return raw


def test_relay_nodes_get_a_node_reclaimer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    daemon = build_daemon_from_config(parse_config(_config(tmp_path, relay(executors=[], sde={"roles": ["sde"]}))))
    try:
        reclaimer = daemon.node_reclaimer
        assert reclaimer is not None and daemon.runner is not None
        hub = daemon.runner.node_port
        assert isinstance(hub, RunnerRelayHub) and hub.on_node_online == reclaimer.node_online
        sde = daemon.pool._worker_factory(INBOX, "w")._executors["sde"]  # type: ignore[attr-defined]
        ledger = sde._remote._ledger  # type: ignore[attr-defined]
        assert ledger is not None
        ledger.note(owner_scope=INBOX, work_key="github:kun-g/hibernaut#1", project_key="hibernaut", runner_id="mm5")

        assert daemon.mcp_server is not None
        listed = daemon.mcp_server.call_tool("hibernaut_list_workspaces", {})["node_workspaces"]
        assert [(n["work_key"], n["runner_id"], n["status"]) for n in listed] == [
            ("github:kun-g/hibernaut#1", "mm5", "active")]
        # The worker calls this once the task's last session in the inbox closed.
        worker = daemon.pool._worker_factory(INBOX, "w")
        worker._on_worktree_reclaim("github:kun-g/hibernaut#1")  # type: ignore[attr-defined]
        [pending] = daemon.mcp_server.call_tool("hibernaut_list_workspaces", {})["node_workspaces"]
        assert pending["status"] == "pending" and INBOX in pending["cause"]
    finally:
        daemon.close()


def test_no_runner_no_node_reclaimer(tmp_path: Path) -> None:
    daemon = build_daemon_from_config(parse_config(_config(tmp_path, None)))
    try:
        assert daemon.node_reclaimer is None
        assert daemon.mcp_server is not None
        assert daemon.mcp_server.call_tool("hibernaut_list_workspaces", {})["node_workspaces"] == []
    finally:
        daemon.close()
