# [runner.sde]: which SDE roles develop on writable relay nodes. Off unless listed; listed roles must be headless.
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.executor_cli.sde import SDEExecutor
from agent_runtime.app.config import RunnerSDEConfig, parse_config
from agent_runtime.app.main import build_daemon_from_config
from tests.support.runner_composition import INBOX, TOKEN_ENV, raw_config, relay


def _with_sde(tmp_path: Path, runner: dict[str, Any] | None, *, interactive: bool = False) -> dict[str, Any]:
    raw = raw_config(tmp_path, runner)
    raw["executors"]["sde"] = {"role": "sde", "review": False, "interactive": interactive}
    raw["executors"]["sde-local"] = {"role": "sde", "review": False, "interactive": False}
    return raw


def test_off_by_default() -> None:
    assert parse_config({}).runner.sde == RunnerSDEConfig()
    assert RunnerSDEConfig() == RunnerSDEConfig(roles=(), executor="sde", timeout_seconds=3600.0, bash="policy")


def test_listed_roles_develop_on_nodes_and_others_here(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TOKEN_ENV, "t" * 40)
    raw = _with_sde(tmp_path, relay(executors=[], sde={"roles": ["sde"], "executor": "dev", "bash": "policy"}))
    raw["projects"]["hibernaut"]["delivery"] = {"open_pr": True}
    raw["projects"]["plain"] = {"inbox_id": "proj:plain", "repo": "kun-g/plain", "checkout": str(tmp_path / "plain"),
                                "worktree_backend": "git"}
    raw["projects"]["local-only"] = {"inbox_id": "proj:local-only", "repo": "kun-g/local-only",
                                     "checkout": str(tmp_path / "local-only"), "worktree_backend": "git",
                                     "delivery": {"open_pr": False}}
    config = parse_config(raw)
    assert config.runner.executors == ()
    assert config.runner.sde == RunnerSDEConfig(roles=("sde",), executor="dev", bash="policy")
    daemon = build_daemon_from_config(config)
    try:
        executors = daemon.pool._worker_factory(INBOX, "w")._executors  # type: ignore[attr-defined]
        remote_sde, local_sde = executors["sde"], executors["sde-local"]
        assert isinstance(remote_sde, SDEExecutor) and isinstance(local_sde, SDEExecutor)
        assert remote_sde._remote is not None and remote_sde._remote.executor_id == "dev"  # type: ignore[attr-defined]
        assert local_sde._remote is None  # type: ignore[attr-defined]
        # With executors = [] no CLI agent is sent to the nodes.
        assert type(executors["claude"]).__name__ == "LocalCLIExecutor"
        # An inbox of no project has no project on the nodes: its SDE develops here.
        other = daemon.pool._worker_factory("proj:unknown", "w")._executors["sde"]  # type: ignore[attr-defined]
        assert other._remote is None
        # A project without this host's delivery step keeps its development here: a node never opens the PR.
        plain = daemon.pool._worker_factory("proj:plain", "w")._executors["sde"]  # type: ignore[attr-defined]
        assert plain._remote is None
        # Nor does one whose delivery keeps commits local: nodes push hb/* to origin.
        local_only = daemon.pool._worker_factory("proj:local-only", "w")._executors["sde"]  # type: ignore[attr-defined]
        assert local_only._remote is None
    finally:
        daemon.close()


@pytest.mark.parametrize(
    ("runner", "interactive", "message"),
    [
        (relay(sde={"roles": ["sde"]}), True, "'sde' is interactive; development on a runner node is headless"),
        (relay(sde={"roles": ["claude"]}), False, "'claude' is not an SDE executor"),
        ({"enabled": True, "allow_tools": ["Bash"], "sde": {"roles": ["sde"]}}, False, 'mode = "relay"'),
        (relay(enabled=False, sde={"roles": ["sde"]}), False, "runner.enabled = true"),
        (relay(sde={"roles": ["sde"], "bash": "allow"}), False, 'runner.sde.bash must be "defer" or "policy"'),
        (relay(sde={"roles": ["sde"], "timeout_seconds": 0}), False, "timeout_seconds must be a positive number"),
        (relay(sde={"roles": ["sde"], "executor": "../x"}), False, "runner.sde.executor"),
        (relay(sde={"roles": ["sde"], "nodes": 1}), False, r"\[runner.sde\] has unknown keys: nodes"),
        (relay(executors=[]), False, "names no CLI executor"),
    ],
)
def test_invalid_settings_are_refused(tmp_path: Path, runner: dict[str, Any], interactive: bool, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        parse_config(_with_sde(tmp_path, runner, interactive=interactive))
