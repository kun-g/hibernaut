# The composition root gives an SDE role named in [runner] sde_roles a RemoteSDEExecutor in each project, and keeps
# the local SDEExecutor everywhere else.
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.executor_cli import SDEExecutor
from agent_runtime.adapters.remote_sde import RemoteSDEExecutor
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from tests.support.runner_composition import INBOX, TOKEN_ENV, raw_config, relay


def _executors(tmp_path: Path, runner: dict[str, Any], inbox: str) -> dict[str, Any]:
    raw = raw_config(tmp_path, runner)
    raw["launchers"] = {"fake": {"command": str(tmp_path / "bin" / "claude")}}
    raw["executors"]["claude-code"] = {"launcher": "fake"}
    raw["agents"] = {"sde": {"role": "sde", "executor": "claude-code", "review": False, "max_concurrency": 2}}
    daemon = build_daemon_from_config(parse_config(raw))
    try:
        return dict(daemon.pool._worker_factory(inbox, "w")._executors)  # type: ignore[attr-defined]
    finally:
        daemon.close()


def test_a_named_sde_role_runs_on_the_writable_nodes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TOKEN_ENV, "t" * 32)
    executors = _executors(tmp_path, relay(sde_roles=["sde"]), INBOX)
    sde = executors["sde"]
    assert type(sde) is RemoteSDEExecutor and sde.executor_id == "sde"


def test_without_sde_roles_the_sde_stays_on_this_host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TOKEN_ENV, "t" * 32)
    assert type(_executors(tmp_path, relay(), INBOX)["sde"]) is SDEExecutor
    assert type(_executors(tmp_path / "off", {"enabled": False}, INBOX)["sde"]) is SDEExecutor


def test_an_inbox_outside_every_project_keeps_the_local_sde(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TOKEN_ENV, "t" * 32)
    assert type(_executors(tmp_path, relay(sde_roles=["sde"]), "user:main")["sde"]) is SDEExecutor
