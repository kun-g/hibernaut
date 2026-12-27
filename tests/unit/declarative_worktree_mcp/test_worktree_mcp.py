from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.executor_cli import declarative_executor
from agent_runtime.adapters.executor_cli.declarative_executor import DeclarativeAgentExecutor
from agent_runtime.adapters.executor_cli.steward_tools import StewardTools
from agent_runtime.app.config import HibernautConfig, parse_config
from agent_runtime.app.main import build_daemon_from_config, permission_scope
from agent_runtime.core.models import Emit, Event
from agent_runtime.core.ports import PermissionPort


@dataclass
class Caps:
    permissions: PermissionPort

    def is_interrupted(self) -> bool:
        return False


def _raw(root: Path, agent_toml: str) -> dict[str, Any]:
    directory = root / "agents" / "a"
    directory.mkdir(parents=True)
    (directory / "SOUL.md").write_text("You are Agent A.\n", encoding="utf-8")
    (directory / "agent.toml").write_text(agent_toml, encoding="utf-8")
    checkout = root / "checkout"
    checkout.mkdir()
    (checkout / "README.md").write_text("demo\n", encoding="utf-8")
    return {
        "runtime": {"db_path": ":memory:", "memory_root": str(root / "mem"), "default_agent": "a"},
        "agents": {"a": {"from": "./agents/a"}},
        "projects": {
            "demo": {
                "repo": "o/demo", "checkout": str(checkout), "inbox_id": "proj:demo",
                "default_agent": "a", "terminal_backend": "none", "worktree_backend": "git",
            },
        },
    }


def _executor(cfg: HibernautConfig) -> DeclarativeAgentExecutor:
    daemon = build_daemon_from_config(cfg)
    try:
        worker = daemon.pool._worker_factory("proj:demo", "w")  # type: ignore[attr-defined]  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
        executor = worker._executors["a"]  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
        assert isinstance(executor, DeclarativeAgentExecutor)
        return executor
    finally:
        daemon.close()


def _event() -> Event:
    return Event(inbox_id="proj:demo", source="cli", external_id="1", payload={"text": "hello"})


def test_worktree_workspace_refuses_to_run_writable_in_shared_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = parse_config(_raw(tmp_path, 'workspace = "worktree"\ntoolsets = []\n'), base_dir=tmp_path)
    executor = _executor(cfg)
    caps = Caps(permission_scope(cfg)("proj:demo", "a"))
    called = False

    async def fail_run(*args: Any, **kwargs: Any) -> dict[str, Any]:
        nonlocal called
        called = True
        return {"result": "should not run", "session_id": "s"}

    monkeypatch.setattr(declarative_executor, "run_claude_code", fail_run)
    outcome = asyncio.run(executor.execute([_event()], None, caps))  # pyright: ignore[reportArgumentType]
    assert isinstance(outcome, Emit)
    assert outcome.status == "refused"
    assert "worktree" in outcome.messages[0]
    assert called is False
    assert sorted(p.name for p in (tmp_path / "checkout").iterdir()) == ["README.md"]


def test_read_files_agent_does_not_open_a_unix_socket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = parse_config(
        _raw(tmp_path, 'workspace = "readonly"\ntoolsets = ["read_files"]\n'), base_dir=tmp_path,
    )
    executor = _executor(cfg)
    caps = Caps(permission_scope(cfg)("proj:demo", "a"))

    def fail_serve(self: StewardTools) -> Any:
        raise AssertionError("a no-MCP agent must not start the steward Unix socket server")

    seen: dict[str, Any] = {}

    async def fake_run(*args: Any, **kwargs: Any) -> dict[str, Any]:
        seen.update(kwargs)
        return {"result": "free answer", "session_id": "sess-1"}

    monkeypatch.setattr(StewardTools, "serve", fail_serve)
    monkeypatch.setattr(declarative_executor, "run_claude_code", fake_run)
    monkeypatch.setattr(declarative_executor, "_dir_fingerprint", lambda _root: "unchanged")
    outcome = asyncio.run(executor.execute([_event()], None, caps))  # pyright: ignore[reportArgumentType]
    assert isinstance(outcome, Emit)
    assert outcome.status == "done"
    assert outcome.messages == ("free answer",)
    role_args = tuple(seen["role_args"])
    assert "--mcp-config" not in role_args
    assert "--strict-mcp-config" in role_args
    assert "--allowedTools" in role_args
    assert seen["cwd"] == (tmp_path / "checkout").resolve()
