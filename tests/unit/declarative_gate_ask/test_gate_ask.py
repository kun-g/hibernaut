from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_runtime.app.config import HibernautConfig, parse_config
from agent_runtime.app.main import build_daemon_from_config, permission_scope
from agent_runtime.core.ports import PermissionPort


@dataclass
class Caps:
    permissions: PermissionPort


def _raw(root: Path, permissions: dict[str, Any]) -> dict[str, Any]:
    directory = root / "agents" / "reader"
    directory.mkdir(parents=True)
    (directory / "SOUL.md").write_text("You are Reader.\n", encoding="utf-8")
    (directory / "agent.toml").write_text('workspace = "readonly"\ntoolsets = ["read_files"]\n', encoding="utf-8")
    checkout = root / "checkout"
    checkout.mkdir()
    return {
        "runtime": {"db_path": ":memory:", "memory_root": str(root / "mem"), "default_agent": "reader"},
        "agents": {"reader": {"from": "./agents/reader"}},
        "projects": {
            "demo": {
                "repo": "o/demo", "checkout": str(checkout), "inbox_id": "proj:demo",
                "default_agent": "reader", "terminal_backend": "none", "worktree_backend": "git",
                "permissions": permissions,
            },
        },
    }


def _executor(cfg: HibernautConfig) -> Any:
    daemon = build_daemon_from_config(cfg)
    try:
        worker = daemon.pool._worker_factory("proj:demo", "w")  # type: ignore[attr-defined]  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
        return worker._executors["reader"]  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
    finally:
        daemon.close()


def test_gate_keeps_person_ask_when_a_held_tool_is_person_tier(tmp_path: Path) -> None:
    cfg = parse_config(_raw(tmp_path, {"person": ["Read"], "steward": ["Grep"], "allow": ["Glob"]}), base_dir=tmp_path)
    executor = _executor(cfg)
    caps = Caps(permission_scope(cfg)("proj:demo", "reader"))
    workdir = (tmp_path / "checkout").resolve()
    args, _, _ = executor._launch_args(executor._load(), workdir, caps)  # pyright: ignore[reportPrivateUsage]
    assert args["tools"] == {"Glob": "allow", "Grep": "steward", "Read": "person"}
    decision = executor._gate(caps, args)  # pyright: ignore[reportPrivateUsage]
    assert decision.action == "defer"
    assert decision.ask == "person"


def test_gate_keeps_steward_ask_when_every_held_tool_is_steward_tier(tmp_path: Path) -> None:
    cfg = parse_config(_raw(tmp_path, {"steward": ["Read"]}), base_dir=tmp_path)
    executor = _executor(cfg)
    caps = Caps(permission_scope(cfg)("proj:demo", "reader"))
    workdir = (tmp_path / "checkout").resolve()
    args, _, _ = executor._launch_args(executor._load(), workdir, caps)  # pyright: ignore[reportPrivateUsage]
    decision = executor._gate(caps, args)  # pyright: ignore[reportPrivateUsage]
    assert decision.action == "defer"
    assert decision.ask == "steward"
