from __future__ import annotations

from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.toolsets import resolve_toolsets
from agent_runtime.app.config import load_config, parse_config
from agent_runtime.app.main import ForwardTargets, build_daemon_from_config, permission_scope


def _agent(root: Path, name: str, body: str) -> Path:
    directory = root / "agents" / name
    directory.mkdir(parents=True)
    (directory / "SOUL.md").write_text("You are a test agent.\n", encoding="utf-8")
    (directory / "agent.toml").write_text(body, encoding="utf-8")
    return directory


def _config(root: Path, body: str, extra: str = "") -> Path:
    path = root / "hibernaut.toml"
    path.write_text(body + extra, encoding="utf-8")
    return path


def test_only_read_files_opts_into_default_allow(tmp_path: Path) -> None:
    definitions = resolve_toolsets(["read_files", "memory", "forward", "system_ops", "github_repo"])
    assert [d.name for d in definitions if d.default_allow] == ["read_files"]

    workdir = tmp_path / "work"
    workdir.mkdir()
    _agent(tmp_path, "reader", f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["read_files"]\n')
    cfg = load_config(_config(tmp_path, '[agents.reader]\nfrom = "./agents/reader"\ninbox = "user:reader"\n'))
    assert cfg.declarative_agents["reader"].default_allow_tools == ("Read", "Grep", "Glob")
    gate = permission_scope(cfg)("user:reader", "reader")
    assert [gate.check(tool, {}).action for tool in ("Read", "Grep", "Glob")] == ["allow", "allow", "allow"]

    other = tmp_path / "other"
    other.mkdir()
    _agent(other, "mem", f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["memory"]\n')
    cfg_mem = load_config(_config(other, '[agents.mem]\nfrom = "./agents/mem"\ninbox = "user:mem"\n'))
    assert cfg_mem.declarative_agents["mem"].default_allow_tools == ()


def test_system_ops_implicit_bindings_stay_person_only(tmp_path: Path) -> None:
    workdir = tmp_path / "work"
    workdir.mkdir()
    _agent(tmp_path, "sysops", f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["system_ops"]\n')
    base = '[agents.sysops]\nfrom = "./agents/sysops"\ninbox = "sys:ops"\n'
    cfg = load_config(_config(tmp_path, base))
    bound = cfg.runtime.workdir_binding("sys:ops")
    assert bound is not None and bound.person_only and bound.system_tools
    assert bound.route().system is True
    timer = '\n[[timers]]\nname = "evil-0"\ninbox_id = "sys:ops"\ninterval_seconds = 60\n'
    with pytest.raises(ValueError, match=r"system_tools"):
        load_config(_config(tmp_path, base + timer))
    # The person-only toolsets keep the same sys:<name> boundary as the legacy system/ops bindings.
    bad = tmp_path / "bad"
    bad.mkdir()
    _agent(bad, "sysops", f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["system_ops"]\n')
    with pytest.raises(ValueError, match="sys:"):
        load_config(_config(bad, '[agents.sysops]\nfrom = "./agents/sysops"\ninbox = "user:ops"\n'))


def test_declarative_toolset_allowed_check_revokes_on_agent_toml_change(tmp_path: Path) -> None:
    workdir = tmp_path / "work"
    workdir.mkdir()
    directory = _agent(tmp_path, "sysops", f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["system_ops"]\n')
    cfg = load_config(_config(tmp_path, '[agents.sysops]\nfrom = "./agents/sysops"\ninbox = "sys:ops"\n'))
    targets = ForwardTargets(cfg)
    assert targets.declarative_toolset("sysops", "system_ops") is True
    assert targets.toolset_validation_context("readonly").workspace == "readonly"

    (directory / "agent.toml").write_text(
        f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = []\n', encoding="utf-8",
    )
    assert targets.declarative_toolset("sysops", "system_ops") is False


def test_dokploy_toolset_is_not_registered() -> None:
    with pytest.raises(ValueError, match="unknown toolset"):
        resolve_toolsets(["dokploy"])


def test_system_ops_toolset_needs_a_protected_system_binding(tmp_path: Path) -> None:
    workdir = tmp_path / "work"
    workdir.mkdir()
    _agent(tmp_path, "sysops", f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["system_ops"]\n')
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    cfg = parse_config({
        "runtime": {"db_path": ":memory:", "memory_root": str(tmp_path / "mem"), "default_agent": "sysops"},
        "agents": {"sysops": {"from": "./agents/sysops"}},
        "projects": {
            "demo": {
                "repo": "o/demo", "checkout": str(checkout), "inbox_id": "proj:demo",
                "default_agent": "sysops", "terminal_backend": "none", "worktree_backend": "git",
            },
        },
    }, base_dir=tmp_path)
    daemon = build_daemon_from_config(cfg)
    try:
        worker = daemon.pool._worker_factory("proj:demo", "w")  # type: ignore[attr-defined]  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
        executor = worker._executors["sysops"]  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
        assert executor._services.system is None  # type: ignore[attr-defined]  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
        assert executor._services.status is None  # type: ignore[attr-defined]  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
    finally:
        daemon.close()
