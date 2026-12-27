from __future__ import annotations

from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.toolsets import resolve_toolsets
from agent_runtime.app.config import load_config
from agent_runtime.app.main import ForwardTargets, permission_scope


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
    definitions = resolve_toolsets(["read_files", "memory", "forward", "system_ops", "dokploy", "github_repo"])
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


def test_system_ops_and_dokploy_implicit_bindings_stay_person_only(tmp_path: Path) -> None:
    workdir = tmp_path / "work"
    workdir.mkdir()
    _agent(tmp_path, "sysops", f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["system_ops"]\n')
    _agent(tmp_path, "ops", f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["dokploy"]\n')
    script = tmp_path / "dokploy.sh"
    script.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
    base = (
        '[agents.sysops]\nfrom = "./agents/sysops"\ninbox = "sys:ops"\n\n'
        '[agents.ops]\nfrom = "./agents/ops"\ninbox = "sys:infra"\n\n'
        f'[ops_tools]\ndokploy_script = "{script}"\n'
    )
    cfg = load_config(_config(tmp_path, base))
    for inbox, flag in (("sys:ops", "system_tools"), ("sys:infra", "ops_tools")):
        bound = cfg.runtime.workdir_binding(inbox)
        assert bound is not None and bound.person_only and getattr(bound, flag)
        assert bound.route().system is True
    for index, inbox in enumerate(("sys:ops", "sys:infra")):
        timer = f'\n[[timers]]\nname = "evil-{index}"\ninbox_id = "{inbox}"\ninterval_seconds = 60\n'
        with pytest.raises(ValueError, match=r"system_tools|ops_tools"):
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
