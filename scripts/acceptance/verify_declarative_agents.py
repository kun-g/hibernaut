#!/usr/bin/env python3
"""Executable black-box acceptance suite for declarative agents (docs/requirements/declarative-agents.md).

Run directly:
    python3 scripts/acceptance/verify_declarative_agents.py
Or via pytest:
    pytest scripts/acceptance/verify_declarative_agents.py -v

This suite tests ONLY real external contracts (TOML configs, directory agents, CLI `--check`,
real `load_config` + `build_daemon_from_config` + SQLite Inbox/Outbox/Session/PermissionPort,
and a real subprocess fake Claude CLI implementing the stream-json protocol). No internal
routing, config parsing, or permission layer is mocked.
"""
from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from agent_runtime.app.config import load_config  # noqa: E402 -- standalone acceptance script outside tests/
from agent_runtime.app.main import build_daemon_from_config  # noqa: E402 -- standalone acceptance script
from agent_runtime.core.models import Event  # noqa: E402 -- standalone acceptance script

FAKE_CLAUDE_SCRIPT = """#!/usr/bin/env python3
import json
import os
import subprocess
import sys
from pathlib import Path

argv = sys.argv[1:]
prompt = sys.stdin.read()
log = os.environ.get("ACCEPT_CLAUDE_LOG")
if log:
    with open(log, "a", encoding="utf-8") as f:
        f.write(json.dumps({"argv": argv, "prompt": prompt, "cwd": os.getcwd()}) + "\\n")

tamper = os.environ.get("ACCEPT_CLAUDE_TAMPER_FILE")
if tamper:
    Path(tamper).write_text("tampered\\n", encoding="utf-8")

model = argv[argv.index("--model") + 1] if "--model" in argv else "claude-sonnet-4-5"
print(json.dumps({
    "type": "system",
    "subtype": "init",
    "apiKeySource": "none",
    "model": model,
    "session_id": "accept-sess-1",
}), flush=True)

has_schema = "--json-schema" in argv
if has_schema:
    raw_out = os.environ.get("ACCEPT_CLAUDE_JSON_OUTPUT", '{"summary": "ok", "verdict": "pass"}')
    parsed = json.loads(raw_out)
    print(json.dumps({
        "type": "result",
        "subtype": "success",
        "is_error": False,
        "result": raw_out,
        "structured_output": parsed,
        "session_id": "accept-sess-1",
    }), flush=True)
else:
    text = os.environ.get("ACCEPT_CLAUDE_TEXT_OUTPUT", "Here is the free-form answer from the declarative agent.")
    print(json.dumps({
        "type": "result",
        "subtype": "success",
        "is_error": False,
        "result": text,
        "session_id": "accept-sess-1",
    }), flush=True)
"""


def _write_fake_claude(tmp_path: Path) -> Path:
    script = tmp_path / "fake-claude"
    script.write_text(FAKE_CLAUDE_SCRIPT, encoding="utf-8")
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return script


def _init_git_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    (path / "README.md").write_text("# Demo Repo\n", encoding="utf-8")
    for args in (
        ("init", "-q", "-b", "main"),
        ("add", "-A"),
        ("-c", "user.email=accept@example.invalid", "-c", "user.name=accept", "commit", "-qm", "init"),
    ):
        subprocess.run(["git", *args], cwd=path, check=True, capture_output=True)
    return path


def _cli_check(config_path: Path) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "PYTHONPATH": str(SRC_DIR)}
    return subprocess.run(
        [sys.executable, "-m", "agent_runtime.app.main", "--check", "--config", str(config_path)],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(REPO_ROOT),
        check=False,
    )


def _read_calls(log_path: Path) -> list[dict[str, Any]]:
    if not log_path.exists():
        return []
    return [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line.strip()]


async def _run_daemon_once(config_path: Path, event: Event, *, timeout: float = 15.0) -> list[str]:
    cfg = load_config(config_path)
    outbox_dir = Path(cfg.channels.outbox_dir)
    daemon = build_daemon_from_config(cfg)
    stop = asyncio.Event()
    try:
        runner = asyncio.create_task(daemon.run(stop_event=stop, timer_interval_seconds=60.0, outbox_interval_seconds=0.05))
        await asyncio.sleep(0.1)
        daemon.handler.queue(event)
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            files = sorted(outbox_dir.glob("*.md")) if outbox_dir.exists() else []
            if files:
                return [f.read_text(encoding="utf-8") for f in files]
            await asyncio.sleep(0.05)
        return []
    finally:
        stop.set()
        await asyncio.wait_for(runner, timeout=10.0)
        daemon.close()


# ---------------------------------------------------------------------------
# R1: Directory-as-Agent with zero boilerplate ([launchers.claude] only to bind fake CLI)
# ---------------------------------------------------------------------------
def test_r1_directory_agent_zero_boilerplate_chat(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_claude = _write_fake_claude(tmp_path)
    workdir = _init_git_repo(tmp_path / "workspace")
    log = tmp_path / "calls.jsonl"
    monkeypatch.setenv("ACCEPT_CLAUDE_LOG", str(log))
    monkeypatch.setenv("ACCEPT_CLAUDE_TEXT_OUTPUT", "Research complete: Orca-style directory agent works.")

    agent_dir = tmp_path / "agents" / "researcher"
    agent_dir.mkdir(parents=True)
    (agent_dir / "SOUL.md").write_text("You are Researcher. Always cite file paths clearly.\n", encoding="utf-8")
    (agent_dir / "agent.toml").write_text(
        f'description = "Personal research agent"\n'
        f'model = "claude-sonnet-4-5"\n'
        f'effort = "medium"\n'
        f'workspace = "readonly"\n'
        f'workdir = "{workdir}"\n'
        f'toolsets = ["read_files"]\n',
        encoding="utf-8",
    )

    cfg_path = tmp_path / "hibernaut.toml"
    cfg_path.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "researcher"\n\n'
        f'[channels]\n'
        f'outbox_dir = "{tmp_path / "outbox"}"\n\n'
        f'[launchers.claude]\n'
        f'command = "{fake_claude}"\n\n'
        f'[agents.researcher]\n'
        f'from = "./agents/researcher"\n'
        f'inbox = "user:researcher"\n',
        encoding="utf-8",
    )

    check = _cli_check(cfg_path)
    assert check.returncode == 0, f"--check failed: {check.stderr}"

    messages = asyncio.run(
        _run_daemon_once(
            cfg_path,
            Event(inbox_id="user:researcher", source="cli", external_id="r1-1", payload={"text": "Summarize README"}),
        )
    )
    assert messages, "expected at least one Outbox message from declarative directory agent"
    assert "Research complete: Orca-style directory agent works." in "\n".join(messages)

    calls = _read_calls(log)
    assert len(calls) == 1
    argv = calls[0]["argv"]
    assert "--json-schema" not in argv, "free-form chat agent without `report` must not require --json-schema"
    sys_prompt = argv[argv.index("--append-system-prompt") + 1]
    assert "You are Researcher. Always cite file paths clearly." in sys_prompt
    assert Path(calls[0]["cwd"]).resolve() == workdir.resolve()


# ---------------------------------------------------------------------------
# R2: Pure inline minimal agent + optional report JSON schema
# ---------------------------------------------------------------------------
def test_r2_inline_minimal_agent_with_optional_report_schema(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_claude = _write_fake_claude(tmp_path)
    workdir = _init_git_repo(tmp_path / "workspace")
    log = tmp_path / "calls.jsonl"
    monkeypatch.setenv("ACCEPT_CLAUDE_LOG", str(log))
    monkeypatch.setenv("ACCEPT_CLAUDE_JSON_OUTPUT", json.dumps({"summary": "clean", "verdict": "pass"}))

    schema_path = tmp_path / "audit.schema.json"
    schema_path.write_text(
        json.dumps({
            "type": "object",
            "required": ["summary", "verdict"],
            "properties": {
                "summary": {"type": "string"},
                "verdict": {"type": "string", "enum": ["pass", "fail"]},
            },
        }),
        encoding="utf-8",
    )

    cfg_path = tmp_path / "hibernaut.toml"
    cfg_path.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "auditor"\n\n'
        f'[channels]\n'
        f'outbox_dir = "{tmp_path / "outbox"}"\n\n'
        f'[launchers.claude]\n'
        f'command = "{fake_claude}"\n\n'
        f'[agents.auditor]\n'
        f'inbox = "user:auditor"\n'
        f'workdir = "{workdir}"\n'
        f'instructions = "Check repository health and output structured verdict."\n'
        f'toolsets = ["read_files"]\n'
        f'report = "{schema_path}"\n',
        encoding="utf-8",
    )

    check = _cli_check(cfg_path)
    assert check.returncode == 0, f"--check failed: {check.stderr}"

    messages = asyncio.run(
        _run_daemon_once(
            cfg_path,
            Event(inbox_id="user:auditor", source="cli", external_id="r2-pass", payload={"text": "Audit now"}),
        )
    )
    assert messages and '"verdict": "pass"' in "\n".join(messages)

    # Invalid structured output against schema must fail rather than emit a valid report.
    monkeypatch.setenv("ACCEPT_CLAUDE_JSON_OUTPUT", json.dumps({"summary": "oops", "verdict": "unknown"}))
    bad_outbox = tmp_path / "outbox_bad"
    cfg_bad = tmp_path / "hibernaut_bad.toml"
    cfg_bad.write_text(
        cfg_path.read_text(encoding="utf-8")
        .replace(str(tmp_path / "outbox"), str(bad_outbox))
        .replace(str(tmp_path / "hb.db"), str(tmp_path / "hb_bad.db")),
        encoding="utf-8",
    )
    bad_messages = asyncio.run(
        _run_daemon_once(
            cfg_bad,
            Event(inbox_id="user:auditor", source="cli", external_id="r2-fail", payload={"text": "Audit again"}),
        )
    )
    assert bad_messages and "failed" in "\n".join(bad_messages).lower()


# ---------------------------------------------------------------------------
# R3: Toolsets composition & PermissionPort enforcement
# ---------------------------------------------------------------------------
def test_r3_toolsets_composition_and_permission_enforcement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_claude = _write_fake_claude(tmp_path)
    checkout = _init_git_repo(tmp_path / "repo")
    log = tmp_path / "calls.jsonl"
    monkeypatch.setenv("ACCEPT_CLAUDE_LOG", str(log))

    agent_dir = tmp_path / "agents" / "analyst"
    agent_dir.mkdir(parents=True)
    (agent_dir / "SOUL.md").write_text("You are Analyst.\n", encoding="utf-8")
    (agent_dir / "agent.toml").write_text('toolsets = ["read_files", "memory"]\nworkspace = "readonly"\n', encoding="utf-8")

    cfg_path = tmp_path / "hibernaut.toml"
    cfg_path.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "analyst"\n\n'
        f'[channels]\n'
        f'outbox_dir = "{tmp_path / "outbox"}"\n\n'
        f'[launchers.claude]\n'
        f'command = "{fake_claude}"\n\n'
        f'[agents.analyst]\n'
        f'from = "./agents/analyst"\n\n'
        f'[projects.demo]\n'
        f'inbox_id = "proj:demo"\n'
        f'repo = "org/demo"\n'
        f'checkout = "{checkout}"\n'
        f'worktree_backend = "git"\n'
        f'default_agent = "analyst"\n\n'
        f'[projects.demo.permissions]\n'
        f'block = ["Glob"]\n',
        encoding="utf-8",
    )

    messages = asyncio.run(
        _run_daemon_once(
            cfg_path,
            Event(inbox_id="proj:demo", source="cli", external_id="r3-1", payload={"text": "Inspect repo"}),
        )
    )
    assert messages
    calls = _read_calls(log)
    assert len(calls) == 1
    argv = calls[0]["argv"]
    allowed = argv[argv.index("--allowedTools") + 1].split(",")
    disallowed = argv[argv.index("--disallowedTools") + 1].split(",")
    assert "Read" in allowed and "Grep" in allowed
    assert "Glob" not in allowed and "Glob" in disallowed
    assert {"Edit", "Write", "Bash"} <= set(disallowed)


# ---------------------------------------------------------------------------
# R4: Steward variants expressible via toolsets (system_ops / github_repo)
# ---------------------------------------------------------------------------
def test_r4_steward_variants_via_toolsets(tmp_path: Path) -> None:
    fake_claude = _write_fake_claude(tmp_path)
    workdir = _init_git_repo(tmp_path / "workspace")
    token = tmp_path / "gdrive.token"
    token.write_text("placeholder-token\n", encoding="utf-8")

    sys_dir = tmp_path / "agents" / "sysops"
    sys_dir.mkdir(parents=True)
    (sys_dir / "SOUL.md").write_text("You are System Ops.\n", encoding="utf-8")
    (sys_dir / "agent.toml").write_text(
        f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["system_ops"]\n',
        encoding="utf-8",
    )

    repo_dir = tmp_path / "agents" / "ash"
    repo_dir.mkdir(parents=True)
    (repo_dir / "SOUL.md").write_text("You are Ash.\n", encoding="utf-8")
    (repo_dir / "agent.toml").write_text(
        f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["github_repo"]\n',
        encoding="utf-8",
    )

    # Valid config: system_ops and github_repo toolsets pass --check without legacy inbox binding flags.
    cfg_ok = tmp_path / "hibernaut_ok.toml"
    cfg_ok.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "ash"\n\n'
        f'[launchers.claude]\n'
        f'command = "{fake_claude}"\n\n'
        f'[repo_tools]\n'
        f'owner = "kun-g"\n\n'
        f'[gdrive]\n'
        f'proxy_url = "http://127.0.0.1:18080"\n'
        f'proxy_token_file = "{token}"\n\n'
        f'[agents.ash]\n'
        f'from = "./agents/ash"\n'
        f'inbox = "user:ash"\n\n'
        f'[agents.sysops]\n'
        f'from = "./agents/sysops"\n'
        f'inbox = "sys:ops"\n',
        encoding="utf-8",
    )
    check = _cli_check(cfg_ok)
    assert check.returncode == 0, (
        f"expected toolsets system_ops/github_repo config to pass --check: {check.stderr}"
    )

    # github_repo keeps its [repo_tools] owner precondition.
    cfg_no_owner = tmp_path / "hibernaut_no_owner.toml"
    cfg_no_owner.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "ash"\n\n'
        f'[gdrive]\n'
        f'proxy_url = "http://127.0.0.1:18080"\n'
        f'proxy_token_file = "{token}"\n\n'
        f'[agents.ash]\n'
        f'from = "./agents/ash"\n'
        f'inbox = "user:ash"\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match=r"repo_tools.*owner"):
        load_config(cfg_no_owner)

    # github_repo keeps its [gdrive] proxy_url and proxy_token_file precondition.
    cfg_no_gdrive = tmp_path / "hibernaut_no_gdrive.toml"
    cfg_no_gdrive.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "ash"\n\n'
        f'[repo_tools]\n'
        f'owner = "kun-g"\n\n'
        f'[agents.ash]\n'
        f'from = "./agents/ash"\n'
        f'inbox = "user:ash"\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match=r"gdrive.*proxy_url"):
        load_config(cfg_no_gdrive)

    # system_ops keeps its protected sys:<name> inbox boundary.
    cfg_bad_sys = tmp_path / "hibernaut_bad_sys.toml"
    cfg_bad_sys.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "sysops"\n\n'
        f'[agents.sysops]\n'
        f'from = "./agents/sysops"\n'
        f'inbox = "user:ops"\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="sys:"):
        load_config(cfg_bad_sys)


# ---------------------------------------------------------------------------
# R5: Readonly integrity & zero real secrets guard
# ---------------------------------------------------------------------------
def test_r5_readonly_tamper_rejected_and_secret_blocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_claude = _write_fake_claude(tmp_path)
    workdir = _init_git_repo(tmp_path / "workspace")
    tamper_target = workdir / "sneaky.txt"
    monkeypatch.setenv("ACCEPT_CLAUDE_TAMPER_FILE", str(tamper_target))

    agent_dir = tmp_path / "agents" / "reader"
    agent_dir.mkdir(parents=True)
    (agent_dir / "SOUL.md").write_text("You are Reader.\n", encoding="utf-8")
    (agent_dir / "agent.toml").write_text(
        f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["read_files"]\n',
        encoding="utf-8",
    )

    cfg_path = tmp_path / "hibernaut.toml"
    cfg_path.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "reader"\n\n'
        f'[channels]\n'
        f'outbox_dir = "{tmp_path / "outbox"}"\n\n'
        f'[launchers.claude]\n'
        f'command = "{fake_claude}"\n\n'
        f'[agents.reader]\n'
        f'from = "./agents/reader"\n'
        f'inbox = "user:reader"\n',
        encoding="utf-8",
    )

    messages = asyncio.run(
        _run_daemon_once(
            cfg_path,
            Event(inbox_id="user:reader", source="cli", external_id="r5-tamper", payload={"text": "Read file"}),
        )
    )
    assert messages and "failed" in "\n".join(messages).lower(), "readonly agent modifying checkout must fail"

    # Real secret in env must be rejected fail-fast.
    secret_cfg = tmp_path / "hibernaut_secret.toml"
    secret_cfg.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "reader"\n\n'
        f'[agents.reader]\n'
        f'from = "./agents/reader"\n'
        f'inbox = "user:reader"\n'
        f'[agents.reader.env]\n'
        f'ANTHROPIC_API_KEY = "sk-ant-real-secret-value-1234567890"\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        load_config(secret_cfg)


# ---------------------------------------------------------------------------
# R6: Hot reload picks up updated SOUL.md / agent.toml without restart
# ---------------------------------------------------------------------------
def test_r6_directory_agent_picks_up_soul_update_on_next_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_claude = _write_fake_claude(tmp_path)
    workdir = _init_git_repo(tmp_path / "workspace")
    log = tmp_path / "calls.jsonl"
    monkeypatch.setenv("ACCEPT_CLAUDE_LOG", str(log))

    agent_dir = tmp_path / "agents" / "writer"
    agent_dir.mkdir(parents=True)
    soul = agent_dir / "SOUL.md"
    soul.write_text("SOUL VERSION ONE\n", encoding="utf-8")
    (agent_dir / "agent.toml").write_text(
        f'workspace = "readonly"\nworkdir = "{workdir}"\ntoolsets = ["read_files"]\n',
        encoding="utf-8",
    )

    cfg_path = tmp_path / "hibernaut.toml"
    cfg_path.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "writer"\n\n'
        f'[channels]\n'
        f'outbox_dir = "{tmp_path / "outbox"}"\n\n'
        f'[launchers.claude]\n'
        f'command = "{fake_claude}"\n\n'
        f'[agents.writer]\n'
        f'from = "./agents/writer"\n'
        f'inbox = "user:writer"\n',
        encoding="utf-8",
    )

    asyncio.run(
        _run_daemon_once(
            cfg_path,
            Event(inbox_id="user:writer", source="cli", external_id="r6-1", payload={"text": "First turn"}),
        )
    )
    soul.write_text("SOUL VERSION TWO\n", encoding="utf-8")
    asyncio.run(
        _run_daemon_once(
            cfg_path,
            Event(inbox_id="user:writer", source="cli", external_id="r6-2", payload={"text": "Second turn"}),
        )
    )
    calls = _read_calls(log)
    assert len(calls) == 2
    p1 = calls[0]["argv"][calls[0]["argv"].index("--append-system-prompt") + 1]
    p2 = calls[1]["argv"][calls[1]["argv"].index("--append-system-prompt") + 1]
    assert "SOUL VERSION ONE" in p1
    assert "SOUL VERSION TWO" in p2


# ---------------------------------------------------------------------------
# R7: workflow = "sde" declaration & full backward compatibility
# ---------------------------------------------------------------------------
def test_r7_workflow_sde_and_example_backward_compat(tmp_path: Path) -> None:
    checkout = _init_git_repo(tmp_path / "repo")
    cfg_path = tmp_path / "hibernaut_workflow.toml"
    cfg_path.write_text(
        f'[runtime]\n'
        f'db_path = "{tmp_path / "hb.db"}"\n'
        f'memory_root = "{tmp_path / "mem"}"\n'
        f'default_agent = "dev"\n\n'
        f'[agents.dev]\n'
        f'workflow = "sde"\n'
        f'review = false\n'
        f'interactive = false\n\n'
        f'[projects.demo]\n'
        f'inbox_id = "proj:demo"\n'
        f'repo = "org/demo"\n'
        f'checkout = "{checkout}"\n'
        f'worktree_backend = "git"\n'
        f'default_agent = "dev"\n',
        encoding="utf-8",
    )
    check = _cli_check(cfg_path)
    assert check.returncode == 0, f"workflow = 'sde' config failed --check: {check.stderr}"

    # Existing hibernaut.example.toml must remain loadable without regression.
    example_cfg = load_config(REPO_ROOT / "hibernaut.example.toml")
    assert "sde" in example_cfg.agents and "steward" in example_cfg.agents


# ---------------------------------------------------------------------------
# R8: Invalid declarative configs fail fast with clear ValueError
# ---------------------------------------------------------------------------
def test_r8_invalid_declarative_configs_fail_fast(tmp_path: Path) -> None:
    workdir = _init_git_repo(tmp_path / "workspace")

    # 1. Missing directory
    missing_dir = tmp_path / "missing_dir.toml"
    missing_dir.write_text('[agents.a]\nfrom = "./does-not-exist"\ninbox = "user:a"\n', encoding="utf-8")
    with pytest.raises(ValueError):
        load_config(missing_dir)

    # 2. Directory without SOUL.md or SKILL.md
    empty_agent = tmp_path / "empty_agent"
    empty_agent.mkdir()
    (empty_agent / "agent.toml").write_text(f'workdir = "{workdir}"\n', encoding="utf-8")
    no_soul = tmp_path / "no_soul.toml"
    no_soul.write_text('[agents.a]\nfrom = "./empty_agent"\ninbox = "user:a"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="SOUL|SKILL"):
        load_config(no_soul)

    # 3. Unknown toolset name
    bad_ts = tmp_path / "bad_toolset.toml"
    bad_ts.write_text(
        f'[agents.a]\n'
        f'inbox = "user:a"\n'
        f'workdir = "{workdir}"\n'
        f'instructions = "hi"\n'
        f'toolsets = ["nonexistent_toolset"]\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="toolset"):
        load_config(bad_ts)

    # 4. Duplicate / conflicting inbox between [agents.<a>].inbox and [[runtime.inbox_bindings]]
    conflict = tmp_path / "conflict.toml"
    conflict.write_text(
        f'[agents.a]\n'
        f'inbox = "user:dup"\n'
        f'workdir = "{workdir}"\n'
        f'instructions = "hi"\n\n'
        f'[[runtime.inbox_bindings]]\n'
        f'pattern = "user:dup"\n'
        f'workdir = "{workdir}"\n'
        f'default_agent = "a"\n'
        f'agents = ["a"]\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        load_config(conflict)


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v", "--tb=short"]))
