"""方案 B 阶段 0 t2 as a Linux smoke test: hb's own Orca adapters against a real headless `orca serve`."""
import asyncio
import json
import shutil
import time
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli import OrcaWorktreeManager
from agent_runtime.adapters.executor_cli.claude_code import ClaudeCodeLauncher, ClaudeCodeProfile
from agent_runtime.adapters.executor_cli.orca import OrcaCommandTerminal, OrcaVisibleRunner, session_gate
from agent_runtime.adapters.executor_cli.sde import SDE_SCHEMA
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteSessionStoreAdapter
from agent_runtime.adapters.storage_sqlite.terminals import SQLiteTerminalBindingStore
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore
from tests.support.coder_reviewer import fake_command
from tests.support.linux_orca import orca, orca_repo, requires_orca, sh, short_tmp

pytestmark = requires_orca


@pytest.fixture
def repo():
    root = short_tmp("hb-smoke-")
    yield from ((root, *pair) for pair in orca_repo(root))
    shutil.rmtree(root, ignore_errors=True)


def fake_claude(root: Path) -> ClaudeCodeLauncher:
    # Orca terminals inherit orca serve's environment, not hb's: the double gets its settings from a wrapper.
    (root / "plan.json").write_text(json.dumps({"sde": [], "reviewer": []}))
    settings = {"FAKE_CLAUDE_LOG": root / "calls.jsonl", "FAKE_PLAN": root / "plan.json",
                "FAKE_SESSIONS": root / "sessions"}
    wrapper = root / "claude-wrapper"
    exports = "".join(f"export {k}='{v}'\n" for k, v in settings.items())
    wrapper.write_text(f"#!/bin/sh\n{exports}exec '{fake_command(root)}' \"$@\"\n")
    wrapper.chmod(0o700)
    return ClaudeCodeLauncher(name="fake", command=str(wrapper))


def test_sde_worktree_is_created_and_removed_through_orca(repo) -> None:
    root, _origin, primary = repo
    db = SQLiteDatabase(str(root / "hb.db"))
    mgr = OrcaWorktreeManager(workspace_store=SQLiteWorkspaceStore(db), session_store=SQLiteSessionStoreAdapter(db),
                              backend="orca")
    wt = mgr.resolve_workdir(work_key="kun-g/demo#7", primary_checkout=primary, inbox_id="proj:demo")
    listed = orca("worktree", "list", "--repo", f"path:{primary}", "--limit", "1000")
    worktrees = listed["result"]["worktrees"]  # type: ignore[index]
    assert any(w["path"] == str(wt) for w in worktrees)
    assert sh("git", "rev-parse", "--abbrev-ref", "HEAD", cwd=wt).startswith("hb/")
    orca("worktree", "rm", "--worktree", f"path:{wt}")
    assert not wt.exists()


def test_one_shot_command_runs_in_a_terminal(repo) -> None:
    root, _origin, primary = repo
    term = OrcaCommandTerminal(root=root / "cli-runs", poll_interval=0.1, liveness_interval=1.0)
    started = time.monotonic()
    run = asyncio.run(term.run(title="steward · smoke", workdir=primary,
                               argv=["/bin/sh", "-c", "echo steward-ok; pwd"], env={}, timeout_seconds=60,
                               is_interrupted=lambda: False))
    out = run.stdout.decode(errors="replace") if isinstance(run.stdout, bytes) else str(run.stdout)
    assert run.exit_code == 0, run
    assert "steward-ok" in out and str(primary) in out
    assert time.monotonic() - started < 30


def test_steward_path_passes_the_session_gate_with_a_fake_claude(repo) -> None:
    root, _origin, primary = repo
    launcher = fake_claude(root)
    profile = ClaudeCodeProfile(name="steward", launcher=launcher, model="claude-sonnet-5-5", effort="medium",
                                timeout_seconds=60)
    term = OrcaCommandTerminal(root=root / "cli-runs", poll_interval=0.1, liveness_interval=1.0)
    run = asyncio.run(term.run(title="steward · gated", workdir=primary,
                               argv=[launcher.command, "-p", "--output-format", "json", "--model", "claude-sonnet-5-5"],
                               env={}, stdin="hello", timeout_seconds=60, is_interrupted=lambda: False,
                               gate=session_gate(profile)))
    assert run.exit_code == 0, run
    out = run.stdout.decode(errors="replace") if isinstance(run.stdout, bytes) else str(run.stdout)
    assert '"type": "result"' in out


def test_interactive_sde_hands_back_its_report_over_mcp(repo) -> None:
    root, _origin, primary = repo
    db = SQLiteDatabase(str(root / "hb.db"))
    runner = OrcaVisibleRunner(bindings=SQLiteTerminalBindingStore(db), poll_interval=0.1, liveness_interval=1.0,
                               handoff_root=root / "handoff")
    profile = ClaudeCodeProfile(name="sde", launcher=fake_claude(root), timeout_seconds=90)
    reply = asyncio.run(runner.converse(
        profile, title="sde · task:7", workdir=primary, prompt="## Task requirements\ndiv must reject zero",
        schema=SDE_SCHEMA, role_args=("--allowedTools", "Read,Bash"), is_interrupted=lambda: False,
        session_id="sess-7", schema_name="sde-report", inbox_id="proj:demo"))
    assert reply.data["status"] == "done"
