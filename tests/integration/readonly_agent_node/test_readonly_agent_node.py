# A read-only agent on an autonomous node: built by node_project_executors, it runs the old read-only node's shape in
# the node process, so the guards hold on the node whatever the control host's policy says.
from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from typing import Any

from agent_runtime.adapters.executor_cli.executor import LocalCLIExecutor
from agent_runtime.adapters.executor_cli.orca import OrcaVisibleRunner
from agent_runtime.adapters.executor_cli.worktree import OrcaWorktreeManager
from agent_runtime.adapters.autonomous_reclaim import ManagedNodeWorkspaces
from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore
from agent_runtime.adapters.storage_sqlite.stores import SQLiteSessionStoreAdapter
from agent_runtime.app.config import parse_config
from agent_runtime.app.node_executors import node_project_executors
from agent_runtime.app.readonly_agents import ReadonlyAgents
from agent_runtime.core.models import Emit, Event
from tests.support.runner_remote import _fake_claude
from tests.support.runner_support import seed_repo
from tests.support.runner_tool_gate import Caps, Policy, plan

INBOX = "demo:main"


def _setup(tmp_path: Path) -> tuple[Any, Path, Path]:
    checkout = tmp_path / "checkout"
    seed_repo(checkout)
    subprocess.run(["git", "-C", str(checkout), "update-ref", "refs/remotes/origin/main", "HEAD"], check=True)
    log = tmp_path / "cli.log"
    command = _fake_claude(tmp_path / "bin", log)
    config = parse_config({
        "runtime": {"default_executor": "remote-claude", "db_path": str(tmp_path / "hb.db")},
        "projects": {"demo": {"inbox_id": INBOX, "repo": "kun-g/demo", "checkout": str(checkout),
                              "worktree_backend": "git", "terminal_backend": "none"}},
        "executors": {"remote-claude": {"readonly": True, "command": str(command), "timeout_seconds": 60}},
    })
    return config, log, checkout


def _built(config: Any, tmp_path: Path, readonly: ReadonlyAgents | None) -> dict[str, Any]:
    db = SQLiteDatabase(tmp_path / "node.db")
    project = config.projects["demo"]
    worktrees = OrcaWorktreeManager(workspace_store=SQLiteWorkspaceStore(db), session_store=SQLiteSessionStoreAdapter(db),
                                    backend="git", primary_inbox_id=INBOX)
    return node_project_executors(config, project, ("remote-claude",), roles={}, worktrees=worktrees,
                                  visible=OrcaVisibleRunner(), managed=ManagedNodeWorkspaces(db), readonly=readonly)


def _log(log: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in log.read_text().splitlines()]


def test_only_reads_inside_the_worktree_reach_the_policy_and_run(tmp_path: Path) -> None:
    config, log, checkout = _setup(tmp_path)
    readonly = ReadonlyAgents(runner_id="mbp-auto", state_dir=tmp_path / "state" / "readonly")
    try:
        executor = _built(config, tmp_path, readonly)["remote-claude"]
        policy = Policy()
        text = plan(("Read", {"file_path": "README.md"}), ("Read", {"file_path": "/etc/passwd"}),
                    ("Read", {"file_path": "../checkout/README.md"}), ("Bash", {"command": "git push origin HEAD"}),
                    ("Write", {"file_path": "README.md", "content": "x"}), ("Grep", {"pattern": "seed", "path": "/"}))
        # readonly=False in the event changes nothing: the bridge and its daemon run read-only only.
        event = Event(inbox_id=INBOX, source="test", external_id="1", payload={"text": text, "readonly": False})
        outcome = asyncio.run(executor.execute([event], None, Caps(policy)))
    finally:
        readonly.close()

    assert isinstance(outcome, Emit) and outcome.status == "done"
    entries = _log(log)
    (start,) = [e for e in entries if e["kind"] == "start"]
    argv = start["argv"]
    assert "--restricted" in argv and "--strict-mcp-config" in argv and "--disable-slash-commands" in argv
    assert argv[argv.index("--tools") + 1] == "Read,Grep,Glob"
    assert [(e["tool"], e["args"]) for e in entries if e["kind"] == "ran"] == [("Read", {"file_path": "README.md"})]
    assert sorted(e["tool"] for e in entries if e["kind"] == "denied") == ["Bash", "Grep", "Read", "Read", "Write"]
    # The node refuses before the control host is asked: only the read inside the worktree reaches the policy.
    assert policy.checks == [("Read", {"file_path": "README.md"})]
    # A detached worktree of origin/main, gone after the Run; the checkout is untouched.
    workdir = Path(start["cwd"])
    assert workdir != checkout and not workdir.exists()
    assert subprocess.run(["git", "-C", str(checkout), "status", "--porcelain"], capture_output=True, text=True,
                          check=True).stdout == ""


def test_not_offered_without_a_readonly_runner_and_refused_by_the_generic_cli(tmp_path: Path) -> None:
    config, log, _ = _setup(tmp_path)
    assert "remote-claude" not in _built(config, tmp_path, None)
    db = SQLiteDatabase(tmp_path / "plain.db")
    plain = LocalCLIExecutor(
        worktree_manager=OrcaWorktreeManager(workspace_store=SQLiteWorkspaceStore(db),
                                             session_store=SQLiteSessionStoreAdapter(db), backend="git"),
        inbox_checkout_map={INBOX: str(tmp_path / "checkout")}, templates=config.executors,
        default_executor="remote-claude", node_local=True,
    )
    event = Event(inbox_id=INBOX, source="test", external_id="1", payload={"text": "hi"})
    outcome = asyncio.run(plain.execute([event], None, Caps(Policy())))
    assert isinstance(outcome, Emit) and outcome.status == "refused" and "read-only agent" in outcome.messages[0]
    assert not log.exists()


def test_the_node_fetches_the_base_branch_before_each_query(tmp_path: Path) -> None:
    config, _, checkout = _setup(tmp_path)
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(checkout), str(origin)], check=True)
    subprocess.run(["git", "-C", str(checkout), "remote", "add", "origin", str(origin)], check=True)
    pusher = tmp_path / "pusher"
    subprocess.run(["git", "clone", "-q", str(origin), str(pusher)], check=True)
    (pusher / "NEW.md").write_text("new\n")
    for args in (("add", "NEW.md"), ("-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "new"),
                 ("push", "-q", "origin", "HEAD:main")):
        subprocess.run(["git", "-C", str(pusher), *args], check=True)
    pushed = subprocess.run(["git", "-C", str(pusher), "rev-parse", "HEAD"], capture_output=True, text=True,
                            check=True).stdout.strip()
    readonly = ReadonlyAgents(runner_id="mbp-auto", state_dir=tmp_path / "state" / "readonly")
    try:
        executor = _built(config, tmp_path, readonly)["remote-claude"]
        event = Event(inbox_id=INBOX, source="test", external_id="1", payload={"text": plan(("Read", {"file_path": "NEW.md"}))})
        outcome = asyncio.run(executor.execute([event], None, Caps(Policy())))
    finally:
        readonly.close()
    assert isinstance(outcome, Emit) and outcome.status == "done"
    assert subprocess.run(["git", "-C", str(checkout), "rev-parse", "refs/remotes/origin/main"], capture_output=True,
                          text=True, check=True).stdout.strip() == pushed
