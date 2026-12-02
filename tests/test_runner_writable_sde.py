from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.remote_sde import RemoteBranchArtifact, RemoteSDEExecutor
from agent_runtime.core.models import Emit, Event, PermissionDecision, SessionRef, Suspend
from runner.cli_drivers import TemplateCLIDriver
from runner.config import NamespacePolicy, ProjectCheckout, RunnerConfig
from runner.daemon import RunnerDaemon
from runner.orca_terminal import OrcaCLIDriver, OrcaTerminalSession
from runner.protocol import RunRequest
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from runner.worker_service import parse_worker_service_config
from runner.workspace_guard import workspace_write_refusal
from runner.worktree import WorkspaceIsolationError, push_task_branch


def _init_git_repo(repo: Path) -> Path:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
    (repo / "README.md").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "add", "README.md"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    bare = repo.parent / f"{repo.name}-remote.git"
    subprocess.run(["git", "init", "--bare", str(bare)], check=True, capture_output=True)
    subprocess.run(["git", "remote", "add", "origin", str(bare)], cwd=repo, check=True)
    subprocess.run(["git", "push", "-u", "origin", "main"], cwd=repo, check=True, capture_output=True)
    return bare


class _FakeOrca:
    def __init__(self, *, fail_create: bool = False) -> None:
        self.fail_create = fail_create
        self.closed_handles: list[str] = []
        self.created_titles: list[str] = []

    async def run(self, args: Sequence[str], *, cwd: Path) -> tuple[int, str, str]:
        if args[:2] == ("terminal", "create"):
            if self.fail_create:
                return (1, "", "orca daemon not running")
            title_idx = list(args).index("--title") + 1
            cmd_idx = list(args).index("--command") + 1
            self.created_titles.append(args[title_idx])
            cmd = args[cmd_idx]
            # Execute the wrapper command asynchronously as Orca would
            proc = await asyncio.create_subprocess_shell(cmd, cwd=str(cwd))
            asyncio.create_task(proc.wait())
            return (0, json.dumps({"handle": "term-orca-01"}), "")
        if args[:2] == ("terminal", "list"):
            return (0, json.dumps([{"handle": "term-orca-01"}]), "")
        if args[:2] == ("terminal", "close"):
            h_idx = list(args).index("--handle") + 1
            self.closed_handles.append(args[h_idx])
            return (0, "{}", "")
        return (0, "{}", "")


class _AllowAllPermissions:
    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        del tool_name, args
        return PermissionDecision(action="allow")


class _DummyCaps:
    def __init__(self) -> None:
        self._perms = _AllowAllPermissions()

    @property
    def memory(self) -> Any:
        return None

    @property
    def timers(self) -> Any:
        return None

    @property
    def permissions(self) -> Any:
        return self._perms

    def poll_folded_events(self) -> list[Event]:
        return []

    def is_interrupted(self) -> bool:
        return False


def test_workspace_write_refusal_enforces_worktree_and_bash_guard(tmp_path: Path) -> None:
    wt = tmp_path / "hb-issue-1"
    wt.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("top-secret", encoding="utf-8")
    link = wt / "escape.txt"
    link.symlink_to(outside)

    # Allowed inside worktree
    assert workspace_write_refusal(wt, "Edit", {"file_path": "app.py", "old_string": "a", "new_string": "b"}) is None
    assert workspace_write_refusal(wt, "Write", {"file_path": "sub/new.py", "content": "x=1"}) is None
    assert workspace_write_refusal(wt, "Bash", {"command": "pytest -q"}) is None

    # Refused outside worktree / symlink escape / home path
    assert workspace_write_refusal(wt, "Edit", {"file_path": "../secret.txt", "old_string": "a", "new_string": "b"}) is not None
    assert workspace_write_refusal(wt, "Write", {"file_path": "escape.txt", "content": "x"}) is not None
    assert workspace_write_refusal(wt, "Read", {"file_path": "~/.zshrc"}) is not None

    # Refused destructive Bash commands
    assert workspace_write_refusal(wt, "Bash", {"command": "git push --force origin main"}) is not None
    assert workspace_write_refusal(wt, "Bash", {"command": "gh pr merge 12"}) is not None
    assert workspace_write_refusal(wt, "UnknownTool", {}) is not None


def test_push_task_branch_guards_main_and_dirty_tree(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    bare = _init_git_repo(repo)

    with pytest.raises(WorkspaceIsolationError):
        push_task_branch(repo, "main", allowed_prefix="hb/")

    subprocess.run(["git", "checkout", "-b", "hb/issue-9"], cwd=repo, check=True, capture_output=True)
    (repo / "a.txt").write_text("uncommitted", encoding="utf-8")
    with pytest.raises(WorkspaceIsolationError):
        push_task_branch(repo, "hb/issue-9", allowed_prefix="hb/")

    subprocess.run(["git", "add", "a.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "work"], cwd=repo, check=True, capture_output=True)
    out = push_task_branch(repo, "hb/issue-9", allowed_prefix="hb/")
    assert out.returncode == 0
    refs = subprocess.run(["git", "branch", "-a"], cwd=bare, check=True, capture_output=True, text=True).stdout
    assert "hb/issue-9" in refs


def test_parse_worker_service_config_multislot_and_validation(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    tok = tmp_path / "node.token"
    tok.write_text("a" * 40, encoding="utf-8")
    ca = tmp_path / "ca.pem"
    ca.write_text("dummy", encoding="utf-8")

    cfg = parse_worker_service_config(
        {
            "runner": {
                "runner_id": "mac-mini",
                "max_concurrent": 3,
                "readonly_only": False,
                "worktree_backend": "git",
                "interactive_surface": "orca",
            },
            "namespaces": {"hb": {"prefix": "hb", "allowed_caller": "hibernaut"}},
            "projects": {"hibernaut": {"checkout_path": str(repo)}},
            "relay": {"url": "wss://hb.local:8791/ws/runner", "token_file": str(tok), "ca_file": str(ca)},
            "executors": {"sde": {"cli": "claude", "command": "/usr/bin/true", "interactive": True}},
        },
        base_dir=tmp_path,
    )
    assert cfg.runner.max_concurrent == 3
    assert cfg.runner.readonly_only is False
    assert cfg.runner.interactive_surface == "orca"
    assert cfg.tool_guard is workspace_write_refusal
    assert isinstance(cfg.drivers["sde"], OrcaCLIDriver)

    with pytest.raises(ValueError, match="readonly_only = false"):
        parse_worker_service_config(
            {
                "runner": {"runner_id": "mac-mini", "max_concurrent": 2, "readonly_only": True},
                "namespaces": {"hb": {"prefix": "hb", "allowed_caller": "hibernaut"}},
                "projects": {"hibernaut": {"checkout_path": str(repo)}},
                "relay": {"url": "ws://127.0.0.1:8791/ws/runner", "token_file": str(tok)},
                "executors": {"sde": {"cli": "claude", "command": "/usr/bin/true", "interactive": False}},
            },
            base_dir=tmp_path,
        )


def test_orca_terminal_driver_runs_interactive_and_refuses_when_unavailable(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    cfg = RunnerConfig(
        runner_id="my-mbp",
        max_concurrent=2,
        worktree_backend="git",
        interactive_surface="orca",
        readonly_only=False,
        namespaces={"hb": NamespacePolicy(namespace="hb", prefix="hb", allowed_callers=("hibernaut",))},
        projects={"hibernaut": ProjectCheckout(project_key="hibernaut", checkout_path=repo)},
        state_dir=tmp_path / "state",
        logs_dir=tmp_path / "logs",
    )
    py = sys.executable
    base_drv = TemplateCLIDriver(
        executor_id="sde",
        driver_kind="custom",
        command=py,
        args=("-c", "import json; print(json.dumps({'summary': 'ran inside orca terminal'}))"),
    )
    orca_drv = OrcaCLIDriver(base=base_drv, interactive_surface="orca")

    fake_orca = _FakeOrca()
    daemon = RunnerDaemon(
        cfg,
        drivers={"sde": orca_drv},
        orca_terminal=OrcaTerminalSession(runner_id="my-mbp", logs_dir=tmp_path / "logs", orca=fake_orca, poll_interval=0.05),
    )

    async def _run() -> None:
        caps = await daemon.capabilities()
        assert caps.executors[0].interactive_surface == "orca"
        res = await daemon.run(
            RunRequest(
                run_id="run_orca_1",
                namespace="hb",
                project_key="hibernaut",
                owner_scope="proj:hb",
                work_key="gh#210",
                name_hint="issue-210",
                executor_id="sde",
                readonly=False,
                interactive=True,
                prompt="implement feature",
            ),
            caller_id="hibernaut",
        )
        assert res.status == "succeeded"
        assert res.structured_output == {"summary": "ran inside orca terminal"}
        assert fake_orca.created_titles == ["sde · gh#210"]

    asyncio.run(_run())
    daemon.close()

    # Never silently downgrade when Orca fails
    broken_daemon = RunnerDaemon(
        cfg,
        drivers={"sde": orca_drv},
        orca_terminal=OrcaTerminalSession(
            runner_id="my-mbp", logs_dir=tmp_path / "logs", orca=_FakeOrca(fail_create=True), poll_interval=0.05
        ),
    )
    res_bad = asyncio.run(
        broken_daemon.run(
            RunRequest(
                run_id="run_orca_bad",
                namespace="hb",
                project_key="hibernaut",
                owner_scope="proj:hb",
                work_key="gh#211",
                executor_id="sde",
                readonly=False,
                interactive=True,
                prompt="should refuse",
            ),
            caller_id="hibernaut",
        )
    )
    assert res_bad.status == "refused"
    assert res_bad.error_kind == "config_error"
    broken_daemon.close()


def test_remote_sde_end_to_end_push_review_reclaim_and_offline_hard_affinity(tmp_path: Path) -> None:
    repo_mm5 = tmp_path / "repo_mm5"
    bare_mm5 = _init_git_repo(repo_mm5)
    repo_mbp = tmp_path / "repo_mbp"
    _init_git_repo(repo_mbp)

    py = sys.executable
    # Simulated SDE coding CLI that writes a file, commits it to the hb-* worktree, and outputs JSON summary
    code_script = (
        "import json, subprocess; from pathlib import Path; "
        "Path('feature.py').write_text('x = 42\\n'); "
        "subprocess.run(['git', 'add', 'feature.py'], check=True); "
        "subprocess.run(['git', 'commit', '-m', 'feat: add feature'], check=True, capture_output=True); "
        "print(json.dumps({'summary': 'implemented feature.py'}))"
    )

    def _make_node(runner_id: str, repo: Path) -> RunnerDaemon:
        cfg = RunnerConfig(
            runner_id=runner_id,
            max_concurrent=2,
            worktree_backend="git",
            interactive_surface="orca",
            readonly_only=False,
            namespaces={"hb": NamespacePolicy(namespace="hb", prefix="hb", allowed_callers=("hibernaut",))},
            projects={"hibernaut": ProjectCheckout(project_key="hibernaut", checkout_path=repo)},
            state_dir=tmp_path / f"state_{runner_id}",
            logs_dir=tmp_path / f"logs_{runner_id}",
        )
        drv = OrcaCLIDriver(
            base=TemplateCLIDriver(
                executor_id="sde",
                driver_kind="custom",
                command=py,
                args=("-c", code_script),
                calls_tools=False,
                tool_hook=None,
            ),
            interactive_surface="orca",
        )
        return RunnerDaemon(
            cfg,
            drivers={"sde": drv},
            tool_guard=workspace_write_refusal,
            orca_terminal=OrcaTerminalSession(
                runner_id=runner_id, logs_dir=tmp_path / f"logs_{runner_id}", orca=_FakeOrca(), poll_interval=0.05
            ),
        )

    mm5_daemon = _make_node("mac-mini", repo_mm5)
    mbp_daemon = _make_node("my-mbp", repo_mbp)
    affinity = WorkspaceAffinityStore(tmp_path / "hub_affinity.db")
    hub = RunnerRelayHub(shared_token="tok-writable-sde", affinity=affinity, heartbeat_seconds=10.0)

    reviewed: list[RemoteBranchArtifact] = []

    async def _on_branch(art: RemoteBranchArtifact, caps: Any) -> tuple[bool, str]:
        del caps
        reviewed.append(art)
        return (True, "LGTM")

    async def _scenario() -> None:
        host, port = await hub.start("127.0.0.1", 0)
        url = f"ws://{host}:{port}/ws/runner"
        mm5_agent = RunnerRelayAgent(daemon=mm5_daemon, hub_url=url, token="tok-writable-sde")
        mbp_agent = RunnerRelayAgent(daemon=mbp_daemon, hub_url=url, token="tok-writable-sde")
        await mm5_agent.start()
        await mm5_agent.wait_connected()

        sde = RemoteSDEExecutor(
            runner=hub,
            executor_id="sde",
            project_key="hibernaut",
            interactive=True,
            push_branch=True,
            authorize_tools=False,
            on_branch_ready=_on_branch,
        )
        ev = Event(inbox_id="proj:hibernaut", source="github", external_id="e1", payload={"title": "Feat", "body": "Add x=42"})
        sess = SessionRef(session_id="sess_w1", inbox_id="proj:hibernaut", correlation_key="github:kun-g/hibernaut#210")

        # 1. Dispatch writable interactive SDE run -> runs on mac-mini, commits, pushes hb/issue-210, triggers review
        outcome = await sde.execute([ev], sess, _DummyCaps())  # type: ignore[arg-type]
        assert isinstance(outcome, Emit)
        assert outcome.status == "done"
        assert "runner=mac-mini" in outcome.messages[0]
        assert "Review: pass" in outcome.messages[0]
        assert len(reviewed) == 1
        assert reviewed[0].branch == "hb/issue-210"

        # Verify remote bare repo actually received hb/issue-210
        remote_heads = subprocess.run(["git", "branch", "-a"], cwd=bare_mm5, check=True, capture_output=True, text=True).stdout
        assert "hb/issue-210" in remote_heads

        # 2. Bring MBP online, take mac-mini offline -> follow-up on same work_key MUST stay pinned (Suspend), never drift to MBP
        await mbp_agent.start()
        await mbp_agent.wait_connected()
        await mm5_agent.stop()
        await asyncio.sleep(0.15)

        offline_outcome = await sde.execute([ev], sess, _DummyCaps())  # type: ignore[arg-type]
        assert isinstance(offline_outcome, Suspend)
        assert "mac-mini" in offline_outcome.prompt

        # 3. Reconnect mac-mini and reclaim remote worktree with merged_head_sha
        mm5_agent2 = RunnerRelayAgent(daemon=mm5_daemon, hub_url=url, token="tok-writable-sde")
        await mm5_agent2.start()
        await mm5_agent2.wait_connected()
        rec = await sde.reclaim_merged(
            owner_scope="proj:hibernaut",
            work_key="github:kun-g/hibernaut#210",
            merged_head_sha=reviewed[0].head_sha,
        )
        assert rec.reclaimed is True

        await mm5_agent2.stop()
        await mbp_agent.stop()
        await hub.stop()

    asyncio.run(_scenario())
    mm5_daemon.close()
    mbp_daemon.close()
    affinity.close()
