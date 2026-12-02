from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from runner.cli_drivers import TemplateCLIDriver
from runner.config import NamespacePolicy, ProjectCheckout, RunnerConfig
from runner.daemon import RunnerDaemon
from runner.orca_terminal import OrcaCLIDriver, OrcaTerminalSession
from runner.protocol import RunRequest
from runner.workspace_guard import workspace_write_refusal

# A coding CLI: commits a change to its worktree and reports the prompt it was given and what it sees of a variable
# that only the terminal's own environment holds.
COMMIT_SCRIPT = (
    "import json, os, subprocess, sys; from pathlib import Path; prompt = sys.stdin.read(); "
    "Path('feature.py').write_text('x = 42\\n'); "
    "subprocess.run(['git', 'add', 'feature.py'], check=True); "
    "subprocess.run(['git', 'commit', '--allow-empty', '-qm', 'feat: add feature'], check=True); "
    "print(json.dumps({'summary': 'implemented feature.py', 'prompt': prompt, "
    "'secret': os.environ.get('HB_TERMINAL_SECRET')}))"
)
DIRTY_SCRIPT = "from pathlib import Path; Path('left.txt').write_text('uncommitted'); print('{}')"
SLOW_SCRIPT = "import time; time.sleep(30)"


def git(*args: str, cwd: Path) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def init_git_repo(repo: Path) -> Path:
    # A checkout with an origin it can push to; returns the bare origin.
    repo.mkdir(parents=True)
    git("init", "-q", "-b", "main", cwd=repo)
    git("config", "user.email", "test@example.com", cwd=repo)
    git("config", "user.name", "Test", cwd=repo)
    (repo / "README.md").write_text("hello\n", encoding="utf-8")
    git("add", "README.md", cwd=repo)
    git("commit", "-qm", "init", cwd=repo)
    bare = repo.parent / f"{repo.name}-remote.git"
    git("init", "-q", "--bare", str(bare), cwd=repo.parent)
    git("remote", "add", "origin", str(bare), cwd=repo)
    git("push", "-q", "-u", "origin", "main", cwd=repo)
    git("fetch", "-q", "origin", cwd=repo)
    return bare


def remote_heads(bare: Path) -> dict[str, str]:
    out = git("for-each-ref", "--format=%(refname:short) %(objectname)", "refs/heads", cwd=bare)
    return dict(line.split(" ", 1) for line in out.splitlines())


def _reply(result: dict[str, Any]) -> str:
    return json.dumps({"ok": True, "result": result})


class FakeOrca:
    # The orca CLI as the node calls it (`--json` replies). `terminal create` runs the command in a shell the way a
    # terminal would, with the terminal's own environment; `close` hangs it up. vanish: the terminal is gone from `list`
    # after the first listing; torn_down: `create` answers with a handle but no terminal is left to run the command.
    def __init__(self, *, fail_create: bool = False, vanish: bool = False, torn_down: bool = False) -> None:
        self.fail_create = fail_create
        self.vanish = vanish
        self.torn_down = torn_down
        self.lists = 0
        self.calls: list[tuple[str, ...]] = []
        self.procs: dict[str, asyncio.subprocess.Process] = {}

    def called(self, verb: str) -> list[tuple[str, ...]]:
        return [c for c in self.calls if c[:2] == ("terminal", verb)]

    async def run(self, args: Sequence[str], *, cwd: Path) -> tuple[int, str, str]:
        call = tuple(args)
        self.calls.append(call)
        if call[:2] == ("terminal", "create"):
            if self.fail_create:
                return 1, "", "orca daemon not running"
            handle = f"term-{len(self.procs) + 1}"
            if self.torn_down:
                return 0, _reply({"terminal": {"handle": handle}}), ""
            self.procs[handle] = await asyncio.create_subprocess_shell(
                call[call.index("--command") + 1], cwd=cwd, env={**os.environ, "HB_TERMINAL_SECRET": "s3cret"},
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL, start_new_session=True,
            )
            return 0, _reply({"terminal": {"handle": handle}}), ""
        if call[:2] == ("terminal", "list"):
            self.lists += 1
            gone = self.vanish and self.lists > 1
            live = [] if gone else [{"handle": h} for h, p in self.procs.items() if p.returncode is None]
            return 0, _reply({"terminals": live}), ""
        if call[:2] == ("terminal", "close"):
            proc = self.procs.get(call[call.index("--terminal") + 1])
            if proc is not None and proc.returncode is None:
                os.killpg(proc.pid, signal.SIGHUP)
                await proc.wait()
            return 0, _reply({}), ""
        return 1, "", f"unexpected orca call {call}"


def writable_daemon(
    tmp_path: Path, runner_id: str, repo: Path, *, script: str = COMMIT_SCRIPT, orca: FakeOrca | None = None,
) -> RunnerDaemon:
    config = RunnerConfig(
        runner_id=runner_id,
        max_concurrent=2,
        worktree_backend="git",
        interactive_surface="orca" if orca is not None else "none",
        namespaces={"hb": NamespacePolicy(namespace="hb", prefix="hb", allowed_callers=("hibernaut",))},
        projects={"hibernaut": ProjectCheckout(project_key="hibernaut", checkout_path=repo)},
        state_dir=tmp_path / f"state-{runner_id}",
        logs_dir=tmp_path / f"logs-{runner_id}",
    )
    base = TemplateCLIDriver(executor_id="sde", driver_kind="custom", command=sys.executable, args=("-c", script),
                             pass_prompt_via_stdin=True, calls_tools=False)
    terminal = None
    if orca is not None:
        terminal = OrcaTerminalSession(runner_id=runner_id, logs_dir=config.logs_dir, orca=orca, poll_interval=0.02,
                                       liveness_interval=0.05)
    return RunnerDaemon(config, drivers={"sde": OrcaCLIDriver(base=base) if orca is not None else base},
                        tool_guard=workspace_write_refusal, orca_terminal=terminal)


def sde_request(**kw: Any) -> RunRequest:
    fields: dict[str, Any] = {
        "run_id": "run_1", "namespace": "hb", "project_key": "hibernaut", "owner_scope": "proj:hibernaut",
        "work_key": "gh#210", "name_hint": "issue-210", "executor_id": "sde", "readonly": False, "interactive": False,
        "prompt": "implement feature", "timeout_seconds": 30.0,
    }
    return RunRequest(**{**fields, **kw})


async def until(check: Callable[[], Any], timeout: float = 20.0) -> Any:
    deadline = time.monotonic() + timeout
    while not (value := check()):
        assert time.monotonic() < deadline, "timed out"
        await asyncio.sleep(0.02)
    return value
