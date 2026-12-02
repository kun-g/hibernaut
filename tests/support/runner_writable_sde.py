from __future__ import annotations

import asyncio
import json
import os
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from agent_runtime.core.models import Event, PermissionDecision

# Set only in the fake Orca shell; a terminal run must not see it.
SHELL_ONLY_VAR = "HB_TEST_ORCA_SHELL_ONLY"


def init_repo_with_remote(repo: Path) -> Path:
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


class FakeOrca:
    # Answers like the real `orca terminal` CLI and runs --command in a shell, as the terminal would.
    def __init__(self, *, fail_create: bool = False, run_command: bool = True, listing: str = "present") -> None:
        self.fail_create = fail_create
        # False: the terminal opens but its command never runs, so the Run only ends by what `list` reports.
        self.run_command = run_command
        # "present", "absent" (terminal gone) or "error" (Orca did not answer).
        self.listing = listing
        self.list_calls = 0
        self.closed_handles: list[str] = []
        self.created_titles: list[str] = []
        self.created_worktrees: list[str] = []
        self._procs: list[asyncio.subprocess.Process] = []

    async def run(self, args: Sequence[str], *, cwd: Path) -> tuple[int, str, str]:
        argv = list(args)
        if argv[:2] == ["terminal", "create"]:
            if self.fail_create:
                return (1, "", "orca daemon not running")
            self.created_titles.append(argv[argv.index("--title") + 1])
            self.created_worktrees.append(argv[argv.index("--worktree") + 1])
            if self.run_command:
                env = {**os.environ, SHELL_ONLY_VAR: "1"}
                self._procs.append(
                    await asyncio.create_subprocess_shell(argv[argv.index("--command") + 1], cwd=str(cwd), env=env)
                )
            return (0, json.dumps({"id": "req-1", "ok": True, "result": {"terminal": {"handle": "term_01"}}}), "")
        if argv[:2] == ["terminal", "list"]:
            self.list_calls += 1
            if self.listing == "error":
                return (1, "", "orca runtime unavailable")
            # The request id must not be mistaken for a terminal handle.
            terminals = [{"handle": "term_01"}] if self.listing == "present" else [{"handle": "term_other"}]
            return (0, json.dumps({"id": "term_01", "ok": True, "result": {"terminals": terminals}}), "")
        if argv[:2] == ["terminal", "close"]:
            self.closed_handles.append(argv[argv.index("--terminal") + 1])
            return (0, "{}", "")
        return (0, "{}", "")

    async def drain(self) -> None:
        for proc in self._procs:
            await proc.wait()


class AllowAllPermissions:
    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        del tool_name, args
        return PermissionDecision(action="allow")


class DummyCaps:
    def __init__(self) -> None:
        self._perms = AllowAllPermissions()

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
