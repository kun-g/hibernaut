# Inboxes of one project make their worktrees from one checkout at once. `git worktree list` reading
# .git/worktrees/<name> while `git worktree add` is still writing it fails ("failed to read .../commondir"), so every
# command that reads or writes a checkout's worktree registry runs alone for that checkout.
from __future__ import annotations

import threading
from collections.abc import Sequence
from pathlib import Path

from agent_runtime.adapters.executor_cli import CommandResult, OrcaWorktreeManager
from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore

_ADMIN = {("worktree", "add"), ("worktree", "list"), ("worktree", "remove"), ("worktree", "prune")}


class RegistryGit:
    # git as far as worktree creation needs it. An `add` stays in progress until another command reaches the registry
    # or a short wait passes, so an unserialized reader is caught every time rather than by luck.
    def __init__(self, base: Path) -> None:
        self.base = base
        self.worktrees: dict[str, Path] = {}
        self.adding = 0
        self.overlaps: list[tuple[str, ...]] = []
        self.add_started = threading.Event()
        self.registry_touched = threading.Event()
        self.lock = threading.Lock()

    def __call__(self, cmd: Sequence[str], cwd: Path | None) -> CommandResult:
        args = tuple(cmd[1:])
        if args[:2] in _ADMIN:
            with self.lock:
                if self.adding:
                    self.overlaps.append(args)
                self.registry_touched.set()
        if args[:2] == ("worktree", "add"):
            branch, path = args[3], Path(args[4])
            with self.lock:
                self.adding += 1
                self.registry_touched.clear()
            self.add_started.set()
            self.registry_touched.wait(0.5)
            path.mkdir(parents=True)
            (path / ".git").write_text("gitdir: x\n", encoding="utf-8")
            with self.lock:
                self.worktrees[branch] = path
                self.adding -= 1
            return CommandResult(0, "", "")
        if args[:2] == ("worktree", "list"):
            with self.lock:
                records = [f"worktree {self.base / 'repo'}\0branch refs/heads/main"]
                records += [f"worktree {p}\0branch refs/heads/{b}" for b, p in self.worktrees.items()]
            return CommandResult(0, "\0\0".join(records) + "\0\0", "")
        if args[:1] == ("rev-parse",):
            return CommandResult(0, "0" * 40 + "\n", "")
        return CommandResult(0, "", "")


def test_listing_waits_for_a_worktree_being_added_in_the_same_checkout(tmp_path: Path) -> None:
    primary = tmp_path / "repo"
    primary.mkdir()
    git = RegistryGit(tmp_path)
    manager = OrcaWorktreeManager(workspace_store=SQLiteWorkspaceStore(SQLiteDatabase()), backend="git", runner=git,
                                  worktree_base_dir=tmp_path)
    made: dict[str, Path] = {}
    errors: list[BaseException] = []

    def resolve(work_key: str) -> None:
        try:
            made[work_key] = manager.resolve_workdir(work_key=work_key, primary_checkout=primary)
        except BaseException as exc:
            errors.append(exc)

    first = threading.Thread(target=resolve, args=("issue:7",))
    first.start()
    assert git.add_started.wait(5)
    # The second task starts by listing the registry the first one is still writing.
    second = threading.Thread(target=resolve, args=("issue:8",))
    second.start()
    first.join(10)
    second.join(10)

    assert not errors, errors
    assert git.overlaps == []
    assert sorted(p.name for p in made.values()) == ["hb-issue-7", "hb-issue-8"]
