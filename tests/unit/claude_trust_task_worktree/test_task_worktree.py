"""task_worktree_refusal: only the worktree Hibernaut made for the task being started may be marked trusted for Claude
Code, at the path recorded when it was made; another task's worktree, a path through a symbolic link, or any other
directory is refused with the reason."""
import os
from collections.abc import Sequence
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.worktree import CommandResult, task_worktree_refusal
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore


class Git:
    def __init__(self, worktrees: dict[str, Path]) -> None:
        self.worktrees = worktrees

    def __call__(self, cmd: Sequence[str], cwd: Path | None) -> CommandResult:
        assert list(cmd) == ["git", "worktree", "list", "--porcelain", "-z"]
        entries = [f"worktree {cwd}\0HEAD 0\0branch refs/heads/main"]
        entries += [f"worktree {path}\0HEAD 1\0branch refs/heads/{branch}" for branch, path in self.worktrees.items()]
        return CommandResult(0, "\0\0".join(entries) + "\0\0", "")


@pytest.fixture
def setup(tmp_path: Path):
    db = SQLiteDatabase(tmp_path / "hb.db")
    store = SQLiteWorkspaceStore(db)
    primary = tmp_path / "repos" / "demo"
    worktree = tmp_path / "orca" / "workspaces" / "demo" / "hb-task-1"
    primary.mkdir(parents=True)
    worktree.mkdir(parents=True)
    store.reserve_creating(work_key="task:1", repo_checkout=str(primary), workdir=str(worktree), branch="hb/task-1")
    store.mark_ready("task:1", workdir=str(worktree), branch="hb/task-1")
    other = worktree.with_name("hb-task-2")
    other.mkdir()
    store.reserve_creating(work_key="task:2", repo_checkout=str(primary), workdir=str(other), branch="hb/task-2")
    store.mark_ready("task:2", workdir=str(other), branch="hb/task-2")
    yield store, primary, worktree, Git({"hb/task-1": worktree, "hb/task-2": other})
    db.close()


def test_the_task_worktree_passes(setup) -> None:
    store, _, worktree, git = setup
    assert task_worktree_refusal(store, worktree, "task:1", git) is None


def test_another_tasks_worktree_is_refused(setup) -> None:
    store, _, worktree, git = setup
    reason = task_worktree_refusal(store, worktree.with_name("hb-task-2"), "task:1", git)
    assert reason is not None and "not the worktree" in reason
    reason = task_worktree_refusal(store, worktree, "task:2", git)
    assert reason is not None and "not the worktree" in reason


def test_a_directory_no_task_owns_is_refused(setup, tmp_path: Path) -> None:
    store, primary, _, git = setup
    other = tmp_path / "elsewhere" / "hb-task-9"
    other.mkdir(parents=True)
    for path in (other, primary, tmp_path / "workspace"):
        reason = task_worktree_refusal(store, path, "task:1", git)
        assert reason is not None and "not the worktree" in reason
    reason = task_worktree_refusal(store, other, "task:9", git)
    assert reason is not None and "no ready record" in reason


def test_a_record_that_is_not_ready_is_refused(setup) -> None:
    store, primary, worktree, git = setup
    store.reserve_creating(work_key="task:1", repo_checkout=str(primary), workdir=str(worktree), branch="hb/task-1")
    reason = task_worktree_refusal(store, worktree, "task:1", git)
    assert reason is not None and "no ready record" in reason


def test_a_recorded_worktree_replaced_by_a_symbolic_link_is_refused(setup, tmp_path: Path) -> None:
    store, _, worktree, git = setup
    target = tmp_path / "secrets"
    target.mkdir()
    os.rmdir(worktree)
    worktree.symlink_to(target)
    for path in (worktree, target):
        reason = task_worktree_refusal(store, path, "task:1", git)
        assert reason is not None and "now resolves to" in reason


def test_a_path_resolving_elsewhere_is_refused(setup, tmp_path: Path) -> None:
    store, _, worktree, git = setup
    link = tmp_path / "hb-task-1"
    link.symlink_to(worktree.with_name("hb-task-2"))
    reason = task_worktree_refusal(store, link, "task:1", git)
    assert reason is not None and "not the worktree" in reason


def test_a_record_pointing_at_the_primary_checkout_is_refused(setup) -> None:
    store, primary, _, git = setup
    store.reserve_creating(work_key="task:3", repo_checkout=str(primary), workdir=str(primary), branch="hb/task-3")
    store.mark_ready("task:3", workdir=str(primary), branch="hb/task-3")
    reason = task_worktree_refusal(store, primary, "task:3", git)
    assert reason is not None and "not a managed hb-* worktree" in reason


def test_a_worktree_git_does_not_list_for_its_branch_is_refused(setup) -> None:
    store, _, worktree, _ = setup
    reason = task_worktree_refusal(store, worktree, "task:1", Git({}))
    assert reason is not None and "does not list" in reason
    reason = task_worktree_refusal(store, worktree, "task:1", Git({"hb/task-1": worktree.with_name("hb-task-2")}))
    assert reason is not None and "does not list" in reason


def test_git_failing_refuses(setup) -> None:
    store, _, worktree, _ = setup
    reason = task_worktree_refusal(store, worktree, "task:1", lambda cmd, cwd: CommandResult(128, "", "not a git repository"))
    assert reason is not None and "cannot list the worktrees" in reason
