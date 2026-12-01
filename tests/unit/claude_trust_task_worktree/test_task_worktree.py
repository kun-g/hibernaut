"""task_worktree_refusal: only a worktree Hibernaut made for a task may be marked trusted for Claude Code; any other
directory, including one a task names explicitly, is refused with the reason."""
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
    yield store, primary, worktree, Git({"hb/task-1": worktree})
    db.close()


def test_the_task_worktree_passes(setup) -> None:
    store, _, worktree, git = setup
    assert task_worktree_refusal(store, worktree, git) is None


def test_a_directory_no_task_owns_is_refused(setup, tmp_path: Path) -> None:
    store, primary, _, git = setup
    other = tmp_path / "elsewhere" / "hb-task-9"
    other.mkdir(parents=True)
    for path in (other, primary, tmp_path / "workspace"):
        reason = task_worktree_refusal(store, path, git)
        assert reason is not None and "no ready workspace record" in reason


def test_a_record_that_is_not_ready_is_refused(setup) -> None:
    store, primary, worktree, git = setup
    store.reserve_creating(work_key="task:1", repo_checkout=str(primary), workdir=str(worktree), branch="hb/task-1")
    reason = task_worktree_refusal(store, worktree, git)
    assert reason is not None and "no ready workspace record" in reason


def test_a_record_pointing_at_the_primary_checkout_is_refused(setup) -> None:
    store, primary, _, git = setup
    store.reserve_creating(work_key="task:2", repo_checkout=str(primary), workdir=str(primary), branch="hb/task-2")
    store.mark_ready("task:2", workdir=str(primary), branch="hb/task-2")
    reason = task_worktree_refusal(store, primary, git)
    assert reason is not None and "not a managed hb-* worktree" in reason


def test_a_worktree_git_does_not_list_for_its_branch_is_refused(setup) -> None:
    store, _, worktree, _ = setup
    reason = task_worktree_refusal(store, worktree, Git({}))
    assert reason is not None and "does not list" in reason


def test_git_failing_refuses(setup) -> None:
    store, _, worktree, _ = setup
    reason = task_worktree_refusal(store, worktree, lambda cmd, cwd: CommandResult(128, "", "not a git repository"))
    assert reason is not None and "cannot list the worktrees" in reason
