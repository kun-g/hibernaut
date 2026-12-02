# What a writable node lets its CLI do before Hibernaut's PermissionPort is asked: files of the run's worktree only,
# never git's own files there, and no push or merge from Bash (the node pushes the task branch itself).
from __future__ import annotations

from pathlib import Path

import pytest

from runner.workspace_guard import workspace_read_refusal, workspace_write_refusal


@pytest.fixture
def worktree(tmp_path: Path) -> Path:
    wt = tmp_path / "hb-issue-1"
    wt.mkdir()
    (wt / ".git").write_text("gitdir: /elsewhere\n", encoding="utf-8")
    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret", encoding="utf-8")
    (wt / "escape.txt").symlink_to(secret)
    return wt


def test_file_tools_stay_inside_the_worktree(worktree: Path) -> None:
    assert workspace_write_refusal(worktree, "Edit", {"file_path": "app.py", "old_string": "a", "new_string": "b"}) is None
    assert workspace_write_refusal(worktree, "Write", {"file_path": str(worktree / "sub/new.py"), "content": "x"}) is None
    assert workspace_write_refusal(worktree, "MultiEdit", {"file_path": "app.py", "edits": []}) is None
    for tool, args in (
        ("Edit", {"file_path": "../secret.txt", "old_string": "a", "new_string": "b"}),
        ("Write", {"file_path": "escape.txt", "content": "x"}),
        ("Read", {"file_path": "~/.zshrc"}),
        ("Write", {"content": "x"}),
        ("Write", {"file_path": "a.py", "content": "x", "mode": "append"}),
        ("WebFetch", {"url": "https://example.com"}),
    ):
        assert workspace_write_refusal(worktree, tool, args) is not None, (tool, args)


@pytest.mark.parametrize("path", [".git", ".git/hooks/pre-push", "sub/.git/config"])
def test_git_files_in_the_worktree_are_not_written(worktree: Path, path: str) -> None:
    refusal = workspace_write_refusal(worktree, "Write", {"file_path": path, "content": "x"})
    assert refusal is not None and ".git" in refusal


@pytest.mark.parametrize("command", [
    "git push origin HEAD:main",
    "git push --force origin hb/x",
    "git  -C ../other push",
    "cd sub && git -c http.extraheader=x push",
    "GIT_DIR=x git push",
    "gh pr merge 12",
    "gh   pr create --fill",
    "gh api -X PUT repos/o/r/pulls/1/merge",
])
def test_bash_does_not_push_or_merge(worktree: Path, command: str) -> None:
    assert workspace_write_refusal(worktree, "Bash", {"command": command}) is not None


@pytest.mark.parametrize("command", [
    "pytest -q",
    'git commit -m "push the retry into the queue"',
    "git log --oneline -5",
    "gh pr view 12",
])
def test_ordinary_bash_is_left_to_the_permission_port(worktree: Path, command: str) -> None:
    assert workspace_write_refusal(worktree, "Bash", {"command": command, "description": "x"}) is None


def test_the_read_only_guard_is_unchanged(worktree: Path) -> None:
    assert workspace_read_refusal(worktree, "Read", {"file_path": "a.py"}) is None
    assert workspace_read_refusal(worktree, "Write", {"file_path": "a.py", "content": "x"}) is not None
    assert workspace_read_refusal(worktree, "Bash", {"command": "ls"}) is not None
