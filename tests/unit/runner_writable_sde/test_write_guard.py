from __future__ import annotations

from pathlib import Path

from runner.workspace_guard import workspace_write_refusal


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
    # The node pushes the branch itself; the CLI pushes nothing, not even to its own branch.
    assert workspace_write_refusal(wt, "Bash", {"command": "git push origin HEAD:main"}) is not None
    assert workspace_write_refusal(wt, "Bash", {"command": "git  push origin hb/issue-1"}) is not None
    assert workspace_write_refusal(wt, "UnknownTool", {}) is not None
