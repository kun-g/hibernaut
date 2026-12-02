# A writable node pushes the hb/* task branch of a successful SDE run itself: never main, never forced, never dirty.
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from runner.protocol import PUSH_BRANCH_KEY, RunResult
from runner.worktree import WorkspaceIsolationError, push_task_branch
from tests.support.writable_sde import (
    COMMIT_SCRIPT,
    DIRTY_SCRIPT,
    git,
    init_git_repo,
    remote_heads,
    sde_request,
    writable_daemon,
)


def test_push_task_branch_pushes_only_a_clean_branch_under_the_prefix(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    bare = init_git_repo(repo)
    for branch in ("main", "master", "feature/x", " "):
        with pytest.raises(WorkspaceIsolationError):
            push_task_branch(repo, branch)

    git("checkout", "-qb", "hb/issue-9", cwd=repo)
    (repo / "a.txt").write_text("uncommitted", encoding="utf-8")
    with pytest.raises(WorkspaceIsolationError, match="uncommitted"):
        push_task_branch(repo, "hb/issue-9")
    assert "hb/issue-9" not in remote_heads(bare)

    git("add", "a.txt", cwd=repo)
    git("commit", "-qm", "work", cwd=repo)
    assert push_task_branch(repo, "hb/issue-9").returncode == 0
    assert remote_heads(bare)["hb/issue-9"] == git("rev-parse", "HEAD", cwd=repo)

    # A branch the remote has moved on is not overwritten: the push is never forced.
    git("reset", "-q", "--hard", "HEAD~1", cwd=repo)
    (repo / "b.txt").write_text("other", encoding="utf-8")
    git("add", "b.txt", cwd=repo)
    git("commit", "-qm", "diverged", cwd=repo)
    assert push_task_branch(repo, "hb/issue-9").returncode != 0
    assert remote_heads(bare)["hb/issue-9"] != git("rev-parse", "HEAD", cwd=repo)


def _run(tmp_path: Path, script: str, **metadata: object) -> tuple[RunResult, Path]:
    repo = tmp_path / "repo"
    bare = init_git_repo(repo)
    daemon = writable_daemon(tmp_path, "mac-mini", repo, script=script)
    try:
        return asyncio.run(daemon.run(sde_request(metadata=metadata), caller_id="hibernaut")), bare
    finally:
        daemon.close()


def test_a_successful_run_that_asks_for_it_pushes_its_task_branch(tmp_path: Path) -> None:
    result, bare = _run(tmp_path, COMMIT_SCRIPT, **{PUSH_BRANCH_KEY: True})

    assert result.status == "succeeded", result.error_summary
    ref = result.worktree_ref
    assert ref is not None and ref.branch == "hb/issue-210" and not ref.dirty
    # The result names the commit the CLI made, and that commit is what origin got.
    assert remote_heads(bare)["hb/issue-210"] == ref.head_sha != remote_heads(bare)["main"]


def test_a_run_without_the_key_reads_and_pushes_nothing_after_the_run(tmp_path: Path) -> None:
    result, bare = _run(tmp_path, COMMIT_SCRIPT)

    assert result.status == "succeeded", result.error_summary
    assert set(remote_heads(bare)) == {"main"}
    assert result.worktree_ref is not None and result.worktree_ref.head_sha == remote_heads(bare)["main"]


def test_a_run_that_leaves_changes_uncommitted_fails_and_pushes_nothing(tmp_path: Path) -> None:
    result, bare = _run(tmp_path, DIRTY_SCRIPT, **{PUSH_BRANCH_KEY: True})

    assert (result.status, result.error_kind) == ("failed", "permission_denied")
    assert "uncommitted" in (result.error_summary or "")
    assert result.worktree_ref is not None and result.worktree_ref.dirty
    assert set(remote_heads(bare)) == {"main"}
