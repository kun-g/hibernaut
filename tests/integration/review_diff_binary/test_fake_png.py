from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.reviewer import (
    BINARY_OMITTED,
    _collect_diff,  # pyright: ignore[reportPrivateUsage]
    git_output,
    snapshot_diff,
    worktree_fingerprint,
)

# What an upstream release deleted on 2026-12-01: a test fixture with a PNG signature but no NUL byte, so git treats it
# as text and prints the raw 0x89 byte in the diff. Strict UTF-8 decoding of that diff aborted a second-round review.
FAKE_PNG = b"\x89PNG\r\n\x1a\nfake-png\n"


def git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "maintenance.auto=false", *args], cwd=repo, check=True,
                          capture_output=True, text=True).stdout


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    git(tmp_path, "init", "-q", "-b", "main")
    git(tmp_path, "config", "user.email", "t@example.com")
    git(tmp_path, "config", "user.name", "t")
    (tmp_path / "uploads").mkdir()
    (tmp_path / "uploads" / "att.png").write_bytes(FAKE_PNG)
    (tmp_path / "calc.py").write_text("def div(a, b):\n    return a / b\n")
    git(tmp_path, "add", "-A")
    git(tmp_path, "commit", "-qm", "base")
    return tmp_path


def change(repo: Path) -> None:
    (repo / "uploads" / "att.png").unlink()
    (repo / "calc.py").write_text("def div(a, b):\n    if b == 0:\n        raise ValueError\n    return a / b\n")


def assert_clean(diff: str) -> None:
    assert "uploads/att.png" in diff
    assert BINARY_OMITTED in diff
    assert "fake-png" not in diff and "�" not in diff
    assert "+    if b == 0:" in diff


def test_the_full_review_diff_omits_a_deleted_fake_png(repo: Path) -> None:
    change(repo)
    git(repo, "commit", "-qam", "drop the fixture, guard zero")

    evidence, changed = _collect_diff(repo, "HEAD~1")

    assert_clean(evidence)
    assert sorted(changed) == ["calc.py", "uploads/att.png"]


def test_the_diff_since_the_last_review_omits_it_too(repo: Path) -> None:
    before = worktree_fingerprint(repo)
    change(repo)

    assert_clean(snapshot_diff(repo, before, worktree_fingerprint(repo)))


def test_git_output_replaces_bytes_that_are_not_utf8(repo: Path) -> None:
    assert git_output(repo, "show", "HEAD:uploads/att.png").startswith("�PNG")
