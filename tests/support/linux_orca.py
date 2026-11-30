"""Linux smoke tests against a real headless `orca serve` (方案 B 阶段 0 的 t2/t3).

They run only where HB_ORCA_SMOKE=1 on Linux and `orca` answers: the container in deploy/linux/container, or a
Linux host being set up. Never on a Mac, whose Orca is a person's desktop.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterator, MutableMapping
from pathlib import Path

import pytest

ENABLED = sys.platform.startswith("linux") and os.environ.get("HB_ORCA_SMOKE") == "1" and shutil.which("orca")
requires_orca = pytest.mark.skipif(not ENABLED, reason="needs Linux, a running `orca serve` and HB_ORCA_SMOKE=1")


def sh(*args: str, cwd: Path | None = None) -> str:
    return subprocess.run(args, cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def orca(*args: str) -> dict[str, object]:
    return json.loads(sh("orca", *args, "--json"))


def git_identity(env: MutableMapping[str, str]) -> None:
    env.setdefault("GIT_AUTHOR_NAME", "t")
    env.setdefault("GIT_AUTHOR_EMAIL", "t@example.invalid")
    env.setdefault("GIT_COMMITTER_NAME", "t")
    env.setdefault("GIT_COMMITTER_EMAIL", "t@example.invalid")


def orca_repo(root: Path) -> Iterator[tuple[Path, Path]]:
    """A primary checkout with a bare origin, registered in Orca; yields (origin, primary)."""
    git_identity(os.environ)
    origin = root / "origin.git"
    sh("git", "init", "-q", "--bare", "-b", "main", str(origin))
    primary = root / "proj"
    sh("git", "clone", "-q", str(origin), str(primary))
    (primary / "calc.py").write_text("def div(a, b):\n    return a / b\n")
    sh("git", "add", ".", cwd=primary)
    sh("git", "commit", "-qm", "init", cwd=primary)
    sh("git", "push", "-q", "origin", "HEAD:main", cwd=primary)
    orca("repo", "add", "--path", str(primary))
    yield origin, primary


def short_tmp(prefix: str) -> Path:
    # Orca worktrees and AF_UNIX sockets want short paths; the home directory is what Orca serves.
    return Path(tempfile.mkdtemp(prefix=prefix, dir=Path.home()))
