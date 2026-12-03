from __future__ import annotations

import atexit
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"


def git(*args: str, cwd: Path) -> str:
    return subprocess.run(
        ["git", "-c", "maintenance.auto=false", *args], cwd=cwd, check=True, capture_output=True, text=True
    ).stdout.strip()


@cache
def _seed() -> tuple[Path, str]:
    tmp = tempfile.TemporaryDirectory(prefix="runner_seed_")
    atexit.register(tmp.cleanup)
    repo = Path(tmp.name)
    git("init", "-q", "-b", "main", cwd=repo)
    git("config", "user.email", "test@example.com", cwd=repo)
    git("config", "user.name", "Test", cwd=repo)
    (repo / "README.md").write_text("seed\n", encoding="utf-8")
    return repo, commit(repo, "seed")


def seed_repo(repo: Path) -> str:
    # A copy of one small committed repository on main; copying is cheaper than git init per test.
    seed, head = _seed()
    shutil.copytree(seed, repo, symlinks=True)
    return head


def commit(repo: Path, message: str) -> str:
    git("add", "-A", cwd=repo)
    git("commit", "-q", "-m", message, cwd=repo)
    return git("rev-parse", "HEAD", cwd=repo)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def write_token(path: Path) -> str:
    token = secrets.token_urlsafe(32)
    path.touch(mode=0o600)
    path.write_text(token + "\n", encoding="ascii")
    return token


def start_service(config: Path, log: Path, *, module: str) -> subprocess.Popen[bytes]:
    # A restarted service appends to the same log. Wait for the new process to publish its own ready line.
    previous = log.stat().st_size if log.exists() else 0
    with log.open("ab") as stream:
        proc = subprocess.Popen(
            [sys.executable, "-m", module, "--config", str(config)],
            cwd=config.parent,
            env={**os.environ, "PYTHONPATH": str(SRC), "GH_TOKEN": "synthetic-service-token"},
            stdout=stream,
            stderr=stream,
        )
    deadline = time.monotonic() + 20
    while b" serving " not in log.read_bytes()[previous:]:
        assert proc.poll() is None and time.monotonic() < deadline, log.read_text(encoding="utf-8")
        time.sleep(0.01)
    return proc
