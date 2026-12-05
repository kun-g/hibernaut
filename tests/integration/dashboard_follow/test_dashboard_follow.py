import http.server
import os
import subprocess
import sys
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest

from scripts import dashboard_follow

# Stands in for `python -m dashboard`: answers every GET with 200, or exits at once when BROKEN.
FAKE_DASHBOARD = '''
import http.server, sys
BROKEN = {broken}
if BROKEN:
    sys.exit(1)
port = int(sys.argv[sys.argv.index("--port") + 1])
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"{{}}")
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()
'''

GIT_ENV = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
           "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}


def git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "maintenance.auto=false", *args], cwd=repo, env=GIT_ENV, check=True,
                          stdout=subprocess.PIPE, text=True).stdout.strip()


def commit(repo: Path, *, broken: bool = False, note: str = "") -> str:
    pkg = repo / "src/dashboard"
    pkg.mkdir(parents=True, exist_ok=True)
    (pkg / "__init__.py").write_text(f"# {note}\n")
    (pkg / "__main__.py").write_text(FAKE_DASHBOARD.format(broken=broken))
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", note or "c")
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def health() -> Iterator[str]:
    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_: object) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}/healthz"
    server.shutdown()
    server.server_close()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    path = tmp_path / "checkout"
    path.mkdir()
    git(path, "init", "-q", "-b", "main")
    return path


def run(repo: Path, tmp_path: Path, health_url: str, *, health_seconds: float = 5) -> int:
    log = tmp_path / "restarts"
    (tmp_path / "releases").mkdir(exist_ok=True)
    return dashboard_follow.follow(
        checkout=repo, releases=tmp_path / "releases", config=tmp_path / "hibernaut.toml", python=sys.executable,
        restart=[sys.executable, "-c", f"open({str(log)!r}, 'a').write('restart\\n')"], health_url=health_url,
        keep=1, smoke_seconds=15, health_seconds=health_seconds)


def restarts(tmp_path: Path) -> int:
    log = tmp_path / "restarts"
    return len(log.read_text().splitlines()) if log.exists() else 0


def current(tmp_path: Path, name: str = "current") -> str | None:
    link = tmp_path / "releases" / name
    return os.readlink(link) if link.is_symlink() else None


def test_publishes_each_new_commit_and_keeps_the_previous(repo: Path, tmp_path: Path, health: str) -> None:
    a = commit(repo, note="a")
    assert run(repo, tmp_path, health) == 0
    assert current(tmp_path) == a[:12] and current(tmp_path, "previous") is None and restarts(tmp_path) == 1
    assert (tmp_path / "releases" / a[:12] / "src/dashboard/__main__.py").is_file()

    assert run(repo, tmp_path, health) == 0
    assert restarts(tmp_path) == 1

    b = commit(repo, note="b")
    assert run(repo, tmp_path, health) == 0
    assert current(tmp_path) == b[:12] and current(tmp_path, "previous") == a[:12] and restarts(tmp_path) == 2


def test_broken_release_is_not_switched_to_or_retried(repo: Path, tmp_path: Path, health: str) -> None:
    a = commit(repo, note="a")
    assert run(repo, tmp_path, health) == 0
    bad = commit(repo, broken=True, note="bad")
    assert run(repo, tmp_path, health) == 1
    assert current(tmp_path) == a[:12] and restarts(tmp_path) == 1
    assert (tmp_path / "releases/.failed").read_text().strip() == bad
    assert run(repo, tmp_path, health) == 1
    assert restarts(tmp_path) == 1

    fixed = commit(repo, note="fixed")
    assert run(repo, tmp_path, health) == 0
    assert current(tmp_path) == fixed[:12]


def test_rolls_back_when_the_restarted_unit_does_not_answer(repo: Path, tmp_path: Path, health: str) -> None:
    a = commit(repo, note="a")
    assert run(repo, tmp_path, health) == 0
    b = commit(repo, note="b")
    assert run(repo, tmp_path, "http://127.0.0.1:9/healthz", health_seconds=1) == 1
    assert current(tmp_path) == a[:12] and restarts(tmp_path) == 3
    assert (tmp_path / "releases/.failed").read_text().strip() == b
    assert run(repo, tmp_path, health) == 1
    assert restarts(tmp_path) == 3


def test_prunes_only_its_own_older_releases(repo: Path, tmp_path: Path, health: str) -> None:
    manual = tmp_path / "releases/0149954-obs2-login"
    manual.mkdir(parents=True)
    shas = []
    for note in "abcd":
        shas.append(commit(repo, note=note))
        assert run(repo, tmp_path, health) == 0
    left = sorted(p.name for p in (tmp_path / "releases").iterdir() if p.is_dir() and not p.is_symlink() and not p.name.startswith("."))
    assert left == sorted(["0149954-obs2-login", shas[1][:12], shas[2][:12], shas[3][:12]])
