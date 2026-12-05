"""Publish the dashboard from the commit the controller's checkout is on.

Each run (a systemd timer) compares the checkout's HEAD with the release behind `<releases>/current`. When they
differ it exports `src/` of that commit into `<releases>/<sha12>`, starts it once on a spare loopback port and asks
for `/` and `/api/snapshot`, then points `current` at it, `previous` at the release it replaces, and restarts the
dashboard unit. If the restarted dashboard does not answer its health URL, `current` goes back and the unit is
restarted again. A commit that failed either check is written to `<releases>/.failed` and not tried again until
the checkout moves. Only releases this script made (`<sha12>` names) are pruned: besides `current` and `previous`,
the newest `--keep` stay.
"""
import argparse
import os
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
AUTO_RELEASE = re.compile(r"[0-9a-f]{12}")


def log(message: str) -> None:
    print(f"[dashboard-follow] {message}", file=sys.stderr, flush=True)


def git(checkout: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=checkout, env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True, timeout=60,
                          check=True).stdout.strip()


def release_of(link: Path) -> str | None:
    return os.readlink(link) if link.is_symlink() else None


def point(link: Path, target: str) -> None:
    tmp = link.with_name(f".{link.name}.{os.getpid()}")
    tmp.unlink(missing_ok=True)
    tmp.symlink_to(target)
    os.replace(tmp, link)


def build(checkout: Path, sha: str, releases: Path) -> Path:
    dest = releases / sha[:12]
    if dest.is_dir():
        return dest
    staging = Path(tempfile.mkdtemp(prefix=f".build-{sha[:12]}-", dir=releases))
    try:
        archive = subprocess.run(["git", "archive", "--format=tar", sha, "src"], cwd=checkout,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, timeout=120, check=True).stdout
        with tempfile.TemporaryFile() as buf:
            buf.write(archive)
            buf.seek(0)
            with tarfile.open(fileobj=buf) as tar:
                tar.extractall(staging, filter="data")
        os.replace(staging, dest)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return dest


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def answers(url: str, timeout: float) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return 200 <= response.status < 300
    except urllib.error.HTTPError as exc:
        # /healthz answers 503 when hb or Switchboard is down; the dashboard itself is up.
        return exc.code == 503 and url.endswith("/healthz")
    except (OSError, ValueError):
        return False


def wait_for(url: str, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if answers(url, timeout=10):
            return True
        time.sleep(0.5)
    return False


def smoke(release: Path, python: str, config: Path, seconds: float) -> bool:
    port = free_port()
    env = {k: v for k, v in os.environ.items() if k != "HIBERNAUT_DASHBOARD_FLEET"}
    env |= {"PYTHONPATH": str(release / "src"), "PYTHONDONTWRITEBYTECODE": "1"}
    child = subprocess.Popen([python, "-m", "dashboard", "--config", str(config), "--host", "127.0.0.1",
                              "--port", str(port)], cwd=release, env=env, stdin=subprocess.DEVNULL,
                             stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        base = f"http://127.0.0.1:{port}"
        return wait_for(f"{base}/", seconds) and answers(f"{base}/api/snapshot", timeout=60)
    finally:
        child.terminate()
        try:
            _, err = child.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            child.kill()
            _, err = child.communicate()
        if err and err.strip():
            log(f"smoke stderr: {err.decode(errors='replace').strip()[-2000:]}")


def prune(releases: Path, keep: int) -> None:
    pinned = {release_of(releases / "current"), release_of(releases / "previous")}
    auto = sorted((p for p in releases.iterdir() if p.is_dir() and AUTO_RELEASE.fullmatch(p.name)
                   and p.name not in pinned), key=lambda p: p.stat().st_mtime, reverse=True)
    for old in auto[keep:]:
        shutil.rmtree(old, ignore_errors=True)
        log(f"pruned {old.name}")


def follow(*, checkout: Path, releases: Path, config: Path, python: str, restart: list[str], health_url: str,
           keep: int, smoke_seconds: float, health_seconds: float) -> int:
    sha = git(checkout, "rev-parse", "HEAD")
    current = releases / "current"
    old = release_of(current)
    if old == sha[:12]:
        return 0
    failed = releases / ".failed"
    if failed.is_file() and failed.read_text().strip() == sha:
        log(f"{sha[:12]} failed before; staying on {old} until the checkout moves")
        return 1
    release = build(checkout, sha, releases)
    if not smoke(release, python, config, smoke_seconds):
        log(f"{release.name} did not answer on a spare port; staying on {old}")
        failed.write_text(sha + "\n")
        return 1
    if old is not None:
        point(releases / "previous", old)
    point(current, release.name)
    subprocess.run(restart, check=True, timeout=120)
    if wait_for(health_url, health_seconds):
        log(f"published {release.name} (was {old})")
        prune(releases, keep)
        return 0
    log(f"{release.name} did not answer {health_url} after restart; back to {old}")
    failed.write_text(sha + "\n")
    if old is None:
        current.unlink()
    else:
        point(current, old)
    subprocess.run(restart, check=True, timeout=120)
    return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish the dashboard from the controller checkout's commit.")
    parser.add_argument("--checkout", type=Path, default=ROOT)
    parser.add_argument("--releases", type=Path,
                        default=Path.home() / ".local/share/hibernaut-dashboard/releases")
    parser.add_argument("--config", type=Path, required=True, help="hibernaut.toml the dashboard reads")
    parser.add_argument("--python", default=sys.executable)
    parser.add_argument("--unit", default="hibernaut-dashboard.service")
    parser.add_argument("--restart-command", nargs="+", help="default: systemctl --user restart <unit>")
    parser.add_argument("--health-url",
                        default=os.environ.get("HIBERNAUT_DASHBOARD_HEALTH_URL", "http://127.0.0.1:8877/healthz"))
    parser.add_argument("--keep", type=int, default=1, help="older releases kept besides current and previous")
    parser.add_argument("--smoke-seconds", type=float, default=30)
    parser.add_argument("--health-seconds", type=float, default=60)
    args = parser.parse_args(argv)
    args.releases.mkdir(parents=True, exist_ok=True)
    return follow(checkout=args.checkout, releases=args.releases, config=args.config, python=args.python,
                  restart=args.restart_command or ["systemctl", "--user", "restart", args.unit],
                  health_url=args.health_url, keep=args.keep, smoke_seconds=args.smoke_seconds,
                  health_seconds=args.health_seconds)


if __name__ == "__main__":
    sys.exit(main())
