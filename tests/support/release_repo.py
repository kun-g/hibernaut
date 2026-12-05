from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from agent_runtime.app.release_tools import ReleaseConfig, ReleaseTagTools
from agent_runtime.core.models import Event
from tests.support.new_project import done


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "maintenance.auto=false", *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


KUN = "ou_kun"


class FakeRemoteTools:
    # gh and orca in this process; git runs for real against a bare repository standing in for GitHub.
    def __init__(self) -> None:
        self.runs: list[dict[str, Any]] = []
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str], cwd: str) -> subprocess.CompletedProcess[str]:
        args = list(argv)
        if args[0] == "gh":
            self.calls.append(args)
            return done(args, out=json.dumps(self.runs))
        if args[0] == "orca":
            self.calls.append(args)
            return done(args, out="sent")
        return subprocess.run(args, cwd=cwd, capture_output=True, text=True, check=False)


class ReleaseRepoCase(unittest.TestCase):
    # A bare repository standing in for GitHub, seeded with a Go version file; the checkout is a clone of it.
    def setUp(self) -> None:
        self.dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.origin = self.dir / "origin.git"
        git(self.dir, "init", "-q", "--bare", "-b", "main", str(self.origin))
        seed = self.dir / "seed"
        git(self.dir, "clone", "-q", str(self.origin), str(seed))
        (seed / "a.txt").write_text("one\n")
        self.version_file = seed / "backend/internal/version/version.go"
        self.version_file.parent.mkdir(parents=True)
        self.version_file.write_text('package version\nvar Version = "v0.9.47"\n')
        git(seed, "add", ".")
        git(seed, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-q", "-m", "one")
        git(seed, "push", "-q", "origin", "HEAD:main")
        self.main = git(seed, "rev-parse", "HEAD")
        self.checkout = self.dir / "checkout"
        git(self.dir, "clone", "-q", str(self.origin), str(self.checkout))
        git(self.checkout, "config", "user.name", "hb")
        git(self.checkout, "config", "user.email", "hb@e")
        self.remote = FakeRemoteTools()
        self.health: dict[str, int] = {}
        self.reported: list[Event] = []
        self.started: list[Callable[[], None]] = []
        self.now = 0.0
        self.config = ReleaseConfig(
            staging_health_url="https://pre.example/health", production_health_url="https://pro.example/health",
            deploy_timeout_seconds=60, poll_seconds=1, pretest_inbox="sys:exploratory-testing",
            production_approvers=(KUN,),
        )
        self.tools = self.make()

    def make(self, config: ReleaseConfig | None = None, repo: str = "LambdaTheory/auradesk") -> ReleaseTagTools:
        return ReleaseTagTools(
            project="auradesk", repo=repo, checkout=str(self.checkout), inbox_id="proj:auradesk",
            config=config or self.config, events_url="http://127.0.0.1:8080/events", run=self.remote,
            fetch_status=lambda url: self.health.get(url, 503), report=self.reported.append,
            start=self.started.append, sleep=self.wait, clock=lambda: self.now,
        )

    def wait(self, seconds: float) -> None:
        self.now += seconds

    def remote_tags(self) -> dict[str, str]:
        out = git(self.dir, "ls-remote", "--tags", str(self.origin))
        return {line.split("\t")[1]: line.split("\t")[0] for line in out.splitlines()}
