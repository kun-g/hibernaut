from __future__ import annotations

import asyncio
import json
import subprocess
import tempfile
import unittest
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from agent_runtime.adapters.executor_cli.steward_git import ToolError
from agent_runtime.adapters.executor_cli.steward_tools import HELD_RELEASE, StewardTools
from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.app.release_tools import PRODUCTION, STAGING, ReleaseConfig, ReleaseTagTools
from agent_runtime.core.models import Event
from tests.support.new_project import done


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "maintenance.auto=false", *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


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


class Fixture(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.origin = self.dir / "origin.git"
        git(self.dir, "init", "-q", "--bare", "-b", "main", str(self.origin))
        seed = self.dir / "seed"
        git(self.dir, "clone", "-q", str(self.origin), str(seed))
        (seed / "a.txt").write_text("one\n")
        git(seed, "add", "a.txt")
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
            deploy_timeout_seconds=60, poll_seconds=1, pretest_bot="bot:探索式测试",
        )
        self.tools = self.make()

    def make(self, config: ReleaseConfig | None = None) -> ReleaseTagTools:
        return ReleaseTagTools(
            project="auradesk", repo="LambdaTheory/auradesk", checkout=str(self.checkout), inbox_id="proj:auradesk",
            config=config or self.config, events_url="http://127.0.0.1:8080/events", run=self.remote,
            fetch_status=lambda url: self.health.get(url, 503), report=self.reported.append,
            start=self.started.append, sleep=self.wait, clock=lambda: self.now,
        )

    def wait(self, seconds: float) -> None:
        self.now += seconds

    def remote_tags(self) -> dict[str, str]:
        out = git(self.dir, "ls-remote", "--tags", str(self.origin))
        return {line.split("\t")[1]: line.split("\t")[0] for line in out.splitlines()}


class PlanTests(Fixture):
    def test_staging_tag_goes_on_the_remote_main_and_passes_as_staging(self) -> None:
        planned = self.tools.plan("c0.9.47-1")
        self.assertEqual(planned.tool, STAGING)
        self.assertEqual(planned.args["commit"], self.main)
        self.assertEqual(planned.args["environment"], "staging")
        gate = AutoModePermissionAdapter()
        self.assertEqual(gate.check(STAGING, planned.args).action, "allow")
        self.assertEqual(gate.check(PRODUCTION, {}).action, "defer")

    def test_production_tag_goes_on_the_commit_of_its_staging_tag(self) -> None:
        self.tools.run(self.tools.plan("c0.9.47-1"))
        planned = self.tools.plan("v0.9.47-1")
        self.assertEqual(planned.tool, PRODUCTION)
        self.assertEqual(planned.args["commit"], self.main)
        self.assertIn("c0.9.47-1", planned.summary)

    def test_what_cannot_be_released_is_refused(self) -> None:
        for tag, why in (("v0.9.47-1", "c0.9.47-1"), ("x0.9.47-1", "c<version>-<n>"), ("c0.9.47", "c<version>-<n>"),
                         ("c0.9.47-1;rm", "c<version>-<n>")):
            with self.subTest(tag=tag), self.assertRaises(ToolError) as caught:
                self.tools.plan(tag)
            self.assertIn(why, str(caught.exception))
        self.tools.run(self.tools.plan("c0.9.47-1"))
        with self.assertRaises(ToolError) as again:
            self.tools.plan("c0.9.47-1")
        self.assertIn("already exists", str(again.exception))


class RunTests(Fixture):
    def test_staging_push_then_deploy_health_and_pretest_come_back_as_an_event(self) -> None:
        said = self.tools.run(self.tools.plan("c0.9.47-1"))
        tags = self.remote_tags()
        self.assertEqual(tags["refs/tags/c0.9.47-1^{}"], self.main)
        self.assertNotIn("refs/tags/c0.9.47-1", git(self.checkout, "for-each-ref", "refs/tags"))
        self.assertIn("pushed c0.9.47-1", said)
        [watch] = self.started
        self.remote.runs = [{"databaseId": 7, "status": "completed", "conclusion": "success",
                             "url": "https://github.com/x/actions/runs/7", "headSha": self.main}]
        self.health["https://pre.example/health"] = 200
        watch()
        [event] = self.reported
        self.assertEqual(event.inbox_id, "proj:auradesk")
        self.assertEqual(event.payload["release"]["deploy"], "success")
        self.assertEqual(event.payload["release"]["health"], 200)
        self.assertEqual(event.payload["release"]["pretest"], "sent")
        [send] = [c for c in self.remote.calls if c[0] == "orca"]
        self.assertEqual(send[:6], ["orca", "orchestration", "send", "--to", "bot:探索式测试", "--chat"])
        body = send[send.index("--body") + 1]
        self.assertIn("proj:auradesk:pretest-c0.9.47-1", body)
        self.assertIn("http://127.0.0.1:8080/events", body)
        self.assertIn("https://pre.example", body)

    def test_a_failed_deploy_is_reported_and_no_test_is_asked_for(self) -> None:
        self.tools.run(self.tools.plan("c0.9.47-1"))
        self.remote.runs = [{"databaseId": 8, "status": "completed", "conclusion": "failure", "url": "u",
                             "headSha": self.main}]
        self.started[0]()
        [event] = self.reported
        self.assertEqual(event.payload["release"]["deploy"], "failure")
        self.assertEqual(event.payload["release"]["pretest"], "")
        self.assertFalse([c for c in self.remote.calls if c[0] == "orca"])

    def test_production_asks_for_no_test_and_a_deploy_that_never_finishes_times_out(self) -> None:
        self.tools.run(self.tools.plan("c0.9.47-1"))
        self.started.clear()
        self.tools.run(self.tools.plan("v0.9.47-1"))
        self.remote.runs = [{"databaseId": 9, "status": "in_progress", "conclusion": "", "url": "u",
                             "headSha": self.main}]
        self.started[0]()
        [event] = self.reported
        self.assertEqual(event.payload["release"]["environment"], "production")
        self.assertEqual(event.payload["release"]["deploy"], "timed_out")
        self.assertFalse([c for c in self.remote.calls if c[0] == "orca"])


class _Caps:
    def __init__(self) -> None:
        self.permissions = AutoModePermissionAdapter()


class StewardTests(Fixture):
    def steward(self) -> StewardTools:
        return StewardTools(caps=_Caps(), checkout=self.checkout, inbox_id="proj:auradesk", sessions=None,  # type: ignore[arg-type]
                            events=None, in_project=lambda _i: True, release=self.tools)  # type: ignore[arg-type]

    def test_staging_goes_ahead_and_production_waits_for_a_person(self) -> None:
        tools = self.steward()
        self.assertIn("release_tag", [t["name"] for t in tools.offered()])
        said, failed = asyncio.run(tools.call("release_tag", {"tag": "c0.9.47-1"}))
        self.assertFalse(failed, said)
        self.assertIn("refs/tags/c0.9.47-1", self.remote_tags())
        said, failed = asyncio.run(tools.call("release_tag", {"tag": "v0.9.47-1"}))
        self.assertFalse(failed, said)
        self.assertIn("Held for a person's approval", said)
        self.assertNotIn("refs/tags/v0.9.47-1", self.remote_tags())
        [held] = tools.deferred
        self.assertEqual(held["kind"], HELD_RELEASE)
        self.assertTrue(tools.run_held(held, approved=False).startswith("declined"))
        self.assertNotIn("refs/tags/v0.9.47-1", self.remote_tags())
        made = tools.run_held(held, approved=True)
        self.assertTrue(made.startswith("approved and made"), made)
        self.assertIn("refs/tags/v0.9.47-1", self.remote_tags())

    def test_without_release_tools_the_tool_is_not_offered(self) -> None:
        tools = StewardTools(caps=_Caps(), checkout=self.checkout, inbox_id="proj:x", sessions=None,  # type: ignore[arg-type]
                             events=None, in_project=lambda _i: True)  # type: ignore[arg-type]
        self.assertNotIn("release_tag", [t["name"] for t in tools.offered()])
        _said, failed = asyncio.run(tools.call("release_tag", {"tag": "c0.9.47-1"}))
        self.assertTrue(failed)


if __name__ == "__main__":
    unittest.main()
