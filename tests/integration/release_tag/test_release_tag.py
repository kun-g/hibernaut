from __future__ import annotations

import asyncio
import dataclasses
import json
import subprocess
import tempfile
import unittest
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from agent_runtime.adapters.executor_cli.steward_git import ToolError
from agent_runtime.adapters.executor_cli.steward_tools import HELD_RELEASE, PlannedCall, ReleaseApproval, StewardTools
from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.app.release_tools import PRODUCTION, STAGING, ReleaseConfig, ReleaseTagTools, parse_release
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


class Fixture(unittest.TestCase):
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


class PlanTests(Fixture):
    def test_without_a_version_file_a_tag_keeps_the_numbered_format(self) -> None:
        tools = self.make(repo="other/auradesk")
        with self.assertRaises(ToolError):
            tools.plan("c0.9.54")
        self.assertIn("pushed", tools.run(tools.plan("c1.2.3-4")))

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
        for tag, why in (("v0.9.47-1", "c0.9.47-1"), ("x0.9.47-1", "c<version>-<n>"),
                         ("c00.9.47", "c<version>-<n>"), ("c0.9.47-1;rm", "c<version>-<n>")):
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
        [ask, event] = self.reported
        self.assertEqual(event.inbox_id, "proj:auradesk")
        self.assertEqual(event.payload["release"]["deploy"], "success")
        self.assertEqual(event.payload["release"]["health"], 200)
        self.assertEqual(event.payload["release"]["pretest"], "sent")
        self.assertIn("sys:exploratory-testing", event.payload["text"])
        self.assertIn("proj:auradesk:pretest-c0.9.47-1", event.payload["text"])
        # The tester is a role of this Hibernaut: the request is an event in its inbox, no Orca bot is asked.
        self.assertFalse([c for c in self.remote.calls if c[0] == "orca"])
        self.assertEqual(ask.inbox_id, "sys:exploratory-testing")
        self.assertEqual((ask.source, ask.external_id), ("release", f"pretest-c0.9.47-1@{self.main}"))
        test = ask.payload["test"]
        self.assertEqual(test, {
            "project": "auradesk", "repo": "LambdaTheory/auradesk", "tag": "c0.9.47-1", "commit": self.main,
            "environment": "staging", "site": "https://pre.example", "health_url": "https://pre.example/health",
            "report_inbox": "proj:auradesk:pretest-c0.9.47-1", "events_url": "http://127.0.0.1:8080/events",
        })
        self.assertIn("https://pre.example", ask.payload["text"])
        self.assertIn("proj:auradesk:pretest-c0.9.47-1", ask.payload["text"])

    def test_without_a_pretest_inbox_nobody_is_asked(self) -> None:
        tools = self.make(ReleaseConfig(staging_health_url="https://pre.example/health",
                                        production_health_url="https://pro.example/health", poll_seconds=1))
        tools.run(tools.plan("c0.9.47-1"))
        self.remote.runs = [{"databaseId": 7, "status": "completed", "conclusion": "success", "url": "u",
                             "headSha": self.main}]
        self.health["https://pre.example/health"] = 200
        self.started[0]()
        [event] = self.reported
        self.assertEqual(event.payload["release"]["pretest"], "")
        self.assertNotIn("pre-release test", event.payload["text"])

    def test_a_config_with_only_pretest_bot_hands_the_test_to_the_orca_bot_as_before(self) -> None:
        with self.assertLogs("agent_runtime.app.release_tools", "WARNING") as logs:
            legacy = parse_release("projects.auradesk.release", {
                "staging_health_url": "https://pre.example/health",
                "production_health_url": "https://pro.example/health", "pretest_bot": "bot:探索式测试"})
        self.assertIn("pretest_inbox", "\n".join(logs.output))
        tools = self.make(dataclasses.replace(legacy, poll_seconds=1))
        tools.run(tools.plan("c0.9.47-1"))
        self.remote.runs = [{"databaseId": 7, "status": "completed", "conclusion": "success", "url": "u",
                             "headSha": self.main}]
        self.health["https://pre.example/health"] = 200
        self.started[0]()
        [event] = self.reported
        self.assertEqual(event.payload["release"]["pretest"], "sent")
        self.assertIn("pre-release test by bot:探索式测试: sent; its report comes to proj:auradesk:pretest-c0.9.47-1",
                      event.payload["text"])
        [send] = [c for c in self.remote.calls if c[0] == "orca"]
        self.assertEqual(send[:6], ["orca", "orchestration", "send", "--to", "bot:探索式测试", "--chat"])
        body = send[send.index("--body") + 1]
        self.assertIn("proj:auradesk:pretest-c0.9.47-1", body)
        self.assertIn("http://127.0.0.1:8080/events", body)
        self.assertIn("https://pre.example", body)

    def test_with_both_set_pretest_inbox_wins_and_the_bot_is_not_asked(self) -> None:
        tools = self.make(dataclasses.replace(self.config, pretest_bot="bot:探索式测试"))
        tools.run(tools.plan("c0.9.47-1"))
        self.remote.runs = [{"databaseId": 7, "status": "completed", "conclusion": "success", "url": "u",
                             "headSha": self.main}]
        self.health["https://pre.example/health"] = 200
        self.started[0]()
        [ask, event] = self.reported
        self.assertEqual(ask.inbox_id, "sys:exploratory-testing")
        self.assertEqual(event.payload["release"]["pretest"], "sent")
        self.assertFalse([c for c in self.remote.calls if c[0] == "orca"])

    def test_a_request_that_cannot_be_queued_is_reported_not_raised(self) -> None:
        def refuse(event: Event) -> None:
            if event.inbox_id == "sys:exploratory-testing":
                raise ValueError("inbox store is closed")
            self.reported.append(event)

        tools = ReleaseTagTools(
            project="auradesk", repo="LambdaTheory/auradesk", checkout=str(self.checkout), inbox_id="proj:auradesk",
            config=self.config, events_url="http://127.0.0.1:8080/events", run=self.remote,
            fetch_status=lambda url: self.health.get(url, 503), report=refuse,
            start=self.started.append, sleep=self.wait, clock=lambda: self.now,
        )
        tools.run(tools.plan("c0.9.47-1"))
        self.remote.runs = [{"databaseId": 7, "status": "completed", "conclusion": "success", "url": "u",
                             "headSha": self.main}]
        self.health["https://pre.example/health"] = 200
        self.started[0]()
        [event] = self.reported
        self.assertTrue(event.payload["release"]["pretest"].startswith("not sent"))
        self.assertIn("inbox store is closed", event.payload["text"])

    def test_a_failed_deploy_is_reported_and_no_test_is_asked_for(self) -> None:
        self.tools.run(self.tools.plan("c0.9.47-1"))
        self.remote.runs = [{"databaseId": 8, "status": "completed", "conclusion": "failure", "url": "u",
                             "headSha": self.main}]
        self.started[0]()
        [event] = self.reported
        self.assertEqual(event.payload["release"]["deploy"], "failure")
        self.assertEqual(event.payload["release"]["pretest"], "")

    def test_production_asks_for_no_test_and_a_deploy_that_never_finishes_times_out(self) -> None:
        self.tools.run(self.tools.plan("c0.9.47-1"))
        self.started.clear()
        self.tools.run(self.tools.plan("v0.9.47-1"), ReleaseApproval(KUN, "v0.9.47-1", self.main))
        self.remote.runs = [{"databaseId": 9, "status": "in_progress", "conclusion": "", "url": "u",
                             "headSha": self.main}]
        self.started[0]()
        [event] = self.reported
        self.assertEqual(event.payload["release"]["environment"], "production")
        self.assertEqual(event.payload["release"]["deploy"], "timed_out")
        self.assertEqual(event.payload["release"]["pretest"], "")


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
        self.assertEqual(held["commit"], self.main)
        made = tools.run_held(held, approved=True, decided_by=KUN)
        self.assertTrue(made.startswith("approved and made"), made)
        self.assertIn("refs/tags/v0.9.47-1", self.remote_tags())

    def test_with_a_version_file_a_tag_goes_out_only_on_a_commit_of_that_version(self) -> None:
        # Checked before the push: a tag on the remote cannot be taken back, and its number cannot be used again.
        self.tools = self.make(dataclasses.replace(self.config, version_file="backend/internal/version/version.go"))
        tools = self.steward()
        async def request(tag: str) -> tuple[str, bool]:
            return await tools.call("release_tag", {"tag": tag})

        # main says var Version = "v0.9.47": neither the bare version nor the numbered format matches it.
        for tag in ("c0.9.47", "c0.9.47-1"):
            with self.subTest(tag=tag):
                self.assertTrue(asyncio.run(request(tag))[1])
                self.assertNotIn(f"refs/tags/{tag}", self.remote_tags())
        seed = self.dir / "seed"
        self.version_file.write_text('package version\nconst Version = "0.9.54"\n')
        git(seed, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-qam", "switch version scheme")
        git(seed, "push", "-q", "origin", "HEAD:main")
        current = git(seed, "rev-parse", "HEAD")
        for tag in ("c0.9.54-1", "c0.9.55", "v0.9.54", "c0.09.54", "c０.9.54", "c0.9.54\n"):
            with self.subTest(tag=tag):
                self.assertTrue(asyncio.run(request(tag))[1])
                self.assertNotIn(f"refs/tags/{tag}", self.remote_tags())
        self.assertFalse(asyncio.run(request("c0.9.54"))[1])
        self.assertFalse(asyncio.run(request("v0.9.54"))[1])
        pending = tools.deferred[-1]
        tools.run_held(pending, approved=True, decided_by="ou_other")
        self.assertNotIn("refs/tags/v0.9.54", self.remote_tags())
        self.assertTrue(tools.run_held(pending, approved=True, decided_by=KUN).startswith("approved and made"))
        for prefix in ("c", "v"):
            self.assertEqual(self.remote_tags()[f"refs/tags/{prefix}0.9.54^{{}}"], current)

    def test_a_python_version_file_is_read_the_same_way(self) -> None:
        seed = self.dir / "seed"
        (seed / "pkg").mkdir()
        (seed / "pkg/__init__.py").write_text('"""pkg"""\n__version__ = "1.2.3"\n')
        git(seed, "add", ".")
        git(seed, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-qm", "python package")
        git(seed, "push", "-q", "origin", "HEAD:main")
        tools = self.make(dataclasses.replace(self.config, version_file="pkg/__init__.py"))
        with self.assertRaisesRegex(ToolError, r"does not match the product version '1\.2\.3'"):
            tools.run(tools.plan("c1.2.4"))
        self.assertNotIn("refs/tags/c1.2.4", self.remote_tags())
        self.assertIn("pushed", tools.run(tools.plan("c1.2.3")))

    def test_an_old_version_in_a_comment_is_not_read_and_two_versions_get_no_tag(self) -> None:
        seed = self.dir / "seed"
        tools = self.make(dataclasses.replace(self.config, version_file="backend/internal/version/version.go"))
        self.version_file.write_text('package version\n// was: Version = "0.9.53"\nconst Version = "0.9.54"\n')
        git(seed, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-qam", "comment above")
        git(seed, "push", "-q", "origin", "HEAD:main")
        with self.assertRaisesRegex(ToolError, "does not match the product version '0.9.54'"):
            tools.run(tools.plan("c0.9.53"))
        self.version_file.write_text('package version\nconst Version = "0.9.54"\nvar Version = "0.9.55"\n')
        git(seed, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-qam", "two")
        git(seed, "push", "-q", "origin", "HEAD:main")
        with self.assertRaisesRegex(ToolError, "more than one version: 0.9.54, 0.9.55"):
            tools.run(tools.plan("c0.9.54"))
        self.assertFalse({"refs/tags/c0.9.53", "refs/tags/c0.9.54"} & set(self.remote_tags()))

    def test_a_commit_without_the_version_line_gets_no_tag(self) -> None:
        tools = self.make(dataclasses.replace(self.config, version_file="no/such/file.go"))
        with self.assertRaisesRegex(ToolError, "no/such/file.go at [0-9a-f]+ has no version declaration"):
            tools.run(tools.plan("c0.9.47"))
        self.assertNotIn("refs/tags/c0.9.47", self.remote_tags())

    def test_without_release_tools_the_tool_is_not_offered(self) -> None:
        tools = StewardTools(caps=_Caps(), checkout=self.checkout, inbox_id="proj:x", sessions=None,  # type: ignore[arg-type]
                             events=None, in_project=lambda _i: True)  # type: ignore[arg-type]
        self.assertNotIn("release_tag", [t["name"] for t in tools.offered()])
        _said, failed = asyncio.run(tools.call("release_tag", {"tag": "c0.9.47-1"}))
        self.assertTrue(failed)


class ProductionLockTests(Fixture):
    # A production tag goes out only on an approval by a listed person, for that very tag and commit.
    def setUp(self) -> None:
        super().setUp()
        self.tools.run(self.tools.plan("c0.9.47-1"))
        self.planned = self.tools.plan("v0.9.47-1")

    def refused(self, call: PlannedCall, approval: ReleaseApproval | None) -> str:
        with self.assertRaises(ToolError) as caught:
            self.tools.run(call, approval)
        self.assertFalse([t for t in self.remote_tags() if t.lower().startswith("refs/tags/v")])
        return str(caught.exception)

    def test_no_approval_or_the_wrong_one_pushes_nothing(self) -> None:
        self.assertIn("approval", self.refused(self.planned, None))
        self.assertIn("ou_someone", self.refused(self.planned, ReleaseApproval("ou_someone", "v0.9.47-1", self.main)))
        self.assertIn("approval", self.refused(self.planned, ReleaseApproval("", "v0.9.47-1", self.main)))
        self.assertIn("v0.9.47-2", self.refused(self.planned, ReleaseApproval(KUN, "v0.9.47-2", self.main)))
        self.assertIn("0" * 12, self.refused(self.planned, ReleaseApproval(KUN, "v0.9.47-1", "0" * 40)))
        self.tools.run(self.planned, ReleaseApproval(KUN, "v0.9.47-1", self.main))
        self.assertIn("refs/tags/v0.9.47-1", self.remote_tags())

    def test_no_approvers_configured_means_no_production_release(self) -> None:
        tools = self.make(ReleaseConfig(staging_health_url="https://pre.example/health",
                                        production_health_url="https://pro.example/health"))
        with self.assertRaises(ToolError) as caught:
            tools.run(self.planned, ReleaseApproval(KUN, "v0.9.47-1", self.main))
        self.assertIn("production_approvers", str(caught.exception))

    def test_a_call_cannot_pass_a_production_tag_off_as_staging(self) -> None:
        for tag in ("v0.9.47-1", "V0.9.47-1", "refs/tags/v0.9.47-1", "REFS/TAGS/V0.9.47-1", " v0.9.47-1",
                    "v0.9.47-1\n", "refs/tags/refs/tags/v0.9.47-1"):
            with self.subTest(tag=tag):
                forged = PlannedCall(tool=STAGING, args={"tag": tag, "commit": self.main, "environment": "staging"},
                                     summary="")
                self.refused(forged, None)

    def test_every_spelling_of_a_production_tag_is_refused_at_planning(self) -> None:
        for tag in ("V0.9.47-1", "refs/tags/v0.9.47-1", "Refs/Tags/v0.9.47-1", "refs/tags/V0.9.47-1", "v0.9.47-1 ",
                    "\tv0.9.47-1", "C0.9.47-1", "refs/tags/c0.9.47-1", "refs/heads/v0.9.47-1", "v0.9.47-1^{}"):
            with self.subTest(tag=tag), self.assertRaises(ToolError):
                self.tools.plan(tag)

    def test_a_steward_held_tag_needs_the_listed_person_and_the_same_commit(self) -> None:
        tools = StewardTools(caps=_Caps(), checkout=self.checkout, inbox_id="proj:auradesk", sessions=None,  # type: ignore[arg-type]
                             events=None, in_project=lambda _i: True, release=self.tools)  # type: ignore[arg-type]
        asyncio.run(tools.call("release_tag", {"tag": "v0.9.47-1"}))
        [held] = tools.deferred
        for who in (None, "ou_someone"):
            said = tools.run_held(held, approved=True, decided_by=who)
            self.assertTrue(said.startswith("approved, but it failed"), said)
        self.assertNotIn("refs/tags/v0.9.47-1", self.remote_tags())
        # The staging tag moved after the request was approved: what was approved is not what would go out.
        seed = self.dir / "seed"
        (seed / "a.txt").write_text("two\n")
        git(seed, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-q", "-am", "two")
        git(seed, "push", "-q", "origin", "HEAD:main")
        git(seed, "push", "-q", "origin", ":refs/tags/c0.9.47-1")
        git(seed, "tag", "c0.9.47-1")
        git(seed, "push", "-q", "origin", "refs/tags/c0.9.47-1")
        said = tools.run_held(held, approved=True, decided_by=KUN)
        self.assertTrue(said.startswith("refused"), said)
        self.assertNotIn("refs/tags/v0.9.47-1", self.remote_tags())

    def test_a_gate_that_lets_production_through_still_pushes_nothing(self) -> None:
        class Allow:
            def check(self, _tool: str, _args: dict[str, Any]) -> Any:
                return type("D", (), {"action": "allow", "reason": ""})()

        caps = _Caps()
        caps.permissions = Allow()  # type: ignore[assignment]
        tools = StewardTools(caps=caps, checkout=self.checkout, inbox_id="proj:auradesk", sessions=None,  # type: ignore[arg-type]
                             events=None, in_project=lambda _i: True, release=self.tools)  # type: ignore[arg-type]
        said, failed = asyncio.run(tools.call("release_tag", {"tag": "v0.9.47-1"}))
        self.assertTrue(failed, said)
        self.assertNotIn("refs/tags/v0.9.47-1", self.remote_tags())


if __name__ == "__main__":
    unittest.main()
