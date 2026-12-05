# The generic role executor runs a role written as data: the launch passes the role's permission tool, one turn runs in
# the project checkout with the role's instructions and tools, and the program holds the report to its schema and
# the checkout unchanged.
from __future__ import annotations

import asyncio
import json
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.executor_cli.role_executor import RoleExecutor
from agent_runtime.app.config import HibernautConfig, parse_config
from agent_runtime.app.main import permission_scope
from agent_runtime.core.models import Emit, Event, SessionRef, Suspend
from agent_runtime.core.ports import PermissionPort
from tests.support.role_as_data import ALLOW, GOOD, REPORT, executor, raw


@dataclass
class Caps:
    permissions: PermissionPort

    def is_interrupted(self) -> bool:
        return False


@dataclass
class Setup:
    root: Path
    checkout: Path
    log: Path

    def config(self, permissions: dict[str, Any] | None = ALLOW) -> HibernautConfig:
        return parse_config(raw(self.root, self.checkout, permissions=permissions), base_dir=self.root)


@pytest.fixture
def setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Setup:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    for args in (("init", "-q", "-b", "main"), ("add", "-A"),
                 ("-c", "user.email=t@example.invalid", "-c", "user.name=t", "commit", "-qm", "base")):
        if args[0] == "add":
            (checkout / "README.md").write_text("demo\n")
        subprocess.run(["git", *args], cwd=checkout, check=True, capture_output=True)
    log = tmp_path / "calls.jsonl"
    monkeypatch.setenv("FAKE_ROLE_LOG", str(log))
    monkeypatch.setenv("FAKE_ROLE_OUTPUT", json.dumps(GOOD))
    return Setup(tmp_path, checkout, log)


def event(text: str = "check the README", **payload: Any) -> Event:
    return Event(inbox_id="proj:demo", source="test", external_id=text, payload={"text": text, **payload})


def run(cfg: HibernautConfig, events: list[Event], session: SessionRef | None = None) -> Any:
    ex = executor(cfg, "tester-1")
    assert isinstance(ex, RoleExecutor)
    caps = Caps(permission_scope(cfg)("proj:demo", "tester-1"))
    return asyncio.run(ex.execute(events, session, caps))  # pyright: ignore[reportArgumentType]


def calls(log: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


def test_a_role_written_as_data_runs_with_its_instructions_tools_and_report(setup: Setup) -> None:
    out = run(setup.config(), [event()])
    assert isinstance(out, Emit) and out.status == "done"
    assert json.loads(out.messages[0].split("\n", 1)[1]) == GOOD
    (call,) = calls(setup.log)
    argv = call["argv"]
    assert Path(call["cwd"]).resolve() == setup.checkout.resolve()
    assert argv[argv.index("--allowedTools") + 1] == "Read,Grep,Glob"
    # The session has exactly these built-in tools and no MCP server Hibernaut did not pass.
    assert argv[argv.index("--tools") + 1] == "Read,Grep,Glob" and "--strict-mcp-config" in argv
    assert set(argv[argv.index("--disallowedTools") + 1].split(",")) >= {"Edit", "Write", "MultiEdit",
                                                                          "NotebookEdit", "Agent", "Task"}
    assert json.loads(argv[argv.index("--json-schema") + 1]) == REPORT
    system = argv[argv.index("--append-system-prompt") + 1]
    assert "You are tester" in system and "Read the README and judge it." in system
    assert "check the README" in call["prompt"]


def test_a_launch_the_table_leaves_to_a_person_waits_and_an_approval_runs_it_once(setup: Setup) -> None:
    cfg = setup.config(None)
    waiting = run(cfg, [event()])
    assert isinstance(waiting, Suspend) and calls(setup.log) == []
    session = SessionRef(session_id=waiting.session_id or "s", inbox_id="proj:demo", executor_id="tester-1",
                         checkpoint=waiting.session_checkpoint, pending_request_id=waiting.request_id)
    still = run(cfg, [event("more context")], session)
    assert isinstance(still, Suspend) and still.request_id == waiting.request_id
    approved = run(cfg, [event("ok", approval_request_id=waiting.request_id, approved=True)], session)
    assert isinstance(approved, Emit) and approved.status == "done"
    assert "check the README" in calls(setup.log)[0]["prompt"]
    declined = run(cfg, [event("no", approval_request_id=waiting.request_id, approved=False)], session)
    assert isinstance(declined, Emit) and declined.status == "stopped" and len(calls(setup.log)) == 1
    # A block in the role's table refuses the launch; an earlier approval does not lift it.
    blocked = setup.config({"roles": {"tester": {"block": ["tester.launch"]}}})
    refused = run(blocked, [event("ok", approval_request_id=waiting.request_id, approved=True)], session)
    assert isinstance(refused, Emit) and refused.status == "refused" and len(calls(setup.log)) == 1


def test_a_report_off_its_schema_or_a_changed_checkout_is_no_result(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_ROLE_OUTPUT", json.dumps({"verdict": "maybe", "findings": []}))
    bad = run(setup.config(), [event()])
    assert isinstance(bad, Emit) and bad.status == "failed" and "schema" in bad.messages[0]
    monkeypatch.setenv("FAKE_ROLE_OUTPUT", json.dumps(GOOD))
    monkeypatch.setenv("FAKE_ROLE_WRITE", str(setup.checkout / "new.txt"))
    wrote = run(setup.config(), [event()])
    assert isinstance(wrote, Emit) and wrote.status == "failed" and "changed during the run" in wrote.messages[0]


def test_what_arrives_while_a_launch_waits_goes_into_the_launch(setup: Setup) -> None:
    cfg = setup.config(None)
    waiting = run(cfg, [event()])
    assert isinstance(waiting, Suspend)
    session = SessionRef(session_id=waiting.session_id or "s", inbox_id="proj:demo", executor_id="tester-1",
                         checkpoint=waiting.session_checkpoint, pending_request_id=waiting.request_id)
    still = run(cfg, [event("also the LICENSE")], session)
    assert isinstance(still, Suspend) and still.request_id == waiting.request_id
    session = SessionRef(session_id=session.session_id, inbox_id="proj:demo", executor_id="tester-1",
                         checkpoint=still.session_checkpoint, pending_request_id=still.request_id)
    approved = run(cfg, [event("ok", approval_request_id=waiting.request_id, approved=True)], session)
    assert isinstance(approved, Emit) and approved.status == "done"
    prompt = calls(setup.log)[0]["prompt"]
    assert "check the README" in prompt and "also the LICENSE" in prompt
    # A launch that differs from the one approved (here another tool list) waits again.
    changed = raw(setup.root, setup.checkout)
    changed["roles"]["tester"]["tools"] = ["Read"]
    again = run(parse_config(changed, base_dir=setup.root),
                [event("ok", approval_request_id=waiting.request_id, approved=True)], session)
    assert isinstance(again, Suspend) and len(calls(setup.log)) == 1


def test_a_tool_the_table_blocks_for_the_role_is_refused_to_the_agent(setup: Setup) -> None:
    out = run(setup.config({"roles": {"tester": {"allow": ["tester.launch", "Read", "Grep"], "block": ["Glob"]}}}),
              [event()])
    assert isinstance(out, Emit) and out.status == "done"
    argv = calls(setup.log)[0]["argv"]
    assert argv[argv.index("--allowedTools") + 1] == "Read,Grep" == argv[argv.index("--tools") + 1]
    assert "Glob" in argv[argv.index("--disallowedTools") + 1].split(",")


def test_a_tool_the_table_leaves_to_a_person_makes_the_launch_wait(setup: Setup) -> None:
    out = run(setup.config({"roles": {"tester": {"allow": ["tester.launch", "Read", "Grep"], "person": ["Glob"]}}}),
              [event()])
    assert isinstance(out, Suspend) and "Glob" in out.prompt and calls(setup.log) == []


def test_an_approval_is_for_the_tiers_it_was_asked_under(setup: Setup) -> None:
    # Asked with Glob blocked (withheld); the table then leaves Glob to a person: the approval does not cover it.
    asked = setup.config({"roles": {"tester": {"allow": ["Read", "Grep"], "block": ["Glob"]}}})
    waiting = run(asked, [event()])
    assert isinstance(waiting, Suspend)
    session = SessionRef(session_id=waiting.session_id or "s", inbox_id="proj:demo", executor_id="tester-1",
                         checkpoint=waiting.session_checkpoint, pending_request_id=waiting.request_id)
    later = setup.config({"roles": {"tester": {"allow": ["Read", "Grep"], "person": ["Glob"]}}})
    again = run(later, [event("ok", approval_request_id=waiting.request_id, approved=True)], session)
    assert isinstance(again, Suspend) and calls(setup.log) == []


def test_staging_an_existing_edit_is_a_changed_checkout(setup: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    (setup.checkout / "README.md").write_text("edited before the run\n")
    monkeypatch.setenv("FAKE_ROLE_STAGE", "1")
    out = run(setup.config(), [event()])
    assert isinstance(out, Emit) and out.status == "failed" and "changed during the run" in out.messages[0]
