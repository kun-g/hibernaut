# The permission table: per project and per role, which tools run at once, go to the Steward first, or wait for a
# person; the code's defaults hold where a table says nothing.
from __future__ import annotations

import asyncio
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.app.config import HibernautConfig, parse_config
from agent_runtime.app.main import build_daemon_from_config, permission_scope
from agent_runtime.core.models import Event, PermissionDecision, SessionRef, Silent
from agent_runtime.core.ports import RunCapabilities
from agent_runtime.engine.worker import AgentWorker
from tests.support.fakes import (
    InMemoryInbox,
    InMemoryLock,
    InMemoryMemoryStore,
    InMemoryOutbox,
    InMemoryPermission,
    InMemorySessionStore,
    InMemoryTimerStore,
)
from tests.support.runner_composition import INBOX, raw_config

ROLES = {"sde": {"role": "sde"}, "steward": {"role": "steward"}, "code-reviewer": {"role": "code-reviewer"}}


def config(permissions: dict[str, Any] | None = None, **project: Any) -> HibernautConfig:
    demo: dict[str, Any] = {"repo": "o/demo", "checkout": "/tmp", "inbox_id": ["proj:demo", "proj:demo:.+"], **project}
    if permissions is not None:
        demo["permissions"] = permissions
    return parse_config({"executors": ROLES, "projects": {
        "demo": demo, "other": {"repo": "o/other", "checkout": "/tmp", "inbox_id": "proj:other"},
    }})


def decided(decision: PermissionDecision) -> str:
    # The tier as a Run sees it: allow, steward, person or block.
    return decision.ask if decision.action == "defer" else decision.action


def tiers(cfg: HibernautConfig, inbox: str, agent: str | None, tools: Sequence[str]) -> dict[str, str]:
    gate = permission_scope(cfg)(inbox, agent)
    return {tool: decided(gate.check(tool, {})) for tool in tools}


def test_without_a_table_the_five_kinds_go_to_a_person_and_the_rest_runs() -> None:
    gate = permission_scope(config())("proj:demo", "sde")
    # Spending, outbound, deleting, irreversible, and a business judgment (a memory proposal taking effect).
    for tool in ("transfer_funds", "send_email", "deploy_production", "release.production", "delete_resource",
                 "memory_approve_proposal"):
        assert decided(gate.check(tool, {})) == "person", tool
    for tool in sorted(AutoModePermissionAdapter.DEFAULT_ALLOW_TOOLS):
        assert decided(gate.check(tool, {})) == "allow", tool
    # A tool the gate does not know cannot be judged undoable.
    assert decided(gate.check("Bash", {})) == "person"
    assert decided(gate.check("exec_shell_raw", {})) == "block"


def test_a_project_table_puts_actions_in_each_of_the_three_tiers_over_the_defaults() -> None:
    cfg = config({"allow": ["Bash"], "steward": ["Edit", "dokploy.admin"], "person": ["delivery.merge"]})
    assert tiers(cfg, "proj:demo:sde", None, ["Bash", "Edit", "dokploy.admin", "delivery.merge", "delivery.open_pr",
                                              "delete_resource"]) == {
        "Bash": "allow", "Edit": "steward", "dokploy.admin": "steward",
        # delivery.merge is allowed by default; the project asks a person.
        "delivery.merge": "person",
        # Left out: the defaults.
        "delivery.open_pr": "allow", "delete_resource": "person",
    }
    decision = permission_scope(cfg)("proj:demo", None).check("Edit", {})
    assert (decision.action, decision.ask) == ("defer", "steward")
    # Arguments are still screened whatever the tier.
    assert permission_scope(cfg)("proj:demo", None).check("Bash", {"command": "rm -rf /"}).action == "block"


def test_a_role_table_overrides_its_project_table_for_that_role_only() -> None:
    cfg = config({"steward": ["Bash"], "roles": {"sde": {"allow": ["Bash"], "person": ["delivery.open_pr"]},
                                                 "coder-reviewer": {"block": ["Bash"]}}})
    tools = ["Bash", "delivery.open_pr"]
    assert tiers(cfg, "proj:demo:x", "sde", tools) == {"Bash": "allow", "delivery.open_pr": "person"}
    assert tiers(cfg, "proj:demo:x", "code-reviewer", tools) == {"Bash": "block", "delivery.open_pr": "allow"}
    # A role without its own table, and a Run of no agent, get the project's table.
    assert tiers(cfg, "proj:demo:x", "steward", tools) == {"Bash": "steward", "delivery.open_pr": "allow"}
    assert tiers(cfg, "proj:demo:x", None, tools) == {"Bash": "steward", "delivery.open_pr": "allow"}
    # Another project, and an inbox of no project, keep the defaults.
    assert tiers(cfg, "proj:other", "sde", tools) == {"Bash": "person", "delivery.open_pr": "allow"}
    assert tiers(cfg, "user:main", "sde", tools) == {"Bash": "person", "delivery.open_pr": "allow"}


@pytest.mark.parametrize(("permissions", "message"), [
    ({"allow": ["exec_shell_raw"]}, "exec_shell_raw is blocked for every project"),
    ({"roles": {"sde": {"steward": ["dump_env_secrets"]}}}, r"roles\.sde: dump_env_secrets is blocked"),
    ({"allow": ["Bash"], "person": ["Bash"]}, "'Bash' is in both allow and person"),
    ({"ask": ["Bash"]}, "unknown keys: ask"),
    ({"roles": {"ops": {"allow": ["Bash"]}}}, "unknown keys: ops"),
    ({"roles": {"coder-reviewer": {}, "code-reviewer": {}}}, "names role 'code-reviewer' twice"),
    ({"allow": "Bash"}, r"permissions\.allow must be an array of tool names"),
    # Their callers only run or refuse them: a wait would never be answered.
    ({"person": ["memory_read"]}, "memory_read can only be allowed or blocked"),
    ({"roles": {"sde": {"steward": ["coder_reviewer.launch"]}}}, "code_reviewer.launch can only be allowed or blocked"),
])
def test_a_table_that_cannot_hold_is_refused_at_load(permissions: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        config(permissions)


def test_a_table_cannot_lift_what_the_runner_section_blocks(tmp_path: Path) -> None:
    raw = raw_config(tmp_path, {"enabled": True, "allow_tools": ["Bash"], "block_tools": ["WebFetch"]})
    raw["projects"]["hibernaut"]["permissions"] = {"allow": ["WebFetch"]}
    with pytest.raises(ValueError, match="WebFetch is blocked for every project"):
        parse_config(raw)
    # Under its old name too.
    raw["runner"]["block_tools"] = ["coder_reviewer.launch"]
    raw["projects"]["hibernaut"]["permissions"] = {"allow": ["code_reviewer.launch"]}
    with pytest.raises(ValueError, match=r"code_reviewer\.launch is blocked for every project"):
        parse_config(raw)


class _Recorder:
    def __init__(self, agent: str) -> None:
        self.agent = agent
        self.seen: list[str] = []

    @property
    def executor_id(self) -> str:
        return self.agent

    async def execute(self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities) -> Silent:
        self.seen.append(decided(caps.permissions.check("Bash", {})))
        return Silent()


def test_each_agent_runs_with_the_gate_of_its_role() -> None:
    cfg = config({"steward": ["Bash"], "roles": {"sde": {"allow": ["Bash"]}}})
    gate = permission_scope(cfg)
    sde, steward = _Recorder("sde"), _Recorder("steward")
    inbox = InMemoryInbox()
    worker = AgentWorker(worker_id="w", inbox=inbox, timers=InMemoryTimerStore(), memory=InMemoryMemoryStore(),
                         permissions=gate("proj:demo", None), agent_permissions=lambda a: gate("proj:demo", a),
                         outbox=InMemoryOutbox(), executors={"sde": sde, "steward": steward}, lock=InMemoryLock(),
                         sessions=InMemorySessionStore(), project_default_executor="steward")
    for n, agent in enumerate(("sde", "steward")):
        inbox.append(Event(inbox_id="proj:demo", source="test", external_id=f"e{n}", correlation_key=f"task:{n}",
                           payload={"text": "go", "agent_id": agent}))
        asyncio.run(worker.process_inbox("proj:demo"))
    assert (sde.seen, steward.seen) == (["allow"], ["steward"])
    # Without a role gate every agent runs with the one gate it was given.
    plain = AgentWorker(worker_id="w", inbox=InMemoryInbox(), timers=InMemoryTimerStore(),
                        memory=InMemoryMemoryStore(), permissions=InMemoryPermission(), outbox=InMemoryOutbox(),
                        executors={"sde": sde}, lock=InMemoryLock(), sessions=InMemorySessionStore())
    assert plain._gate("sde") is plain._permissions  # pyright: ignore[reportPrivateUsage]


def test_the_composition_root_gives_workers_their_project_and_role_gates(tmp_path: Path) -> None:
    raw = raw_config(tmp_path, None)
    raw["executors"]["sde"] = {"role": "sde", "review": False}
    raw["projects"]["hibernaut"]["permissions"] = {"person": ["delivery.merge"],
                                                   "roles": {"sde": {"steward": ["delivery.open_pr"]}}}
    daemon = build_daemon_from_config(parse_config(raw))
    try:
        worker = daemon.pool._worker_factory(INBOX, "w")  # type: ignore[attr-defined]
        assert decided(worker._permissions.check("delivery.merge", {})) == "person"
        assert decided(worker._permissions.check("delivery.open_pr", {})) == "allow"
        assert decided(worker._gate("sde").check("delivery.open_pr", {})) == "steward"
        assert decided(worker._gate("claude").check("delivery.open_pr", {})) == "allow"
    finally:
        daemon.close()
