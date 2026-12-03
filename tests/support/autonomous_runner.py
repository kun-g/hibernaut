from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from agent_runtime.core.models import (
    DeliveryOutcome,
    Emit,
    Event,
    PermissionDecision,
    RunOutcome,
    SessionRef,
    Suspend,
)
from agent_runtime.core.ports import PermissionPort, RunCapabilities


class FakePermissions:
    def __init__(self, rules: dict[str, PermissionDecision]) -> None:
        self.rules = dict(rules)
        self.checked: list[tuple[str, dict[str, Any]]] = []

    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        self.checked.append((tool_name, dict(args)))
        return self.rules.get(tool_name, PermissionDecision(action="allow"))


class FakeHubCaps:
    def __init__(self, permissions: PermissionPort) -> None:
        self._permissions = permissions
        self.interrupted = False

    @property
    def memory(self) -> Any:
        return None

    @property
    def timers(self) -> Any:
        return None

    @property
    def permissions(self) -> PermissionPort:
        return self._permissions

    def poll_folded_events(self) -> list[Event]:
        return []

    def is_interrupted(self) -> bool:
        return self.interrupted

    def forward_to_inbox(self, *args: Any, **kwargs: Any) -> Event:
        raise NotImplementedError


class FakeAutonomousSDE:
    # Simulates a full in-node SDEExecutor (dev -> review -> PRDelivery) that checks permissions via
    # caps.permissions.check(...) and suspends for human approval on defer, then resumes from checkpoint.
    def __init__(self, node_name: str) -> None:
        self.node_name = node_name
        self.calls: list[tuple[str | None, list[str]]] = []

    @property
    def executor_id(self) -> str:
        return "sde"

    async def execute(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
    ) -> RunOutcome:
        ckpt = session.checkpoint if session is not None else None
        self.calls.append((ckpt, [str(e.payload.get("text", "")) for e in events]))

        launch = caps.permissions.check("sde.launch", {"node": self.node_name})
        if launch.action != "allow":
            return Emit(messages=(f"launch refused: {launch.reason}",), status="refused")

        if ckpt is None:
            # First turn: develop + review complete locally; now gate pr.merge through Hub PermissionPort.
            merge = caps.permissions.check("pr.merge", {"pr": 42, "node": self.node_name})
            if merge.action == "defer":
                return Suspend(
                    request_id="req_merge_42",
                    prompt="Approve merging PR #42?",
                    session_checkpoint='{"phase":"await_merge","pr":42}',
                    executor_session_id="claude:sess_1",
                )
            if merge.action == "block":
                return Emit(messages=("merge blocked",), status="refused")

        return Emit(
            messages=(f"merged on {self.node_name} from checkpoint={ckpt}",),
            executor_session_id="claude:sess_1",
            status="done",
            close_session=True,
            delivery=DeliveryOutcome(
                state="merged",
                pr_url="https://github.com/kun-g/hibernaut/pull/42",
                auto_merge=True,
            ),
        )


def autonomous_request(run_id="run_first"):
    from agent_runtime.adapters.autonomous_protocol import AUTONOMOUS_ENVELOPE_KEY, pack_envelope
    from runner.protocol import RunRequest

    event = Event(inbox_id="demo:main", source="test", external_id="1", payload={})
    return RunRequest(run_id=run_id, namespace="hb", project_key="demo", owner_scope=event.inbox_id,
                      work_key="w", executor_id="sde", readonly=False, autonomous=True, prompt="",
                      metadata={AUTONOMOUS_ENVELOPE_KEY: pack_envelope(events=[event], session=None, work_key="w")})


def isolated_sde(root):
    from agent_runtime.app.autonomous_node import _build_node_executors
    from agent_runtime.app.config import parse_config
    from tests.support.sde_executor import make_base_repo
    from tests.unit.runner_autonomous.hub_config.test_hub_config import _base_hb_raw

    root.mkdir()
    checkout = make_base_repo(root)
    raw = _base_hb_raw()
    raw["projects"]["demo"].update(inbox_id=["demo:main", "demo:task-[0-9]+"], checkout=str(checkout),
                                   worktree_backend="git", terminal_backend="none")
    raw["executors"]["sde"]["interactive"] = False
    executors, db, _ = _build_node_executors(parse_config(raw), state_dir=root / "state", project_filter=(), role_filter=())
    return executors["demo"]["sde"], db


class HubMemoryCaps(FakeHubCaps):
    @property
    def memory(self):
        return self

    def load_baseline(self):
        return {}
