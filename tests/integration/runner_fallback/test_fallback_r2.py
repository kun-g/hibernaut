# Review round 2 of #197: sessions without an owner, the tag as the local CLI sees it, a busy workspace, run_id reuse.
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from runner.protocol import PINNED_RUNNER_KEY, RunRequest, RunResult, run_identity
from runner.registry import NoEligibleRunnerError, WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.runner_tool_gate import Caps, Node, Policy, bridge_to, event, plan, request, session

READ = plan(("Read", {"file_path": "README.md"}))


def _hub(tmp_path: Path) -> RunnerRelayHub:
    return RunnerRelayHub(shared_token="t0k", affinity=WorkspaceAffinityStore(tmp_path / "affinity.db"))


def test_a_session_stored_before_owners_were_kept_starts_afresh(tmp_path: Path) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True)
    bridge = bridge_to(_hub(tmp_path), fallback=here.client, fallback_runner_id="hb-host", session_owners=True,
                       readonly=True, node_wait_seconds=0)
    asyncio.run(bridge.execute([event(READ)], session(executor_session_id="claude:historic-id"),  # type: ignore[arg-type]
                               Caps(Policy())))
    (start,) = here.entries("start")
    assert "--resume" not in start["argv"]


def test_a_tagged_session_still_reads_as_a_runner_session(tmp_path: Path) -> None:
    here = Node(tmp_path, runner_id="HB host", real_worktree=True)
    bridge = bridge_to(_hub(tmp_path), fallback=here.client, fallback_runner_id="HB host", session_owners=True,
                       readonly=True, node_wait_seconds=0)
    outcome = asyncio.run(bridge.execute([event(READ)], session(), Caps(Policy())))  # type: ignore[arg-type]
    sid = outcome.executor_session_id
    # LocalCLIExecutor resumes nothing that starts "<executor>:": a Runner session is not its own.
    assert sid is not None and sid.startswith("claude:")
    asyncio.run(bridge.execute([event(READ)], session(executor_session_id=sid), Caps(Policy())))  # type: ignore[arg-type]
    assert here.entries("start")[-1]["session"] == "native-1"


class _BusyThenGone:
    def __init__(self) -> None:
        self.calls = 0

    async def run(self, req: RunRequest, **_: object) -> RunResult:
        self.calls += 1
        if self.calls == 1:
            return RunResult(run_id=req.run_id, status="refused", executor_id=req.executor_id, runner_id="mm5",
                             error_kind="rate_limit", error_summary="workspace_busy: running", started_at="",
                             ended_at="", duration_ms=0)
        raise NoEligibleRunnerError("no online runner")

    async def interrupt(self, req: object, **_: object) -> object:
        raise AssertionError("nothing to interrupt")


def test_a_workspace_once_busy_on_a_node_never_falls_back(tmp_path: Path) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True)
    hub = _BusyThenGone()
    bridge = bridge_to(hub, fallback=here.client, fallback_runner_id="hb-host", readonly=True, node_wait_seconds=0.6)
    with pytest.raises(NoEligibleRunnerError):
        asyncio.run(bridge.execute([event(READ)], session(), Caps(Policy())))  # type: ignore[arg-type]
    assert hub.calls > 1 and here.entries("start") == []


@pytest.mark.parametrize("owners", [("mm5", "mbp"), ("mm5", None)])
def test_the_session_owner_is_part_of_the_request(owners: tuple[str | None, str | None]) -> None:
    def req(owner: str | None) -> Any:
        return request(executor_session_id="claude:x", metadata={"session_runner_id": owner} if owner else {})

    first, second = (run_identity(req(o), "hibernaut") for o in owners)
    assert first != second
    assert run_identity(request(metadata={"session_id": "a"}), "h") == run_identity(request(metadata={"session_id": "b"}), "h")


class _BusyThenOther:
    # MM5 reports the workspace busy; by the next try MBP is online and would take anything sent its way.
    def __init__(self) -> None:
        self.pins: list[object] = []

    async def run(self, req: RunRequest, **_: object) -> RunResult:
        pinned = req.metadata.get(PINNED_RUNNER_KEY)
        self.pins.append(pinned)
        if not self.pins[:-1]:
            return RunResult(run_id=req.run_id, status="refused", executor_id=req.executor_id, runner_id="mm5",
                             error_kind="rate_limit", error_summary="workspace_busy: running", started_at="",
                             ended_at="", duration_ms=0)
        if pinned is None:
            return RunResult(run_id=req.run_id, status="succeeded", executor_id=req.executor_id, runner_id="mbp",
                             final_text="ran on mbp", started_at="", ended_at="", duration_ms=0)
        raise NoEligibleRunnerError(f"run is pinned to runner {pinned!r}")

    async def interrupt(self, req: object, **_: object) -> object:
        raise AssertionError("nothing to interrupt")


def test_a_workspace_busy_on_a_node_waits_for_that_node_only(tmp_path: Path) -> None:
    hub = _BusyThenOther()
    bridge = bridge_to(hub, readonly=True, node_wait_seconds=0.6)
    with pytest.raises(NoEligibleRunnerError):
        asyncio.run(bridge.execute([event(READ)], session(), Caps(Policy())))  # type: ignore[arg-type]
    assert len(hub.pins) > 1 and set(hub.pins[1:]) == {"mm5"}


def test_the_router_sends_a_pinned_run_to_its_node_alone(tmp_path: Path) -> None:
    from runner.protocol import ExecutorCapability, RunnerCapabilities, SlotSnapshot
    from runner.registry import NodeRegistry, RunnerRouter

    registry = NodeRegistry()
    for runner_id, active in (("mm5", 1), ("mbp", 0)):
        caps = RunnerCapabilities(
            runner_id=runner_id, namespaces=("hb",), projects=("hibernaut",), worktree_backend="git",
            interactive_surface="none",
            executors=(ExecutorCapability(executor_id="claude", driver="claude", supports_resume=True,
                                          supports_stream_json=True, tool_authorization=True),),
            slots=SlotSnapshot(max_concurrent=1, active_runs=active, available=1 - active),
        )
        registry.register(runner_id, 1, caps)
    router = RunnerRouter(registry, WorkspaceAffinityStore(tmp_path / "a.db"))
    with pytest.raises(NoEligibleRunnerError, match="pinned to runner 'mm5'"):
        router.select_node(request(readonly=True, metadata={PINNED_RUNNER_KEY: "mm5"}))
    assert router.select_node(request(readonly=True)) == "mbp"
