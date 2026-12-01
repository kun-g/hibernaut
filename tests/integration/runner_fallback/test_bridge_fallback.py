# A Run no relay node takes within node_wait_seconds runs on this host instead (docs/runner.md §10).
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agent_runtime.core.models import Event, SessionRef
from runner.protocol import InterruptRequest, InterruptResult, RunRequest, RunResult
from runner.registry import NoEligibleRunnerError, WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.runner_tool_gate import Caps, Node, Policy, bridge_to, event, plan, session


class _Busy:
    # A hub whose only node has no free slot.
    def __init__(self) -> None:
        self.calls = 0

    async def run(self, req: RunRequest, **_: object) -> RunResult:
        self.calls += 1
        return RunResult(run_id=req.run_id, status="refused", executor_id=req.executor_id, runner_id="mm5",
                         error_kind="rate_limit", error_summary="slots_full", started_at="", ended_at="", duration_ms=0)

    async def interrupt(self, req: InterruptRequest, **_: object) -> InterruptResult:
        return InterruptResult(run_id=req.run_id, accepted=False, state="not_found")


def _hub(tmp_path: Path) -> RunnerRelayHub:
    return RunnerRelayHub(shared_token="t0k", affinity=WorkspaceAffinityStore(tmp_path / "affinity.db"))


def _read() -> tuple[list[Event], SessionRef, Caps]:
    return [event(plan(("Read", {"file_path": "README.md"})), readonly=True)], session(), Caps(Policy())


def test_without_a_node_the_run_goes_to_this_host(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True)
    bridge = bridge_to(_hub(tmp_path), fallback=here.client, readonly=True, node_wait_seconds=0.05)
    events, sess, caps = _read()
    outcome = asyncio.run(bridge.execute(events, sess, caps))  # type: ignore[arg-type]
    assert outcome.telemetry is not None and outcome.telemetry.runner_id == "hb-host"
    assert len(here.entries("start")) == 1 and caps.permissions.checks == [("Read", {"file_path": "README.md"})]
    assert "runs on this host: no online runner" in capsys.readouterr().err


def test_without_a_fallback_the_run_still_fails(tmp_path: Path) -> None:
    bridge = bridge_to(_hub(tmp_path), readonly=True, node_wait_seconds=0.05)
    events, sess, caps = _read()
    with pytest.raises(NoEligibleRunnerError):
        asyncio.run(bridge.execute(events, sess, caps))  # type: ignore[arg-type]


def test_a_node_without_a_free_slot_is_waited_for_then_passed_over(tmp_path: Path) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True)
    busy = _Busy()
    bridge = bridge_to(busy, fallback=here.client, readonly=True, node_wait_seconds=0.6)
    events, sess, caps = _read()
    outcome = asyncio.run(bridge.execute(events, sess, caps))  # type: ignore[arg-type]
    assert busy.calls > 1 and outcome.telemetry is not None and outcome.telemetry.runner_id == "hb-host"


def test_a_writable_run_never_falls_back(tmp_path: Path) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True)
    bridge = bridge_to(_hub(tmp_path), fallback=here.client, node_wait_seconds=0)
    events, sess, caps = [event(plan(("Read", {"file_path": "README.md"})))], session(), Caps(Policy())
    with pytest.raises(RuntimeError, match="only read-only runs fall back"):
        asyncio.run(bridge.execute(events, sess, caps))  # type: ignore[arg-type]
    assert here.entries("start") == []


def test_a_new_event_stops_the_run_on_this_host(tmp_path: Path) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True)
    bridge = bridge_to(_hub(tmp_path), fallback=here.client, readonly=True, node_wait_seconds=0)
    release = tmp_path / "never"
    caps = Caps(Policy())

    async def scenario() -> object:
        task = asyncio.create_task(bridge.execute(  # type: ignore[arg-type]
            [event(plan(("wait_for_file", {"path": str(release)})), readonly=True)], session(), caps))
        while not here.entries("waiting"):
            await asyncio.sleep(0.02)
        caps.interrupted = True
        try:
            return await asyncio.wait_for(task, timeout=20)
        except asyncio.CancelledError as exc:
            return exc

    stopped = asyncio.run(scenario())
    assert isinstance(stopped, asyncio.CancelledError) and here.entries("released") == []
