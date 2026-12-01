# A Run falling back from the relay nodes takes one of this host's slots, first come first served with local work.
from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import Any

from agent_runtime.app.concurrency import ConcurrencyLimiter, ConcurrencyLimits
from agent_runtime.core.models import Event
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.runner_tool_gate import INBOX, Caps, Node, Policy, bridge_to, plan, session

READ = plan(("Read", {"file_path": "README.md"}))


def _setup(tmp_path: Path, slots: int = 1) -> tuple[Node, ConcurrencyLimiter, Any]:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True, slots=8)
    hub = RunnerRelayHub(shared_token="t0k", affinity=WorkspaceAffinityStore(tmp_path / "affinity.db"))
    limiter = ConcurrencyLimiter(slots, ConcurrencyLimits(remote_executors=frozenset({"claude"})))
    bridge = bridge_to(hub, fallback=here.client, fallback_runner_id="hb-host", readonly=True, node_wait_seconds=0,
                       host_slots=limiter)
    return here, limiter, bridge


def _ask(bridge: Any, key: str, body: str) -> Any:
    ev = Event(inbox_id=INBOX, source="github", external_id=key, payload={"body": body})
    return bridge.execute([ev], replace(session(), correlation_key=key), Caps(Policy()))  # type: ignore[arg-type]


def test_a_fallen_back_run_waits_for_local_work_to_free_a_slot(tmp_path: Path) -> None:
    here, limiter, bridge = _setup(tmp_path)

    async def scenario() -> Any:
        assert limiter.try_acquire("proj:hibernaut:sde", project_key=None, executor_key="sde")
        run = asyncio.create_task(_ask(bridge, "k1", READ))
        await asyncio.sleep(1.0)
        assert not run.done() and here.entries("start") == []
        limiter.release("proj:hibernaut:sde")
        outcome = await asyncio.wait_for(run, 60)
        assert limiter.local_active == 0
        return outcome

    outcome = asyncio.run(scenario())
    assert outcome.status == "done" and len(here.entries("start")) == 1


def test_fallen_back_runs_share_this_hosts_slots(tmp_path: Path) -> None:
    here, limiter, bridge = _setup(tmp_path)
    release = tmp_path / "release"

    async def scenario() -> list[Any]:
        first = asyncio.create_task(_ask(bridge, "k1", plan(("wait_for_file", {"path": str(release)}))))
        while not here.entries("waiting"):
            await asyncio.sleep(0.02)
        assert limiter.local_active == 1
        # Local work cannot start either while the fallen-back Run holds the only slot.
        limiter.enqueue("proj:hibernaut:sde")
        assert not limiter.try_acquire("proj:hibernaut:sde", project_key=None, executor_key="sde")
        limiter.dequeue("proj:hibernaut:sde")
        second = asyncio.create_task(_ask(bridge, "k2", READ))
        await asyncio.sleep(1.0)
        assert not second.done() and len(here.entries("start")) == 1
        release.touch()
        return list(await asyncio.gather(first, second))

    outcomes = asyncio.run(scenario())
    assert [o.status for o in outcomes] == ["done", "done"] and len(here.entries("start")) == 2


def test_a_new_event_stops_the_wait_for_a_slot(tmp_path: Path) -> None:
    here, limiter, bridge = _setup(tmp_path)
    caps = Caps(Policy())

    async def scenario() -> object:
        assert limiter.try_acquire("proj:hibernaut:sde", project_key=None, executor_key="sde")
        ev = Event(inbox_id=INBOX, source="github", external_id="k1", payload={"body": READ})
        run = asyncio.create_task(bridge.execute([ev], replace(session(), correlation_key="k1"), caps))  # type: ignore[arg-type]
        await asyncio.sleep(0.5)
        caps.interrupted = True
        try:
            return await asyncio.wait_for(run, 30)
        except asyncio.CancelledError as exc:
            return exc

    stopped = asyncio.run(scenario())
    assert isinstance(stopped, asyncio.CancelledError)
    # It took nothing: only the local work it waited behind holds a slot.
    assert limiter.local_active == 1 and here.entries("start") == []
