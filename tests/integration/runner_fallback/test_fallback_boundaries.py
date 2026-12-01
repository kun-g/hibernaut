# Where a Run may go when its node is away: whose session it resumes, which workspace binds it, how many run here.
from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.core.models import Event
from runner.protocol import RunRequest, RunResult
from runner.registry import AffinityBusyError, NodeAffinityOfflineError, WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.runner_tool_gate import INBOX, Caps, Node, Policy, bridge_to, event, plan, session

READ = plan(("Read", {"file_path": "README.md"}))


def _hub(tmp_path: Path) -> tuple[RunnerRelayHub, WorkspaceAffinityStore]:
    affinity = WorkspaceAffinityStore(tmp_path / "affinity.db")
    return RunnerRelayHub(shared_token="t0k", affinity=affinity), affinity


def test_a_session_made_on_a_node_is_not_resumed_on_this_host(tmp_path: Path) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True)
    hub, _ = _hub(tmp_path)
    bridge = bridge_to(hub, fallback=here.client, fallback_runner_id="hb-host", session_owners=True, readonly=True,
                       node_wait_seconds=0)
    on_mm5 = session(executor_session_id="mm5@claude:native-on-mm5")
    outcome = asyncio.run(bridge.execute([event(READ)], on_mm5, Caps(Policy())))  # type: ignore[arg-type]
    (start,) = here.entries("start")
    assert "--resume" not in start["argv"]
    # Its own session is tagged with this host, so this host resumes it next time and nodes do not.
    assert outcome.executor_session_id == "hb-host@claude:native-1"
    again = asyncio.run(bridge.execute(  # type: ignore[arg-type]
        [event(READ)], session(executor_session_id=outcome.executor_session_id), Caps(Policy())))
    assert here.entries("start")[-1]["session"] == "native-1" and again.executor_session_id == "hb-host@claude:native-1"


def test_a_node_is_not_handed_another_nodes_session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    node = Node(tmp_path / "mbp", runner_id="mbp", real_worktree=True)
    seen: list[str | None] = []
    run = node.daemon.run

    async def recorded(req: RunRequest, **kw: Any) -> RunResult:
        seen.append(req.executor_session_id)
        return await run(req, **kw)

    monkeypatch.setattr(node.daemon, "run", recorded)

    async def scenario() -> None:
        from tests.support.runner_tool_gate import with_relay

        async def use(hub: RunnerRelayHub) -> None:
            bridge = bridge_to(hub, session_owners=True, readonly=True)
            for owner in ("mm5", "mbp"):
                await bridge.execute([event(READ)], session(executor_session_id=f"{owner}@claude:native-1"),  # type: ignore[arg-type]
                                     Caps(Policy()))

        await with_relay(node, tmp_path, use)

    asyncio.run(scenario())
    assert seen == [None, "claude:native-1"]


class _Bound:
    # A hub whose router keeps a workspace for the node it is bound to.
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def run(self, req: RunRequest, **_: object) -> RunResult:
        raise self.error

    async def interrupt(self, req: object, **_: object) -> object:
        raise AssertionError("nothing to interrupt")


@pytest.mark.parametrize("error", [NodeAffinityOfflineError("mm5", "w"), AffinityBusyError("mm5 has no slot")])
def test_a_workspace_bound_to_a_node_never_falls_back(tmp_path: Path, error: Exception) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True)
    bridge = bridge_to(_Bound(error), fallback=here.client, fallback_runner_id="hb-host", readonly=True,
                       node_wait_seconds=0.05)
    with pytest.raises(type(error)):
        asyncio.run(bridge.execute([event(READ)], session(), Caps(Policy())))  # type: ignore[arg-type]
    assert here.entries("start") == []


def test_runs_beyond_this_hosts_slots_wait_for_one(tmp_path: Path) -> None:
    here = Node(tmp_path, runner_id="hb-host", real_worktree=True, slots=1)
    hub, _ = _hub(tmp_path)
    bridge = bridge_to(hub, fallback=here.client, fallback_runner_id="hb-host", readonly=True, node_wait_seconds=0)
    release = tmp_path / "release"

    def ask(key: str, body: str) -> Any:
        ev = Event(inbox_id=INBOX, source="github", external_id=key, payload={"body": body})
        return bridge.execute([ev], replace(session(), correlation_key=key), Caps(Policy()))  # type: ignore[arg-type]

    async def scenario() -> list[Any]:
        first = asyncio.create_task(ask("k1", plan(("wait_for_file", {"path": str(release)}))))
        while not here.entries("waiting"):
            await asyncio.sleep(0.02)
        second = asyncio.create_task(ask("k2", READ))
        await asyncio.sleep(1.5)
        assert not second.done() and len(here.entries("start")) == 1
        release.touch()
        return list(await asyncio.gather(first, second))

    outcomes = asyncio.run(scenario())
    assert [o.status for o in outcomes] == ["done", "done"] and len(here.entries("start")) == 2
