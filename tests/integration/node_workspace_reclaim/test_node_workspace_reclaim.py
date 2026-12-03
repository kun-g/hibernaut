# A task developed on a writable node that is abandoned, stopped or closed has its node worktree reclaimed too: the
# host sends reclaim_workspace to the node that holds it, at once when the node is online and after it reconnects when
# it is not. What only the node had (a commit no remote has, a file nobody committed) comes back to this host in a
# bundle and is kept under refs/hb-abandoned/<node>/<branch> before the worktree goes; nothing is dropped silently.
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.look_around_triage import LookAroundTriage
from agent_runtime.app.main import worktree_reclaimer
from runner.protocol import ReclaimRequest
from tests.support.empty_guidance import empty_project_guidance
from tests.support.node_reclaim import FIXED, KEY, REF, ReclaimWorld
from tests.support.sde_on_node import INBOX, NODE, PROJECT, git, temp_root


def _abandon(w: ReclaimWorld) -> None:
    # A delivery is abandoned only once nothing uses the task (the look-around closes its sessions first); this one
    # was closed in the store alone, so the abandon is what reaches the node.
    w.sessions.close_session(w.suspended.session_id if w.suspended is not None else "")
    done = w.call("hibernaut_abandon_delivery", work_key=KEY, reason="duplicate of #12", actor="look-around")
    assert done["abandoned"], done


def _stop(w: ReclaimWorld) -> None:
    # The worker's close of a stopped task (its dispatcher withdrew it, or its Run ended the session) calls the
    # reclaim callback main wires into every AgentWorker.
    reclaim = worktree_reclaimer(w.manager, outbox=w.outbox, inbox_id=INBOX, delivery=None, deliveries=w.deliveries,
                                 node_reclaim=w.reclaimer)
    w.sessions.close_session(w.suspended.session_id if w.suspended is not None else "")
    reclaim(KEY)


def _close(w: ReclaimWorld) -> None:
    assert w.suspended is not None
    closed = w.call("hibernaut_close_session", session_id=w.suspended.session_id)
    assert closed["status"] == "closed", closed


TRIGGERS: dict[str, Callable[[ReclaimWorld], None]] = {"abandon": _abandon, "stop": _stop, "close": _close}


def _run(scenario: Callable[[ReclaimWorld], Awaitable[None]]) -> None:
    with temp_root() as tmp, empty_project_guidance():
        w = ReclaimWorld(Path(tmp))

        async def main() -> None:
            await w.start()
            try:
                await scenario(w)
            finally:
                await w.close()

        asyncio.run(main())


def _assert_gone_and_kept(w: ReclaimWorld, workdir: Path) -> None:
    assert not workdir.exists()
    assert w.node_record() is None
    assert w.node_workspaces() == []
    # Both the node's commit and the file nobody committed came back here.
    assert w.kept("calc.py") == FIXED.rstrip("\n")
    assert w.kept("notes.txt") == "left behind"
    [row] = w.world.node_workspaces.all()
    assert (row.status, row.runner_id, row.kept_ref) == ("reclaimed", NODE, REF)
    assert any("reclaimed" in line and KEY in line for line in w.logged), w.logged


@pytest.mark.parametrize("trigger", sorted(TRIGGERS))
def test_an_online_node_reclaims_the_worktree_and_hands_back_what_only_it_had(trigger: str) -> None:
    async def scenario(w: ReclaimWorld) -> None:
        workdir = await w.stop_mid_turn()
        [listed] = w.node_workspaces()
        assert (listed["work_key"], listed["runner_id"], listed["status"]) == (KEY, NODE, "active")

        TRIGGERS[trigger](w)
        [pending] = w.node_workspaces()
        assert pending["status"] == "pending" and pending["cause"], pending
        await w.reclaimer.drain_once()
        _assert_gone_and_kept(w, workdir)

    _run(scenario)


@pytest.mark.parametrize("trigger", sorted(TRIGGERS))
def test_an_offline_node_is_sent_the_reclaim_once_it_reconnects(trigger: str) -> None:
    async def scenario(w: ReclaimWorld) -> None:
        workdir = await w.stop_mid_turn()
        await w.world.disconnect()
        TRIGGERS[trigger](w)
        await w.reclaimer.drain_once()
        # Recorded, visible to the look-around, and still there on the node.
        [waiting] = w.node_workspaces()
        assert (waiting["status"], waiting["runner_id"]) == ("pending", NODE), waiting
        assert "offline" in waiting["result"], waiting
        assert workdir.exists() and w.node_record() is not None

        stop = asyncio.Event()
        # An hour between rounds: only the reconnect can send it within the test.
        loop = asyncio.create_task(w.reclaimer.run_forever(interval_seconds=3600.0, stop_event=stop))
        try:
            await asyncio.sleep(0.1)
            assert w.node_workspaces(), "sent before the node came back"
            await w.world.connect()
            await w.wait_reclaimed()
        finally:
            stop.set()
            with contextlib.suppress(asyncio.CancelledError):
                await loop
        _assert_gone_and_kept(w, workdir)

    _run(scenario)


def test_a_plain_reclaim_still_refuses_a_dirty_node_worktree() -> None:
    # Only a reclaim that asks for the leftovers to be kept goes past the node's gates; the merged-PR reclaim does not.
    async def scenario(w: ReclaimWorld) -> None:
        workdir = await w.stop_mid_turn()
        res = await w.world.hub.reclaim_workspace(ReclaimRequest(namespace="hb", project_key=PROJECT,
                                                                 owner_scope=INBOX, work_key=KEY))
        assert not res.reclaimed
        assert set(res.blockers) == {"dirty_working_tree", "unpushed_commits"}
        assert workdir.exists() and (workdir / "notes.txt").exists()
        assert res.bundle is None

    _run(scenario)


def test_the_node_keeps_its_branch_with_the_leftovers_committed() -> None:
    async def scenario(w: ReclaimWorld) -> None:
        workdir = await w.stop_mid_turn()
        res = await w.world.hub.reclaim_workspace(ReclaimRequest(namespace="hb", project_key=PROJECT,
                                                                 owner_scope=INBOX, work_key=KEY, keep_leftovers=True))
        assert res.reclaimed, res.reason
        assert res.runner_id == NODE and res.bundle and res.kept_head
        assert not workdir.exists()
        node_checkout = w.world.node_checkout
        assert git(node_checkout, "rev-parse", f"{res.branch_kept}") == res.kept_head
        assert git(node_checkout, "show", f"{res.kept_head}:notes.txt") == "left behind"

    _run(scenario)


def test_a_task_that_never_reached_a_node_sends_nothing() -> None:
    async def scenario(w: ReclaimWorld) -> None:
        assert w.reclaimer.request("github:o/demo#99", owner_scope=INBOX, cause="session closed") == 0
        assert await w.reclaimer.drain_once() == []
        assert w.node_workspaces() == []

    _run(scenario)


def test_the_look_around_reports_a_node_worktree_still_waiting() -> None:
    async def scenario(w: ReclaimWorld) -> None:
        await w.stop_mid_turn()
        await w.world.disconnect()
        _close(w)
        await w.reclaimer.drain_once()
        triage = LookAroundTriage(workspaces=w.world.workspaces, deliveries=w.deliveries, sessions=w.sessions,
                                  target_for=lambda record: None, activity=w.usage.activity, call=w.mcp.call_tool)
        notes = (await asyncio.to_thread(triage.run)).notes
        [line] = [n for n in notes if KEY in n]
        assert f"节点 {NODE}" in line and "还没回收" in line and "runner_offline" in line, line

        await w.world.connect()
        await w.reclaimer.drain_once()
        assert not [n for n in (await asyncio.to_thread(triage.run)).notes if KEY in n]

    _run(scenario)
