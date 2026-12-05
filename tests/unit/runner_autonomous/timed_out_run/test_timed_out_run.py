"""12-04 (MBP, pr-228 and pr-199): two follow-up Runs reached the autonomous time limit with their work committed in
the node's worktree. The control host took the timeout as the end of the task: it sent "timed out" to the Outbox,
settled the event and dispatched nothing more, so an hour of work stayed unpushed on the MBP. A timed-out Run's
batch goes to the same node again, which goes on from the worktree; too many in a row stop and report."""
import asyncio
import threading
import time

from agent_runtime.adapters.autonomous_bridge import TIMEOUT_LIMIT, AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.app.main import build_daemon
from agent_runtime.core.models import Emit, Event
from dashboard.snapshot import node_wait_label
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub

INBOX = "proj:demo:sde:pr-228-followup"


class WorktreeSDE:
    # Commits to the node's worktree for the task, then runs past the limit while `hang` says so.
    def __init__(self, hang: list[bool]) -> None:
        self.hang = hang
        self.worktrees: dict[str, list[str]] = {}
        self.calls: list[tuple[list[str], list[str]]] = []

    async def execute(self, events, session, caps):
        work_key = session.work_key if session is not None and session.work_key else events[0].correlation_key
        commits = self.worktrees.setdefault(work_key or "", [])
        self.calls.append(([str(e.payload.get("text") or e.payload.get("requirements") or "") for e in events],
                           list(commits)))
        commits.append(f"step {len(self.calls)}")
        if self.hang[len(self.calls) - 1]:
            await asyncio.sleep(30)
        return Emit(messages=(f"done with {', '.join(commits)}",), status="done")


async def _scenario(tmp_path, sde: WorktreeSDE, runs: int):
    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    node = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=2, executors_by_project={"demo": {"sde": sde}})
    hub.register_local_node(node)
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", timeout_seconds=0.2,
                                    node_wait_seconds=0)
    daemon = build_daemon(db_path=tmp_path / "hub.db", memory_root=tmp_path / "memory",
                          executors_factory=lambda _: {"sde": bridge}, project_default_executor="sde")
    waits = []
    try:
        daemon.handler.ingest(inbox_id=INBOX, source="test", external_id="forward:evt_8481ab22a69e:0",
                              payload={"executor_id": "sde", "requirements": "fix the offline reclaim"},
                              correlation_key="pr-228")
        worker = daemon.pool._worker_factory(INBOX, "test")
        await worker.process_inbox(INBOX)
        for n in range(1, runs):
            [session] = daemon.sessions.list_sessions(inbox_id=INBOX)
            waits.append(session)
            if session.status != "suspended":
                break
            daemon.inbox.append(Event(inbox_id=INBOX, session_id=session.session_id, source="timer:follow_up",
                                      external_id=f"wake-{n}",
                                      payload={"event_type": "suspend.elapsed",
                                               "approval_request_id": session.pending_request_id}))
            await worker.process_inbox(INBOX)
        [session] = daemon.sessions.list_sessions(inbox_id=INBOX)
        emits = [m.content for m in daemon.outbox.fetch_pending(limit=50) if m.metadata.get("kind") == "emit"]
        return waits, session, emits, node.worktrees.list_ready_work_keys()
    finally:
        await hub.stop()
        node.close()
        affinity.close()
        daemon.close()


def test_a_timed_out_run_goes_on_from_its_commits(tmp_path):
    sde = WorktreeSDE(hang=[True, False])
    waits, session, emits, _ = asyncio.run(_scenario(tmp_path, sde, runs=2))

    [waiting] = waits
    # Not finished: the session waits to send the same batch to the same node, and nothing went to the Outbox.
    assert waiting.status == "suspended"
    checkpoint = AutonomousCheckpoint.load(waiting.checkpoint)
    assert checkpoint is not None and checkpoint.waiting_node
    assert (checkpoint.runner_id, checkpoint.timeouts) == ("mbp-auto", 1)
    assert [e.payload["requirements"] for e in checkpoint.pending_events] == ["fix the offline reclaim"]
    assert node_wait_label(__import__("json").loads(waiting.checkpoint), "sde") == "上一轮超时，等原节点接着做（已连续超时 1 次）"

    # The next Run sees the first one's commit and is told to go on from it.
    [(first_texts, first_seen), (texts, seen)] = sde.calls
    assert first_seen == [] and first_texts == ["fix the offline reclaim"]
    assert seen == ["step 1"]
    assert texts[0] == "fix the offline reclaim"
    assert "previous run of this task stopped at its time limit" in texts[-1]
    assert "Do not start over, and do not open another branch or PR" in texts[-1]
    assert emits == ["done with step 1, step 2"]
    assert session.status == "active"
    assert AutonomousCheckpoint.load(session.checkpoint) is None


def test_runs_out_of_time_too_often_stops_and_reports(tmp_path):
    sde = WorktreeSDE(hang=[True] * (TIMEOUT_LIMIT + 1))
    waits, session, emits, ready = asyncio.run(_scenario(tmp_path, sde, runs=TIMEOUT_LIMIT + 1))

    assert len(sde.calls) == TIMEOUT_LIMIT
    assert [AutonomousCheckpoint.load(w.checkpoint).timeouts for w in waits[:TIMEOUT_LIMIT - 1]] == list(
        range(1, TIMEOUT_LIMIT))
    assert [seen for _, seen in sde.calls] == [[f"step {i}" for i in range(1, n)] for n in range(1, TIMEOUT_LIMIT + 1)]
    [report] = emits
    assert f"{TIMEOUT_LIMIT} runs in a row ran out of time, so the task stops here" in report
    assert "worktree on mbp-auto keeps the work so far" in report
    # Stopped, not waiting: no more Runs; the node's worktree stays for the next message.
    assert session.status == "active" and session.pending_request_id is None
    assert session.executor_session_id == ""
    assert len(ready) == 1


def test_a_check_left_running_stops_at_the_time_limit(tmp_path):
    # 12-04: the delivery's checks ran on in a thread after the limit (111 s over). The node interrupts the Run before
    # it cancels it, so work in threads stops at its next look at caps.is_interrupted.
    stopped = threading.Event()

    class Checking:
        async def execute(self, events, session, caps):
            def check():
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    if caps.is_interrupted():
                        stopped.set()
                        return
                    time.sleep(0.01)
            await asyncio.to_thread(check)
            return Emit(messages=("checked",))

    async def run():
        from tests.support.autonomous_runner import autonomous_request
        from dataclasses import replace
        node = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=1,
                                    executors_by_project={"demo": {"sde": Checking()}})
        try:
            started = time.monotonic()
            result = await node.run(replace(autonomous_request(), timeout_seconds=0.2))
            return result, time.monotonic() - started
        finally:
            node.close()

    result, took = asyncio.run(run())
    assert result.status == "timed_out"
    assert stopped.is_set()
    assert took < 5


def test_an_executors_own_timeout_is_a_failure_not_the_run_limit(tmp_path):
    class Failing:
        async def execute(self, events, session, caps):
            raise TimeoutError("the model API did not answer")

    async def run():
        from dataclasses import replace

        from tests.support.autonomous_runner import autonomous_request
        node = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=1,
                                    executors_by_project={"demo": {"sde": Failing()}})
        try:
            return await node.run(replace(autonomous_request(), timeout_seconds=30))
        finally:
            node.close()

    result = asyncio.run(run())
    # Not sent again as if the Run had used its time: the cause is reported.
    assert (result.status, result.error_kind) == ("failed", "crash")
    assert result.error_summary == "TimeoutError: the model API did not answer"


def test_a_resumed_stage_that_timed_out_goes_on_without_its_used_approval(tmp_path):
    # The Run resuming an approved stage may have used the one-time grant it carried before it ran out of time (N1-A),
    # and the next one resumes the same stage, not told to develop again by a note.
    from tests.support.autonomous_runner import FakePermissions, HubMemoryCaps

    seen = []

    class Resuming:
        async def execute(self, events, session, caps):
            seen.append(([e.source for e in events], [str(e.payload.get("text") or "") for e in events],
                         session.checkpoint, session.pending_request_id))
            if len(seen) == 1:
                await asyncio.sleep(30)
            return Emit(messages=("delivered",), status="done")

    async def run():
        from agent_runtime.core.models import SessionRef, Suspend
        affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
        hub = RunnerRelayHub(shared_token="test", affinity=affinity)
        node = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=1,
                                    executors_by_project={"demo": {"sde": Resuming()}})
        hub.register_local_node(node)
        bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", timeout_seconds=0.2)
        approved = AutonomousCheckpoint(work_key="w", runner_id="mbp-auto", inner_checkpoint="delivery_pending",
                                        pending_request_id="req_delivery", deferred_id="call_1",
                                        deferred_key="pr.merge:{}")
        session = SessionRef(session_id="s", inbox_id="demo:main", executor_id="sde", status="suspended",
                             pending_request_id="req_delivery", checkpoint=approved.dump(), work_key="w")
        answer = Event(inbox_id="demo:main", session_id="s", source="test", external_id="approved",
                       payload={"event_type": "approval.decided", "approval_request_id": "req_delivery",
                                "approved": True})
        caps = HubMemoryCaps(FakePermissions({}))
        try:
            wait = await bridge.execute([answer], session, caps)
            assert isinstance(wait, Suspend)
            session = SessionRef(session_id="s", inbox_id="demo:main", executor_id="sde", status="suspended",
                                 pending_request_id=wait.request_id, checkpoint=wait.session_checkpoint, work_key="w",
                                 executor_session_id=wait.executor_session_id)
            wake = Event(inbox_id="demo:main", session_id="s", source="timer:follow_up", external_id="wake",
                         payload={"event_type": "suspend.elapsed", "approval_request_id": wait.request_id})
            done = await bridge.execute([wake], session, caps)
            return AutonomousCheckpoint.load(wait.session_checkpoint), done
        finally:
            await hub.stop()
            node.close()
            affinity.close()

    waiting, done = asyncio.run(run())
    assert waiting.timeouts == 1 and waiting.waiting_node
    assert (waiting.deferred_id, waiting.deferred_key) == (None, None)
    assert [e.event_id for e in waiting.pending_events] and waiting.pending_request_id == "req_delivery"
    [_, second] = seen
    assert second[0] == ["test"]
    assert not any("previous run" in text for text in second[1])
    assert second[2:] == ("delivery_pending", "req_delivery")
    assert done.messages == ("delivered",)
