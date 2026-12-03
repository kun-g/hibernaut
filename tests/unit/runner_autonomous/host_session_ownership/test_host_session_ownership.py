"""A finished session the control host ran moves to the runner nodes for good: without a continuation from the node,
while it waits for one, and only with something to do. A session holding an open request stays with its owner."""
import asyncio
from dataclasses import replace

import pytest

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.core.models import Emit, Event, SessionRef, Silent, Suspend
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakePermissions, HubMemoryCaps

HOST_SESSION = SessionRef(session_id="s", inbox_id="demo:main", executor_id="sde", executor_session_id="old-local",
                          work_key="w")
MESSAGE = Event(inbox_id="demo:main", source="test", external_id="e", payload={"text": "next"})


class Recorded:
    def __init__(self, outcome):
        self.outcome = outcome
        self.seen = []

    async def execute(self, events, session, caps):
        self.seen.append((session.executor_session_id, [e.source for e in events]))
        return self.outcome


class Host:
    def __init__(self):
        self.calls = 0

    async def execute(self, events, session, caps):
        self.calls += 1
        return Silent()


async def _run(tmp_path, body, outcome=None, online=True, executor=None):
    executor = executor or Recorded(outcome or Silent())
    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    node = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=1, executors_by_project={"demo": {"sde": executor}})
    hub.register_local_node(node)
    if not online:
        hub.unregister_local_node("mbp-auto")
    host = Host()
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", node_wait_seconds=0, local=host)
    try:
        await body(bridge, executor, host)
    finally:
        await hub.stop()
        affinity.close()
        node.close()


def caps():
    return HubMemoryCaps(FakePermissions({}))


@pytest.mark.parametrize("outcome", [Silent(), Emit(messages=("done",), status="done")])
def test_a_moved_session_stays_with_the_nodes_without_a_continuation(tmp_path, outcome):
    async def body(bridge, executor, host):
        result = await bridge.execute([MESSAGE], HOST_SESSION, caps())
        # "" is kept by the worker in place of the host's ID: the next message goes straight to a node.
        assert result.executor_session_id == ""
        assert executor.seen == [(None, ["test", "hb:handover"])]
        again = await bridge.execute([MESSAGE], replace(HOST_SESSION, executor_session_id=""), caps())
        assert again.executor_session_id is None
        assert executor.seen[1] == (None, ["test"])
        assert host.calls == 0

    asyncio.run(_run(tmp_path, body, outcome))


def test_a_move_that_waits_for_the_node_already_leaves_the_host(tmp_path):
    async def body(bridge, executor, host):
        wait = await bridge.execute([MESSAGE], HOST_SESSION, caps())
        assert isinstance(wait, Suspend) and wait.executor_session_id == ""
        assert host.calls == 0

    asyncio.run(_run(tmp_path, body, online=False))


def test_a_bare_comment_brings_no_handover_to_start_a_task(tmp_path):
    async def body(bridge, executor, host):
        comment = replace(MESSAGE, source="github:issue_comment", payload={"comment_id": 3})
        result = await bridge.execute([comment], HOST_SESSION, caps())
        assert executor.seen == [(None, ["github:issue_comment"])]
        # The host's ID stays, so the handover still comes with the first message that brings work.
        assert result.executor_session_id is None
        await bridge.execute([MESSAGE], HOST_SESSION, caps())
        assert executor.seen[1] == (None, ["test", "hb:handover"])

    asyncio.run(_run(tmp_path, body))


class AsksThenFinishes:
    def __init__(self):
        self.seen = []

    async def execute(self, events, session, caps):
        self.seen.append(session.executor_session_id)
        if len(self.seen) == 1:
            return Suspend(request_id="req_n", prompt="ok?", session_checkpoint="cp", executor_session_id="claude-1")
        return Silent()


def test_a_node_turn_resumed_without_an_id_stays_the_nodes(tmp_path):
    async def body(bridge, executor, host):
        asked = await bridge.execute([MESSAGE], replace(HOST_SESSION, executor_session_id=""), caps())
        assert isinstance(asked, Suspend)
        suspended = replace(HOST_SESSION, executor_session_id=asked.executor_session_id,
                            checkpoint=asked.session_checkpoint, pending_request_id="req_n", status="suspended")
        answer = replace(MESSAGE, external_id="a", payload={"event_type": "approval.decided",
                                                            "approval_request_id": "req_n", "approved": True})
        done = await bridge.execute([answer], suspended, caps())
        assert done.executor_session_id == "autonomous:claude-1@mbp-auto"
        assert host.calls == 0

    asyncio.run(_run(tmp_path, body, executor=AsksThenFinishes()))


def test_a_session_waiting_on_a_request_stays_with_its_owner(tmp_path):
    async def body(bridge, executor, host):
        # An Orca executor may suspend with an empty checkpoint: the open request still belongs to it.
        waiting = replace(HOST_SESSION, checkpoint="", pending_request_id="req_1", status="suspended")
        answer = replace(MESSAGE, payload={"event_type": "approval.decided", "approval_request_id": "req_1",
                                           "approved": True})
        await bridge.execute([answer], waiting, caps())
        assert host.calls == 1 and executor.seen == []

    asyncio.run(_run(tmp_path, body))
