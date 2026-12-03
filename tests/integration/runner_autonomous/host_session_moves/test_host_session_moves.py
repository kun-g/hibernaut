"""An SDE session this host began before sde moved to the runner nodes goes on in a new session on a node (here the
MBP's mbp-auto), told what the old one left behind; a session whose development turns ran on a writable node keeps
its review and delivery on this host."""
import asyncio
import json
from dataclasses import replace

import pytest

from agent_runtime.adapters.autonomous_bridge import HANDOVER_SOURCE, AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.adapters.executor_cli.sde import SDEExecutor
from agent_runtime.core.models import Event, PermissionDecision, SessionRef, Suspend
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakePermissions, HubMemoryCaps, isolated_sde
from tests.support.sde_executor import dev


@pytest.mark.parametrize("prior", ["thin", "suspended_on_host", "active_on_host"])
def test_host_session_continues_where_sde_runs_now(tmp_path, monkeypatch, prior):
    asyncio.run(_exercise(tmp_path, monkeypatch, prior))


async def _exercise(tmp_path, monkeypatch, prior):
    original, db = isolated_sde(tmp_path / "original")
    other, remote_db = isolated_sde(tmp_path / "remote")
    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    node = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=1, executors_by_project={"demo": {"sde": other}})
    hub.register_local_node(node)
    thin_backend = object()
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", legacy=original, thin=thin_backend)
    event = Event(inbox_id="demo:task-42", source="test", external_id="e", payload={"requirements": "local trial"},
                  correlation_key="feishu:thread:t1")
    session = SessionRef(session_id="s", inbox_id=event.inbox_id, executor_id="sde", correlation_key="feishu:thread:t1")
    asked = HubMemoryCaps(FakePermissions({"sde.launch": PermissionDecision(action="defer")}))
    calls = []

    async def develop(self, session_id, native, state, prompt, caps, progress=None):
        calls.append((self, self._remote, state.workdir, native, prompt))
        return dev(status="needs_input", question="Continue?")["output"], native

    monkeypatch.setattr(SDEExecutor, "_develop", develop)
    try:
        wait = await original.execute([event], session, asked)
        assert isinstance(wait, Suspend)
        saved = json.loads(wait.session_checkpoint)
        host_workdir = saved["sde"]["workdir"]
        saved["sde"].pop("thin_development")
        if prior == "thin":
            saved["sde"]["runner_id"] = "old-thin"
        native = "cli@old-thin" if prior == "thin" else "old-local"
        session = replace(session, checkpoint=json.dumps(saved), executor_session_id=native, work_key=saved["sde"]["work_key"],
                          pending_request_id=wait.request_id, status="suspended")
        answer = replace(event, event_id="evt_answer", payload={
            "event_type": "approval.decided", "approval_request_id": wait.request_id, "approved": True})
        batch = [answer]
        if prior == "active_on_host":
            # The task had finished there; only its CLI session ID was left to continue it.
            session = replace(session, checkpoint=None, pending_request_id=None, status="active")
            batch = [replace(event, event_id="evt_next", payload={"text": "and the second screen?"})]

        result = await bridge.execute(batch, session, HubMemoryCaps(FakePermissions({})))

        assert isinstance(result, Suspend)
        if prior == "thin":
            assert [(sde, remote, workdir, sid) for sde, remote, workdir, sid, _ in calls] == [
                (calls[0][0], thin_backend, host_workdir, native)]
            assert calls[0][0] is not other
            assert not node.worktrees.list_ready_work_keys()
            return
        [(sde, remote, workdir, sid, prompt)] = calls
        assert (sde, remote, sid) == (other, None, None)
        assert workdir != host_workdir
        assert AutonomousCheckpoint.load(result.session_checkpoint).runner_id == "mbp-auto"
        assert "Moved from the control host" in prompt and "CLI session old-local" in prompt
        assert host_workdir in prompt and "branch hb/" in prompt
        if prior == "suspended_on_host":
            assert "stopped at the launch_pending stage" in prompt
            assert "local trial" in prompt
            assert f"approved the request it was waiting on ({wait.request_id})" in prompt
        else:
            assert "and the second screen?" in prompt
            assert "launch_pending" not in prompt
    finally:
        await hub.stop()
        affinity.close()
        node.close()
        db.close()
        remote_db.close()


def test_handover_event_names_its_source():
    assert HANDOVER_SOURCE == "hb:handover"
