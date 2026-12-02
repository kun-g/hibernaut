import asyncio
import json
from dataclasses import replace

import pytest

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.executor_cli.sde import SDEExecutor
from agent_runtime.core.models import Event, PermissionDecision, SessionRef, Suspend
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakePermissions, HubMemoryCaps, isolated_sde
from tests.support.sde_executor import dev


@pytest.mark.parametrize("thin", [False, True])
def test_existing_approval_runs_in_original_host_worktree(tmp_path, monkeypatch, thin):
    asyncio.run(_exercise(tmp_path, monkeypatch, thin))


async def _exercise(tmp_path, monkeypatch, thin):
    original, db = isolated_sde(tmp_path / "original")
    other, remote_db = isolated_sde(tmp_path / "remote")
    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    node = AutonomousNodeDaemon(runner_id="new", max_concurrent=1, executors_by_project={"demo": {"sde": other}})
    hub.register_local_node(node)
    thin_backend = object()
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", legacy=original, thin=thin_backend)
    event = Event(inbox_id="demo:task-42", source="test", external_id="e", payload={"requirements": "local trial"})
    session = SessionRef(session_id="s", inbox_id=event.inbox_id, executor_id="sde")
    caps = HubMemoryCaps(FakePermissions({"sde.launch": PermissionDecision(action="defer")}))
    calls = []

    async def develop(self, session_id, native, state, prompt, caps, progress=None):
        calls.append((self._remote, state.workdir, native))
        return dev(status="needs_input", question="Continue?")["output"], native

    monkeypatch.setattr(SDEExecutor, "_develop", develop)
    try:
        wait = await original.execute([event], session, caps)
        assert isinstance(wait, Suspend)
        saved = json.loads(wait.session_checkpoint)
        saved["sde"].pop("thin_development")
        if thin:
            saved["sde"]["runner_id"] = "old-thin"
        native = "cli@old-thin" if thin else "old-local"
        session = replace(session, checkpoint=json.dumps(saved), executor_session_id=native,
                          pending_request_id=wait.request_id, status="suspended")
        answer = replace(event, payload={"event_type": "approval.decided", "approval_request_id": wait.request_id,
                                         "approved": True})
        result = await bridge.execute([answer], session, caps)
        assert isinstance(result, Suspend)
        assert calls == [(thin_backend if thin else None, saved["sde"]["workdir"], native)]
        assert not node.worktrees.list_ready_work_keys()
    finally:
        await hub.stop()
        affinity.close()
        node.close()
        db.close()
        remote_db.close()
