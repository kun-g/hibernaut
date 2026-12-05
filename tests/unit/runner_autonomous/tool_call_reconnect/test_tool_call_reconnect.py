import asyncio
import threading

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AUTONOMOUS_ENVELOPE_KEY, pack_envelope
from agent_runtime.core.models import Emit, Event
from runner.protocol import RunRequest, ToolDecision


def _request(run_id: str) -> RunRequest:
    event = Event(inbox_id="demo:main", source="test", external_id="1", payload={})
    return RunRequest(run_id=run_id, executor_id="sde", namespace="hb", project_key="demo", prompt="",
                      owner_scope=event.inbox_id, work_key="task", readonly=False, autonomous=True,
                      authorize_tools=True,
                      metadata={AUTONOMOUS_ENVELOPE_KEY: pack_envelope(events=[event], session=None, work_key="task")})


def test_a_tool_call_while_the_control_host_is_away_is_answered_once_it_sends_the_run_again():
    async def run():
        asked = threading.Event()
        decisions = []

        class Executor:
            async def execute(self, events, session, caps):
                decision = await asyncio.to_thread(caps.permissions.check, "Bash", {"command": "git push"})
                decisions.append(decision)
                return Emit(messages=(decision.action,))

        async def gone(call):
            asked.set()
            raise ConnectionError("relay connection lost")

        async def back(call):
            return ToolDecision(action="allow", reason="new connection")

        node = AutonomousNodeDaemon(runner_id="test", max_concurrent=1, executors_by_project={"demo": {"sde": Executor()}})
        req = _request("run_tools")
        try:
            first = asyncio.create_task(node.run(req, authorizer=gone))
            assert await asyncio.to_thread(asked.wait, 3)
            first.cancel()
            await asyncio.gather(first, return_exceptions=True)
            result = await asyncio.wait_for(node.run(req, authorizer=back), 5)
            assert result.status == "succeeded"
            assert [d.action for d in decisions] == ["allow"]
        finally:
            node.close()

    asyncio.run(run())
