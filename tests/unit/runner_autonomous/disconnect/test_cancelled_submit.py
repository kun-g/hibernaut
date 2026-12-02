import asyncio
import threading

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AUTONOMOUS_ENVELOPE_KEY, pack_envelope
from agent_runtime.core.models import Event
from runner.protocol import RunRequest


def test_cancelled_submit_drains_executor_before_releasing_slot():
    async def run():
        started = threading.Event()
        stopped = threading.Event()

        class Executor:
            async def execute(self, events, session, caps):
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    stopped.set()

        node = AutonomousNodeDaemon(runner_id="test", max_concurrent=1, executors_by_project={"demo": {"sde": Executor()}})
        event = Event(inbox_id="demo:main", source="test", external_id="1", payload={})
        req = RunRequest(run_id="run_cancel", executor_id="sde", namespace="hb", project_key="demo", prompt="",
                         owner_scope=event.inbox_id, work_key="task", readonly=False, autonomous=True,
                         metadata={AUTONOMOUS_ENVELOPE_KEY: pack_envelope(events=[event], session=None, work_key="task")})
        try:
            submit = asyncio.create_task(node.run(req))
            assert await asyncio.to_thread(started.wait, 3)
            submit.cancel()
            assert (await asyncio.wait_for(submit, 3)).status == "interrupted"
            assert stopped.is_set()
            assert node.capabilities_sync().slots.available == 1
        finally:
            node.close()

    asyncio.run(run())
