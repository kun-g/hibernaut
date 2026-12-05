import asyncio
import threading

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AUTONOMOUS_ENVELOPE_KEY, pack_envelope
from agent_runtime.core.models import Emit, Event
from runner.protocol import RunRequest


def _request(run_id: str) -> RunRequest:
    event = Event(inbox_id="demo:main", source="test", external_id="1", payload={})
    return RunRequest(run_id=run_id, executor_id="sde", namespace="hb", project_key="demo", prompt="",
                      owner_scope=event.inbox_id, work_key="task", readonly=False, autonomous=True,
                      authorize_tools=True,
                      metadata={AUTONOMOUS_ENVELOPE_KEY: pack_envelope(events=[event], session=None, work_key="task")})


def test_a_caller_that_goes_away_leaves_the_run_going_and_the_same_request_joins_it():
    async def run():
        started = threading.Event()
        finish = threading.Event()
        launched = []

        class Executor:
            async def execute(self, events, session, caps):
                launched.append(1)
                started.set()
                await asyncio.to_thread(finish.wait, 5)
                return Emit(messages=("done",))

        node = AutonomousNodeDaemon(runner_id="test", max_concurrent=1, executors_by_project={"demo": {"sde": Executor()}})
        req = _request("run_keep")
        try:
            first = asyncio.create_task(node.run(req))
            assert await asyncio.to_thread(started.wait, 3)
            # The control host restarts: its wait is cancelled, the Run is not.
            first.cancel()
            await asyncio.gather(first, return_exceptions=True)
            assert node.knows_run(req.run_id)
            assert node.capabilities_sync().slots.available == 0
            assert node.capabilities_sync().keeps_runs
            again = asyncio.create_task(node.run(req))
            finish.set()
            result = await asyncio.wait_for(again, 5)
            assert result.status == "succeeded"
            assert launched == [1]
            assert node.capabilities_sync().slots.available == 1
            # A later copy of the request gets the recorded result, without running it again.
            assert (await node.run(req)).status == "succeeded"
            assert launched == [1]
        finally:
            node.close()

    asyncio.run(run())


def test_stopping_the_node_interrupts_its_runs_before_releasing_the_slot():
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
        try:
            submit = asyncio.create_task(node.run(_request("run_stop")))
            assert await asyncio.to_thread(started.wait, 3)
            await node.stop_runs()
            assert (await asyncio.wait_for(submit, 3)).status == "interrupted"
            assert stopped.is_set()
            assert node.capabilities_sync().slots.available == 1
        finally:
            node.close()

    asyncio.run(run())


def test_stopping_the_node_right_after_a_submit_still_frees_the_slot_and_answers():
    async def run():
        class Executor:
            async def execute(self, events, session, caps):
                await asyncio.Event().wait()

        node = AutonomousNodeDaemon(runner_id="test", max_concurrent=1, executors_by_project={"demo": {"sde": Executor()}})
        try:
            submit = asyncio.create_task(node.run(_request("run_early")))
            while not node.knows_run("run_early"):
                await asyncio.sleep(0)
            await node.stop_runs()
            assert (await asyncio.wait_for(submit, 3)).status == "interrupted"
            assert node.capabilities_sync().slots.available == 1
        finally:
            node.close()

    asyncio.run(run())
