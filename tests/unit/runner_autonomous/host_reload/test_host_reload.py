import asyncio
import threading

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.app.bootstrap import RelayRunnerHandle
from agent_runtime.app.config import parse_config
from agent_runtime.core.models import Silent
from runner.protocol import InterruptRequest
from tests.support.autonomous_runner import autonomous_request
from tests.unit.runner_autonomous.hub_config.test_hub_config import _base_hb_raw


def test_reconfigured_host_keeps_running_executor_and_slot(tmp_path):
    asyncio.run(_exercise(tmp_path))


async def _exercise(tmp_path):
    started = threading.Event()

    class Old:
        async def execute(self, *_):
            started.set()
            await asyncio.Event().wait()

    class New:
        async def execute(self, *_):
            return Silent()

    def node(executor):
        return AutonomousNodeDaemon(runner_id="host", max_concurrent=1, executors_by_project={"demo": {"sde": executor}})

    raw = _base_hb_raw()
    raw["runner"]["affinity_db_path"] = str(tmp_path / "affinity.db")
    config = parse_config(raw)
    runner = RelayRunnerHandle(config, {config.runner.token_env: "x" * 32})
    runner.attach_host_autonomous_node(node(Old()))
    task = asyncio.create_task(runner._port.run(autonomous_request()))
    try:
        assert await asyncio.to_thread(started.wait, 3)
        runner.attach_host_autonomous_node(node(New()))
        assert runner._hub.registry.get("host").effective_available == 0
        assert (await runner._port.interrupt(InterruptRequest(run_id="run_first", reason="new_event"))).accepted
        assert (await asyncio.wait_for(task, 3)).status == "interrupted"
        assert runner._hub.registry.get("host").effective_available == 1
        assert (await runner._port.run(autonomous_request("run_next"))).status == "succeeded"
    finally:
        await runner.stop()
