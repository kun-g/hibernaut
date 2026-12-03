import asyncio
import threading
from dataclasses import replace

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.core.models import Silent
from runner.protocol import ReclaimRequest, ReclaimResult
from tests.support.autonomous_runner import autonomous_request


def test_attached_readers_protect_the_workspace_and_portable_reads_stay_independent(tmp_path):
    asyncio.run(exercise(tmp_path))


async def exercise(tmp_path):
    start = [threading.Event(), threading.Event()]
    finish = [threading.Event(), threading.Event()]

    class Reader:
        def __init__(self, index):
            self.index = index

        def work_key_for(self, events, session):
            return "w"

        def reads_workspace(self, events):
            return True

        async def execute(self, events, session, caps):
            start[self.index].set()
            assert await asyncio.to_thread(finish[self.index].wait, 5)
            return Silent()

    class Immediate:
        async def execute(self, events, session, caps):
            return Silent()

    directory = tmp_path / "managed"
    directory.mkdir()

    def reclaim_directory(req, registered):
        assert registered
        assert req.work_key == "w"
        directory.rmdir()
        return ReclaimResult(reclaimed=not directory.exists(), status="reclaimed", reason="directory removed")

    executors = {"first": Reader(0), "second": Reader(1), "snapshot": Immediate(), "write": Immediate()}
    node = AutonomousNodeDaemon(runner_id="node", max_concurrent=4, executors_by_project={"demo": executors},
                                reclaim_handler=reclaim_directory,
                                workspace_free=frozenset({"first", "second", "snapshot"}))
    def request(name):
        return replace(autonomous_request("run_" + name), executor_id=name, readonly=name != "write")

    reclaim = ReclaimRequest(namespace="hb", project_key="demo", owner_scope="demo:main", work_key="w")
    readers = [asyncio.create_task(node.run(request(name))) for name in ("first", "second")]
    try:
        for ready in start:
            assert await asyncio.to_thread(ready.wait, 3)
        assert (await node.run(request("snapshot"))).status == "succeeded"
        for index in range(2):
            assert (await node.run(request("write"))).error_summary.startswith("workspace_busy")
            assert (await node.reclaim_workspace(reclaim)).blockers == ("run_active",)
            assert directory.is_dir()
            finish[index].set()
            assert (await readers[index]).status == "succeeded"
        assert not node.worktrees.list_ready_work_keys()
        forged = replace(request("write"), readonly=True)
        assert (await node.run(forged)).error_summary == "workspace lease policy differs from node configuration"
        assert (await node.run(request("write"))).status == "succeeded"
        assert (await node.reclaim_workspace(reclaim)).reclaimed
        assert not directory.exists()
    finally:
        for gate in finish:
            gate.set()
        await asyncio.gather(*readers)
        node.close()
