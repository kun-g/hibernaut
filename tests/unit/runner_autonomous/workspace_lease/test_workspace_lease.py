import asyncio
import threading

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.core.models import Silent
from runner.protocol import ReclaimRequest, ReclaimResult
from tests.support.autonomous_runner import autonomous_request


def test_exclusive_until_execution_and_reclaim_finish():
    asyncio.run(_exercise())


async def _exercise():
    started, finish = threading.Event(), threading.Event()
    reclaiming, release = threading.Event(), threading.Event()

    class Executor:
        async def execute(self, *_):
            started.set()
            await asyncio.to_thread(finish.wait, 5)
            return Silent()

    def reclaim(req, registered):
        assert registered
        reclaiming.set()
        release.wait(5)
        return ReclaimResult(reclaimed=False, status="blocked", reason="unmerged work")

    daemon = AutonomousNodeDaemon(runner_id="node", max_concurrent=2, executors_by_project={"demo": {"sde": Executor()}},
                                  reclaim_handler=reclaim)
    req = ReclaimRequest(namespace="hb", project_key="demo", owner_scope="demo:main", work_key="w")
    first = asyncio.create_task(daemon.run(autonomous_request()))
    try:
        assert await asyncio.to_thread(started.wait, 3)
        assert (await daemon.run(autonomous_request("run_second"))).error_summary.startswith("workspace_busy")
        assert (await daemon.reclaim_workspace(req)).blockers == ("run_active",)
        finish.set()
        assert (await first).status == "succeeded"
        cleaning = asyncio.create_task(daemon.reclaim_workspace(req))
        assert await asyncio.to_thread(reclaiming.wait, 3)
        assert (await daemon.run(autonomous_request("run_third"))).error_kind == "rate_limit"
        release.set()
        assert not (await cleaning).reclaimed
        assert len(daemon.worktrees.list_ready_work_keys()) == 1
    finally:
        finish.set()
        release.set()
        await first
        daemon.close()
