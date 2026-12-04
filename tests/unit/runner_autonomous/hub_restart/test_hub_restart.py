import asyncio
import threading
from dataclasses import replace

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.core.models import Emit
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.resume_runs import INBOX, RuntimeCase, until


class NodeExecutor:
    # An SDE turn on the node: it runs until the test lets it finish.
    def __init__(self) -> None:
        self.started = threading.Event()
        self.finish = threading.Event()
        self.launches = 0

    async def execute(self, events, session, caps):
        self.launches += 1
        self.started.set()
        await asyncio.to_thread(self.finish.wait, 30)
        return Emit(messages=("node result",))


class OldNode(AutonomousNodeDaemon):
    # A node from before keeps_runs: it does not say its Runs outlive the connection.
    def capabilities_sync(self):
        return replace(super().capabilities_sync(), keeps_runs=False)


class HubRestartCase(RuntimeCase):
    async def asyncSetUp(self):
        self.affinity = WorkspaceAffinityStore(self.root / "runner.db")
        self.addCleanup(self.affinity.close)
        self.executor = NodeExecutor()
        self.hub = RunnerRelayHub(shared_token="t", affinity=self.affinity)
        self.host, self.port = await self.hub.start()

    async def start_node(self, cls=AutonomousNodeDaemon):
        self.node = cls(runner_id="mbp", max_concurrent=1, state_dir=self.root / "node",
                        executors_by_project={"demo": {"sde": self.executor}})
        self.agent = RunnerRelayAgent(daemon=self.node, hub_url=f"ws://{self.host}:{self.port}/ws/runner", token="t",
                                      reconnect_delays=(0.05,))
        await self.agent.start()
        await self.agent.wait_connected()

    async def asyncTearDown(self):
        self.executor.finish.set()
        await self.agent.stop()
        await self.node.stop_runs()
        self.node.close()
        await self.hub.stop()

    def bridge(self) -> AutonomousRunnerBridge:
        return AutonomousRunnerBridge(runner=self.hub, executor_id="sde", project_key="demo", node_wait_seconds=5)

    async def restart_hub(self) -> None:
        # The old process is gone; the next one listens on the same address and the node connects again.
        await self.hub.stop()
        self.hub = RunnerRelayHub(shared_token="t", affinity=self.affinity)
        await self.hub.start(self.host, self.port)
        await until(lambda: (rec := self.hub.registry.get("mbp")) is not None and rec.online, what="node reconnect")


class TestHubRestartRejoinsNodeRuns(HubRestartCase):
    async def stop_old_process(self):
        evt = self.append(executor_id="sde")
        first = self.worker("old", {"sde": self.bridge()})
        running = asyncio.create_task(first.process_inbox(INBOX))
        assert await asyncio.to_thread(self.executor.started.wait, 5)
        await until(lambda: bool(self.run_dirs()) and (self.run_dirs()[0] / "state.json").exists(),
                    what="the request recorded for the next process")
        # The stop does not wait for the node: the old process returns at once with nothing written.
        first.detach()
        self.assertEqual(await asyncio.wait_for(running, 2), [])
        self.assertEqual(self.status(evt), "processing")
        self.assertEqual(self.messages(), [])
        # The Run goes on there.
        self.assertEqual(self.node.capabilities_sync().slots.available, 0)
        return evt

    async def test_the_stop_does_not_wait_and_the_next_process_gets_the_result_of_the_run_still_going(self):
        await self.start_node()
        evt = await self.stop_old_process()
        await self.restart_hub()
        second = self.worker("new", {"sde": self.bridge()})
        resumed = asyncio.create_task(second.process_inbox(INBOX))
        await asyncio.sleep(0.3)
        self.assertFalse(resumed.done())
        self.executor.finish.set()
        await asyncio.wait_for(resumed, 10)
        self.assertEqual(self.messages(), ["node result"])
        self.assertEqual(self.status(evt), "done")
        self.assertEqual(self.executor.launches, 1)
        self.assertEqual(self.runs.list_open(INBOX), [])

    async def test_a_run_that_finished_while_the_control_host_was_away_is_picked_up(self):
        await self.start_node()
        evt = await self.stop_old_process()
        await self.hub.stop()
        self.executor.finish.set()
        await until(lambda: self.node.capabilities_sync().slots.available == 1, what="the node run to finish")
        await self.restart_hub()
        await asyncio.wait_for(self.worker("new", {"sde": self.bridge()}).process_inbox(INBOX), 10)
        self.assertEqual(self.messages(), ["node result"])
        self.assertEqual(self.status(evt), "done")
        self.assertEqual(self.executor.launches, 1)

    async def test_the_next_process_waits_for_the_node_to_reconnect(self):
        await self.start_node()
        evt = await self.stop_old_process()
        await self.hub.stop()
        # The new process resumes before the node is back.
        self.hub = RunnerRelayHub(shared_token="t", affinity=self.affinity)
        resumed = asyncio.create_task(self.worker("new", {"sde": self.bridge()}).process_inbox(INBOX))
        await asyncio.sleep(0.3)
        self.assertFalse(resumed.done())
        await self.hub.start(self.host, self.port)
        self.executor.finish.set()
        await asyncio.wait_for(resumed, 10)
        self.assertEqual(self.messages(), ["node result"])
        self.assertEqual(self.status(evt), "done")
        self.assertEqual(self.executor.launches, 1)


class TestOldNodeIsWaitedFor(HubRestartCase):
    async def test_a_node_that_does_not_keep_runs_is_waited_for(self):
        await self.start_node(OldNode)
        evt = self.append(executor_id="sde")
        worker = self.worker("old", {"sde": self.bridge()})
        running = asyncio.create_task(worker.process_inbox(INBOX))
        assert await asyncio.to_thread(self.executor.started.wait, 5)
        await asyncio.sleep(0.3)
        worker.detach()
        await asyncio.sleep(0.3)
        self.assertFalse(running.done())
        self.executor.finish.set()
        await asyncio.wait_for(running, 10)
        self.assertEqual(self.messages(), ["node result"])
        self.assertEqual(self.status(evt), "done")
