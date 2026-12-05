import asyncio
import threading

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AUTONOMOUS_ENVELOPE_KEY, pack_envelope
from agent_runtime.core.models import Emit, Event
from runner.protocol import RunRequest
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from runner.transport.ws_protocol import recv_json, send_json, server_handshake

HEARTBEAT = 0.05


class Tunnel:
    # Stands in for the NetBird tunnel between node and hub: while paused, bytes wait and arrive once it resumes,
    # as TCP retransmits them after the tunnel is rebuilt.
    def __init__(self, upstream_port: int) -> None:
        self._upstream_port = upstream_port
        self.open = asyncio.Event()
        self.open.set()
        self.dials = 0

    async def _pump(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                await self.open.wait()
                writer.write(data)
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.dials += 1
        up_reader, up_writer = await asyncio.open_connection("127.0.0.1", self._upstream_port)
        await asyncio.gather(self._pump(reader, up_writer), self._pump(up_reader, writer))

    async def start(self) -> int:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        return self._server.sockets[0].getsockname()[1]

    def close(self) -> None:
        self._server.close()


def _request(run_id: str) -> RunRequest:
    event = Event(inbox_id="demo:main", source="test", external_id="1", payload={})
    return RunRequest(run_id=run_id, executor_id="sde", namespace="hb", project_key="demo", prompt="",
                      owner_scope=event.inbox_id, work_key="task", readonly=False, autonomous=True,
                      metadata={AUTONOMOUS_ENVELOPE_KEY: pack_envelope(events=[event], session=None, work_key="task")})


def test_a_run_outlives_a_tunnel_pause_longer_than_two_heartbeats(tmp_path):
    async def run():
        started, finish = threading.Event(), threading.Event()
        launched = []

        class Executor:
            async def execute(self, events, session, caps):
                launched.append(1)
                started.set()
                await asyncio.to_thread(finish.wait, 5)
                return Emit(messages=("done",))

        affinity = WorkspaceAffinityStore(tmp_path / "affinity.db")
        hub = RunnerRelayHub(shared_token="tok", affinity=affinity, heartbeat_seconds=HEARTBEAT,
                             stale_after_seconds=1.5)
        _, hub_port = await hub.start("127.0.0.1", 0)
        tunnel = Tunnel(hub_port)
        port = await tunnel.start()
        node = AutonomousNodeDaemon(runner_id="node", max_concurrent=1, executors_by_project={"demo": {"sde": Executor()}})
        agent = RunnerRelayAgent(daemon=node, hub_url=f"ws://127.0.0.1:{port}/ws/runner", token="tok",
                                 min_silence_seconds=3 * HEARTBEAT)
        try:
            await agent.start()
            await agent.wait_connected()
            submit = asyncio.create_task(hub.run(_request("run_pause")))
            assert await asyncio.to_thread(started.wait, 3)
            # Eight heartbeats with nothing getting through: the old rule (two heartbeats, three on the node) dropped it.
            tunnel.open.clear()
            await asyncio.sleep(8 * HEARTBEAT)
            tunnel.open.set()
            finish.set()
            result = await asyncio.wait_for(submit, 5)
            assert result.status == "succeeded"
            assert launched == [1]
            assert agent.conn_epoch == 1 and tunnel.dials == 1
            assert hub.registry.get("node").online
        finally:
            await agent.stop()
            await hub.stop()
            tunnel.close()
            node.close()
            affinity.close()

    asyncio.run(run())


def test_the_node_waits_as_long_as_its_hub_before_redialing(tmp_path):
    async def run():
        dials: list[float] = []
        redialed = asyncio.Event()

        async def silent_hub(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            dials.append(asyncio.get_running_loop().time())
            if len(dials) > 1:
                redialed.set()
            await server_handshake(reader, writer, expected_path="/ws/runner")
            await recv_json(reader, writer, expect_masked=True, send_masked=False)
            await send_json(writer, {"type": "welcome", "runner_id": "node", "conn_epoch": len(dials),
                                     "heartbeat_sec": HEARTBEAT, "stale_after_sec": 0.6}, mask=False)
            await reader.read()
            writer.close()

        server = await asyncio.start_server(silent_hub, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        node = AutonomousNodeDaemon(runner_id="node", max_concurrent=1, executors_by_project={})
        agent = RunnerRelayAgent(daemon=node, hub_url=f"ws://127.0.0.1:{port}/ws/runner", token="tok",
                                 reconnect_delays=(0.01,), min_silence_seconds=3 * HEARTBEAT)
        try:
            await agent.start()
            await asyncio.wait_for(redialed.wait(), 5)
            # The hub allows 0.6 s, so the node gives up a heartbeat after that, not after its own three heartbeats.
            assert dials[1] - dials[0] >= 0.6 + HEARTBEAT
        finally:
            await agent.stop()
            server.close()
            node.close()

    asyncio.run(run())
