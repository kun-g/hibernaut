# The pool admits work per Runner: local work needs one of this host's slots ([runner.local] max_concurrent), work of
# an executor sent to relay nodes needs none, and a worker starts for each admitted inbox.
import asyncio
import contextlib
import io
import json
import socket
from unittest.mock import patch

from agent_runtime.adapters.channels.channels import WebhookHTTPServer
from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.app.bootstrap import RunnerHandle
from agent_runtime.app.config import load_config, parse_config
from agent_runtime.app.main import build_daemon_from_config, concurrency_limits, serve_configured
from tests.support.http_listener import serve_with_short_poll
from tests.unit.test_concurrency_limits import TASKS, PoolCase

REMOTE = "remote-claude"


def _relay(**extra):
    return {"enabled": True, "mode": "relay", "listen_port": 0, "token_file": "relay.token", "executors": [REMOTE],
            **extra}


def test_only_relay_executors_are_remote(tmp_path):
    base = {"runtime": {"db_path": str(tmp_path / "hb.db"), "memory_root": str(tmp_path / "m")},
            "executors": {"claude": {"command": "claude"}, REMOTE: {"command": "/usr/bin/false"}}}
    relay = parse_config({**base, "runner": _relay()}, base_dir=tmp_path)
    assert concurrency_limits(relay).remote_executors == frozenset({REMOTE})
    local = parse_config({**base, "runner": {"enabled": True, "mode": "in_process", "executors": ["claude"]}},
                         base_dir=tmp_path)
    assert concurrency_limits(local).remote_executors == frozenset()
    off = parse_config({**base, "runner": {**_relay(), "enabled": False}}, base_dir=tmp_path)
    assert concurrency_limits(off).remote_executors == frozenset()



def test_only_remote_agents_without_an_explicit_limit_are_bounded_by_capacity(tmp_path):
    # The default bound is not a policy limit: it counts only the agent's Runs sent to the nodes.
    raw = {"runtime": {"db_path": str(tmp_path / "hb.db"), "memory_root": str(tmp_path / "m")},
           "executors": {"claude": {"command": "claude"}, REMOTE: {"command": "/usr/bin/false"}},
           "runner": {**_relay(), "local": {"max_concurrent": 3}}}
    limits = concurrency_limits(parse_config(raw, base_dir=tmp_path))
    assert limits.agents == {} and limits.remote_unbounded == frozenset({REMOTE})
    raw["executors"][REMOTE]["max_concurrency"] = 2
    limits = concurrency_limits(parse_config(raw, base_dir=tmp_path))
    assert limits.executors == {REMOTE: 2} and limits.remote_unbounded == frozenset()

class _ProbeRunner(RunnerHandle):
    # The relay hub replaced by the probe: each bridged executor runs in-process and is counted like the others.
    def __init__(self, link, probe):
        super().__init__(link, port=None)  # type: ignore[arg-type]
        self._probe = probe

        self.nodes = 0
        self.listener = None

    def bridge(self, executor_id, project, *, host_slots=None):
        return self._probe.executor(executor_id)

    def node_capacity(self):
        return self.nodes

    def watch_nodes(self, listener):
        self.listener = listener

    def set_nodes(self, slots):
        self.nodes = slots
        if self.listener is not None:
            self.listener()


class RemoteCase(PoolCase):
    def raw(self, *, max_concurrency=1, remote_limit=None, executors=None, projects=None, agents=None, relay=None,
            bindings=None):
        remote = {} if remote_limit is None else {"max_concurrency": remote_limit}
        raw = super().raw(executors={REMOTE: remote, **(executors or {})}, projects=projects or {"a": TASKS})
        del raw["runtime"]["max_concurrency"]
        if bindings is not None:
            raw["runtime"]["inbox_bindings"] = bindings
        if agents is not None:
            raw["agents"] = agents
        raw["runner"] = {**_relay(**({} if relay is None else {"executors": relay})),
                         "local": {"max_concurrent": max_concurrency}}
        return raw

    def build(self, config):
        if not hasattr(self, "runner"):
            self.runner = _ProbeRunner(config.runner, self.probe)
        return build_daemon_from_config(config, database=SQLiteDatabase(), runner=self.runner)

    @contextlib.asynccontextmanager
    async def daemon(self, **limits):
        daemon = self.build(parse_config(self.raw(**limits), base_dir=self.root))
        stop = asyncio.Event()
        runs = asyncio.create_task(daemon.pool.run_forever(stop))
        self._seq = 0
        try:
            yield daemon
        finally:
            self.probe.release(*self.probe.gates)
            stop.set()
            await asyncio.wait_for(runs, 10)
            daemon.close()

    def remote(self, daemon, inbox_id, text, **payload):
        return self.post(daemon, inbox_id, text, agent_id=REMOTE, **payload)


class TestFullHost(RemoteCase):
    async def test_remote_runs_start_while_local_work_fills_this_host(self):
        async with self.daemon(remote_limit=2) as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            await self.until(lambda: self.probe.active_texts() == ["block-local"])
            for n in range(3):
                self.remote(daemon, f"proj:a:ro-{n}", f"block-ro-{n}")
            self.post(daemon, "proj:a:sde-2", "block-local-2")
            await self.until(lambda: len(self.probe.active) == 3)
            await self.observe_for(0.1)
            self.assertEqual(self.probe.active_texts(), ["block-local", "block-ro-0", "block-ro-1"])
            # A finished remote run admits the next remote one, not the waiting local one.
            self.probe.release("block-ro-0")
            await self.until(lambda: "block-ro-2" in self.probe.started)
            await self.observe_for(0.1)
            self.assertNotIn("block-local-2", self.probe.started)
            self.probe.release("block-local")
            await self.until(lambda: "block-local-2" in self.probe.started)
            self.probe.release(*self.probe.gates)
            await self.idle(daemon)
        self.assertEqual(self.probe.peak("executor", REMOTE), 2)
        self.assertEqual(self.probe.peak("executor", "claude"), 1)

    async def test_workers_start_for_every_admitted_inbox(self):
        async with self.daemon(remote_limit=4) as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            for n in range(4):
                self.remote(daemon, f"proj:a:ro-{n}", f"block-ro-{n}")
            await self.until(lambda: len(self.probe.active) == 5)
            workers = {w._worker_id for w in daemon.pool._active.values()}
            self.assertEqual(len(workers), 5)
            self.probe.release(*self.probe.gates)
            await self.idle(daemon)
        self.assertEqual(self.probe.peak("executor", "claude"), 1)
        self.assertEqual(self.probe.peak("all", ""), 5)


class TestRemoteSlotKeepsToRemoteWork(RemoteCase):
    async def test_local_work_behind_a_remote_run_in_the_same_inbox_waits_for_a_local_slot(self):
        async with self.daemon() as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            self.remote(daemon, "proj:a:ro", "block-ro", key="ro")
            await self.until(lambda: self.probe.active_texts() == ["block-local", "block-ro"])
            # Arrives while the inbox runs on its remote slot.
            self.post(daemon, "proj:a:ro", "local-after", key="chat")
            self.probe.release("block-ro")
            await self.until(lambda: "block-ro" in self.probe.finished)
            await self.waiting_for_quota(daemon, "proj:a:ro")
            await self.observe_for(0.1)
            self.assertNotIn("local-after", self.probe.started)
            self.probe.release("block-local")
            await self.until(lambda: "local-after" in self.probe.finished)
            await self.idle(daemon)
        self.assertEqual(self.probe.peak("executor", "claude"), 1)


class TestLifecycleWithRemoteRuns(RemoteCase):
    async def test_retire_lets_remote_runs_finish_and_hands_over_what_waits(self):
        async with self.daemon(remote_limit=2) as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            self.remote(daemon, "proj:a:ro-0", "block-ro-0")
            self.remote(daemon, "proj:a:ro-1", "block-ro-1")
            await self.until(lambda: len(self.probe.active) == 3)
            self.post(daemon, "proj:a:sde-2", "local-2")
            await self.waiting_for_quota(daemon, "proj:a:sde-2")
            handed: list[str] = []
            daemon.pool.retire(handed.append)
            self.assertEqual(handed, ["proj:a:sde-2"])
            self.remote(daemon, "proj:a:ro-2", "ro-2")
            self.assertEqual(handed[1:], ["proj:a:ro-2"])
            self.probe.release(*self.probe.gates)
            await self.idle(daemon)
            self.assertEqual(sorted(handed[2:]), ["proj:a:ro-0", "proj:a:ro-1", "proj:a:sde"])
            self.assertEqual(sorted(self.probe.started), ["block-local", "block-ro-0", "block-ro-1"])
            self.assertEqual(daemon.pool._limiter.active, 0)
            self.assertEqual(daemon.pool._limiter.local_active, 0)

    async def test_stop_finishes_remote_runs_and_runs_what_already_waits(self):
        daemon = self.build(parse_config(self.raw(), base_dir=self.root))
        self.addCleanup(daemon.close)
        self._seq = 0
        stop = asyncio.Event()
        runs = asyncio.create_task(daemon.pool.run_forever(stop))
        self.post(daemon, "proj:a:sde", "block-local")
        self.remote(daemon, "proj:a:ro", "block-ro")
        await self.until(lambda: len(self.probe.active) == 2)
        self.post(daemon, "proj:a:sde-2", "local-2")
        await self.waiting_for_quota(daemon, "proj:a:sde-2")
        stop.set()
        await self.observe_for(0.05)
        self.assertFalse(runs.done())
        self.probe.release("block-ro")
        await self.observe_for(0.05)
        self.assertFalse(runs.done())
        self.probe.release("block-local")
        await asyncio.wait_for(runs, 10)
        self.assertEqual(self.probe.finished, ["block-ro", "block-local", "local-2"])

    async def test_drain_lets_remote_runs_finish_and_leaves_waiting_work_pending(self):
        async with self.daemon() as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            self.remote(daemon, "proj:a:ro", "block-ro")
            await self.until(lambda: len(self.probe.active) == 2)
            self.post(daemon, "proj:a:sde-2", "local-2")
            await self.waiting_for_quota(daemon, "proj:a:sde-2")
            daemon.pool.drain()
            self.probe.release(*self.probe.gates)
            await self.idle(daemon)
            self.assertEqual(sorted(self.probe.finished), ["block-local", "block-ro"])
            (event,) = daemon.inbox.fetch_pending("proj:a:sde-2")
            self.assertEqual(event.status, "pending")

    async def test_an_unexpected_worker_error_still_ends_the_pool(self):
        daemon = self.build(parse_config(self.raw(), base_dir=self.root))
        self.addCleanup(daemon.close)
        self._seq = 0
        stop = asyncio.Event()
        with patch("agent_runtime.app.main.AgentWorker.process_inbox", side_effect=RuntimeError("boom")):
            runs = asyncio.create_task(daemon.pool.run_forever(stop))
            self.post(daemon, "proj:a:sde", "x")
            with self.assertRaisesRegex(RuntimeError, "boom"):
                await asyncio.wait_for(runs, 10)
        self.assertEqual(daemon.pool._limiter.active, 0)


class TestReloadLocalSlots(RemoteCase):
    @classmethod
    def setUpClass(cls):
        cls.enterClassContext(patch.object(WebhookHTTPServer, "serve_forever", serve_with_short_poll))

    def write(self, **limits):
        raw = self.raw(**limits)
        raw["channels"] = {"host": "127.0.0.1", "port": self.port}
        lines = []
        for section, table in raw.items():
            if section == "runner":
                local = table.pop("local")
                lines += ["[runner]", *(f"{k} = {json.dumps(v)}" for k, v in table.items())]
                lines += ["[runner.local]", *(f"{k} = {json.dumps(v)}" for k, v in local.items())]
                continue
            tables = {section: table} if section in ("runtime", "channels") else {
                f"{section}.{name}": item for name, item in table.items()}
            for name, item in tables.items():
                lines += [f"[{name}]", *(f"{k} = {json.dumps(v)}" for k, v in item.items())]
        self.path.write_text("\n".join(lines) + "\n")

    @contextlib.asynccontextmanager
    async def serving(self, **limits):
        (self.root / "relay.token").write_text("t" * 32)
        self.path = self.root / "hibernaut.toml"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]
        self.stderr = io.StringIO()
        self._seq = 0
        self.write(**limits)
        config = load_config(self.path)
        daemon = self.build(config)
        self.addCleanup(daemon.close)
        stop = asyncio.Event()
        with contextlib.redirect_stderr(self.stderr):
            serving = asyncio.create_task(serve_configured(self.path, config, daemon, stop, reload_interval=0.005,
                                                           outbox_interval_seconds=0.02))
            try:
                yield daemon
            finally:
                self.probe.release(*self.probe.gates)
                stop.set()
                await asyncio.wait_for(serving, 10)

    async def test_a_reload_resizes_this_hosts_slots_and_the_remote_limit(self):
        async with self.serving(remote_limit=1) as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            self.post(daemon, "proj:a:sde-2", "block-local-2")
            self.remote(daemon, "proj:a:ro-0", "block-ro-0")
            self.remote(daemon, "proj:a:ro-1", "block-ro-1")
            await self.until(lambda: len(self.probe.active) == 2)
            await self.observe_for(0.1)
            self.assertEqual(self.probe.active_texts(), ["block-local", "block-ro-0"])
            self.write(max_concurrency=2, remote_limit=2)
            await self.until(lambda: len(self.probe.active) == 4)
            self.assertEqual(self.probe.active_texts(),
                             ["block-local", "block-local-2", "block-ro-0", "block-ro-1"])
            self.probe.release(*self.probe.gates)
            await self.until(lambda: len(self.probe.finished) == 4)
        self.assertIn("[config] Reloaded", self.stderr.getvalue())
        self.assertEqual(self.probe.peak("executor", "claude"), 2)

    async def test_local_work_queued_before_a_fallback_keeps_its_turn_across_a_reload(self):
        async with self.serving(remote_limit=1) as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            await self.until(lambda: self.probe.active_texts() == ["block-local"])
            self.post(daemon, "proj:a:sde-2", "block-local-2")
            await self.waiting_for_quota(daemon, "proj:a:sde-2")
            ticket = asyncio.create_task(daemon.pool.limiter.host_slot(asyncio.Event()))
            await asyncio.sleep(0.01)
            self.write(remote_limit=2)
            await self.until(lambda: "[config] Reloaded" in self.stderr.getvalue())
            self.probe.release("block-local")
            await self.until(lambda: "block-local-2" in self.probe.started)
            self.assertFalse(ticket.done())
            self.probe.release("block-local-2")
            release = await asyncio.wait_for(ticket, 5)
            self.assertIsNotNone(release)
            release()

    async def test_a_reload_that_moves_queued_work_to_another_driver_keeps_its_turn(self):
        # writer runs on claude, which block-local fills; the reload adds a slot, caps claude at 1 and moves writer to
        # sde. The keys writer was refused with are stale: the new slot must not go to the later fallback for them.
        agents = {"writer": {"executor": "claude"}}
        async with self.serving(agents=agents) as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            await self.until(lambda: self.probe.active_texts() == ["block-local"])
            self.post(daemon, "proj:a:w", "block-write", agent_id="writer")
            await self.waiting_for_quota(daemon, "proj:a:w")
            ticket = asyncio.create_task(daemon.pool.limiter.host_slot(asyncio.Event()))
            await asyncio.sleep(0.01)
            self.write(max_concurrency=2, executors={"claude": {"max_concurrency": 1}},
                       agents={"writer": {"executor": "sde"}})
            await self.until(lambda: "block-write" in self.probe.started)
            self.assertFalse(ticket.done())
            self.probe.release("block-local")
            release = await asyncio.wait_for(ticket, 5)
            self.assertIsNotNone(release)
            release()


class TestFallbackOrder(RemoteCase):
    # A fallen-back Run waiting for this host is a ticket from limiter.host_slot(), as RunnerExecutorBridge takes it.
    async def ticket(self, daemon):
        task = asyncio.create_task(daemon.pool.limiter.host_slot(asyncio.Event()))
        await self.observe_for(0.01)
        self.assertFalse(task.done())
        return task

    async def test_a_freed_slot_goes_to_local_work_queued_before_a_fallback(self):
        async with self.daemon() as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            await self.until(lambda: self.probe.active_texts() == ["block-local"])
            self.post(daemon, "proj:a:sde-2", "block-local-2")
            await self.waiting_for_quota(daemon, "proj:a:sde-2")
            ticket = await self.ticket(daemon)
            self.probe.release("block-local")
            await self.until(lambda: "block-local-2" in self.probe.started)
            self.assertFalse(ticket.done())
            self.probe.release("block-local-2")
            release = await asyncio.wait_for(ticket, 5)
            self.assertIsNotNone(release)
            release()
            await self.idle(daemon)

    async def test_a_fallback_waiting_first_goes_before_local_work_queued_later(self):
        async with self.daemon() as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            await self.until(lambda: self.probe.active_texts() == ["block-local"])
            ticket = await self.ticket(daemon)
            self.post(daemon, "proj:a:sde-2", "block-local-2")
            await self.waiting_for_quota(daemon, "proj:a:sde-2")
            self.probe.release("block-local")
            release = await asyncio.wait_for(ticket, 5)
            await self.observe_for(0.05)
            self.assertNotIn("block-local-2", self.probe.started)
            release()
            await self.until(lambda: "block-local-2" in self.probe.started)


class TestWhereARunExecutes(RemoteCase):
    # Whether a Run takes a slot of this host follows the executor the worker will pick: the agent's own entry in the
    # project's registry, where only agents listed in [runner] executors are bridged to the relay nodes.
    async def assert_waits_for_the_local_slot(self, daemon, inbox_id, text, agent):
        self.post(daemon, "proj:a:sde", "block-local")
        await self.until(lambda: self.probe.active_texts() == ["block-local"])
        self.post(daemon, inbox_id, text, agent_id=agent)
        await self.waiting_for_quota(daemon, inbox_id)
        await self.observe_for(0.05)
        self.assertNotIn(text, self.probe.started)
        self.probe.release("block-local")
        await self.until(lambda: text in self.probe.finished)

    async def test_an_alias_of_the_remote_driver_not_listed_for_relay_runs_here(self):
        async with self.daemon(agents={"ro-alias": {"executor": REMOTE}}) as daemon:
            await self.assert_waits_for_the_local_slot(daemon, "proj:a:alias", "alias", "ro-alias")

    async def test_the_remote_executor_outside_a_project_runs_here(self):
        workdir = self.root / "ro-workdir"
        workdir.mkdir()
        bindings = [{"pattern": "sys:ro", "workdir": str(workdir), "checkout_access": "readonly",
                     "default_agent": REMOTE, "agents": [REMOTE]}]
        async with self.daemon(bindings=bindings) as daemon:
            await self.assert_waits_for_the_local_slot(daemon, "sys:ro", "bound", REMOTE)

    async def test_an_alias_listed_for_relay_takes_no_local_slot(self):
        async with self.daemon(agents={"ro-alias": {"executor": REMOTE}}, relay=["ro-alias"]) as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            await self.until(lambda: self.probe.active_texts() == ["block-local"])
            self.post(daemon, "proj:a:alias", "block-alias", agent_id="ro-alias")
            await self.until(lambda: "block-alias" in self.probe.started)
            self.assertEqual(daemon.pool.limiter.local_active, 1)


class TestRemoteBacklog(RemoteCase):
    async def test_online_node_slots_are_used_whatever_runs_here_under_the_same_agent(self):
        # One local slot, a node with 3 online: a local Run of the same agent outside a project does not hold the node back.
        workdir = self.root / "ro-workdir"
        workdir.mkdir()
        bindings = [{"pattern": "sys:ro", "workdir": str(workdir), "checkout_access": "readonly",
                     "default_agent": REMOTE, "agents": [REMOTE]}]
        async with self.daemon(bindings=bindings) as daemon:
            self.runner.set_nodes(3)
            self.post(daemon, "sys:ro", "block-here", agent_id=REMOTE)
            await self.until(lambda: self.probe.active_texts() == ["block-here"])
            for n in range(3):
                self.remote(daemon, f"proj:a:ro-{n}", f"block-ro-{n}")
            await self.until(lambda: len(self.probe.active) == 4)
            self.probe.release("block-here", *(f"block-ro-{n}" for n in range(3)))
            await self.idle(daemon)

    async def test_a_node_coming_online_admits_waiting_remote_work(self):
        async with self.daemon() as daemon:
            for n in range(4):
                self.remote(daemon, f"proj:a:ro-{n}", f"block-ro-{n}")
            await self.until(lambda: len(self.probe.active) == 1)
            await self.observe_for(0.05)
            self.assertEqual(len(self.probe.active), 1)
            self.runner.set_nodes(2)
            await self.until(lambda: len(self.probe.active) == 3)
            self.probe.release(*(f"block-ro-{n}" for n in range(4)))
            await self.idle(daemon)

    async def test_without_a_limit_remote_work_is_capped_at_this_hosts_slots(self):
        # All nodes offline: every remote Run would fall back here, so more of them than this host's slots only wait.
        async with self.daemon(max_concurrency=2) as daemon:
            self.post(daemon, "proj:a:sde", "block-local")
            for n in range(20):
                self.remote(daemon, f"proj:a:ro-{n}", f"block-ro-{n}")
            await self.until(lambda: len(self.probe.active) == 3)
            await self.observe_for(0.1)
            self.assertEqual(len(daemon.pool._tasks), 3)
            self.assertEqual(self.probe.peak("executor", REMOTE), 2)
            self.probe.release("block-local", *(f"block-ro-{n}" for n in range(20)))
            await self.idle(daemon)

    async def test_an_explicit_remote_limit_is_kept(self):
        async with self.daemon(max_concurrency=1, remote_limit=3) as daemon:
            for n in range(5):
                self.remote(daemon, f"proj:a:ro-{n}", f"block-ro-{n}")
            await self.until(lambda: len(self.probe.active) == 3)
            await self.observe_for(0.1)
            self.assertEqual(self.probe.peak("executor", REMOTE), 3)
            self.probe.release(*(f"block-ro-{n}" for n in range(5)))
            await self.idle(daemon)


class TestWorkerStartFailure(RemoteCase):
    async def test_a_factory_error_leaves_no_inbox_held(self):
        daemon = self.build(parse_config(self.raw(max_concurrency=2), base_dir=self.root))
        self.addCleanup(daemon.close)
        self._seq = 0
        factory = daemon.pool._worker_factory

        def flaky(inbox_id, worker_id):
            if inbox_id == "proj:a:second":
                raise RuntimeError("boom")
            return factory(inbox_id, worker_id)

        daemon.pool._worker_factory = flaky
        self.post(daemon, "proj:a:first", "block-first")
        self.post(daemon, "proj:a:second", "block-second")
        with self.assertRaisesRegex(RuntimeError, "boom"):
            await asyncio.wait_for(daemon.pool.run_forever(asyncio.Event()), 10)
        self.assertEqual(daemon.pool._active, {})
        self.assertEqual(daemon.pool.limiter.active, 0)
        self.assertEqual(daemon.pool.limiter.local_active, 0)

