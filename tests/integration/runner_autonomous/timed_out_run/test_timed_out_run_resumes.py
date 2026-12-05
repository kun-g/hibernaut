# 12-04 (MBP, pr-228): the follow-up Run committed its fix, and the delivery step merged the base, set the version and
# ran the checks when the autonomous time limit came. The checks ran on for 111 s after it, nothing was pushed, and
# the control host took the timeout as the end of the task. The Run stops at the limit, its commits stay in the
# node's worktree, and the next Run goes on there: same branch, one PR with all of it.
from __future__ import annotations

import asyncio
import os
import time
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import patch

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.adapters.executor_cli import OrcaWorktreeManager
from agent_runtime.adapters.executor_cli.claude_code import ClaudeCodeLauncher, ClaudeCodeProfile
from agent_runtime.adapters.executor_cli.sde import SDEExecutor, SDEOptions
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteDeliveryStore, SQLiteSessionStoreAdapter
from agent_runtime.adapters.storage_sqlite.tasks import SQLiteTaskMetadataStore
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore
from agent_runtime.core.models import Emit, Event, SessionRef, Suspend
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakePermissions, HubMemoryCaps
from tests.support.empty_guidance import empty_project_guidance
from tests.support.pr_delivery import DeliveryCase, FixtureDelivery, git
from tests.support.sde_executor import dev

INBOX = "proj:hibernaut:sde:pr-228-followup"
KEY = "pr-228"
# Long enough for a Run's git and delivery steps on a slow machine; the first one waits in its checks.
LIMIT_SECONDS = 10.0


def _gone(pid: int) -> bool:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.05)
    return False


class TestTimedOutRun(DeliveryCase):
    def setUp(self) -> None:
        super().setUp()
        self.enterContext(empty_project_guidance())
        self.slow = self.root / "slow-checks"
        self.test_worker = self.root / "worker.pid"
        # The checks run as long as a full test suite under load while the marker is there, in a process of their own
        # (as pytest's workers).
        self.config = replace(self.config, checks=(("/bin/sh", "-c",
                              f'if [ -f "{self.slow}" ]; then sleep 60 & echo $! > "{self.test_worker}"; wait; fi'),))

    def _node_sde(self, checkout: Path) -> tuple[SDEExecutor, SQLiteWorkspaceStore]:
        db = SQLiteDatabase(self.root / "node.db")
        self.addCleanup(db.close)
        workspaces = SQLiteWorkspaceStore(db)
        launcher = ClaudeCodeLauncher(name="fake", command="false")
        sde = SDEExecutor(
            profile=ClaudeCodeProfile(name="sde", launcher=launcher), options=SDEOptions(review=False), reviewer=None,
            worktree_manager=OrcaWorktreeManager(workspace_store=workspaces,
                                                 session_store=SQLiteSessionStoreAdapter(db), backend="git"),
            inbox_checkout_map={INBOX: str(checkout)}, tasks=SQLiteTaskMetadataStore(db),
            delivery=FixtureDelivery(self.config, SQLiteDeliveryStore(db), env=self.env, sleep=self.sleeps.append),
        )
        return sde, workspaces

    def test_the_next_run_goes_on_from_the_timed_out_runs_commits(self) -> None:
        sde, workspaces = self._node_sde(self.clone("node", None))
        seen: list[tuple[str, str, str]] = []

        async def develop(_: SDEExecutor, session_id: str, native: str | None, state: Any, prompt: str, caps: Any,
                          progress: Any = None) -> tuple[dict[str, Any], str | None]:
            workdir = Path(state.workdir)
            seen.append((str(workdir), git(workdir, "log", "--format=%s"), prompt))
            (workdir / "calc.py").write_text(f"def divide(a, b):\n    return a / b  # step {len(seen)}\n")
            git(workdir, "add", "-A")
            git(workdir, "commit", "-qm", f"step {len(seen)}")
            return dev(code_change=True)["output"], f"cli-{len(seen)}"

        outcomes: list[Emit | Suspend] = []
        pushed_first: list[str] = []
        stopped: list[bool] = []
        took: list[float] = []

        async def scenario() -> None:
            affinity = WorkspaceAffinityStore(self.root / "aff.db")
            hub = RunnerRelayHub(shared_token="test", affinity=affinity)
            node = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=2, executors_by_project={"demo": {"sde": sde}})
            hub.register_local_node(node)
            bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo",
                                            timeout_seconds=LIMIT_SECONDS)
            session = SessionRef(session_id="sess_2348941a2314", inbox_id=INBOX, executor_id="sde",
                                 correlation_key=KEY, work_key=KEY)
            batch = [Event(inbox_id=INBOX, source="agent:forward", external_id="forward:evt_8481ab22a69e:0",
                           payload={"requirements": "修复离线合并回收"}, session_id=session.session_id,
                           correlation_key=KEY)]
            try:
                with patch.object(SDEExecutor, "_develop", develop):
                    for _ in range(2):
                        started = time.monotonic()
                        outcome = await bridge.execute(batch, session, HubMemoryCaps(FakePermissions({})))
                        took.append(time.monotonic() - started)
                        assert isinstance(outcome, (Emit, Suspend)), outcome
                        outcomes.append(outcome)
                        if not isinstance(outcome, Suspend):
                            break
                        pushed_first.append(git(self.bare, "branch", "--list", "hb/*"))
                        worker = int(self.test_worker.read_text())
                        stopped.append(_gone(worker))
                        # As the worker keeps a suspended session, and the timer that wakes it.
                        self.slow.unlink()
                        session = replace(session, status="suspended", checkpoint=outcome.session_checkpoint,
                                          pending_request_id=outcome.request_id,
                                          executor_session_id=outcome.executor_session_id)
                        batch = [Event(inbox_id=INBOX, source="timer:follow_up", external_id="wake",
                                       payload={"event_type": "suspend.elapsed",
                                                "approval_request_id": outcome.request_id},
                                       session_id=session.session_id)]
            finally:
                await hub.stop()
                affinity.close()
                node.close()

        self.slow.touch()
        asyncio.run(scenario())

        first, last = outcomes
        # The first Run reached the limit in its checks and stopped there, not when they would have finished.
        self.assertIsInstance(first, Suspend)
        self.assertLess(took[0], LIMIT_SECONDS + 15)
        waiting = AutonomousCheckpoint.load(first.session_checkpoint)
        assert waiting is not None
        self.assertEqual((waiting.waiting_node, waiting.runner_id, waiting.timeouts), (True, "mbp-auto", 1))
        self.assertEqual(pushed_first, [""])
        self.assertEqual(stopped, [True])

        # The second Run is in the same worktree with the first one's commit, told to go on from it.
        [(workdir, before, _), (again, log, prompt)] = seen
        self.assertEqual(again, workdir)
        self.assertNotIn("step 1", before)
        self.assertIn("step 1", log.splitlines())
        self.assertIn("The previous run timed out", prompt)
        self.assertIn("修复离线合并回收", prompt)

        # Delivered from that branch: one PR with both Runs' work.
        self.assertIsInstance(last, Emit)
        assert isinstance(last, Emit)
        [record] = workspaces.list_all()
        self.assertEqual(Path(record.workdir), Path(workdir))
        prs = self.gh_state()["prs"]
        self.assertEqual([(p["number"], p["head"]) for p in prs], [(1, record.branch)], last.messages)
        pushed = git(self.bare, "log", "--format=%s", record.branch).splitlines()
        self.assertIn("step 1", pushed)
        self.assertIn("step 2", pushed)
