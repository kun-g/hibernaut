# 12-04 (fruit, sess_2864f0c8867a): a finished SDE task this host had delivered (PR open on its hb/* branch) got its
# next message on the node mbp-auto. The node made a new worktree and branch, and its delivery opened a second PR
# titled with the message's first sentence. The task goes on where it was delivered: the same branch (its worktree
# when this machine has it, otherwise checked out from the remote), the same PR, the PR's title kept.
from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import patch

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.delivery import DeliveryRecord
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

INBOX = "proj:x"
KEY = "feishu:thread:t1"
BRANCH = "hb/task-172"
TITLE = "#303 手机当前库存按 A 稿调整"
MESSAGE = "接续原群指派「#303 手机当前库存按 A 稿调整」。先核对原 PR，再完成原范围内的调整与验证。"


class TestNodeContinuesDelivery(DeliveryCase):
    def setUp(self) -> None:
        super().setUp()
        self.enterContext(empty_project_guidance())
        # What the host delivered earlier: hb/task-172 pushed and its PR #1 open.
        host = self.clone("host", BRANCH)
        (host / "stock.css").write_text(".stock { font: brush; }\n")
        git(host, "add", "-A")
        git(host, "commit", "-qm", "stock font")
        git(host, "push", "-q", "origin", BRANCH)
        self.delivered = git(host, "rev-parse", "HEAD")
        state = self.gh_state()
        state.update(next_number=2, prs=[{"number": 1, "url": "https://github.example/o/r/pull/1", "state": "OPEN",
                                          "head": BRANCH, "base": "main", "title": TITLE, "body": "first delivery"}])
        self.state_file.write_text(json.dumps(state))

    def _host_sde(self, workdir: Path) -> SDEExecutor:
        db = SQLiteDatabase(self.root / "host.db")
        self.addCleanup(db.close)
        workspaces = SQLiteWorkspaceStore(db)
        workspaces.reserve_creating(work_key=KEY, repo_checkout=str(self.root / "host"), workdir=str(workdir),
                                    branch=BRANCH, inbox_id=INBOX)
        workspaces.mark_ready(KEY, workdir=str(workdir), branch=BRANCH)
        store = SQLiteDeliveryStore(db)
        store.save(KEY, DeliveryRecord(state="pr_open", branch=BRANCH, pushed_sha=self.delivered,
                                       verified_sha=self.delivered, pr_number=1,
                                       pr_url="https://github.example/o/r/pull/1").to_dict())
        return self._sde(db, workspaces, store, {})

    def _sde(self, db: SQLiteDatabase, workspaces: SQLiteWorkspaceStore, store: SQLiteDeliveryStore,
             checkouts: dict[str, str]) -> SDEExecutor:
        launcher = ClaudeCodeLauncher(name="fake", command="false")
        return SDEExecutor(
            profile=ClaudeCodeProfile(name="sde", launcher=launcher), options=SDEOptions(review=False), reviewer=None,
            worktree_manager=OrcaWorktreeManager(workspace_store=workspaces,
                                                 session_store=SQLiteSessionStoreAdapter(db), backend="git"),
            inbox_checkout_map=checkouts, tasks=SQLiteTaskMetadataStore(db),
            delivery=FixtureDelivery(self.config, store, env=self.env, sleep=self.sleeps.append),
        )

    def _continue_on_node(self, node_checkout: Path, host_workdir: Path,
                          rounds: tuple[Callable[[], None], ...] = (lambda: None,)) -> tuple[Any, list[str]]:
        # Each round runs its setup, then sends the next message of the session through the bridge.
        host = self._host_sde(host_workdir)
        db = SQLiteDatabase(self.root / "node.db")
        self.addCleanup(db.close)
        node_workspaces = SQLiteWorkspaceStore(db)
        node_sde = self._sde(db, node_workspaces, SQLiteDeliveryStore(db), {INBOX: str(node_checkout)})
        prompts: list[str] = []
        self.outcomes: list[Emit | Suspend] = []

        async def develop(sde: SDEExecutor, session_id: str, native: str | None, state: Any, prompt: str, caps: Any,
                          progress: Any = None) -> tuple[dict[str, Any], str | None]:
            prompts.append(prompt)
            workdir = Path(state.workdir)
            (workdir / "stock.css").write_text(".stock { font: brush; } .num { font-size: 1.15em; }\n")
            git(workdir, "add", "-A")
            git(workdir, "commit", "-qm", "stock numbers")
            return dev(code_change=True)["output"], "node-cli"

        async def scenario() -> None:
            affinity = WorkspaceAffinityStore(self.root / "aff.db")
            hub = RunnerRelayHub(shared_token="test", affinity=affinity)
            node = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=1,
                                        executors_by_project={"demo": {"sde": node_sde}})
            hub.register_local_node(node)
            bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", legacy=host)
            session = SessionRef(session_id="sess_2864f0c8867a", inbox_id=INBOX, executor_id="sde",
                                 executor_session_id="old-host-cli", correlation_key=KEY, work_key=KEY)
            try:
                for n, setup in enumerate(rounds):
                    setup()
                    event = Event(inbox_id=INBOX, source="agent:forward", external_id=f"forward:{n}",
                                  payload={"text": MESSAGE, "supplement": True}, session_id=session.session_id,
                                  correlation_key=KEY)
                    with patch.object(SDEExecutor, "_develop", develop):
                        outcome = await bridge.execute([event], session, HubMemoryCaps(FakePermissions({})))
                    assert isinstance(outcome, (Emit, Suspend)), outcome
                    self.outcomes.append(outcome)
                    if getattr(self, "host_id_lost", False):
                        # As after a wait for the node: the session no longer names the host's CLI session.
                        session = replace(session, executor_session_id="")
                    elif outcome.executor_session_id is not None:
                        # As the worker stores it: None keeps the session's ID.
                        session = replace(session, executor_session_id=outcome.executor_session_id)
            finally:
                await hub.stop()
                affinity.close()
                node.close()

        asyncio.run(scenario())
        records = node_workspaces.list_all()
        return self.outcomes[-1], [*([records[0].workdir, records[0].branch] if records else ["", ""]), *prompts]

    def _assert_same_pr(self, outcome: Emit) -> None:
        prs = self.gh_state()["prs"]
        self.assertEqual([(p["number"], p["head"], p["title"]) for p in prs], [(1, BRANCH, TITLE)], outcome.messages)
        self.assertEqual(self.gh_calls("create"), [])
        head = self.remote_head(BRANCH)
        self.assertNotEqual(head, self.delivered, outcome.messages)
        self.assertEqual(git(self.bare, "merge-base", "--is-ancestor", self.delivered, head), "")
        self.assertIn("stock numbers", git(self.bare, "log", "--format=%s", BRANCH))
        self.assertIn("https://github.example/o/r/pull/1", outcome.messages[0])

    def test_the_original_worktree_on_this_machine_is_used_again(self) -> None:
        node_checkout = self.clone("node", None)
        original = self.root / "worktrees" / "hb-task-172"
        git(node_checkout, "fetch", "-q", "origin")
        git(node_checkout, "worktree", "add", "-q", "-b", BRANCH, str(original), f"origin/{BRANCH}")
        outcome, (workdir, branch, prompt) = self._continue_on_node(node_checkout, original)
        self._assert_same_pr(outcome)
        self.assertEqual((Path(workdir), branch), (original.resolve(), BRANCH))
        self.assertIn("Moved from the control host", prompt)

    def test_another_machine_checks_out_the_delivered_branch(self) -> None:
        node_checkout = self.clone("node", None)
        outcome, (workdir, branch, _) = self._continue_on_node(node_checkout, Path("/elsewhere/hb-task-172"))
        self._assert_same_pr(outcome)
        self.assertEqual((Path(workdir).name, branch), ("hb-task-172", BRANCH))
        self.assertIn("stock font", git(Path(workdir), "log", "--format=%s"))

    def test_a_pr_closed_meanwhile_is_not_replaced(self) -> None:
        state = self.gh_state()
        state["prs"][0]["state"] = "CLOSED"
        self.state_file.write_text(json.dumps(state))
        outcome, _ = self._continue_on_node(self.clone("node", None), Path("/elsewhere/hb-task-172"))
        # The delivery stops and asks a person, instead of opening a second PR.
        self.assertIsInstance(outcome, Suspend)
        self.assertIn("本任务的 PR #1 已被关闭，没有再开新 PR", outcome.prompt)
        self.assertEqual(self.gh_calls("create"), [])
        self.assertEqual(len(self.gh_state()["prs"]), 1)

    def test_a_branch_gone_everywhere_is_told_and_starts_afresh(self) -> None:
        git(self.bare, "branch", "-D", BRANCH)
        outcome, (_, branch, prompt) = self._continue_on_node(self.clone("node", None), Path("/elsewhere/x"))
        self.assertNotEqual(branch, BRANCH)
        self.assertIn(f"not on {BRANCH} of https://github.example/o/r/pull/1", prompt)
        self.assertIn("PR #2 created", outcome.messages[0])

    def test_a_node_that_could_not_take_the_task_over_gets_the_handover_again(self) -> None:
        node_checkout = self.clone("node", None)
        url = git(node_checkout, "remote", "get-url", "origin")

        def cut() -> None:
            git(node_checkout, "remote", "set-url", "origin", str(self.root / "unreachable.git"))

        def mend() -> None:
            git(node_checkout, "remote", "set-url", "origin", url)

        outcome, (workdir, branch, *prompts) = self._continue_on_node(node_checkout, Path("/elsewhere/x"), (cut, mend))
        first = self.outcomes[0]
        self.assertEqual(first.status, "failed", first.messages)
        self.assertIsNone(first.executor_session_id)
        self.assertEqual((Path(workdir).name, branch), ("hb-task-172", BRANCH))
        self.assertIn("Moved from the control host", prompts[-1])
        self._assert_same_pr(outcome)

    def test_a_reused_worktree_behind_the_pr_catches_up(self) -> None:
        node_checkout = self.clone("node", None)
        original = self.root / "worktrees" / "hb-task-172"
        git(node_checkout, "fetch", "-q", "origin")
        git(node_checkout, "worktree", "add", "-q", "-b", BRANCH, str(original), f"origin/{BRANCH}")
        other = self.clone("other", None)
        git(other, "checkout", "-q", BRANCH)
        git(other, "commit", "-q", "--allow-empty", "-m", "pushed from another machine")
        git(other, "push", "-q", "origin", BRANCH)
        self.delivered = git(other, "rev-parse", "HEAD")
        outcome, _ = self._continue_on_node(node_checkout, original)
        self._assert_same_pr(outcome)

    def test_a_failed_first_turn_after_a_node_wait_still_goes_on_with_the_pr(self) -> None:
        # The handover reached the node once; its delivery record keeps the PR for the next message.
        self.host_id_lost = True
        node_checkout = self.clone("node", None)
        url = git(node_checkout, "remote", "get-url", "origin")
        rounds = (lambda: git(node_checkout, "remote", "set-url", "origin", str(self.root / "unreachable.git")),
                  lambda: git(node_checkout, "remote", "set-url", "origin", url))
        outcome, (workdir, branch, *prompts) = self._continue_on_node(node_checkout, Path("/elsewhere/x"), rounds)
        self.assertEqual(self.outcomes[0].status, "failed")
        self.assertNotIn("Moved from the control host", prompts[-1])
        self.assertEqual((Path(workdir).name, branch), ("hb-task-172", BRANCH))
        self._assert_same_pr(outcome)
