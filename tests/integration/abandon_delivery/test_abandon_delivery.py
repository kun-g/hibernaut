import unittest

from agent_runtime.adapters.channels.mcp_server import MCPServerAdapter
from agent_runtime.adapters.delivery import DeliveryRecord
from agent_runtime.adapters.executor_cli import CommandResult
from agent_runtime.adapters.executor_cli.abandon import abandon_delivery
from agent_runtime.adapters.executor_cli.worktree import _default_runner
from agent_runtime.adapters.storage_sqlite import SQLiteOpenRunStore
from agent_runtime.core.models import SessionRef
from agent_runtime.engine.handler import EventHandler
from tests.support.fakes import InMemoryLock, InMemoryPermission
from tests.support.pr_delivery import git
from tests.support.reclaim_sweep import INBOX, SweepCase

REF = "refs/hb-abandoned/hb/task-9"


class AbandonCase(SweepCase):
    def setUp(self):
        super().setUp()
        self.commands: list[list[str]] = []

    def runner(self, cmd, cwd):
        self.commands.append(list(cmd))
        if cmd[0] == "gh":
            return self.gh[cmd[cmd.index("--state") + 1]]
        return _default_runner(cmd, cwd)

    def failed_delivery(self):
        # The case of the issue: local commits, the delivery's repository check failed, nothing pushed, and the
        # developer session closed afterwards (the task was a duplicate).
        self.commit("x = 1\n")
        self.commit("x = 2\n")
        failing = self.delivery(checks=(("/bin/sh", "-c", "echo boom; exit 1"),))
        rec = failing.deliver(self.request(self.wt, work_key="task:9"), permissions=InMemoryPermission())
        self.assertEqual(rec.state, "local")
        self.assertTrue(rec.problem)
        self.sessions.save(SessionRef(session_id="dev-1", inbox_id=INBOX, correlation_key="task:9",
                                      work_key="task:9", status="active"))
        self.sessions.close_session("dev-1")
        return git(self.wt, "rev-parse", "HEAD")

    def abandon(self, reason="duplicate of #12"):
        return abandon_delivery("task:9", reason=reason, actor="ops", manager=self.manager(self.usage.blockers),
                                deliveries=self.deliveries, activity=self.usage.activity)

    def record(self):
        return DeliveryRecord.from_dict(self.deliveries.get("task:9"))

    def ref(self):
        return git(self.primary, "for-each-ref", "--format=%(objectname)", REF)

    def pushes(self):
        return [c for c in self.commands if c[:2] == ["git", "push"]]


class TestAbandonedDeliveryIsReclaimed(AbandonCase, unittest.TestCase):
    def test_a_failed_delivery_of_a_closed_session_is_abandoned_then_swept_without_pushing(self):
        head = self.failed_delivery()
        sweeper = self.sweeper()
        [kept] = sweeper.sweep_once()
        self.assertFalse(kept.reclaimed)
        self.assertIn("delivery is unfinished", kept.reason)
        refused = self.manager(self.usage.blockers).reclaim("task:9")
        self.assertFalse(refused.reclaimed)
        self.assertIn("delivery is unfinished", refused.reason)

        result = self.abandon()
        self.assertTrue(result.abandoned, result.reason)
        self.assertEqual(result.head, head)
        rec = self.record()
        self.assertEqual(rec.state, "abandoned")
        self.assertEqual((rec.abandon_reason, rec.abandon_by, rec.abandon_head), ("duplicate of #12", "ops", head))
        self.assertTrue(rec.abandon_at)
        self.assertEqual(rec.problem, "")
        # The failed check the delivery recorded stays readable in the history.
        self.assertIn("abandoned by ops", rec.history[-1])
        self.assertIn("duplicate of #12", rec.history[-1])
        self.assertIn("(was local: ", rec.history[-1])
        self.assertIn("Delivery: abandoned", "\n".join(rec.render()))

        [outcome] = sweeper.sweep_once()
        self.assertTrue(outcome.reclaimed, outcome.reason)
        self.assertFalse(self.wt.exists())
        self.assertIsNone(self.workspaces.get("task:9"))
        # The commits stay reachable from a local ref; the branch goes, and nothing reached the remote.
        self.assertEqual(self.ref(), head)
        self.assertEqual(self.local_branch(), "")
        self.assertEqual(self.remote_head("hb/task-9"), "")
        self.assertEqual(self.pushes(), [])
        [message] = self.messages()[-1:]
        self.assertIn("abandoned", message)
        self.assertIn("duplicate of #12", message)
        self.assertIn(REF, message)
        self.assertEqual(sweeper.sweep_once(), [])

    def test_the_manual_reclaim_takes_an_abandoned_delivery_too(self):
        head = self.failed_delivery()
        self.assertTrue(self.abandon().abandoned)
        mcp = MCPServerAdapter(handler=EventHandler(inbox=self.inbox), sessions=self.sessions,
                               workspaces=self.workspaces, lock=InMemoryLock(),
                               worktree_manager=self.manager(self.usage.blockers), outbox=self.outbox,
                               deliveries=self.deliveries, usage=self.usage)
        reply = mcp.handle_rpc({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "hibernaut_reclaim_workspace", "arguments": {"work_key": "task:9"}}})
        assert reply is not None
        result = reply["result"]["structuredContent"]
        self.assertTrue(result["reclaimed"], result["reason"])
        self.assertEqual(self.ref(), head)
        self.assertEqual(self.pushes(), [])

    def test_the_mcp_tool_abandons_and_records_who_did_it(self):
        head = self.failed_delivery()
        mcp = MCPServerAdapter(handler=EventHandler(inbox=self.inbox), sessions=self.sessions,
                               workspaces=self.workspaces, lock=InMemoryLock(),
                               worktree_manager=self.manager(self.usage.blockers), outbox=self.outbox,
                               deliveries=self.deliveries, usage=self.usage)
        reply = mcp.handle_rpc({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "hibernaut_abandon_delivery",
            "arguments": {"work_key": "task:9", "reason": "fixed by #191", "actor": "steward"}}})
        assert reply is not None
        result = reply["result"]["structuredContent"]
        self.assertTrue(result["abandoned"], result)
        self.assertEqual(result["head"], head)
        rec = self.record()
        self.assertEqual((rec.state, rec.abandon_reason, rec.abandon_by), ("abandoned", "fixed by #191", "steward"))
        self.assertTrue(self.wt.is_dir())

    def test_abandoning_twice_changes_nothing(self):
        self.failed_delivery()
        first = self.abandon()
        again = self.abandon("another reason")
        self.assertTrue(again.abandoned)
        self.assertIn("already abandoned", again.reason)
        self.assertEqual(self.record().abandon_reason, "duplicate of #12")
        self.assertEqual(self.record().abandon_head, first.head)

    def test_a_later_delivery_of_the_same_task_starts_over(self):
        self.failed_delivery()
        self.abandon()
        rec = self.delivery().deliver(self.request(self.wt, work_key="task:9"), permissions=InMemoryPermission())
        self.assertNotEqual(rec.state, "abandoned")
        self.assertEqual(rec.abandon_reason, "")
        self.assertTrue(any("duplicate of #12" in h for h in rec.history))


class TestAbandonIsRefused(AbandonCase, unittest.TestCase):
    def assertRefused(self, needle):
        before = self.deliveries.get("task:9")
        result = self.abandon()
        self.assertFalse(result.abandoned)
        self.assertIn(needle, result.reason)
        self.assertEqual(self.deliveries.get("task:9"), before)
        self.assertTrue(self.wt.is_dir())
        return result

    def test_an_open_pr_refuses_it(self):
        self.failed_delivery()
        self.gh["open"] = CommandResult(0, '[{"number": 4}]', "")
        self.assertRefused("open PR")

    def test_an_unknown_pr_state_refuses_it(self):
        self.failed_delivery()
        self.gh["open"] = CommandResult(1, "", "HTTP 502")
        self.assertRefused("could not check for open PRs")

    def test_uncommitted_changes_refuse_it(self):
        self.failed_delivery()
        (self.wt / "scratch.txt").write_text("wip\n")
        self.assertRefused("uncommitted changes")

    def test_a_live_session_refuses_it(self):
        self.failed_delivery()
        self.sessions.save(SessionRef(session_id="dev-2", inbox_id=INBOX, correlation_key="task:9",
                                      work_key="task:9", status="suspended"))
        self.assertRefused("dev-2")

    def test_a_queued_event_refuses_it(self):
        self.failed_delivery()
        event_id = self.queued_event()
        self.assertRefused(f"event {event_id} (pending)")

    def test_an_open_run_refuses_it(self):
        self.failed_delivery()
        self.sessions.save(SessionRef(session_id="dev-3", inbox_id=INBOX, correlation_key="task:9",
                                      work_key="task:9", status="closed"))
        SQLiteOpenRunStore(self.db, self.root / "runs").open(session_id="dev-3", inbox_id=INBOX, executor_id="sde",
                                                             event_ids=[], code_version="t")
        self.assertRefused("run of session dev-3 is open")

    def test_a_merged_delivery_is_not_abandoned(self):
        self.delivered()
        self.assertRefused("merged")

    def test_an_unknown_workspace_is_refused(self):
        result = abandon_delivery("task:404", reason="x", actor="ops", manager=self.manager(self.usage.blockers),
                                  deliveries=self.deliveries, activity=self.usage.activity)
        self.assertFalse(result.abandoned)
        self.assertIn("not managed", result.reason)
        self.assertIsNone(self.deliveries.get("task:404"))

    def test_a_reason_is_required(self):
        self.failed_delivery()
        result = self.abandon("  ")
        self.assertFalse(result.abandoned)
        self.assertIn("reason", result.reason)


class TestAbandonedWorktreeKeepsOtherGates(AbandonCase, unittest.TestCase):
    def test_uncommitted_changes_made_after_abandoning_keep_the_worktree(self):
        self.failed_delivery()
        self.assertTrue(self.abandon().abandoned)
        (self.wt / "scratch.txt").write_text("wip\n")
        [outcome] = self.sweeper().sweep_once()
        self.assertFalse(outcome.reclaimed)
        self.assertIn("uncommitted changes present", outcome.reason)
        self.assertTrue(self.wt.is_dir())
        self.assertEqual(self.ref(), "")

    def test_a_pr_opened_after_abandoning_keeps_the_worktree(self):
        self.failed_delivery()
        self.assertTrue(self.abandon().abandoned)
        self.gh["open"] = CommandResult(0, '[{"number": 4}]', "")
        [outcome] = self.sweeper().sweep_once()
        self.assertFalse(outcome.reclaimed)
        self.assertIn("open PR", outcome.reason)
        self.assertTrue(self.wt.is_dir())

    def test_a_commit_made_after_abandoning_keeps_the_worktree(self):
        abandoned = self.failed_delivery()
        self.assertTrue(self.abandon().abandoned)
        moved = self.commit("x = 3\n")
        [outcome] = self.sweeper().sweep_once()
        self.assertFalse(outcome.reclaimed)
        self.assertIn(f"HEAD {moved[:12]}", outcome.reason)
        self.assertIn(abandoned[:12], outcome.reason)
        self.assertTrue(self.wt.is_dir())
        self.assertEqual(self.ref(), "")

    def test_an_active_session_after_abandoning_keeps_the_worktree(self):
        self.failed_delivery()
        self.assertTrue(self.abandon().abandoned)
        self.sessions.save(SessionRef(session_id="dev-4", inbox_id=INBOX, correlation_key="task:9",
                                      work_key="task:9", status="active"))
        [outcome] = self.sweeper().sweep_once()
        self.assertFalse(outcome.reclaimed)
        self.assertIn("dev-4", outcome.reason)

    def test_an_existing_ref_at_another_commit_is_not_overwritten(self):
        head = self.failed_delivery()
        base = git(self.primary, "rev-parse", "origin/main")
        git(self.primary, "update-ref", REF, base)
        self.assertTrue(self.abandon().abandoned)
        [outcome] = self.sweeper().sweep_once()
        self.assertTrue(outcome.reclaimed, outcome.reason)
        self.assertEqual(self.ref(), base)
        self.assertEqual(git(self.primary, "rev-parse", f"{REF}-{head[:12]}"), head)


if __name__ == "__main__":
    unittest.main()
