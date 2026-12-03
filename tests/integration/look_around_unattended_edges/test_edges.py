from datetime import UTC, datetime, timedelta

from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.adapters.executor_cli.look_around_triage import LookAroundTriage
from agent_runtime.adapters.executor_cli.sde import _State  # pyright: ignore[reportPrivateUsage]
from agent_runtime.core.models import SessionRef
from tests.support.look_around_triage import INBOX, TriageCase


def waiting(stage, **fields):
    return _State(stage=stage, workdir="/w", base_ref="origin/main", requirements="恢复客户数据", title="恢复客户数据",
                  **fields).dump()


class TestUnattendedEdges(TriageCase):
    def suspend(self, checkpoint, request="req-1", since=timedelta(days=2)):
        self.sessions.save(SessionRef(session_id="sde-1", inbox_id=f"{INBOX}:sde", work_key="github:o/r#7",
                                      status="suspended", pending_request_id=request, checkpoint=checkpoint,
                                      updated_at=(datetime.now(UTC) - since).isoformat()))

    def run_with(self, consult):
        self.asked = []

        def recording(session, brief, question):
            self.asked.append(session.pending_request_id)
            return consult()
        return LookAroundTriage(workspaces=self.workspaces, deliveries=self.deliveries, sessions=self.sessions,
                                target_for=self.target_for, activity=self.usage.activity, call=self.mcp().call_tool,
                                runner=self.runner, consult=recording).run()

    def test_a_node_task_waiting_for_its_node_is_not_handed_over(self):
        # Its open request is the node retry timer's; the question inside was answered already.
        inner = waiting("needs_input", reason="沿用现有目录吗？")
        self.suspend(AutonomousCheckpoint(work_key="cut-1", runner_id="mbp", inner_checkpoint=inner,
                                          pending_request_id="req-timer", waiting_node=True).dump(), "req-timer")
        result = self.run_with(lambda: ("proj:hibernaut", "sent"))
        self.assertEqual((self.asked, result.decisions), ([], ()))

    def test_one_the_dispatcher_already_answered_is_for_the_person(self):
        self.suspend(waiting("delivery_pending", reason="gh pr merge failed"))
        result = self.run_with(lambda: ("proj:hibernaut", "answered"))
        [decision] = result.decisions
        # It was consulted when it suspended, so no card ever reached the person: say how to decide it.
        self.assertIn("proj:hibernaut 已经处理过，审批仍挂着", decision.question)
        self.assertIn("hibernaut_resolve_approval 对 req-1 批准或拒绝", decision.question)
        self.assertNotIn("审批卡上", decision.question)

    def test_a_fresh_approval_is_left_to_its_card(self):
        # Switchboard may still be pacing its card to the person: handing it over now could ask twice.
        self.suspend(waiting("delivery_pending", reason="gh pr merge failed"), since=timedelta(minutes=20))
        result = self.run_with(lambda: ("proj:hibernaut", "sent"))
        self.assertEqual((self.asked, result.decisions, result.notes), ([], (), ()))

    def test_one_that_could_not_be_handed_over_is_for_the_person(self):
        self.suspend(waiting("delivery_pending", reason="gh pr merge failed"))

        def broken():
            raise OSError("database is locked")
        [decision] = self.run_with(broken).decisions
        self.assertIn("交给派活方时出错（database is locked）", decision.question)

    def test_one_still_queued_is_only_noted(self):
        self.suspend(waiting("review_pending", reason="still changes_requested"))
        result = self.run_with(lambda: ("proj:hibernaut", "queued"))
        self.assertEqual(result.decisions, ())
        self.assertTrue(any("已在 proj:hibernaut 排队" in note for note in result.notes), result.notes)

