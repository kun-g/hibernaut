from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.adapters.executor_cli.look_around_report import render_report
from agent_runtime.adapters.executor_cli.sde import _State  # pyright: ignore[reportPrivateUsage]
from agent_runtime.core.models import SessionRef
from tests.support.look_around_triage import INBOX, TriageCase


def waiting(stage, **fields):
    state = _State(stage=stage, workdir="/w", base_ref="origin/main", requirements="恢复客户数据", **fields)
    return state.dump()


class TestEscalatedApprovalsInTheReport(TriageCase):
    # An approval the dispatcher handed to Kun is one of the things the morning report asks him to decide.

    def test_an_escalated_approval_is_listed_with_its_recommendation(self):
        self.sessions.save(SessionRef(
            session_id="sde-1", inbox_id=f"{INBOX}:sde", work_key="github:o/r#7", status="suspended",
            pending_request_id="req-1",
            checkpoint=waiting("delivery_pending", title="恢复客户数据", reason="gh pr create failed",
                               question_escalated=True, recommendation="拒绝",
                               triage_log=["升级给你：业务判断。要不要对外公开这次改动。"])))
        # Still with the dispatcher, or nothing to decide: not listed.
        self.sessions.save(SessionRef(session_id="sde-2", inbox_id=f"{INBOX}:sde", work_key="github:o/r#8",
                                      status="suspended", pending_request_id="req-2",
                                      checkpoint=waiting("delivery_pending", title="另一单", reason="x")))
        result = self.triage().run()
        [decision] = result.decisions
        self.assertEqual(decision.task, "恢复客户数据（审批 req-1）")
        self.assertIn("业务判断。要不要对外公开这次改动。", decision.question)
        self.assertEqual(decision.recommendation, "拒绝")
        self.assertIn("要你定：\n- 恢复客户数据（审批 req-1）：", render_report("2026-12-03", [], result.decisions, []))

    def test_an_escalated_approval_of_a_node_task_is_listed_too(self):
        # A task on an autonomous node keeps the developer's checkpoint inside the node's wrapper.
        inner = waiting("delivery_pending", title="节点上的任务", reason="gh pr create failed",
                        question_escalated=True, recommendation="批准", triage_log=["升级给你：花钱。"])
        self.sessions.save(SessionRef(
            session_id="sde-3", inbox_id=f"{INBOX}:sde", work_key="cut-1", status="suspended",
            pending_request_id="req-3",
            checkpoint=AutonomousCheckpoint(work_key="cut-1", runner_id="mbp-auto", inner_checkpoint=inner,
                                            pending_request_id="req-3").dump()))
        [decision] = self.triage().run().decisions
        self.assertEqual((decision.task, decision.recommendation), ("节点上的任务（审批 req-3）", "批准"))
