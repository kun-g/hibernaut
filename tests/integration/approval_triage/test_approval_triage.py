import json
import os

from agent_runtime.adapters.delivery import MERGE_TOOL, OPEN_PR_TOOL
from agent_runtime.core.models import ADVICE_SOURCE, Emit, Event, PermissionDecision, Suspend
from tests.support.fakes import InMemoryPermission
from tests.support.input_decision import DECISION
from tests.support.pr_delivery import git
from tests.support.sde_delivery import MAIN_CALC, MERGE_MAIN, PASS, RESOLVED, SDEDeliveryCase, TASK_CALC, dev, event


def advice(outcome, action, comment, recommendation="", urgent=False):
    # As the worker queues the dispatcher's handling of a stuck approval (AgentWorker._consult).
    return Event(inbox_id="proj:x", source=ADVICE_SOURCE, external_id=f"a-{os.urandom(4).hex()}",
                 session_id=outcome.session_id,
                 payload={"approval_request_id": outcome.request_id, "comment": comment,
                          "escalate": action == "escalate", "action": action,
                          "recommendation": recommendation, "urgent": urgent})


class TestApprovalTriage(SDEDeliveryCase):
    def failing_create(self, times):
        self.state_file.write_text(json.dumps({**self.gh_state(), "fail": {"create": times}}))

    async def stuck(self, executor):
        outcome = await executor.execute([event(self.payload())], None, self.caps)
        assert isinstance(outcome, Suspend), outcome
        return outcome

    async def test_a_merge_conflict_goes_to_the_dispatcher_who_has_the_developer_merge_main(self):
        self.set_plan(sde=[dev({"calc.py": TASK_CALC}),
                           {**dev({"calc.py": RESOLVED}, commit="merge origin/main"), "run": MERGE_MAIN}],
                      reviewer=[PASS, PASS])
        self.push_main({"calc.py": MAIN_CALC}, message="divide returns b")
        executor = self.executor(delivery=self.delivery(auto_merge=True, max_handbacks=0))
        outcome = await self.stuck(executor)
        self.assertIn("合入最新基线时出现了冲突", outcome.prompt)
        # The dispatcher sees it first: the worker sends it there instead of carding a person.
        self.assertEqual(outcome.question_brief, "divide must reject a zero divisor")
        self.assertFalse(outcome.digest)
        steer = "合并冲突：合入最新 origin/main，解决 calc.py 的冲突，重跑检查后再交付。"
        merged = await executor.execute([advice(outcome, "answer", steer)], self.resume(outcome), self.caps)
        assert isinstance(merged, Emit), merged
        self.assertIn("Delivery: merged", merged.messages[0])
        prompt = self.calls("sde")[1]["prompt"]
        self.assertIn("## Follow-up from the dispatcher\n派活方的处理意见：\n" + steer, prompt)
        self.assertNotIn("from a person", prompt)
        self.assertEqual(len(self.calls("reviewer")), 2)
        self.assertEqual(git(self.bare, "show", "main:calc.py"), RESOLVED.strip())

    async def test_a_plain_retry_the_dispatcher_approves_retries_only_the_delivery(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.failing_create(1)
        executor = self.executor(review=False, delivery=self.delivery())
        outcome = await self.stuck(executor)
        self.assertIsNotNone(outcome.question_brief)
        retried = await executor.execute([advice(outcome, "retry", "远端偶发错误，PR 还没建，重试即可。")],
                                         self.resume(outcome), self.caps)
        assert isinstance(retried, Emit), retried
        self.assertIn("Delivery: pr_open", retried.messages[0])
        self.assertEqual(len(self.calls("sde")), 1)

    async def test_a_business_decision_goes_to_a_person_with_what_was_tried_and_a_recommendation(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.failing_create(3)
        executor = self.executor(review=False, delivery=self.delivery())
        outcome = await self.stuck(executor)
        outcome = await executor.execute([advice(outcome, "retry", "远端偶发错误，重试即可。")],
                                         self.resume(outcome), self.caps)
        assert isinstance(outcome, Suspend), outcome
        self.assertIsNotNone(outcome.question_brief)
        why = "业务判断。PR 要建到客户的仓库，是否对外公开这次改动要你定；重试过一次仍失败。"
        asked = await executor.execute([advice(outcome, "escalate", why, recommendation="拒绝")],
                                       self.resume(outcome), self.caps)
        assert isinstance(asked, Suspend), asked
        self.assertIsNone(asked.question_brief)
        self.assertNotEqual(asked.request_id, outcome.request_id)
        head, card = asked.prompt.split("\n\n", 1)
        self.assertEqual(head, "\n".join(["派活方处理不了这项审批，需要你决定。", "已经试过：",
                                          "- 直接重试：远端偶发错误，重试即可。", f"- 升级给你：{why}", "建议：拒绝"]))
        self.assertIn("批准：", card)
        self.assertIn("拒绝：", card)
        # Not urgent: it waits for the morning report.
        self.assertTrue(asked.digest)
        # A person approves; the next stuck approval goes to the dispatcher first again.
        again = await executor.execute([event({"approval_request_id": asked.request_id, "approved": True})],
                                       self.resume(asked), self.caps)
        assert isinstance(again, Suspend), again
        self.assertIsNotNone(again.question_brief)
        self.assertFalse(again.digest)
        self.assertNotIn("已经试过", again.prompt)

    async def test_after_a_person_answers_an_escalated_question_the_next_question_goes_to_the_dispatcher(self):
        def ask(question):
            return dev({}, status="needs_input", question=question, decision=DECISION, summary="", test_evidence="")
        self.set_plan(sde=[ask("沿用现有目录吗？"), ask("要不要顺手改日志格式？"), dev({"calc.py": "x = 1\n"})])
        executor = self.executor(review=False, delivery=self.delivery())
        first = await self.stuck(executor)
        self.assertIsNotNone(first.question_brief)
        asked = await executor.execute([advice(first, "escalate", "业务判断。目录归属要你定。", recommendation="批准")],
                                       self.resume(first), self.caps)
        assert isinstance(asked, Suspend), asked
        self.assertIsNone(asked.question_brief)
        second = await executor.execute([event({"approval_request_id": asked.request_id, "approved": True})],
                                        self.resume(asked), self.caps)
        assert isinstance(second, Suspend), second
        self.assertIn("要不要顺手改日志格式", second.prompt)
        self.assertEqual(second.question_brief, "divide must reject a zero divisor")
        self.assertFalse(second.digest)

    async def test_an_urgent_escalation_is_asked_at_once(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.failing_create(1)
        executor = self.executor(review=False, delivery=self.delivery())
        outcome = await self.stuck(executor)
        asked = await executor.execute([advice(outcome, "escalate", "不可撤回。发布被这次交付挡住了。", "批准", urgent=True)],
                                       self.resume(outcome), self.caps)
        assert isinstance(asked, Suspend), asked
        self.assertFalse(asked.digest)
        self.assertTrue(asked.prompt.startswith("【即时】阻断上线或涉及数据安全。派活方处理不了这项审批"), asked.prompt)
        self.assertIn("建议：批准", asked.prompt)

    async def test_after_two_settled_approvals_the_next_one_goes_to_a_person(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.failing_create(3)
        executor = self.executor(review=False, delivery=self.delivery())
        outcome = await self.stuck(executor)
        for _ in range(2):
            self.assertIsNotNone(outcome.question_brief)
            outcome = await executor.execute([advice(outcome, "retry", "重试即可。")], self.resume(outcome), self.caps)
            assert isinstance(outcome, Suspend), outcome
        self.assertIsNone(outcome.question_brief)
        self.assertTrue(outcome.prompt.startswith("派活方已自动处理 2 次，仍卡在这里，需要你决定。\n已经试过：\n"))
        self.assertTrue(outcome.digest)

    async def test_a_permission_gate_after_settled_approvals_is_asked_at_once_as_a_permission(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.failing_create(2)
        self.caps.permissions = InMemoryPermission({MERGE_TOOL: PermissionDecision("defer", "merge needs a person")})
        executor = self.executor(review=False, delivery=self.delivery(auto_merge=True, require_review=False))
        outcome = await self.stuck(executor)
        for _ in range(2):
            outcome = await executor.execute([advice(outcome, "retry", "重试即可。")], self.resume(outcome), self.caps)
            assert isinstance(outcome, Suspend), outcome
        self.assertIn("delivery.merge needs approval", outcome.prompt)
        self.assertIsNone(outcome.question_brief)
        self.assertFalse(outcome.digest)
        self.assertFalse(outcome.prompt.startswith("派活方"), outcome.prompt[:60])

    async def test_a_permission_a_person_grants_is_never_handled_by_the_dispatcher(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = InMemoryPermission({OPEN_PR_TOOL: PermissionDecision("defer", "a person opens PRs")})
        outcome = await self.stuck(self.executor(review=False, delivery=self.delivery()))
        self.assertIn("delivery.open_pr needs approval", outcome.prompt)
        self.assertIsNone(outcome.question_brief)
        self.assertFalse(outcome.digest)
