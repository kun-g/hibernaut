# A launch or delivery gate the permission table puts in the steward tier goes to the dispatcher first, through the
# same path as a stuck approval (#210): it approves it once, or hands it to a person; one in the person tier never
# goes there.
import os

from agent_runtime.adapters.delivery import OPEN_PR_TOOL
from agent_runtime.core.models import ADVICE_SOURCE, Emit, Event, PermissionDecision, Suspend
from tests.support.fakes import InMemoryPermission
from tests.support.sde_delivery import SDEDeliveryCase, dev, event

LAUNCH = "sde.launch"
BRIEF = "divide must reject a zero divisor"


def advice(outcome, action, comment, recommendation=""):
    # As the worker queues the dispatcher's answer (AgentWorker._consult).
    return Event(inbox_id="proj:x", source=ADVICE_SOURCE, external_id=f"a-{os.urandom(4).hex()}",
                 session_id=outcome.session_id,
                 payload={"approval_request_id": outcome.request_id, "comment": comment,
                          "escalate": action == "escalate", "action": action, "recommendation": recommendation,
                          "urgent": False})


def gate(tool, ask):
    return InMemoryPermission({tool: PermissionDecision("defer", f"{tool} by the table", ask=ask)})


class TestStewardFirst(SDEDeliveryCase):
    async def first(self, executor):
        outcome = await executor.execute([event(self.payload())], None, self.caps)
        assert isinstance(outcome, Suspend), outcome
        return outcome

    async def test_a_steward_tier_launch_is_approved_by_the_dispatcher_and_the_developer_runs(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = gate(LAUNCH, "steward")
        executor = self.executor(review=False, delivery=self.delivery())
        asked = await self.first(executor)
        self.assertEqual(self.calls(), [])
        # The worker sends it to the dispatcher instead of carding a person.
        self.assertEqual(asked.question_brief, BRIEF)
        self.assertFalse(asked.digest)
        steer = "在派单范围内，启动开发即可。"
        done = await executor.execute([advice(asked, "answer", steer)], self.resume(asked), self.caps)
        assert isinstance(done, Emit), done
        self.assertIn("Delivery: pr_open", done.messages[0])
        [launched] = self.calls("sde")
        self.assertIn("派活方的处理意见：\n" + steer, launched["prompt"])

    async def test_the_dispatcher_hands_a_steward_tier_launch_it_cannot_judge_to_a_person(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = gate(LAUNCH, "steward")
        executor = self.executor(review=False, delivery=self.delivery())
        asked = await self.first(executor)
        why = "不可撤回。这次开发会改发布脚本。"
        card = await executor.execute([advice(asked, "escalate", why, recommendation="批准")],
                                      self.resume(asked), self.caps)
        assert isinstance(card, Suspend), card
        self.assertIsNone(card.question_brief)
        self.assertTrue(card.prompt.startswith("派活方处理不了这项审批，需要你决定。\n已经试过：\n"
                                               f"- 升级给你：{why}\n建议：批准\n\n"), card.prompt)
        self.assertEqual(self.calls(), [])
        done = await executor.execute([event({"approval_request_id": card.request_id, "approved": True})],
                                      self.resume(card), self.caps)
        assert isinstance(done, Emit), done
        self.assertEqual(len(self.calls("sde")), 1)

    async def test_a_steward_tier_delivery_gate_is_approved_once_by_the_dispatcher(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = gate(OPEN_PR_TOOL, "steward")
        executor = self.executor(review=False, delivery=self.delivery())
        asked = await self.first(executor)
        self.assertIn("delivery.open_pr needs approval", asked.prompt)
        self.assertEqual(asked.question_brief, BRIEF)
        done = await executor.execute([advice(asked, "retry", "内部仓库，开 PR 可撤回。")], self.resume(asked),
                                      self.caps)
        assert isinstance(done, Emit), done
        self.assertIn("Delivery: pr_open", done.messages[0])
        self.assertEqual(len(self.calls("sde")), 1)

    async def test_permissions_never_count_as_stuck_retries(self):
        # Two steward approvals in one task: each is its own decision, so neither escalates the next one.
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = InMemoryPermission({
            LAUNCH: PermissionDecision("defer", "launch by the table", ask="steward"),
            OPEN_PR_TOOL: PermissionDecision("defer", "open_pr by the table", ask="steward"),
        })
        executor = self.executor(review=False, delivery=self.delivery())
        asked = await self.first(executor)
        gated = await executor.execute([advice(asked, "retry", "可以启动。")], self.resume(asked), self.caps)
        assert isinstance(gated, Suspend), gated
        self.assertIn("delivery.open_pr needs approval", gated.prompt)
        self.assertEqual(gated.question_brief, BRIEF)
        self.assertFalse(gated.prompt.startswith("派活方"), gated.prompt[:40])

    async def test_a_person_tier_launch_goes_straight_to_a_person(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = gate(LAUNCH, "person")
        asked = await self.first(self.executor(review=False, delivery=self.delivery()))
        self.assertIsNone(asked.question_brief)
        self.assertIn("sde.launch by the table", asked.prompt)

    async def test_open_pr_and_merge_both_approved_by_the_dispatcher_deliver_once(self):
        # Each approval of the attempt is kept: approving the merge does not ask about opening the PR again.
        from agent_runtime.adapters.delivery import MERGE_TOOL

        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = InMemoryPermission({
            OPEN_PR_TOOL: PermissionDecision("defer", "open_pr by the table", ask="steward"),
            MERGE_TOOL: PermissionDecision("defer", "merge by the table", ask="steward"),
        })
        executor = self.executor(review=False, delivery=self.delivery(auto_merge=True, require_review=False))
        asked = await self.first(executor)
        self.assertIn("delivery.open_pr needs approval", asked.prompt)
        merge = await executor.execute([advice(asked, "retry", "可以开 PR。")], self.resume(asked), self.caps)
        assert isinstance(merge, Suspend), merge
        self.assertIn("delivery.merge needs approval", merge.prompt)
        self.assertEqual(merge.question_brief, BRIEF)
        done = await executor.execute([advice(merge, "retry", "可以合并。")], self.resume(merge), self.caps)
        assert isinstance(done, Emit), done
        self.assertIn("Delivery: merged", done.messages[0])

    async def test_an_approval_the_table_took_back_meanwhile_goes_through_the_gate_again(self):
        # The launch was left to the dispatcher; a reload made it a person's before its answer came.
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = gate(LAUNCH, "steward")
        executor = self.executor(review=False, delivery=self.delivery())
        asked = await self.first(executor)
        self.caps.permissions = gate(LAUNCH, "person")
        card = await executor.execute([advice(asked, "retry", "可以启动。")], self.resume(asked), self.caps)
        assert isinstance(card, Suspend), card
        self.assertEqual(self.calls(), [])
        self.assertIsNone(card.question_brief)
        self.assertIn("sde.launch by the table", card.prompt)
        # Blocked meanwhile: the task stops without running.
        self.caps.permissions = gate(LAUNCH, "steward")
        asked = await self.first(executor)
        self.caps.permissions = InMemoryPermission({LAUNCH: PermissionDecision("block", "no launches")})
        stopped = await executor.execute([advice(asked, "retry", "可以启动。")], self.resume(asked), self.caps)
        assert isinstance(stopped, Emit), stopped
        self.assertIn("no launches", stopped.messages[0])
        self.assertEqual(self.calls(), [])

    async def test_an_approval_never_lifts_a_block_that_came_after_it(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = gate(LAUNCH, "steward")
        executor = self.executor(review=False, delivery=self.delivery())
        asked = await self.first(executor)
        card = await executor.execute([advice(asked, "escalate", "不可撤回。", recommendation="批准")],
                                      self.resume(asked), self.caps)
        assert isinstance(card, Suspend), card
        self.caps.permissions = InMemoryPermission({LAUNCH: PermissionDecision("block", "no launches")})
        stopped = await executor.execute([event({"approval_request_id": card.request_id, "approved": True})],
                                         self.resume(card), self.caps)
        assert isinstance(stopped, Emit), stopped
        self.assertIn("launch blocked: no launches", stopped.messages[0])
        self.assertEqual(self.calls(), [])

    async def test_an_approved_delivery_gate_blocked_meanwhile_is_not_used(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})])
        self.caps.permissions = gate(OPEN_PR_TOOL, "person")
        executor = self.executor(review=False, delivery=self.delivery())
        asked = await self.first(executor)
        self.caps.permissions = InMemoryPermission({OPEN_PR_TOOL: PermissionDecision("block", "no PRs")})
        done = await executor.execute([event({"approval_request_id": asked.request_id, "approved": True})],
                                      self.resume(asked), self.caps)
        assert isinstance(done, Emit), done
        self.assertIn("delivery.open_pr blocked: no PRs", done.messages[0])
        self.assertNotIn("pr_open", done.messages[0])
