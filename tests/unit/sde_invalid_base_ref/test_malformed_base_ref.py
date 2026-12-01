from __future__ import annotations

from agent_runtime.core.models import Emit
from tests.support.review_flow_support import ReviewFlowCase
from tests.support.sde_executor import event


class MalformedBaseRefTests(ReviewFlowCase):
    async def test_a_malformed_base_ref_is_refused_before_any_work(self) -> None:
        outcome = await self.executor.execute(
            [event({"text": "divide", "base_ref": "origin/main created_at: 2026-12-01"})], None, self.caps)
        assert isinstance(outcome, Emit), outcome
        self.assertEqual(outcome.status, "refused")
        self.assertIn("base_ref 无效：origin/main created_at: 2026-12-01", outcome.messages[0])
        self.develop.assert_not_called()
        self.reviewer.review.assert_not_called()
