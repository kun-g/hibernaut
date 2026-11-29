from unittest.mock import patch

from agent_runtime.core.models import Emit, Suspend
from tests.support.pr_event_resume import PRWakeCase


class TestPRWake(PRWakeCase):
    async def test_event_during_first_check_is_consumed_after_suspend(self):
        original = self.publisher._pr_checks
        probes = 0

        def probe(cwd, number):
            nonlocal probes
            probes += 1
            if probes == 1:
                self.webhook(kind="workflow_run")
                return [{"name": "gate", "bucket": "pending"}]
            return original(cwd, number)

        with patch.object(self.publisher, "_pr_checks", side_effect=probe):
            reports = await self.worker.process_inbox("proj:x")
        assert [type(r.outcome) for r in reports] == [Suspend, Emit]
        assert reports[0].session_id == reports[1].session_id
        assert len(self.gh_calls("merge")) == 1
