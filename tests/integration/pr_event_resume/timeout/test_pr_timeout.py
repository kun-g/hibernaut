from agent_runtime.core.models import Suspend
from tests.support.pr_event_resume import PRWakeCase


class TestPRWake(PRWakeCase):
    async def test_deadline_rechecks_once_and_timeout_requires_a_person(self):
        waiting = await self.start_wait()
        self.now += 600
        assert self.scheduler.tick("9999") == 1
        [expired] = await self.worker.process_inbox("proj:x")
        assert expired.session_id == waiting.session_id
        assert isinstance(expired.outcome, Suspend) and expired.outcome.resume_after_seconds is None
        assert expired.outcome.request_id != waiting.outcome.request_id
        assert "CI 未在规定时间内" in self.outbox.fetch_pending()[0].content
        self.github(checks=[{"name": "gate", "bucket": "pass"}])
        self.webhook(kind="check_suite")
        assert not self.inbox.fetch_pending("proj:x") and not self.gh_calls("merge")
