from agent_runtime.core.models import Suspend
from tests.support.pr_event_resume import PRWakeCase


class TestPRWake(PRWakeCase):
    async def test_review_payload_cannot_override_github_and_deadline_can_finish(self):
        waiting = await self.start_wait()
        self.github(checks=[{"name": "gate", "bucket": "pass"}], review_decision="CHANGES_REQUESTED")
        self.webhook(kind="pull_request_review")
        [blocked] = await self.worker.process_inbox("proj:x")
        assert isinstance(blocked.outcome, Suspend) and "CHANGES_REQUESTED" in blocked.outcome.prompt
        assert not self.gh_calls("merge")
        self.github(review_decision="APPROVED")
        self.now += 600
        assert self.scheduler.tick("9999") == 1
        [done] = await self.worker.process_inbox("proj:x")
        assert done.session_id == waiting.session_id and done.outcome.delivery.state == "merged"
