from agent_runtime.core.models import Emit, PR_WAKE_SOURCE, Suspend
from tests.support.pr_event_resume import PRWakeCase


class TestPRWake(PRWakeCase):
    async def test_ci_and_review_resume_original_task_after_restart(self):
        waiting = await self.start_wait()
        self.db.close()
        self.boot()
        self.webhook(repo="other/r")
        self.webhook(number=2)
        self.webhook(head="deadbeef")
        assert not self.inbox.fetch_pending("proj:x")
        self.github(checks=[{"name": "gate", "bucket": "pass"}], review_decision="REVIEW_REQUIRED")
        assert self.webhook(delivery="ci") == "accepted"
        assert self.webhook(delivery="ci") == "duplicate"
        [wake] = self.inbox.fetch_pending("proj:x")
        assert (wake.source, wake.session_id) == (PR_WAKE_SOURCE, waiting.session_id)
        [review] = await self.worker.process_inbox("proj:x")
        assert isinstance(review.outcome, Suspend) and review.outcome.request_id == waiting.outcome.request_id
        assert not self.gh_calls("merge")
        self.github(review_decision="APPROVED")
        self.webhook(kind="pull_request_review")
        [done] = await self.worker.process_inbox("proj:x")
        assert done.session_id == waiting.session_id
        assert isinstance(done.outcome, Emit) and done.outcome.delivery.state == "merged"
        assert len(self.gh_calls("create")) == len(self.gh_calls("merge")) == len(self.calls("sde")) == 1
        assert not self.gh_calls("edit")
        self.webhook(delivery="late", head=self.gh_state()["prs"][0]["merged_head"])
        assert not self.inbox.fetch_pending("proj:x")
        assert self.scheduler.tick("9999") == 1
        assert not await self.worker.process_inbox("proj:x")
        assert self.db.fetchone("SELECT count(*) AS n FROM event_inbox WHERE status = 'failed'")["n"] == 0
