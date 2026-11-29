from agent_runtime.core.models import Suspend
from tests.support.pr_event_resume import PRWakeCase


class TestPRWake(PRWakeCase):
    async def test_head_changed_on_github_prevents_merge_even_after_green_event(self):
        waiting = await self.start_wait()
        self.github(view_head_override="f" * 40, checks=[{"name": "gate", "bucket": "pass"}])
        self.webhook()
        [changed] = await self.worker.process_inbox("proj:x")
        assert changed.session_id == waiting.session_id
        assert isinstance(changed.outcome, Suspend) and changed.outcome.resume_after_seconds is None
        assert "远端提交与本次推送不一致" in self.outbox.fetch_pending()[0].content
        assert not self.gh_calls("merge")
