from unittest.mock import patch

from agent_runtime.core.models import Suspend
from tests.support.pr_event_resume import PRWakeCase
from tests.support.switchboard_support import send_github


class TestEarlyReview(PRWakeCase):
    async def test_labelled_review_before_create_returns_is_reconciled_by_first_read(self):
        gh = self.publisher._gh

        def before_reply(cwd, *args, **kwargs):
            result = gh(cwd, *args, **kwargs)
            if args[:2] == ("pr", "create"):
                head = self.remote_head("hb/task-1")
                payload = {"repository": {"full_name": "o/r"}, "action": "submitted",
                           "review": {"id": 20, "commit_id": head, "state": "CHANGES_REQUESTED", "body": "fix it"},
                           "pull_request": {"number": 1, "labels": [{"name": "hibernaut"}],
                                            "head": {"ref": "hb/task-1", "repo": {"full_name": "o/r"}}}}
                status, _ = send_github(self.hub.url, payload, event="pull_request_review")
                assert status == 202
                self.hub.board.worker.run_once()
                assert not self.inbox.fetch_pending("user:main")
                self.github(review_decision="CHANGES_REQUESTED")
            return result

        with patch.object(self.publisher, "_gh", side_effect=before_reply):
            [report] = await self.worker.process_inbox("proj:x")
        assert isinstance(report.outcome, Suspend) and "CHANGES_REQUESTED" in report.outcome.prompt
        assert not self.gh_calls("merge")
