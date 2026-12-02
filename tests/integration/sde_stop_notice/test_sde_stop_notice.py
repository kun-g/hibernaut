"""Every way an SDE task stops or fails tells its terminal session, with the reason, and says so in the result."""
from unittest.mock import AsyncMock, patch

from agent_runtime.adapters.executor_cli.claude_code import ClaudeCodeError
from agent_runtime.adapters.executor_cli.orca import OrcaVisibleRunner, RoleReply
from agent_runtime.adapters.storage_sqlite.terminals import SQLiteTerminalBindingStore
from agent_runtime.core.models import Emit, SessionRef, Suspend
from tests.integration.test_verified_delivery import SDECase, event, report, resume

DECISION = {"background": "正在做除法", "reason": "需要用户决定", "approve": "批准后报错", "reject": "拒绝则停止",
            "recommendation": "批准"}


class TestSDEStopNotice(SDECase):
    def setUp(self):
        super().setUp()
        self.runner = OrcaVisibleRunner(bindings=SQLiteTerminalBindingStore(self.db))
        self.told = self.enterContext(patch.object(
            self.runner, "tell_stopped", new=AsyncMock(return_value="Terminal: told the session in term-1")))
        self.session = SessionRef(session_id="s1", inbox_id="proj:x", executor_id="sde")

    async def test_a_declined_question_tells_the_session(self):
        asked = RoleReply(data=report(status="needs_input", question="除数为零时报错吗？", decision=DECISION),
                          native_session_id="native-1", handle="term-1")
        executor = self.executor(terminal=self.runner)
        with patch.object(self.runner, "converse", return_value=asked):
            waiting = await executor.execute([event(self.payload())], self.session, self.caps)
        assert isinstance(waiting, Suspend), waiting
        self.told.assert_not_awaited()

        stopped = await executor.execute(
            [event({"approval_request_id": waiting.request_id, "approved": False})], resume(waiting), self.caps)

        assert isinstance(stopped, Emit), stopped
        self.assertEqual(stopped.status, "stopped")
        self.told.assert_awaited_once_with("s1", "question declined", inbox_id="proj:x")
        self.assertIn("Terminal: told the session in term-1", stopped.messages[0])

    async def test_a_failed_development_tells_the_session(self):
        executor = self.executor(terminal=self.runner)
        with patch.object(self.runner, "converse", side_effect=ClaudeCodeError("the session crashed")):
            failed = await executor.execute([event(self.payload())], self.session, self.caps)
        assert isinstance(failed, Emit), failed
        self.assertEqual(failed.status, "failed")
        self.told.assert_awaited_once_with("s1", "the session crashed", inbox_id="proj:x")
        self.assertIn("Terminal: told the session in term-1", failed.messages[0])

    async def test_a_delivered_task_is_not_told_to_stop(self):
        executor = self.executor(terminal=self.runner)
        reply = RoleReply(data=report(code_change=False), native_session_id="native-1", handle="term-1")
        with patch.object(self.runner, "converse", return_value=reply):
            outcome = await executor.execute([event(self.payload())], self.session, self.caps)
        assert isinstance(outcome, Emit), outcome
        self.told.assert_not_awaited()
