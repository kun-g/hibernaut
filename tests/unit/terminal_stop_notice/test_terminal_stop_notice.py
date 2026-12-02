"""Without peer handoff the session in the terminal reads its tasks through the handoff MCP server; the stop notice
is typed into that terminal instead, as one line."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from agent_runtime.adapters.executor_cli.orca import OrcaVisibleRunner
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.terminals import SQLiteTerminalBindingStore, TerminalBinding


class TestTerminalStopNotice(unittest.IsolatedAsyncioTestCase):
    async def test_the_notice_is_typed_into_the_live_terminal(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        db = SQLiteDatabase(root / "hb.db")
        self.addCleanup(db.close)
        bindings = SQLiteTerminalBindingStore(db)
        bindings.save(TerminalBinding("s1", "sde", "claude", str(root), "term-1", "inc-1", "native-1"))
        runner = OrcaVisibleRunner(bindings=bindings)

        async def orca(*args: str, cwd: Path) -> dict:
            if args[:2] == ("terminal", "list"):
                return {"terminals": [{"handle": "term-1", "incarnationId": "inc-1", "agentIdentity": "claude"}]}
            return {"send": {"accepted": True, "prompt": {"processIncarnation": "inc-1"}}}

        mock = AsyncMock(side_effect=orca)
        with patch("agent_runtime.adapters.executor_cli.orca._orca", new=mock):
            note = await runner.tell_stopped("s1", "development failed: boom", inbox_id="proj:x")

        sent = [c.args for c in mock.await_args_list if c.args[:2] == ("terminal", "send")]
        self.assertEqual(len(sent), 1)
        text = sent[0][sent[0].index("--text") + 1]
        self.assertIn("任务已停止：development failed: boom", text)
        self.assertIn("不要继续", text)
        self.assertNotIn("\n", text)
        self.assertIn("term-1", note)

    async def test_a_terminal_that_is_gone_gets_nothing(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        db = SQLiteDatabase(root / "hb.db")
        self.addCleanup(db.close)
        bindings = SQLiteTerminalBindingStore(db)
        bindings.save(TerminalBinding("s1", "sde", "claude", str(root), "term-1", "inc-1", "native-1"))
        mock = AsyncMock(return_value={"terminals": []})
        with patch("agent_runtime.adapters.executor_cli.orca._orca", new=mock):
            self.assertEqual(await OrcaVisibleRunner(bindings=bindings).tell_stopped("s1", "x", inbox_id=None), "")
        self.assertEqual([c.args[:2] for c in mock.await_args_list], [("terminal", "list")])
