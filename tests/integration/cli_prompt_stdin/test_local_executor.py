from __future__ import annotations

import json
import sys
import tempfile
import unittest

from agent_runtime.adapters.executor_cli import CLITemplate, CommandResult, LocalCLIExecutor, OrcaWorktreeManager
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteWorkspaceStore
from agent_runtime.core.models import Emit, Event
from tests.support.fakes import InMemoryMemoryStore

# The CLI reports what reached it: the longest argument and whether the big payload came on stdin.
REPORT = ("import json, sys; data = sys.stdin.read(); "
          "print(json.dumps({'result': json.dumps({'stdin_has_payload': 'y' * 200000 in data, "
          "'longest_arg': max(len(a.encode()) for a in sys.argv)})}))")


class _Caps:
    memory = InMemoryMemoryStore()

    def is_interrupted(self) -> bool:
        return False


class TestPromptOnStdin(unittest.IsolatedAsyncioTestCase):
    async def test_a_prompt_over_128k_reaches_the_cli_on_stdin(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = SQLiteDatabase(":memory:")
            mgr = OrcaWorktreeManager(workspace_store=SQLiteWorkspaceStore(db), backend="git",
                                      runner=lambda _c, _d: CommandResult(0, "", ""))
            templates = {"claude": CLITemplate(name="claude", command=sys.executable, args=("-I", "-c", REPORT))}
            executor = LocalCLIExecutor(worktree_manager=mgr, inbox_checkout_map={}, templates=templates)
            event = Event(inbox_id="proj:demo", source="t", external_id="1",
                          payload={"explicit_workdir": tmp, "text": "y" * (200 * 1024)})
            try:
                outcome = await executor.execute([event], None, _Caps())  # type: ignore[arg-type]
            finally:
                db.close()
        assert isinstance(outcome, Emit), outcome
        report = json.loads(outcome.messages[0])
        self.assertTrue(report["stdin_has_payload"])
        self.assertLess(report["longest_arg"], 128 * 1024)


if __name__ == "__main__":
    unittest.main()
