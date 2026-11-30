from unittest.mock import AsyncMock, patch

from agent_runtime.adapters.executor_cli.orca import OrcaVisibleRunner, RoleReply
from agent_runtime.adapters.storage_sqlite.terminals import SQLiteTerminalBindingStore, TerminalBinding
from agent_runtime.core.models import Emit, SessionRef
from tests.integration.test_verified_delivery import SDECase, event, report


class TestNoChangeTerminal(SDECase):
    async def test_verified_no_change_uses_only_its_session_binding_under_the_exit_policy(self):
        bindings = SQLiteTerminalBindingStore(self.db)
        runner = OrcaVisibleRunner(bindings=bindings)
        orca = self.enterContext(patch("agent_runtime.adapters.executor_cli.orca._orca", new_callable=AsyncMock))
        self.enterContext(patch("agent_runtime.adapters.executor_cli.orca.LEASE_ROOT", self.root / "leases"))
        other = TerminalBinding("other", "sde", "claude", str(self.wt), "other-terminal", "other-inc", "other-native")
        bindings.save(other)

        for close, peers, native, should_exit in (
            (True, [], "native", True),
            (False, [], "native", False),
            (True, ["active review"], "native", False),
            (True, [], None, False),
        ):
            with self.subTest(close=close, peers=peers, native=native):
                binding = TerminalBinding("current", "sde", "claude", str(self.wt), "current-terminal", "inc", native)
                bindings.save(binding)
                orca.reset_mock()
                delivery = self.delivery(close_terminal=close)
                executor = self.executor(delivery=delivery, terminal=runner, live_peers=lambda _: peers)
                session = SessionRef(session_id="current", inbox_id="proj:x", executor_id="sde")
                reply = RoleReply(data=report(code_change=False), native_session_id=native, handle="current-terminal")
                with patch.object(runner, "converse", return_value=reply):
                    outcome = await executor.execute([event(self.payload())], session, self.caps)

                assert isinstance(outcome, Emit), outcome
                self.assertIn("finished without a code change", outcome.messages[0])
                self.assertEqual(outcome.executor_session_id, native)
                self.assertEqual(bindings.get("other"), other)
                if should_exit:
                    self.assertIn("Terminal: closed current-terminal", outcome.messages[0])
                    saved = bindings.get("current")
                    self.assertIsNone(saved.handle)
                    self.assertEqual(saved.native_session_id, native)
                    self.assertEqual(await runner.release("current", self.wt), "no live terminal is bound to this session")
                    orca.assert_awaited_once_with("terminal", "close", "--terminal", "current-terminal", cwd=self.wt.resolve())
                else:
                    self.assertIn("Terminal: kept current-terminal", outcome.messages[0])
                    orca.assert_not_awaited()
                    self.assertEqual(bindings.get("current"), binding)
                self.assertIsNone(self.store.get("task:1"))
                self.assertEqual(self.gh_state().get("prs", []), [])
                self.assertTrue(self.wt.is_dir())
