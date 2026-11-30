from unittest.mock import AsyncMock, patch

from agent_runtime.adapters.delivery import PRDelivery, parse_delivery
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

        for options, peers, native, hold in (
            ({}, [], "native", ""),
            (None, [], "native", ""),
            ({"close_terminal": True}, [], "native", ""),
            ({"close_terminal": False}, [], "native", "close_terminal is off"),
            ({}, ["active review"], "native", "active review"),
            ({}, [], None, "no resumable Claude Code session ID"),
        ):
            with self.subTest(options=options, peers=peers, native=native):
                binding = TerminalBinding("current", "sde", "claude", str(self.wt), "current-terminal", "inc", native)
                bindings.save(binding)
                orca.reset_mock()
                delivery = (PRDelivery(parse_delivery("projects.x.delivery", options, repo="o/r"), self.store)
                            if options is not None else None)
                executor = self.executor(delivery=delivery, terminal=runner, live_peers=lambda _: peers)
                session = SessionRef(session_id="current", inbox_id="proj:x", executor_id="sde")
                reply = RoleReply(data=report(code_change=False), native_session_id=native, handle="current-terminal")
                with patch.object(runner, "converse", return_value=reply):
                    outcome = await executor.execute([event(self.payload())], session, self.caps)

                assert isinstance(outcome, Emit), outcome
                self.assertIn("finished without a code change", outcome.messages[0])
                self.assertEqual(outcome.executor_session_id, native)
                self.assertEqual(bindings.get("other"), other)
                if hold:
                    self.assertIn(f"Terminal: kept current-terminal ({hold})", outcome.messages[0])
                    orca.assert_not_awaited()
                    self.assertEqual(bindings.get("current"), binding)
                else:
                    self.assertIn("Terminal: closed current-terminal", outcome.messages[0])
                    saved = bindings.get("current")
                    self.assertIsNone(saved.handle)
                    self.assertEqual(saved.native_session_id, native)
                    self.assertEqual(await runner.release("current", self.wt), "no live terminal is bound to this session")
                    orca.assert_awaited_once_with("terminal", "close", "--terminal", "current-terminal", cwd=self.wt.resolve())
                self.assertIsNone(self.store.get("task:1"))
                self.assertEqual(self.gh_state().get("prs", []), [])
                self.assertTrue(self.wt.is_dir())
