from __future__ import annotations

from typing import Any

from agent_runtime.adapters.channels.mcp_server import MCPServerAdapter
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteWorkspaceStore
from agent_runtime.core.models import RETURN_CANCELLED_SOURCE, Event, SessionRef, Silent, Suspend
from agent_runtime.engine import EventHandler
from agent_runtime.engine.forwarding import CLOSED_KEY
from tests.support.inbox_forwarding import DOCS, MAIN, SDE, ForwardCase


class QuietCloseTests(ForwardCase):
    # Closing a session that owes a result (the operator, the look-around cleanup) ends the wait for it without a
    # "will not come back" notice to the chat that asked.
    def setUp(self) -> None:
        super().setUp()
        db = SQLiteDatabase(":memory:")
        self.addCleanup(db.close)
        self.mcp = MCPServerAdapter(
            handler=EventHandler(inbox=self.inbox, on_wake=self.woken.append), sessions=self.sessions,
            workspaces=SQLiteWorkspaceStore(db), inbox=self.inbox, lock=self.lock,  # type: ignore[arg-type]
        )

    def close(self, session_id: str) -> Any:
        reply = self.mcp.handle_rpc({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "hibernaut_close_session", "arguments": {"session_id": session_id}}})
        assert reply is not None
        return reply["result"]["structuredContent"]

    def session(self, session_id: str) -> SessionRef:
        found = self.sessions.get(session_id)
        assert found is not None
        return found

    def waits_for(self, session_id: str) -> int:
        spec = self.session(session_id).forward
        assert spec is not None
        return len(spec.pending_returns)

    def cancels(self, inbox_id: str) -> list[Event]:
        return [e for e in self.inbox.all_events()
                if e.inbox_id == inbox_id and e.source == RETURN_CANCELLED_SOURCE and e.status != "dropped"]

    async def working(self, agent: str, inbox_id: str) -> str:
        # Runs inbox_id once with agent stopping at a question: its session stays open, owing its result.
        self.agents[agent].script = lambda _e, _s, _c: Suspend("req-1", "go on?", "ckpt")
        await self.run_inbox(inbox_id)
        child = self.agents[agent].runs[-1][1]
        assert child is not None and self.session(child.session_id).status == "suspended"
        return child.session_id

    async def asked(self) -> tuple[str, str]:
        # (the steward's session in the chat, the sde session doing the piece)
        self.forward("steward", SDE, "x", return_to=MAIN)
        self.ingest(reply_channel="feishu", reply_target="oc_1")
        await self.run_inbox()
        steward = self.agents["steward"].runs[0][1]
        assert steward is not None
        return steward.session_id, await self.working("sde", SDE)

    async def test_closing_the_session_doing_a_piece_tells_the_chat_nothing(self) -> None:
        steward, child = await self.asked()
        before = self.outbox.fetch_pending(limit=1000)
        self.assertEqual(self.close(child)["status"], "closed")
        [cancel] = self.cancels(MAIN)
        self.assertIs(cancel.payload[CLOSED_KEY], True)

        [report] = await self.run_inbox()
        # The task in the chat still ends: nothing waits for the piece any more, no agent runs for it.
        self.assertEqual((self.waits_for(steward), len(self.agents["steward"].runs)), (0, 1))
        self.assertIn("its session was closed", report.rejected or "")
        self.assertEqual(self.outbox.fetch_pending(limit=1000), before)

    async def test_a_close_passes_up_the_chain_without_waking_an_agent(self) -> None:
        self.forward("steward", SDE, "x", return_to=MAIN)
        self.ingest(reply_channel="feishu", reply_target="oc_1")
        await self.run_inbox()
        steward = self.agents["steward"].runs[0][1]
        assert steward is not None
        self.forward("sde", DOCS, "y", return_to=SDE)
        await self.run_inbox(SDE)
        middle = self.agents["sde"].runs[0][1]
        assert middle is not None
        writer = await self.working("writer", DOCS)

        before = self.outbox.fetch_pending(limit=1000)
        self.close(writer)
        await self.run_inbox(SDE)
        [onward] = self.cancels(MAIN)
        self.assertIs(onward.payload[CLOSED_KEY], True)
        self.assertEqual((self.returned(), len(self.agents["sde"].runs)), ([], 1))
        await self.run_inbox()
        self.assertEqual((self.waits_for(steward.session_id), len(self.agents["steward"].runs)), (0, 1))
        self.assertEqual(self.outbox.fetch_pending(limit=1000), before)

    async def test_a_piece_that_ends_otherwise_is_still_told(self) -> None:
        # The same end without a close (a result withheld, or one that may not go back) keeps its notice.
        steward, _child = await self.asked()
        self.agents["steward"].script = lambda _e, _s, _c: Silent()
        piece = self.session(steward).forward
        assert piece is not None
        [delegation] = piece.pending_returns
        self.ingest(source=RETURN_CANCELLED_SOURCE, key=None, session_id=steward, delegation_id=delegation,
                    reason="it was withheld", forwarded_from=SDE, forwarded_by="sde")
        await self.run_inbox()
        [notice] = self.sent("return_withheld")
        self.assertEqual((notice.inbox_id, self.waits_for(steward)), (MAIN, 0))
        self.assertIn("will not come back: it was withheld", notice.content)
