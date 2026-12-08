from __future__ import annotations

import asyncio

from agent_runtime.adapters.executor_cli.orca_bot import DISPATCH_TOOL, result_of
from agent_runtime.core.models import (
    RETURN_SOURCE,
    Event,
    ForwardRefused,
    InboxBinding,
    InboxRoute,
    PermissionDecision,
)
from tests.support.fakes import InMemoryPermission
from tests.support.inbox_forwarding import MAIN, ForwardCase, routes
from tests.support.orca_bot import Clock, FakeMailbox, bot_executor
from tests.support.resume_runs import INBOX, RuntimeCase, until

BOT_INBOX = "proj:hibernaut:bot:weekly"
BOT_BINDING = InboxBinding(inbox="proj:hibernaut:bot(:.*)?", default_agent="assistant", agents=("assistant",))


def with_bots(inbox_id: str) -> InboxRoute | None:
    if inbox_id.startswith("proj:hibernaut:bot"):
        return InboxRoute(project="hibernaut", binding=BOT_BINDING, has_bindings=True)
    return routes(inbox_id)


class BotCase(ForwardCase):
    def setUp(self) -> None:
        super().setUp()
        self.mailbox = FakeMailbox()
        self.clock = Clock()
        self.bot = bot_executor(self.mailbox, clock=self.clock)
        self.agents["assistant"] = self.bot  # type: ignore[assignment]
        self.route_of = with_bots

    async def dispatch(self, text: str = "summarise this week's merged PRs, change nothing") -> None:
        self.forward("steward", BOT_INBOX, text, title="weekly summary", target_agent="assistant", return_to=MAIN)
        self.ingest(reply_channel="feishu", reply_target="oc_1")
        await self.run_inbox()

    async def run_bot(self, *, answer_after_send: str | None = None) -> None:
        running = asyncio.create_task(self.run_inbox(BOT_INBOX))
        if answer_after_send is not None:
            await asyncio.wait_for(self.mailbox.polled.wait(), 5)
            self.mailbox.reply(answer_after_send)
        await asyncio.wait_for(running, 5)


class DispatchTests(BotCase):
    async def test_the_task_goes_to_a_new_chat_of_the_bot_once_and_its_result_returns_to_the_steward(self) -> None:
        await self.dispatch()
        await self.run_bot(answer_after_send="HB-RESULT done\n本周合并 3 个 PR：#270 #271 #272")

        [sent] = self.mailbox.sent
        self.assertEqual((sent.bot, sent.handle, sent.subject), ("AI助理", "term_1", "[HB] weekly summary"))
        self.assertIn("summarise this week's merged PRs, change nothing", sent.body)
        self.assertIn("HB-RESULT done", sent.body)
        self.assertIn(f"--to {sent.handle}", sent.body)
        self.assertTrue(sent.thread_id.startswith("hibernaut:assistant:"))
        self.assertEqual(self.mailbox.closed, ["term_1"])
        [back] = self.returned()
        steward = self.agents["steward"].runs[0][1]
        assert steward is not None
        self.assertEqual((back.source, back.session_id, back.payload["status"], back.payload["forwarded_by"]),
                         (RETURN_SOURCE, steward.session_id, "done", "assistant"))
        self.assertEqual(back.payload["text"], "[bot:AI助理] done\n本周合并 3 个 PR：#270 #271 #272")
        # Nothing went to the person directly: the Steward answers once it has the result.
        self.assertEqual(self.sent(), [])

    async def test_an_acknowledgement_is_progress_and_the_marked_message_is_the_result(self) -> None:
        await self.dispatch()
        running = asyncio.create_task(self.run_inbox(BOT_INBOX))
        await asyncio.wait_for(self.mailbox.polled.wait(), 5)
        self.mailbox.reply("已接，开始做")
        polls = self.mailbox.polls
        await until(lambda: self.mailbox.polls > polls + 1, 5, "a poll after the acknowledgement")
        self.assertFalse(running.done())
        self.mailbox.reply("HB-RESULT failed\n仓库读不到")
        await asyncio.wait_for(running, 5)
        [back] = self.returned()
        self.assertEqual((back.payload["status"], back.payload["text"]), ("failed", "[bot:AI助理] failed\n仓库读不到"))

    async def test_a_bot_that_sends_no_result_in_time_fails_the_task_with_what_it_said(self) -> None:
        await self.dispatch()
        running = asyncio.create_task(self.run_inbox(BOT_INBOX))
        await asyncio.wait_for(self.mailbox.polled.wait(), 5)
        self.mailbox.reply("已接")
        self.clock.now += 3601
        await asyncio.wait_for(running, 5)
        [back] = self.returned()
        self.assertEqual(back.payload["status"], "failed")
        self.assertIn("sent no result within 1h", back.payload["text"])
        self.assertIn("已接", back.payload["text"])
        self.assertEqual(self.mailbox.closed, ["term_1"])

    async def test_a_send_orca_refuses_fails_the_task_and_closes_the_mailbox(self) -> None:
        self.mailbox.fail_send = True
        await self.dispatch()
        await self.run_bot()
        [back] = self.returned()
        self.assertEqual(back.payload["status"], "failed")
        self.assertIn("did not reach bot:AI助理", back.payload["text"])
        self.assertEqual(self.mailbox.closed, ["term_1"])

    async def test_a_bot_the_project_does_not_list_is_refused(self) -> None:
        # Only the projects that list a bot register it, so another project's Steward cannot reach it.
        del self.agents["assistant"]
        self.ingest()
        refused = await self.refusal(BOT_INBOX, "x", target_agent="assistant", return_to=MAIN)
        self.assertIsInstance(refused, ForwardRefused)
        self.assertIn("'assistant' is not registered", str(refused))
        self.assertEqual(self.mailbox.sent, [])

    async def test_a_person_approves_the_task_before_it_goes_out(self) -> None:
        self.permissions = InMemoryPermission({DISPATCH_TOOL: PermissionDecision("defer", "ask Kun")})
        await self.dispatch()
        await self.run_bot()
        self.assertEqual(self.mailbox.sent, [])
        [card] = self.sent("approval_request")
        self.assertIn("派活给 Orca bot `AI助理`", card.content)
        self.assertIn("审批管不到", card.content)
        request = card.metadata["request_id"]
        self.ingest(BOT_INBOX, key=None, approval_request_id=request, approved=True, event_type="approval.decided")
        await self.run_bot(answer_after_send="HB-RESULT done\nok")
        [sent] = self.mailbox.sent
        self.assertIn("summarise this week's merged PRs", sent.body)
        self.assertEqual([e.payload["status"] for e in self.returned()], ["done"])

    async def test_a_declined_task_never_goes_out(self) -> None:
        self.permissions = InMemoryPermission({DISPATCH_TOOL: PermissionDecision("defer", "ask Kun")})
        await self.dispatch()
        await self.run_bot()
        [card] = self.sent("approval_request")
        self.ingest(BOT_INBOX, key=None, approval_request_id=card.metadata["request_id"], approved=False,
                    event_type="approval.decided")
        await self.run_bot()
        self.assertEqual(self.mailbox.sent, [])
        self.assertEqual([e.payload["status"] for e in self.returned()], ["stopped"])

    async def test_a_blocked_dispatch_is_refused(self) -> None:
        self.permissions = InMemoryPermission({DISPATCH_TOOL: PermissionDecision("block", "no bots here")})
        await self.dispatch()
        await self.run_bot()
        self.assertEqual(self.mailbox.sent, [])
        self.assertEqual([e.payload["status"] for e in self.returned()], ["refused"])


class RestartTests(RuntimeCase):
    def append_task(self) -> Event:
        stored, _ = self.inbox.append(Event(inbox_id=INBOX, source="test", external_id="t-1", correlation_key="task:1",
                                            payload={"text": "collect the numbers", "agent_id": "assistant"}))
        return stored

    async def test_a_restart_waits_on_for_the_same_message_without_sending_again(self) -> None:
        mailbox = FakeMailbox()
        evt = self.append_task()
        first = self.worker("old", {"assistant": bot_executor(mailbox)})
        running = asyncio.create_task(first.process_inbox(INBOX))
        await asyncio.wait_for(mailbox.polled.wait(), 5)
        first.detach()
        self.assertEqual(await asyncio.wait_for(running, 5), [])
        self.assertEqual(self.status(evt), "processing")
        self.assertEqual(len(mailbox.sent), 1)
        self.assertEqual(mailbox.closed, [])

        mailbox.reply("HB-RESULT done\n42")
        [report] = await asyncio.wait_for(self.worker("new", {"assistant": bot_executor(mailbox)}).process_inbox(INBOX), 5)
        self.assertEqual(report.outcome.messages, ("[bot:AI助理] done\n42",))  # type: ignore[union-attr]
        self.assertEqual((len(mailbox.sent), len(mailbox.opened)), (1, 1))
        self.assertEqual(self.status(evt), "done")
        self.assertEqual(self.runs.list_open(INBOX), [])

    async def test_a_message_sent_before_a_crash_is_found_and_not_sent_again(self) -> None:
        mailbox = FakeMailbox()
        evt = self.append_task()
        # As if the process died after Orca took the message but before the run directory recorded it.
        mailbox.inboxes["term_9"] = []
        await mailbox.send(handle="term_9", bot="AI助理", subject="s", body="b",
                           thread_id=f"hibernaut:assistant:{evt.event_id}")
        mailbox.reply("HB-RESULT done\nfrom the first send", handle="term_9")
        [report] = await asyncio.wait_for(self.worker("w", {"assistant": bot_executor(mailbox)}).process_inbox(INBOX), 5)
        self.assertEqual(report.outcome.messages, ("[bot:AI助理] done\nfrom the first send",))  # type: ignore[union-attr]
        self.assertEqual((len(mailbox.sent), mailbox.opened), (1, []))


class ResultLineTests(ForwardCase):
    def test_only_a_first_line_marker_is_a_result(self) -> None:
        self.assertEqual(result_of("HB-RESULT done\nall good"), ("done", "all good"))
        self.assertEqual(result_of("  hb-result FAILED: no access\nwhy"), ("failed", "why"))
        self.assertIsNone(result_of("已接\nHB-RESULT done"))
        self.assertIsNone(result_of("HB-RESULTdone"))
