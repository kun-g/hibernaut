"""When Hibernaut stops a task, the Claude Code session that worked on it is told so, and a result it sends anyway is
reported instead of lying unread in peer_messages (12-01: hb-task-194's terminal was never told, and the result it
returned after someone answered it in the terminal was dropped without a trace)."""
import asyncio
import json
import time

from tests.support.peer_handoff import DONE, PeerCase, result


class TestStopNotice(PeerCase):
    async def wait_for(self, check, timeout: float = 5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            found = await check()
            if found:
                return found
            await asyncio.sleep(0.05)
        raise AssertionError("timed out")

    async def test_the_session_is_told_and_a_late_result_is_reported_once(self):
        self.orca.scripts.append([result(), None])
        await self.converse()
        session = self.orca.session()

        note = await self.runner.tell_stopped("sess-1", "question declined", inbox_id="proj:x")

        task, stop = session.wait_received(2)
        self.assertIn("任务已停止：question declined", stop.body)
        self.assertIn("不要继续", stop.body)
        self.assertIn("也不要交结果", stop.body)
        self.assertEqual((stop.header["task_id"], stop.header["attempt_id"]),
                         (task.header["task_id"], task.header["attempt_id"]))
        self.assertEqual(stop.from_addr, self.receiver.address)
        self.assertIn("told the session", note)

        # Answered in the terminal after the stop: the session hands in a result nobody waits for.
        late = session.reply(task, json.dumps({"task_id": task.header["task_id"],
                                               "attempt_id": task.header["attempt_id"], **DONE}))
        strays = await self.wait_for(lambda: self.runner.report_strays())
        self.assertEqual([(s.record.msg_id, s.reason, s.inbox_id) for s in strays],
                         [(late, "question declined", "proj:x")])
        [(inbox, text)] = self.notes
        self.assertEqual(inbox, "proj:x")
        self.assertIn("已停止", text)
        self.assertIn(late, text)
        self.assertIn("question declined", text)
        self.assertEqual(await self.runner.report_strays(), [])
        row = self.db.fetchone("SELECT consumed_at FROM peer_messages WHERE msg_id = ?", (late,))
        self.assertIsNotNone(row["consumed_at"])

    async def test_another_task_turn_reports_a_late_result_of_a_stopped_one(self):
        # The incident's path: nothing calls report_strays; the next conversation's reading of the inbox does.
        self.orca.scripts.append([result(), None])
        await self.converse()
        first = self.orca.session()
        await self.runner.tell_stopped("sess-1", "question declined", inbox_id="proj:stopped")
        task, _stop = first.wait_received(2)
        late = first.reply(task, json.dumps({"task_id": task.header["task_id"],
                                             "attempt_id": task.header["attempt_id"], **DONE}))
        inbox_log = self.state / "hibernaut" / "inbox.jsonl"
        deadline = time.monotonic() + 5
        while late not in inbox_log.read_text() and time.monotonic() < deadline:
            await asyncio.sleep(0.02)

        self.orca.scripts.append([result(summary="other task")])
        reply = await self.converse(session_id="sess-2")

        self.assertEqual(reply.data["summary"], "other task")
        self.assertEqual([inbox for inbox, _ in self.notes], ["proj:stopped"])
        self.assertIn(late, self.notes[0][1])

    async def test_a_second_result_taken_with_the_accepted_one_is_reported_after_the_stop(self):
        # Two results land before Hibernaut reads the inbox: the turn accepts the first, its take() also marks the
        # second consumed. Once the task stops, that second result is reported; the accepted one is not.
        inbox = self.state / "hibernaut" / "inbox.jsonl"

        def two_results(session, msg) -> None:
            lines = []
            for msg_id, status in (("first", "needs_input"), ("second", "done")):
                body = {"task_id": msg.header["task_id"], "attempt_id": msg.header["attempt_id"], **DONE}
                body["status"] = status
                if status == "needs_input":
                    body.update(question="除数为零时报错吗？", decision={
                        "background": "正在做除法", "reason": "需要用户决定", "approve": "批准后报错",
                        "reject": "拒绝则停止", "recommendation": "批准"})
                lines.append(json.dumps({"msg_id": msg_id, "ts": time.time(), "type": "user",
                                         "from_addr": session.address, "from_name": session.name,
                                         "from_mode": "prompting", "body": json.dumps(body)}) + "\n")
            # One write, so Hibernaut reads both in the same batch.
            with open(inbox, "a", encoding="utf-8") as log:
                log.write("".join(lines))

        self.orca.scripts.append([two_results, None])
        reply = await self.converse()
        self.assertEqual(reply.data["status"], "needs_input")

        await self.runner.tell_stopped("sess-1", "question declined", inbox_id="proj:x")
        strays = await self.runner.report_strays()

        self.assertEqual([s.record.msg_id for s in strays], ["second"])
        self.assertEqual(len(self.notes), 1)
        self.assertIn("second", self.notes[0][1])
        self.assertEqual(await self.runner.report_strays(), [])

    async def test_a_result_of_a_later_attempt_of_the_same_task_is_not_a_stray(self):
        # Stopped, then a person follows up: the same session gets a new attempt, whose result is taken as usual.
        self.orca.scripts.append([result(), None, result(summary="continued")])
        await self.converse()
        await self.runner.tell_stopped("sess-1", "question declined", inbox_id="proj:x")
        reply = await self.converse(prompt="## Follow-up from a person\ncarry on")
        self.assertEqual(reply.data["summary"], "continued")
        self.assertEqual(await self.runner.report_strays(), [])
        self.assertEqual(self.notes, [])

    async def test_nothing_is_sent_without_a_live_terminal(self):
        self.assertEqual(await self.runner.tell_stopped("sess-none", "failed", inbox_id="proj:x"), "")
        self.orca.scripts.append([result()])
        await self.converse()
        self.orca.end(next(iter(self.orca.terminals)))
        sends = self.orca.verbs().count("terminal send")
        self.assertEqual(await self.runner.tell_stopped("sess-1", "failed", inbox_id="proj:x"), "")
        self.assertEqual(self.orca.verbs().count("terminal send"), sends)

    async def test_the_task_carries_the_receiver_address(self):
        self.orca.scripts.append([result()])
        await self.converse()
        [task] = self.orca.session().received
        self.assertEqual(task.header["reply_addr"], self.receiver.address)
        self.assertIn(f'"{self.receiver.address}"', task.body)
