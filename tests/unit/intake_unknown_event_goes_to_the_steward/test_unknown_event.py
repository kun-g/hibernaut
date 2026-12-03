# An event from outside that names no open task goes to an entrance, where the Steward decides; the inbox and agent
# its sender named are kept as a hint.
from agent_runtime.core.models import Event
from tests.support.inbox_forwarding import MAIN, OTHER, SDE
from tests.support.one_task_per_inbox import GROUP, ISSUE, TASK, OneTaskCase


class UnknownEventTests(OneTaskCase):
    async def test_a_new_event_reaches_the_steward(self) -> None:
        result = self.send(key="feishu:thread:om_1", text="please add a flag")
        self.assertEqual(result.inbox_id, MAIN)
        await self.run_inbox(MAIN)
        [(events, _)] = self.agents["steward"].runs
        self.assertEqual([e.payload["text"] for e in events], ["please add a flag"])

    async def test_one_sent_to_another_inbox_of_the_project_comes_to_the_main_inbox_with_a_hint(self) -> None:
        for named in (SDE, f"{SDE}:issue-7", "proj:hibernaut:drive"):
            with self.subTest(named=named):
                result = self.send(named, key=f"k-{named}", executor_id="sde", title="Fix it")
                self.assertEqual(result.inbox_id, MAIN)
                event = self.queued(MAIN)[-1]
                self.assertEqual((event.payload["requested_inbox"], event.payload["requested_agent"]), (named, "sde"))
                self.assertNotIn("executor_id", event.payload)
                self.assertEqual(event.payload["title"], "Fix it")
                self.assertEqual(self.queued(named), [])

    async def test_a_sender_cannot_write_the_hint_itself(self) -> None:
        self.send(key="k", requested_inbox=TASK, requested_agent="sde")
        [event] = self.queued(MAIN)
        self.assertNotIn("requested_inbox", event.payload)
        self.assertNotIn("requested_agent", event.payload)

    async def test_an_ended_task_takes_nothing_more(self) -> None:
        session = self.open_task()
        self.sessions.close_session(session.session_id)
        self.assertEqual(self.send(key=ISSUE).inbox_id, MAIN)
        self.assertEqual(self.queued(TASK), [])

    async def test_a_project_group_is_an_entrance_of_its_own(self) -> None:
        self.assertEqual(self.send(GROUP, key="feishu:thread:om_2").inbox_id, GROUP)
        [event] = self.queued(GROUP)
        self.assertNotIn("requested_inbox", event.payload)

    async def test_the_main_inbox_of_another_project_keeps_its_events(self) -> None:
        self.assertEqual(self.send(OTHER, key="k").inbox_id, OTHER)

    async def test_what_names_a_session_or_decides_a_request_stays_where_it_was_sent(self) -> None:
        session = self.open_task(f"{SDE}:issue-5", "k5", status="suspended")
        answered = self.send(f"{SDE}:issue-5", session_id=session.session_id)
        decided = self.send(f"{SDE}:issue-5", event_type="approval.decided", approval_request_id="r1", approved=True)
        self.assertEqual((answered.inbox_id, decided.inbox_id), (f"{SDE}:issue-5", f"{SDE}:issue-5"))

    async def test_it_comes_back_in_the_answer_to_the_sender(self) -> None:
        result = self.send(SDE, key="k")
        [queued] = self.inbox.all_events()
        self.assertIsInstance(queued, Event)
        self.assertEqual((result.inbox_id, queued.inbox_id, result.event_id), (MAIN, MAIN, queued.event_id))

    async def test_a_project_group_s_people_reach_a_task_only_through_its_steward(self) -> None:
        self.open_task(key="feishu:thread:om_3")
        self.assertEqual(self.send(GROUP, key="feishu:thread:om_3").inbox_id, GROUP)

    async def test_naming_a_session_that_never_was_does_not_open_a_role_s_queue(self) -> None:
        result = self.send(SDE, key="k", session_id="sess_made_up")
        self.assertEqual(result.inbox_id, MAIN)
        [event] = self.queued(MAIN)
        self.assertIsNone(event.session_id)

    async def test_naming_a_session_that_ended_does_not_wake_it(self) -> None:
        session = self.open_task(key="k-old")
        self.sessions.close_session(session.session_id)
        result = self.send(TASK, session_id=session.session_id)
        self.assertEqual(result.inbox_id, MAIN)
        [event] = self.queued(MAIN)
        self.assertIsNone(event.session_id)

    async def test_an_id_another_project_used_first_does_not_send_it_there(self) -> None:
        self.handler.ingest(inbox_id=OTHER, source="switchboard:github", external_id="same", payload={"text": "a"})
        result = self.handler.ingest(inbox_id=SDE, source="switchboard:github", external_id="same",
                                     payload={"text": "b"})
        self.assertEqual((result.inbox_id, result.duplicate), (MAIN, False))
