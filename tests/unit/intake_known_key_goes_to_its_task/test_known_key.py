# An event from outside whose key names an open task goes straight to that task's inbox, with no Steward in between.
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

from agent_runtime.core.models import Emit, Event, SessionRef
from agent_runtime.engine.handler import REMOTE_KEY, IngestResult
from agent_runtime.engine.intake import INTAKE_KEYS, admit
from tests.support.inbox_forwarding import MAIN, SDE
from tests.support.one_task_per_inbox import ISSUE, TASK, OneTaskCase, task_routes


class KnownKeyTests(OneTaskCase):
    async def test_an_event_of_a_running_task_joins_its_session_and_the_steward_never_sees_it(self) -> None:
        session = self.open_task()
        result = self.send(key=ISSUE, text="CI failed on the PR")
        self.assertEqual(result.inbox_id, TASK)
        [event] = self.queued(TASK)
        self.assertEqual(event.payload["text"], "CI failed on the PR")
        self.assertNotIn("requested_inbox", event.payload)
        self.assertEqual(self.queued(MAIN), [])
        self.agents["sde"].script = lambda _e, _s, _c: Emit(messages=("fixed",))
        await self.run_inbox(TASK)
        await self.run_inbox(MAIN)
        self.assertEqual(self.agents["steward"].runs, [])
        [(events, ran_in)] = self.agents["sde"].runs
        self.assertEqual([e.payload["text"] for e in events], ["CI failed on the PR"])
        assert ran_in is not None
        self.assertEqual(ran_in.session_id, session.session_id)

    async def test_a_suspended_task_takes_it_too(self) -> None:
        self.open_task(status="suspended")
        self.assertEqual(self.send(key=ISSUE).inbox_id, TASK)

    async def test_it_goes_there_whichever_inbox_the_sender_named(self) -> None:
        self.open_task()
        for named in (MAIN, SDE, f"{SDE}:somewhere-else"):
            with self.subTest(named=named):
                self.assertEqual(self.send(named, key=ISSUE, executor_id="sde").inbox_id, TASK)

    async def test_a_review_of_a_task_goes_to_the_task_with_the_reviewer_it_names(self) -> None:
        self.open_task(key="task-7")
        result = self.send(key="review:task-7", review_of="task-7", executor_id="code-reviewer")
        self.assertEqual(result.inbox_id, TASK)
        [event] = self.queued(TASK)
        self.assertEqual(event.payload["executor_id"], "code-reviewer")

    async def test_a_task_sent_but_not_started_takes_what_follows_it(self) -> None:
        forwarded = await self.steward_forwards(target_inbox=f"{SDE}:issue-9", text="build it", target_agent="sde")
        assert not isinstance(forwarded, Exception), forwarded
        key = forwarded.correlation_key
        assert key is not None
        self.assertEqual(self.send(key=key, text="and this").inbox_id, f"{SDE}:issue-9")
        self.assertEqual([e.payload["text"] for e in self.queued(f"{SDE}:issue-9")], ["build it", "and this"])

    async def test_two_open_tasks_with_one_key_leave_the_choice_to_the_steward(self) -> None:
        self.open_task()
        self.open_task(f"{SDE}:issue-42-again")
        self.assertEqual(self.send(key=ISSUE).inbox_id, MAIN)

    async def test_it_is_marked_as_more_of_that_task(self) -> None:
        self.open_task()
        self.send(key=ISSUE)
        [event] = self.queued(TASK)
        self.assertEqual(event.payload["for_task"], ISSUE)

    async def test_a_review_names_the_task_by_its_worktree_too(self) -> None:
        self.sessions.save(SessionRef(session_id="dev", inbox_id=TASK, executor_id="sde", correlation_key="task-7",
                                      status="active", work_key="wt-7"))
        self.assertEqual(self.send(key="review:wt-7", review_of="wt-7").inbox_id, TASK)

    async def test_a_close_request_by_key_closes_the_task_where_it_is(self) -> None:
        self.open_task()
        self.assertEqual(self.send(key=ISSUE, action="close_session").inbox_id, TASK)

    async def test_an_event_sent_again_goes_where_it_went_first(self) -> None:
        first = self.send(key=ISSUE)
        self.assertEqual(first.inbox_id, MAIN)
        self.open_task()
        again = self.handler.ingest(inbox_id=MAIN, source="switchboard:github", external_id="x1",
                                    payload={"text": "event 1"}, correlation_key=ISSUE)
        self.assertEqual((again.inbox_id, again.duplicate), (MAIN, True))
        self.assertEqual(self.queued(TASK), [])

    async def test_an_event_of_a_task_that_ended_before_it_ran_goes_to_the_steward(self) -> None:
        session = self.open_task(SDE, "task-old")
        self.send(key="task-old", text="one more thing")
        self.sessions.close_session(session.session_id)
        await self.run_inbox(SDE)
        self.assertEqual(self.agents["sde"].runs, [])
        [moved] = self.queued(MAIN)
        self.assertEqual((moved.payload["text"], moved.payload["requested_inbox"]), ("one more thing", SDE))
        self.assertNotIn("for_task", moved.payload)

    async def test_the_thread_a_steward_added_to_a_task_from_goes_on_into_that_task_s_session(self) -> None:
        session = self.open_task()
        added = await self.steward_forwards(target_inbox=TASK, text="and this", continues=ISSUE)
        assert isinstance(added, Event), added
        self.assertEqual(added.payload["origin_key"], "feishu:0")
        # Before the task has taken what was added, and after.
        self.assertEqual(self.send(key="feishu:0", text="one more from that thread").inbox_id, TASK)
        await self.run_inbox(TASK)
        self.assertEqual(self.send(key="feishu:0", text="and another").inbox_id, TASK)
        await self.run_inbox(TASK)
        await self.run_inbox(MAIN)
        self.assertEqual(self.queued(MAIN), [])
        ran = [(e.payload["text"], ran_in.session_id if ran_in else None) for events, ran_in in self.agents["sde"].runs
               for e in events]
        self.assertEqual(ran, [("and this", session.session_id), ("one more from that thread", session.session_id),
                               ("and another", session.session_id)])
        [steward_run] = self.agents["steward"].runs
        self.assertEqual(len(steward_run[0]), 1)

    async def test_a_late_close_request_closes_only_the_session_it_names(self) -> None:
        old = self.open_task(key=ISSUE)
        self.sessions.close_session(old.session_id)
        self.sessions.save(replace(old, session_id="s-new", status="active"))
        result = self.send(TASK, key=ISSUE, session_id=old.session_id, action="close_session")
        self.assertEqual(result.inbox_id, TASK)
        [event] = self.queued(TASK)
        self.assertEqual(event.session_id, old.session_id)
        await self.run_inbox(TASK)
        reopened = self.sessions.get("s-new")
        assert reopened is not None
        self.assertEqual(reopened.status, "active")

    async def test_more_for_a_session_that_ends_before_it_runs_does_not_reopen_it(self) -> None:
        session = self.open_task(SDE, "task-old")
        self.assertEqual(self.send(SDE, session_id=session.session_id, text="one more").inbox_id, SDE)
        self.sessions.close_session(session.session_id)
        await self.run_inbox(SDE)
        self.assertEqual(self.agents["sde"].runs, [])
        closed = self.sessions.get(session.session_id)
        assert closed is not None
        self.assertEqual(closed.status, "closed")
        [moved] = self.queued(MAIN)
        self.assertEqual((moved.payload["text"], moved.session_id), ("one more", None))

    def late_from_another_machine(self) -> None:
        session = self.open_task(SDE, "task-old")
        self.inbox.append(Event(inbox_id=SDE, source="switchboard:github", external_id="r1", correlation_key="task-old",
                                payload={"text": "late", "for_task": "task-old", REMOTE_KEY: True}))
        self.sessions.close_session(session.session_id)

    async def test_more_from_another_machine_for_a_task_that_ended_goes_to_the_steward_where_it_may(self) -> None:
        self.late_from_another_machine()
        await self.run_inbox(SDE)
        self.assertEqual(self.agents["sde"].runs, [])
        [moved] = self.queued(MAIN)
        self.assertEqual((moved.payload["text"], moved.payload[REMOTE_KEY]), ("late", True))

    async def test_more_from_another_machine_that_no_entrance_takes_from_there_fails(self) -> None:
        self.handler.keep_local(lambda inbox_id: inbox_id == MAIN)
        self.late_from_another_machine()
        await self.run_inbox(SDE)
        self.assertEqual(self.agents["sde"].runs, [])
        self.assertEqual([e.status for e in self.inbox.all_events()], ["failed"])

    async def test_an_event_delivered_twice_at_once_is_queued_once(self) -> None:
        placed_first = threading.Event()
        calls: list[str] = []

        def slow_admit(event: Event) -> Event:
            placed = admit(event, routes=task_routes, sessions=self.sessions, inbox=self.inbox)
            calls.append(placed.inbox_id)
            if len(calls) == 1:
                # The task opens while the first delivery is placed but not yet queued.
                self.open_task()
                placed_first.set()
                time.sleep(0.2)
            return placed

        self.handler.triage(slow_admit, INTAKE_KEYS)

        def deliver() -> IngestResult:
            return self.handler.ingest(inbox_id=MAIN, source="switchboard:github", external_id="twice",
                                       payload={"text": "x"}, correlation_key=ISSUE)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(deliver)
            placed_first.wait(5)
            second = pool.submit(deliver)
            results = [first.result(), second.result()]
        self.assertEqual(sorted(r.duplicate for r in results), [False, True])
        self.assertEqual({r.inbox_id for r in results}, {MAIN})
        self.assertEqual(self.queued(TASK), [])
