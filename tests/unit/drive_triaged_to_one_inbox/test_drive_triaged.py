"""A Drive task file is one task, through intake too: Hibernaut queues a revision in the inbox of the task its key
(gdrive:<file_id>) names while that task is open, else at the project's main inbox, whatever its frontmatter says; so one
revision is never dispatched twice from two inboxes (事项 175)."""
from agent_runtime.adapters.channels import DriveTaskPoller
from tests.support.gdrive_tasks import _FakeDriveClient  # pyright: ignore[reportPrivateUsage]
from tests.support.inbox_forwarding import MAIN, SDE
from tests.support.one_task_per_inbox import TASK, OneTaskCase

SCOPED = f"---\nscope: {SDE}\nexecutor_id: sde\ntitle: Fix it\n---\nDo the work.\n"
# A later revision whose frontmatter is gone (or unreadable): on its own it falls to the default inbox.
BROKEN = "Do the work, revised.\n"
DEFAULT = f"{MAIN}:drive"


class TestDriveTriaged(OneTaskCase):
    def setUp(self) -> None:
        super().setUp()
        self.drive = _FakeDriveClient()

    def poll(self, default_inbox: str = DEFAULT) -> None:
        DriveTaskPoller(self.handler, client=self.drive, default_inbox_id=default_inbox, root_folder_id="root-1",
                        sessions=self.sessions).poll_once()

    def revise(self, content: str, when: str) -> None:
        self.drive.add_file("F", "task.md", content, modified_time=when)

    def external_ids(self, inbox_id: str) -> list[str]:
        return [e.external_id for e in self.queued(inbox_id)]

    def test_a_revision_of_a_file_with_an_open_task_joins_that_task(self):
        for status in ("active", "suspended"):
            with self.subTest(status):
                session = self.open_task(key="gdrive:F", status=status)
                when = f"2026-12-01T13:{len(status):02d}:00Z"
                self.revise(SCOPED, when)
                self.poll()
                self.assertEqual(self.queued(DEFAULT) + self.queued(MAIN) + self.queued(SDE), [])
                self.assertIn(f"gdrive:F:{when}", self.external_ids(TASK))
                self.sessions.close_session(session.session_id)

    def test_a_revision_while_the_earlier_one_is_still_with_the_steward_goes_there_too(self):
        self.revise(SCOPED, "2026-12-01T13:00:00Z")
        self.poll()
        self.revise(BROKEN, "2026-12-01T13:05:00Z")
        self.poll()
        self.assertEqual(self.queued(DEFAULT) + self.queued(SDE), [])
        self.assertEqual(self.external_ids(MAIN), ["gdrive:F:2026-12-01T13:00:00Z", "gdrive:F:2026-12-01T13:05:00Z"])

    def test_with_no_open_task_it_goes_to_the_steward_with_the_inbox_it_named(self):
        self.revise(SCOPED, "2026-12-01T13:00:00Z")
        self.poll()
        [event] = self.queued(MAIN)
        self.assertEqual((event.payload["requested_inbox"], event.payload["requested_agent"]), (SDE, "sde"))
        self.assertNotIn("executor_id", event.payload)

    def test_one_revision_read_two_ways_is_queued_once(self):
        # 事项 175: the same revision named the default inbox on one reading and the main inbox on another.
        self.revise(BROKEN, "2026-12-01T13:00:00Z")
        self.poll(DEFAULT)
        self.poll(MAIN)
        self.assertEqual(self.external_ids(MAIN), ["gdrive:F:2026-12-01T13:00:00Z"])
        self.assertEqual(len([e for e in self.inbox.all_events() if e.status != "dropped"]), 1)
