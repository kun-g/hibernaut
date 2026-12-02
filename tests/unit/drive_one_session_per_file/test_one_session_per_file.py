"""A Drive task file is one task: a new revision of a file whose task is still open goes to the inbox that task is
in, whatever its frontmatter now says, so it never starts a second session (hb-task-190 / hb-task-194)."""
import tempfile
import unittest
from pathlib import Path

from agent_runtime.adapters.channels import DriveTaskPoller
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteInboxAdapter, SQLiteSessionStoreAdapter
from agent_runtime.core.models import SessionRef
from agent_runtime.engine import EventHandler
from tests.support.gdrive_tasks import _FakeDriveClient

SCOPED = "---\nscope: proj:hibernaut\ntitle: Fix it\n---\nDo the work.\n"
# A later revision whose frontmatter is gone (or unreadable): on its own it falls to the default inbox.
BROKEN = "Do the work, revised.\n"
DEFAULT = "proj:hibernaut:drive"


class TestOneSessionPerDriveFile(unittest.TestCase):
    def setUp(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db = SQLiteDatabase(root / "hb.db")
        self.addCleanup(self.db.close)
        self.inbox = SQLiteInboxAdapter(self.db)
        self.sessions = SQLiteSessionStoreAdapter(self.db)
        self.drive = _FakeDriveClient()
        self.poller = DriveTaskPoller(EventHandler(self.inbox), client=self.drive, default_inbox_id=DEFAULT,
                                      root_folder_id="root-1", sessions=self.sessions)

    def revise(self, content: str, when: str) -> None:
        self.drive.add_file("F", "task.md", content, modified_time=when)

    def queued(self, inbox_id: str) -> list[str]:
        return [e.external_id for e in self.inbox.fetch_pending(inbox_id)]

    def test_a_revision_of_a_file_with_an_open_session_joins_that_session_inbox(self):
        for status in ("active", "suspended"):
            with self.subTest(status):
                self.sessions.save(SessionRef(session_id=f"s-{status}", inbox_id="proj:hibernaut",
                                              correlation_key="gdrive:F", status=status))
                when = f"2026-12-01T13:{len(status):02d}:00Z"
                self.revise(BROKEN, when)
                self.poller.poll_once()
                self.assertEqual(self.queued(DEFAULT), [])
                self.assertIn(f"gdrive:F:{when}", self.queued("proj:hibernaut"))
                self.sessions.close_session(f"s-{status}")

    def test_a_revision_while_the_earlier_one_is_still_queued_goes_to_the_same_inbox(self):
        self.revise(SCOPED, "2026-12-01T13:00:00Z")
        self.poller.poll_once()
        self.revise(BROKEN, "2026-12-01T13:05:00Z")
        self.poller.poll_once()
        self.assertEqual(self.queued(DEFAULT), [])
        self.assertEqual(self.queued("proj:hibernaut"),
                         ["gdrive:F:2026-12-01T13:00:00Z", "gdrive:F:2026-12-01T13:05:00Z"])

    def test_with_no_open_task_the_frontmatter_decides(self):
        self.sessions.save(SessionRef(session_id="old", inbox_id="proj:other", correlation_key="gdrive:F",
                                      status="closed"))
        self.revise(BROKEN, "2026-12-01T13:00:00Z")
        self.poller.poll_once()
        self.assertEqual(self.queued(DEFAULT), ["gdrive:F:2026-12-01T13:00:00Z"])
        self.assertEqual(self.queued("proj:other"), [])
