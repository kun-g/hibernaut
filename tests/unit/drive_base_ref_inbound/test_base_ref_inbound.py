from __future__ import annotations

import logging

import pytest

from agent_runtime.adapters.channels.gdrive_tasks import DriveTaskPoller
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteInboxAdapter
from agent_runtime.engine import EventHandler
from tests.support.gdrive_tasks import _FakeDriveClient


def _poll(drive: _FakeDriveClient) -> dict[str, dict[str, object]]:
    db = SQLiteDatabase(":memory:")
    try:
        inbox = SQLiteInboxAdapter(db)
        DriveTaskPoller(client=drive, handler=EventHandler(inbox), root_folder_id="root-1").poll_once()
        return {str(e.correlation_key): dict(e.payload) for e in inbox.fetch_pending("proj:x")}
    finally:
        db.close()


def test_a_base_ref_with_whitespace_is_refused_and_the_file_says_why() -> None:
    drive = _FakeDriveClient()
    drive.add_file("bad", "bad.md", "---\nscope: proj:x\nbase_ref: origin/main extra\n---\nbody")
    drive.add_file("good", "good.md", "---\nscope: proj:x\nbase_ref: origin/main\n---\nbody")
    queued = _poll(drive)
    assert set(queued) == {"gdrive:good"}
    assert queued["gdrive:good"]["base_ref"] == "origin/main"
    assert drive.files["bad"].parents == ("dir-failed",)
    assert drive.files["good"].parents == ("dir-pending",)
    written = drive.contents["bad"]
    assert "base_ref 无效：origin/main extra" in written
    assert "未受理" in written


def test_other_unusable_refs_are_refused_too() -> None:
    for i, ref in enumerate(("main..dev", "a//b", "-x/../y", "feat.lock", "main~1", "@", "x@{1}", "a\\b", "/main")):
        drive = _FakeDriveClient()
        drive.add_file(f"f{i}", "f.md", f"---\nscope: proj:x\nbase_ref: '{ref}'\n---\nbody")
        assert _poll(drive) == {}, ref
        assert f"base_ref 无效：{ref}" in drive.contents[f"f{i}"], ref


def test_a_refused_file_that_cannot_move_is_left_untouched() -> None:
    drive = _FakeDriveClient()
    drive.add_file("bad", "bad.md", "---\nscope: proj:x\nbase_ref: a b\n---\nbody")
    original = drive.contents["bad"]

    def refuse(file_id: str, *, add_parent: str, remove_parent: str) -> None:
        raise RuntimeError("proxy down")

    drive.move_file = refuse  # type: ignore[method-assign]
    assert _poll(drive) == {}
    # Writing to a file still in 待执行/ would make a new revision that the next poll reads again.
    assert drive.contents["bad"] == original


@pytest.mark.parametrize(("line", "body"), [
    ("scope: proj:x base_ref: origin/main created_at: 2026-12-01T15:38:00+08:00", "2026-12-01T15:38:00+08:00\nbody"),
    ("created_at: 2026-12-01T15:38:00+08:00 scope: proj:x base_ref: origin/main", "body"),
])
def test_the_joined_task_of_193_queues_with_origin_main(line: str, body: str, caplog: pytest.LogCaptureFixture) -> None:
    drive = _FakeDriveClient()
    drive.add_file("t", "t.md", f"___\n{line}\nbody")
    with caplog.at_level(logging.WARNING, logger="agent_runtime.adapters.channels.gdrive_tasks"):
        queued = _poll(drive)
    assert queued["gdrive:t"]["body"] == body
    assert queued["gdrive:t"]["base_ref"] == "origin/main"
    assert any("created_at" in r.getMessage() and "t.md" in r.getMessage() for r in caplog.records)
