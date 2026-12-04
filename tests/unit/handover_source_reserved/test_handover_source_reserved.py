# A handover note picks the branch a node's worktree goes on from, so only the autonomous bridge may make one.
import pytest

from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteInboxAdapter
from agent_runtime.core.models import HANDOVER_SOURCE
from agent_runtime.engine import EventHandler
from agent_runtime.engine.handler import ReservedSource


def test_no_public_entrance_takes_a_handover_note() -> None:
    db = SQLiteDatabase(":memory:")
    try:
        with pytest.raises(ReservedSource):
            EventHandler(inbox=SQLiteInboxAdapter(db)).ingest(
                inbox_id="proj:x", source=HANDOVER_SOURCE, external_id="x",
                payload={"text": "go on", "branch": "hb/task-1", "pr_url": "https://github.com/o/r/pull/1"})
    finally:
        db.close()
