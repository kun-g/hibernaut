"""A result for a stopped attempt can already be marked consumed when the stop is recorded: a turn's take() marks
every reply of its batch, and only one of them is accepted. Every result for the attempt that no turn accepted or
answered is reported once; the accepted one never is."""
import json
from pathlib import Path

from agent_runtime.adapters.executor_cli.peer_handoff import result_ids
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.peer_mailbox import SQLitePeerMailbox

SESSION = "uds:/tmp/cc-socks/1.sock"


def record(msg_id: str, ts: float, attempt: str = "att_1", status: str = "done") -> dict:
    return {"msg_id": msg_id, "ts": ts, "type": "user", "from_addr": SESSION,
            "body": json.dumps({"task_id": "sess_1", "attempt_id": attempt, "status": status})}


def test_a_consumed_result_that_no_turn_accepted_is_reported_once(tmp_path: Path) -> None:
    db = SQLiteDatabase(tmp_path / "hb.db")
    mailbox = SQLitePeerMailbox(db, "hibernaut")
    mailbox.store("user", [record("asked", 1.0, status="needs_input"), record("answered", 2.0),
                           record("other", 3.0, attempt="att_0")], 300)
    taken = mailbox.take("user", [SESSION], 0.0)
    assert [r.msg_id for r in taken] == ["asked", "answered", "other"]
    # The turn accepted its first reply and returned; the rest of the batch is consumed but nobody read it.
    mailbox.mark_handled("asked", "accepted")

    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "question declined")
    strays = mailbox.take_strays(result_ids)

    assert [(s.record.msg_id, s.reason, s.inbox_id) for s in strays] == [("answered", "question declined", "proj:x")]
    assert mailbox.take_strays(result_ids) == []
    db.close()


def test_results_a_turn_answered_with_a_resend_are_not_strays(tmp_path: Path) -> None:
    db = SQLiteDatabase(tmp_path / "hb.db")
    mailbox = SQLitePeerMailbox(db, "hibernaut")
    mailbox.store("user", [record("bad", 1.0), record("good", 2.0)], 200)
    mailbox.take("user", [SESSION], 0.0)
    mailbox.mark_handled("bad", "rejected")
    mailbox.mark_handled("good", "accepted")
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "failed")
    assert mailbox.take_strays(result_ids) == []
    db.close()
