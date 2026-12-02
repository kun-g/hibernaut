"""Whether a result belongs to a stopped attempt is decided from each message's own task_id and attempt_id, read once
from its body, never from a one-off sweep: a result consumed by some turn after the stop was recorded, or after an
earlier check, is still reported, and an accepted result stays accepted however old its record is."""
import json
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.peer_handoff import result_ids
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.peer_mailbox import SQLitePeerMailbox

SESSION = "uds:/tmp/cc-socks/1.sock"


def record(msg_id: str, ts: float, attempt: str = "att_1", task: str = "sess_1") -> dict:
    return {"msg_id": msg_id, "ts": ts, "type": "user", "from_addr": SESSION,
            "body": json.dumps({"task_id": task, "attempt_id": attempt, "status": "done"})}


@pytest.fixture
def mailbox(tmp_path: Path):
    db = SQLiteDatabase(tmp_path / "hb.db")
    yield SQLitePeerMailbox(db, "hibernaut")
    db.close()


def test_a_result_consumed_after_the_first_check_is_still_reported(mailbox: SQLitePeerMailbox) -> None:
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "question declined")
    assert mailbox.take_strays(result_ids) == []
    # Arrives later and another turn's take() marks it consumed before Hibernaut checks again.
    mailbox.store("user", [record("late", 5.0)], 100)
    assert [r.msg_id for r in mailbox.take("user", [SESSION], 0.0)] == ["late"]

    assert [s.record.msg_id for s in mailbox.take_strays(result_ids)] == ["late"]
    assert mailbox.take_strays(result_ids) == []


def test_a_body_naming_the_attempt_only_as_text_is_not_a_stray(mailbox: SQLitePeerMailbox) -> None:
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "failed")
    quote = {"msg_id": "quote", "ts": 1.0, "type": "user", "from_addr": SESSION,
             "body": json.dumps({"task_id": "sess_2", "attempt_id": "att_9", "note": "unlike att_1"})}
    mailbox.store("user", [quote, record("real", 2.0)], 100)
    mailbox.take("user", [SESSION], 0.0)
    assert [s.record.msg_id for s in mailbox.take_strays(result_ids)] == ["real"]


def test_each_body_is_read_once(mailbox: SQLitePeerMailbox) -> None:
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "failed")
    mailbox.store("user", [record("a", 1.0, attempt="att_7"), record("b", 2.0, attempt="att_8")], 100)
    seen: list[str] = []

    def counting(body: str):
        seen.append(body)
        return result_ids(body)

    for _ in range(3):
        assert mailbox.take_strays(counting) == []
    assert len(seen) == 2


def test_a_check_that_fails_part_way_loses_nothing(mailbox: SQLitePeerMailbox) -> None:
    mailbox.store("user", [record("early", 1.0)], 100)
    mailbox.take("user", [SESSION], 0.0)
    mailbox.store("user", [record("open", 2.0)], 200)
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "failed")

    def broken(body: str):
        raise RuntimeError("interrupted")

    with pytest.raises(RuntimeError):
        mailbox.take_strays(broken)
    assert [s.record.msg_id for s in mailbox.take_strays(result_ids)] == ["early", "open"]


def test_an_old_accepted_result_is_never_a_stray(mailbox: SQLitePeerMailbox, tmp_path: Path) -> None:
    mailbox.store("user", [record("asked", 1.0)], 100)
    mailbox.take("user", [SESSION], 0.0)
    mailbox.mark_handled("asked", "accepted")
    # Accepted long ago; recording a stop (which forgets old stops) must not forget that it was accepted.
    with mailbox._db.transaction() as conn:  # pyright: ignore[reportPrivateUsage]
        conn.execute("UPDATE peer_handled SET handled_at = '2020-01-01T00:00:00+00:00'")
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "question declined")
    assert mailbox.take_strays(result_ids) == []
