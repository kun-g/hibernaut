"""The dashboard marks a ccpeer result for a task attempt Hibernaut had stopped that no turn accepted, so it is not
shown as a normally consumed result. The dashboard only reads: Hibernaut still reports the stray afterwards."""
import json
import sqlite3
from pathlib import Path

from agent_runtime.adapters.executor_cli.peer_handoff import result_ids
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.peer_mailbox import SQLitePeerMailbox
from dashboard.snapshot import open_ro_sqlite, peer_message_rows


def message(msg_id: str, ts: float, attempt: str, status: str = "done") -> dict:
    return {"msg_id": msg_id, "ts": ts, "type": "user", "from_addr": "uds:/a.sock",
            "body": json.dumps({"task_id": "sess_1", "attempt_id": attempt, "status": status, "summary": "s"})}


def test_only_results_of_a_stopped_attempt_no_turn_accepted_are_marked(tmp_path: Path) -> None:
    db = SQLiteDatabase(tmp_path / "hb.db")
    mailbox = SQLitePeerMailbox(db, "hibernaut")
    mailbox.store("user", [message("asked", 1.0, "att_1", "needs_input"), message("other", 2.0, "att_0")], 100)
    mailbox.take("user", ["uds:/a.sock"], 0.0)
    mailbox.mark_handled("asked", "accepted")
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "question declined")
    mailbox.store("user", [message("late", 3.0, "att_1")], 200)
    db.close()

    conn = open_ro_sqlite(tmp_path / "hb.db")
    assert conn is not None
    try:
        rows = {r["msg_id"]: r for r in peer_message_rows(conn)}
    finally:
        conn.close()
    assert rows["late"]["stopped_reason"] == "question declined"
    assert rows["asked"]["stopped_reason"] == ""
    assert rows["other"]["stopped_reason"] == ""
    assert (rows["late"]["task_id"], rows["late"]["attempt_id"]) == ("sess_1", "att_1")


def test_reading_the_dashboard_leaves_the_stray_to_be_reported(tmp_path: Path) -> None:
    db = SQLiteDatabase(tmp_path / "hb.db")
    mailbox = SQLitePeerMailbox(db, "hibernaut")
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "question declined")
    mailbox.store("user", [message("late", 3.0, "att_1")], 100)

    conn = open_ro_sqlite(tmp_path / "hb.db")
    assert conn is not None
    try:
        [row] = peer_message_rows(conn)
    finally:
        conn.close()
    assert (row["consumed_at"], row["stopped_reason"]) == (None, "question declined")
    assert db.fetchone("SELECT consumed_at FROM peer_messages WHERE msg_id = 'late'")["consumed_at"] is None
    assert [s.record.msg_id for s in mailbox.take_strays(result_ids)] == ["late"]
    db.close()


def test_a_database_without_the_tables_still_lists_messages(tmp_path: Path) -> None:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE peer_messages (msg_id TEXT, receiver TEXT, kind TEXT, from_addr TEXT, body TEXT, "
                 "record_json TEXT, ts REAL, consumed_at TEXT)")
    conn.execute("INSERT INTO peer_messages VALUES ('m', 'hibernaut', 'user', NULL, 'hi', '{}', 1.0, NULL)")
    [row] = peer_message_rows(conn)
    assert (row["msg_id"], row["stopped_reason"]) == ("m", "")
