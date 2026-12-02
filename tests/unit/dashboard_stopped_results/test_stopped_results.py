"""The dashboard marks a ccpeer result for a task attempt Hibernaut had stopped, so it is not shown as a normally
consumed result."""
import json
import sqlite3
from pathlib import Path

from agent_runtime.adapters.storage_sqlite import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.peer_mailbox import SQLitePeerMailbox
from dashboard.snapshot import peer_message_rows


def test_a_result_of_a_stopped_attempt_is_marked(tmp_path: Path) -> None:
    db = SQLiteDatabase(tmp_path / "hb.db")
    mailbox = SQLitePeerMailbox(db, "hibernaut")
    mailbox.mark_stopped("sess_1", "att_1", "proj:x", "question declined")
    records = [
        {"msg_id": "late", "ts": 2.0, "type": "user", "from_addr": "uds:/a.sock",
         "body": json.dumps({"task_id": "sess_1", "attempt_id": "att_1", "status": "done", "summary": "s"})},
        {"msg_id": "taken", "ts": 1.0, "type": "user", "from_addr": "uds:/a.sock",
         "body": json.dumps({"task_id": "sess_1", "attempt_id": "att_0", "status": "done", "summary": "s"})},
    ]
    mailbox.store("user", records, 100)
    db.close()

    conn = sqlite3.connect(tmp_path / "hb.db")
    conn.row_factory = sqlite3.Row
    try:
        rows = {r["msg_id"]: r for r in peer_message_rows(conn)}
    finally:
        conn.close()
    assert rows["late"]["stopped_reason"] == "question declined"
    assert rows["taken"]["stopped_reason"] == ""
    assert (rows["late"]["task_id"], rows["late"]["attempt_id"]) == ("sess_1", "att_1")


def test_a_database_without_the_table_still_lists_messages(tmp_path: Path) -> None:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE peer_messages (msg_id TEXT, receiver TEXT, kind TEXT, from_addr TEXT, body TEXT, "
                 "record_json TEXT, ts REAL, consumed_at TEXT)")
    conn.execute("INSERT INTO peer_messages VALUES ('m', 'hibernaut', 'user', NULL, 'hi', '{}', 1.0, NULL)")
    [row] = peer_message_rows(conn)
    assert (row["msg_id"], row["stopped_reason"]) == ("m", "")
