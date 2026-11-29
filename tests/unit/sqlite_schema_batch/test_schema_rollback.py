import sqlite3
from contextlib import closing

import pytest

from agent_runtime.adapters.storage_sqlite import SQLiteDatabase


def test_a_failed_schema_batch_leaves_the_existing_database_intact(tmp_path):
    path = tmp_path / "runtime.db"
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE timers (id INTEGER)")

    with pytest.raises(sqlite3.OperationalError, match="no such column: status"):
        SQLiteDatabase(path)

    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT name FROM sqlite_schema WHERE type = 'table'").fetchall() == [("timers",)]
        conn.execute("DROP TABLE timers")
    with closing(SQLiteDatabase(path)) as db:
        assert db.fetchone("SELECT COUNT(*) FROM event_inbox")[0] == 0
