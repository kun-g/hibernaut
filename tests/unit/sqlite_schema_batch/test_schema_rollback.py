import sqlite3
from contextlib import closing
from unittest.mock import patch

import pytest

from agent_runtime.adapters.storage_sqlite import SQLiteDatabase


def test_a_failed_schema_batch_leaves_the_existing_database_intact(tmp_path):
    path = tmp_path / "runtime.db"
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE timers (id INTEGER)")

    tables = "SELECT name FROM sqlite_schema WHERE type = 'table'"
    # Keep the connection opened by the production constructor alive after initialization fails.
    db = SQLiteDatabase.__new__(SQLiteDatabase)
    with closing(db), closing(sqlite3.connect(path)) as reader:
        with pytest.raises(sqlite3.OperationalError, match="no such column: status"):
            db.__init__(path)

        writer = db._conn
        assert not writer.in_transaction
        assert [row[0] for row in writer.execute(tables)] == ["timers"]
        assert reader.execute(tables).fetchall() == [("timers",)]
        writer.execute("DROP TABLE timers")
        with patch.object(sqlite3, "connect", return_value=writer):
            recovered = SQLiteDatabase(path)
        assert recovered.fetchone("SELECT COUNT(*) FROM event_inbox")[0] == 0
