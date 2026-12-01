import sqlite3
from contextlib import closing

import pytest

from ledger import SQLiteLedgerStore


def test_failed_ledger_setup_does_not_publish_a_partial_schema(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(sqlite3.connect(path)) as db:
        # An existing incompatible runs table makes a late CREATE INDEX fail.
        db.execute("CREATE TABLE runs (run_id TEXT PRIMARY KEY)")
        db.execute("INSERT INTO runs VALUES ('existing')")
        db.commit()
        schema = "SELECT name, sql FROM sqlite_schema ORDER BY name"
        before = db.execute(schema).fetchall()

        with pytest.raises(sqlite3.OperationalError, match="no such column: inbox_id"):
            SQLiteLedgerStore(path)

        assert db.execute(schema).fetchall() == before
        assert db.execute("SELECT * FROM runs").fetchall() == [("existing",)]
        db.execute("DROP TABLE runs")
        with closing(SQLiteLedgerStore(path)):
            assert db.execute("SELECT count(*) FROM audit_events").fetchone() == (0,)
