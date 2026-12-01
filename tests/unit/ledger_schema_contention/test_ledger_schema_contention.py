import sqlite3
from contextlib import closing
from unittest.mock import patch

from ledger import SQLiteLedgerStore


def test_another_commit_during_schema_repair_does_not_prevent_open(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(SQLiteLedgerStore(path)), closing(sqlite3.connect(path)) as writer:
        writer.execute("DROP INDEX idx_audit_corr")
        errors = []

        class ObservedConnection(sqlite3.Connection):
            def execute(self, sql, *args):
                try:
                    return super().execute(sql, *args)
                except sqlite3.OperationalError as exc:
                    errors.append(exc.sqlite_errorname)
                    raise

        with closing(sqlite3.connect(path, isolation_level=None, factory=ObservedConnection)) as opener:
            snapshot = []
            attempts = []

            def commit_between_creates(sql):
                if not snapshot and "CREATE INDEX IF NOT EXISTS idx_audit_corr" in sql:
                    # Establish a read snapshot before the other connection commits.
                    snapshot.extend(opener.execute("SELECT name FROM sqlite_schema WHERE name='runs'").fetchall())
                    writer.execute("CREATE TABLE unrelated (id INTEGER)")
                elif sql.strip().rstrip(";") == "BEGIN IMMEDIATE":
                    attempts.append(sql)
                    if len(attempts) == 1:
                        # Force a real SQLITE_BUSY without a five-second wall-clock delay.
                        writer.execute("BEGIN IMMEDIATE")
                        opener.execute("PRAGMA busy_timeout=0")
                    else:
                        writer.commit()

            opener.set_trace_callback(commit_between_creates)
            with patch.object(sqlite3, "connect", return_value=opener):
                with closing(SQLiteLedgerStore(path)):
                    names = {row[0] for row in writer.execute("SELECT name FROM sqlite_schema")}
                    assert {"idx_audit_corr", "unrelated"} <= names
                    assert [row[0] for row in snapshot] == ["runs"]
                    assert errors == ["SQLITE_BUSY_SNAPSHOT", "SQLITE_BUSY"]
                    assert len(attempts) == 2
                    assert opener.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
