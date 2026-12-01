import sqlite3
from contextlib import closing
from unittest.mock import patch

from ledger import SQLiteLedgerStore


def test_another_commit_during_schema_repair_does_not_prevent_open(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(SQLiteLedgerStore(path)), closing(sqlite3.connect(path)) as writer:
        writer.execute("DROP INDEX idx_audit_corr")
        with closing(sqlite3.connect(path, isolation_level=None)) as opener:
            def commit_between_creates(sql):
                if "CREATE INDEX IF NOT EXISTS idx_audit_corr" in sql:
                    opener.set_trace_callback(None)
                    writer.execute("CREATE TABLE unrelated (id INTEGER)")

            opener.set_trace_callback(commit_between_creates)
            with patch.object(sqlite3, "connect", return_value=opener):
                with closing(SQLiteLedgerStore(path)):
                    names = {row[0] for row in writer.execute("SELECT name FROM sqlite_schema")}
                    assert {"idx_audit_corr", "unrelated"} <= names
