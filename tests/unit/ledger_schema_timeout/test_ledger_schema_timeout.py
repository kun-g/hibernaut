import sqlite3
from contextlib import closing
from unittest.mock import patch

import pytest

from ledger import SQLiteLedgerStore, store_sqlite


def test_schema_repair_does_not_renew_the_lock_wait_budget(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(SQLiteLedgerStore(path)), closing(sqlite3.connect(path)) as writer:
        writer.execute("DROP INDEX idx_audit_corr")
        writer.execute("BEGIN IMMEDIATE")
        with closing(sqlite3.connect(path, isolation_level=None)) as opener:
            def no_wait(sql):
                if sql.startswith("BEGIN"):
                    opener.execute("PRAGMA busy_timeout=0")

            opener.set_trace_callback(no_wait)
            with (patch.object(sqlite3, "connect", return_value=opener),
                  patch.object(store_sqlite, "monotonic", side_effect=[100, 101, 105]),
                  pytest.raises(sqlite3.OperationalError) as error):
                SQLiteLedgerStore(path)
            assert error.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
            assert writer.in_transaction and not opener.in_transaction
            assert opener.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
            assert writer.execute("SELECT 1 FROM sqlite_schema WHERE name='idx_audit_corr'").fetchone() is None
