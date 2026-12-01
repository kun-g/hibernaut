import sqlite3
from contextlib import closing

from ledger import SQLiteLedgerStore


def test_complete_ledger_opens_while_another_connection_is_writing(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(SQLiteLedgerStore(path)), closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        with closing(SQLiteLedgerStore(path)) as reader:
            assert reader.list_audits() == []
        assert writer.in_transaction
