import sqlite3
from contextlib import closing

from ledger import SQLiteLedgerStore


def test_complete_ledger_opens_while_another_connection_is_writing(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(SQLiteLedgerStore(path)):
        pass
    with closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("INSERT INTO audit_events (audit_id, schema_version, occurred_at, service, stage, outcome, severity, detail_json) "
                       "VALUES ('a', '1', 'now', 'hibernaut', 'test', 'accepted', 'info', '{}')")
        with closing(SQLiteLedgerStore(path)) as reader:
            assert reader.list_audits() == []
        assert writer.in_transaction
        writer.commit()
    with closing(SQLiteLedgerStore(path)) as reader:
        assert [row.audit_id for row in reader.list_audits()] == ["a"]
