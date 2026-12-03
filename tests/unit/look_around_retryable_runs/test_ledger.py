from dataclasses import replace

from agent_runtime.adapters.ledger_bridge import RunLedger
from ledger import RunRecord


def run(run_id, session, ended, *, kind="network", outcome="emit", status="failed", summary="[sde] failed: x"):
    return RunRecord(run_id=run_id, inbox_id="proj:x:t", session_id=session, event_ids=(f"evt_{run_id}",),
                     executor_id="sde", started_at=ended, ended_at=ended, duration_ms=1, outcome_kind=outcome,
                     emit_status=status if outcome == "emit" else None, error_kind=kind, error_summary=summary)


def test_only_the_last_run_of_a_session_that_failed_for_a_passing_cause_is_retried(tmp_path):
    ledger = RunLedger(tmp_path / "ledger.db")
    try:
        for record in (
            run("run_net", "s1", "2026-12-03T01:00:00+00:00"),
            # A 502 the classifier had no stderr for: the executor's own failure line names it.
            run("run_502", "s2", "2026-12-03T02:00:00+00:00", kind="unknown",
                summary="[steward] failed: API Error: 502 Codex: EOF"),
            # An agent's own answer that mentions a 502 is not read.
            run("run_said", "s3", "2026-12-03T02:00:00+00:00", kind="unknown", summary="上游返回过 502，我没有重试"),
            run("run_config", "s4", "2026-12-03T03:00:00+00:00", kind="config_error"),
            run("run_refused", "s5", "2026-12-03T03:00:00+00:00", status="refused"),
            run("run_old", "s6", "2026-11-20T03:00:00+00:00"),
            # Failed, then ran again: the later Run is what counts.
            run("run_before", "s7", "2026-12-03T01:00:00+00:00", kind="rate_limit"),
            run("run_after", "s7", "2026-12-03T05:00:00+00:00", kind=None, status="done", summary=None),
            run("run_crash", "s8", "2026-12-03T04:00:00+00:00", kind="crash", outcome="error"),
        ):
            ledger.store.append_run(record)

        found = ledger.retryable_failures("2026-12-01T00:00:00+00:00")

        assert [(r.run_id, kind) for r, kind in found] == [
            ("run_crash", "crash"), ("run_502", "network"), ("run_net", "network")]
    finally:
        ledger.close()


def test_a_retry_carries_what_the_failed_run_itself_was_asked(tmp_path):
    from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteInboxAdapter
    from agent_runtime.app.main import failed_runs
    from agent_runtime.core.models import Event

    inbox = SQLiteInboxAdapter(SQLiteDatabase(":memory:"))
    first, _ = inbox.append(Event(inbox_id="proj:x", source="sb:feishu", external_id="m1",
                                  payload={"text": "上周的事"}))
    asked, _ = inbox.append(Event(inbox_id="proj:x", source="sb:feishu", external_id="m2",
                                  payload={"title": "导出", "text": "订单页加导出"}))
    corrected, _ = inbox.append(Event(inbox_id="proj:x", source="sb:feishu", external_id="m3",
                                      payload={"text": "只导出本月的"}))
    inbox.bind_session([first.event_id], "s1")
    inbox.bind_session([asked.event_id, corrected.event_id], "s1")
    ledger = RunLedger(tmp_path / "ledger.db")
    try:
        record = run("run_502", "s1", "2026-12-03T02:00:00+00:00", kind="unknown",
                     summary="[steward] failed: API Error: 502 Codex: EOF")
        ledger.store.append_run(replace(record, event_ids=(asked.event_id, corrected.event_id), correlation_key="feishu:thread:om_1"))

        [retry] = failed_runs(ledger, inbox, "2026-12-01T00:00:00+00:00")

        assert (retry.title, retry.request, retry.key, retry.error_kind) == (
            "导出", "订单页加导出\n\n只导出本月的", "feishu:thread:om_1", "network")
    finally:
        ledger.close()
