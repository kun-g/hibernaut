from datetime import UTC, datetime, time

from agent_runtime.adapters.executor_cli.look_around_report import LookAroundReporter
from agent_runtime.adapters.executor_cli.look_around_triage import TriageResult
from collaboration.suggestions import SuggestionStore


def test_later_round_reports_today_and_missed_days_are_not_backfilled(tmp_path):
    now = datetime(2026, 12, 3, 0, 29, tzinfo=UTC)
    store = SuggestionStore(tmp_path / "suggestions.db", clock=lambda: now.timestamp())
    reporter = LookAroundReporter(store, time.fromisoformat("08:30+08:00"), clock=lambda: now)
    result = TriageResult()
    store.log_handled(["已回收任务 A"])
    assert reporter.report(result) is None

    now = datetime(2026, 12, 3, 0, 30, tzinfo=UTC)
    report = reporter.report(result)
    assert report is not None and report.day == "2026-12-03"
    assert "已回收任务 A" in report.text
    reporter.delivered(report)
    assert reporter.report(result) is None

    now = datetime(2026, 12, 4, 0, 29, tzinfo=UTC)
    store.log_handled(["已回收任务 B"])
    assert reporter.report(result) is None
    now = datetime(2026, 12, 5, 1, 0, tzinfo=UTC)
    report = reporter.report(result)
    assert report is not None and report.day == "2026-12-05"
    assert "已回收任务 B" in report.text
    reporter.delivered(report)
    assert reporter.report(result) is None
    assert not store.reported("2026-12-04")
