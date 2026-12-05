from datetime import UTC, datetime, time

from agent_runtime.adapters.executor_cli.look_around_report import LookAroundReporter
from agent_runtime.adapters.executor_cli.look_around_triage import TriageResult
from agent_runtime.core.models import ConfiguredTimer
from collaboration.suggestions import SuggestionStore


def test_daily_patrols_before_report_time_keep_handled_lines_until_an_aligned_patrol(tmp_path):
    # The timer grid is stored in UTC. The report is due at 08:30 in UTC+8.
    now = datetime(2026, 12, 3, tzinfo=UTC)
    store = SuggestionStore(tmp_path / "suggestions.db")
    at = time.fromisoformat("08:30+08:00")
    reporter = LookAroundReporter(store, at, clock=lambda: now)
    store.log_handled(["已回收任务 A"])
    early = ConfiguredTimer("look-around", "user:main", 86400, {}, True, "2026-12-03T00:29:00+00:00")
    aligned = ConfiguredTimer("look-around", "user:main", 86400, {}, True, "2026-12-05T00:30:00+00:00")

    for _ in range(2):
        now = early.first_due(now)
        assert reporter.report(TriageResult()) is None

    now = aligned.first_due(now)
    report = reporter.report(TriageResult())
    assert report is not None and report.day == "2026-12-05"
    assert "已回收任务 A" in report.text
    reporter.delivered(report)
    assert reporter.report(TriageResult()) is None
