from datetime import UTC, datetime, time, timedelta, timezone

from agent_runtime.adapters.executor_cli.look_around_report import LookAroundReporter
from agent_runtime.adapters.executor_cli.look_around_triage import ForDecision, Handled, TriageResult
from collaboration.suggestions import SuggestionStore

CST = timezone(timedelta(hours=8))
AT = time(8, 30, tzinfo=CST)
DUP = Handled("hb-task-195（gdrive:F03）", "重复执行，同一任务的 PR 已合并",
              ("https://github.com/o/r/pull/199",), "refs/hb-abandoned/hb/task-195")
ASK = ForDecision("hb-task-194（gdrive:F01）", "有 main 上没有的改动（提交 9f7eed6 docs: x），放弃吗？", "放弃。")


class Clock:
    def __init__(self, moment):
        self.now = moment

    def __call__(self):
        return self.now

    def seconds(self):
        return self.now.timestamp()


def reporter(tmp_path, moment):
    clock = Clock(moment)
    store = SuggestionStore(tmp_path / "suggestions.db", clock=clock.seconds)
    return LookAroundReporter(store, AT, clock=clock), store, clock


def test_the_report_is_sent_once_each_morning_from_the_set_time_on(tmp_path):
    report, _, clock = reporter(tmp_path, datetime(2026, 12, 3, 8, 0, tzinfo=CST))
    assert report.report(TriageResult()) is None
    clock.now = datetime(2026, 12, 3, 8, 30, tzinfo=CST)
    assert report.report(TriageResult()) == "巡视报告 2026-12-03：没有要你定的事。"
    clock.now = datetime(2026, 12, 3, 23, 0, tzinfo=CST)
    assert report.report(TriageResult(decisions=(ASK,))) is None
    # The UTC clock is read in the report's own offset: 00:40 UTC is 08:40 on the 4th.
    clock.now = datetime(2026, 12, 4, 0, 40, tzinfo=UTC)
    assert report.report(TriageResult()) == "巡视报告 2026-12-04：没有要你定的事。"


def test_the_report_lists_what_was_handled_since_the_last_one_what_kun_decides_and_the_rest(tmp_path):
    report, store, clock = reporter(tmp_path, datetime(2026, 12, 2, 14, 0, tzinfo=CST))
    store.publish([("检查 CI", "CI 最近三次失败。")])
    report.record(TriageResult(handled=(DUP,)))
    assert report.report(TriageResult()) is not None  # the report of the 2nd, taken in the afternoon
    report.record(TriageResult(handled=(DUP,)))
    clock.now = datetime(2026, 12, 3, 9, 0, tzinfo=CST)

    text = report.report(TriageResult(decisions=(ASK,), notes=("hb-task-7（task:7）：没法和 origin/main 比较，没有处理",)))

    assert text is not None
    assert text.splitlines() == [
        "巡视报告 2026-12-03",
        "已处理：",
        "- hb-task-195（gdrive:F03）：重复执行，同一任务的 PR 已合并；证据 https://github.com/o/r/pull/199；"
        "备份 refs/hb-abandoned/hb/task-195",
        "要你定：",
        "- hb-task-194（gdrive:F01）：有 main 上没有的改动（提交 9f7eed6 docs: x），放弃吗？ 推荐：放弃。",
        "其他建议：",
        "- hb-task-7（task:7）：没法和 origin/main 比较，没有处理",
        "- 检查 CI：CI 最近三次失败。",
    ]
    clock.now = datetime(2026, 12, 4, 9, 0, tzinfo=CST)
    later = report.report(TriageResult())
    assert later is not None and "hb-task-195" not in later


def test_a_day_without_anything_to_decide_still_says_so_beside_what_was_handled(tmp_path):
    report, _, _ = reporter(tmp_path, datetime(2026, 12, 3, 9, 0, tzinfo=CST))
    report.record(TriageResult(handled=(DUP,)))
    text = report.report(TriageResult())
    assert text is not None
    assert "要你定：没有。" in text.splitlines()


def test_the_report_day_survives_a_restart(tmp_path):
    first, _, _ = reporter(tmp_path, datetime(2026, 12, 3, 9, 0, tzinfo=CST))
    assert first.report(TriageResult()) is not None
    again, _, _ = reporter(tmp_path, datetime(2026, 12, 3, 10, 0, tzinfo=CST))
    assert again.report(TriageResult()) is None
