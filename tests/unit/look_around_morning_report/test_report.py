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


def send(reporter, result=None):
    # What the look-around does when its report reaches the Outbox.
    report = reporter.report(result or TriageResult())
    if report is None:
        return None
    reporter.delivered(report)
    return report.text


def test_the_report_is_sent_once_each_morning_from_the_set_time_on(tmp_path):
    report, _, clock = reporter(tmp_path, datetime(2026, 12, 3, 8, 0, tzinfo=CST))
    assert send(report) is None
    clock.now = datetime(2026, 12, 3, 8, 30, tzinfo=CST)
    assert send(report) == "巡视报告 2026-12-03：没有要你定的事。"
    clock.now = datetime(2026, 12, 3, 23, 0, tzinfo=CST)
    assert send(report, TriageResult(decisions=(ASK,))) is None
    # The UTC clock is read in the report's own offset: 00:40 UTC is 08:40 on the 4th.
    clock.now = datetime(2026, 12, 4, 0, 40, tzinfo=UTC)
    assert send(report) == "巡视报告 2026-12-04：没有要你定的事。"


def test_the_report_lists_what_was_handled_since_the_last_one_what_kun_decides_and_the_rest(tmp_path):
    report, store, clock = reporter(tmp_path, datetime(2026, 12, 2, 14, 0, tzinfo=CST))
    store.publish([("检查 CI", "CI 最近三次失败。")])
    report.record(TriageResult(handled=(DUP,)))
    assert send(report) is not None  # the report of the 2nd, taken in the afternoon
    report.record(TriageResult(handled=(DUP,)))
    clock.now = datetime(2026, 12, 3, 9, 0, tzinfo=CST)

    text = send(report, TriageResult(decisions=(ASK,), notes=("hb-task-7（task:7）：没法和 origin/main 比较，没有处理",)))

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
    later = send(report)
    assert later is not None and "hb-task-195" not in later


def test_a_day_without_anything_to_decide_still_says_so_beside_what_was_handled(tmp_path):
    report, _, _ = reporter(tmp_path, datetime(2026, 12, 3, 9, 0, tzinfo=CST))
    report.record(TriageResult(handled=(DUP,)))
    text = send(report)
    assert text is not None
    assert "要你定：没有。" in text.splitlines()


def test_the_report_day_survives_a_restart(tmp_path):
    first, _, _ = reporter(tmp_path, datetime(2026, 12, 3, 9, 0, tzinfo=CST))
    assert send(first) is not None
    again, _, _ = reporter(tmp_path, datetime(2026, 12, 3, 10, 0, tzinfo=CST))
    assert send(again) is None


def test_a_report_that_never_reached_the_outbox_is_sent_again_with_the_same_lines(tmp_path):
    # Review round 1: the process stopped after the report was taken and before the Outbox had it.
    first, _, clock = reporter(tmp_path, datetime(2026, 12, 3, 9, 0, tzinfo=CST))
    first.record(TriageResult(handled=(DUP,)))
    lost = first.report(TriageResult())
    assert lost is not None and "hb-task-195" in lost.text
    clock.now = datetime(2026, 12, 3, 9, 10, tzinfo=CST)
    restarted = LookAroundReporter(SuggestionStore(tmp_path / "suggestions.db", clock=clock.seconds), AT, clock=clock)
    restarted.record(TriageResult(handled=(DUP,)))
    resent = restarted.report(TriageResult())
    assert resent is not None and resent.text.count("hb-task-195") == 2
    restarted.delivered(resent)
    assert restarted.report(TriageResult()) is None


def test_lines_handled_while_a_report_was_on_its_way_wait_for_the_next_one(tmp_path):
    report, _, clock = reporter(tmp_path, datetime(2026, 12, 3, 9, 0, tzinfo=CST))
    taken = report.report(TriageResult())
    assert taken is not None
    report.record(TriageResult(handled=(DUP,)))
    report.delivered(taken)
    clock.now = datetime(2026, 12, 4, 9, 0, tzinfo=CST)
    text = send(report)
    assert text is not None and "hb-task-195" in text


def test_approval_decisions_are_recorded_once_after_report_delivery(tmp_path):
    _, store, clock = reporter(tmp_path, datetime(2026, 12, 3, 9, 0, tzinfo=CST))
    rows = [(10, "PR 90 已合并")]
    report = LookAroundReporter(store, AT, clock=clock, rejections=lambda after: [r for r in rows if r[0] > after])
    first = report.report(TriageResult())
    assert first is not None and "已处理：\n- PR 90 已合并" in first.text
    assert report.report(TriageResult()) == first
    rows.append((20, "PR 91 已关闭"))
    report.delivered(first)
    clock.now += timedelta(days=1)
    following = send(report)
    assert following is not None and "PR 91 已关闭" in following and "PR 90" not in following
