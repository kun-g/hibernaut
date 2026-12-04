from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, time

from agent_runtime.adapters.executor_cli.look_around_triage import ForDecision, TriageResult
from collaboration.suggestions import SuggestionStore


def _now() -> datetime:
    return datetime.now(UTC)


def render_report(
    day: str, handled: Sequence[str], decisions: Sequence[ForDecision], others: Sequence[str],
    dispatched: Sequence[str] = (),
) -> str:
    if not handled and not decisions and not others and not dispatched:
        return f"巡视报告 {day}：没有要你定的事。"
    lines = [f"巡视报告 {day}"]
    if dispatched:
        lines += ["已派出（巡视自己找到的跟进）：", *(f"- {line}" for line in dispatched)]
    if handled:
        lines += ["已处理：", *(f"- {line}" for line in handled)]
    lines += ["要你定：", *(f"- {d.line()}" for d in decisions)] if decisions else ["要你定：没有。"]
    if others:
        lines += ["其他建议：", *(f"- {line}" for line in others)]
    return "\n".join(lines)


@dataclass(frozen=True, slots=True)
class MorningReport:
    day: str
    text: str
    # The last handled row it lists.
    upto: int
    rejection_upto: int = 0


class LookAroundReporter:
    # The morning report of the look-around: due from `at` (a time of day with its UTC offset) on, once per day in
    # that offset. report() only reads; the day counts as reported, and its handled lines go, only with delivered(),
    # after the report is in the Outbox. A report lost before that is made again by the next look-around.
    def __init__(self, store: SuggestionStore, at: time, *, clock: Callable[[], datetime] = _now,
                 rejections: Callable[[int], list[tuple[int, str]]] = lambda _after: []) -> None:
        if at.tzinfo is None:
            raise ValueError("the report time needs a UTC offset")
        self._store = store
        self._at = at
        self._clock = clock
        self._rejections = rejections

    def record(self, result: TriageResult) -> None:
        if result.handled:
            self._store.log_handled([h.line() for h in result.handled])
        if result.dispatched:
            self._store.log_handled([d.line() for d in result.dispatched], section="dispatched")

    def report(self, result: TriageResult) -> MorningReport | None:
        now = self._clock().astimezone(self._at.tzinfo)
        if now.time() < self._at.replace(tzinfo=None):
            return None
        day = now.date().isoformat()
        if self._store.reported(day):
            return None
        upto, logged = self._store.handled_lines()
        suggestions = [f"{s['title']}：{s['detail']}" for s in self._store.active()]
        rejections = self._rejections(self._store.reported_rejection())
        handled = [*logged.get("handled", []), *(line for _, line in rejections)]
        text = render_report(day, handled, result.decisions, [*result.notes, *suggestions],
                             logged.get("dispatched", []))
        return MorningReport(day, text, upto, rejections[-1][0] if rejections else 0)

    def delivered(self, report: MorningReport) -> None:
        self._store.mark_reported(report.day, report.upto, report.rejection_upto)
