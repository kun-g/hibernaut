from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime, time

from agent_runtime.adapters.executor_cli.look_around_triage import ForDecision, TriageResult
from collaboration.suggestions import SuggestionStore


def _now() -> datetime:
    return datetime.now(UTC)


def render_report(day: str, handled: Sequence[str], decisions: Sequence[ForDecision], others: Sequence[str]) -> str:
    if not handled and not decisions and not others:
        return f"巡视报告 {day}：没有要你定的事。"
    lines = [f"巡视报告 {day}"]
    if handled:
        lines += ["已处理：", *(f"- {line}" for line in handled)]
    lines += ["要你定：", *(f"- {d.line()}" for d in decisions)] if decisions else ["要你定：没有。"]
    if others:
        lines += ["其他建议：", *(f"- {line}" for line in others)]
    return "\n".join(lines)


class LookAroundReporter:
    # The morning report of the look-around: due from `at` (a time of day with its UTC offset) on, taken once per day
    # in that offset by the first look-around at or after it. What the look-around handled meanwhile is kept until
    # then, so the report covers every round since the last one.
    def __init__(self, store: SuggestionStore, at: time, *, clock: Callable[[], datetime] = _now) -> None:
        if at.tzinfo is None:
            raise ValueError("the report time needs a UTC offset")
        self._store = store
        self._at = at
        self._clock = clock

    def record(self, result: TriageResult) -> None:
        if result.handled:
            self._store.log_handled([h.line() for h in result.handled])

    def report(self, result: TriageResult) -> str | None:
        now = self._clock().astimezone(self._at.tzinfo)
        if now.time() < self._at.replace(tzinfo=None):
            return None
        day = now.date().isoformat()
        handled = self._store.take_report(day)
        if handled is None:
            return None
        suggestions = [f"{s['title']}：{s['detail']}" for s in self._store.active()]
        return render_report(day, handled, result.decisions, [*result.notes, *suggestions])
