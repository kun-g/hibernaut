from __future__ import annotations

import math
import re
import threading
from collections.abc import Mapping, Sequence

PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

_METRIC_NAME_RE = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
_LABEL_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
DEFAULT_BUCKETS: tuple[float, ...] = (0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0)


def _validate_metric_name(name: str) -> str:
    if not _METRIC_NAME_RE.fullmatch(name):
        raise ValueError(f"invalid prometheus metric name: {name!r}")
    return name


def _validate_label_names(label_names: Sequence[str], *, reserved: Sequence[str] = ()) -> tuple[str, ...]:
    seen: set[str] = set()
    cleaned: list[str] = []
    for raw in label_names:
        if not _LABEL_NAME_RE.fullmatch(raw) or raw.startswith("__") or raw in reserved:
            raise ValueError(f"invalid prometheus label name: {raw!r}")
        if raw in seen:
            raise ValueError(f"duplicate prometheus label name: {raw!r}")
        seen.add(raw)
        cleaned.append(raw)
    return tuple(cleaned)


def _escape_help(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n")


def _escape_label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_number(value: float) -> str:
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "+Inf" if value > 0 else "-Inf"
    if value == int(value) and abs(value) < 1e15:
        return str(int(value))
    return repr(value)


def _format_labels(pairs: Sequence[tuple[str, str]]) -> str:
    if not pairs:
        return ""
    body = ",".join(f'{k}="{_escape_label_value(v)}"' for k, v in pairs)
    return "{" + body + "}"


def _label_key(label_names: tuple[str, ...], labels: Mapping[str, str] | None) -> tuple[str, ...]:
    provided = labels or {}
    if set(provided.keys()) != set(label_names):
        raise ValueError(f"labels must match {label_names!r}, got {tuple(sorted(provided))!r}")
    return tuple(str(provided[k]) for k in label_names)


class Counter:
    def __init__(self, name: str, help_text: str, label_names: Sequence[str] = ()) -> None:
        self.name = _validate_metric_name(name)
        self.help_text = help_text
        self.label_names = _validate_label_names(label_names)
        self._lock = threading.Lock()
        self._values: dict[tuple[str, ...], float] = {}

    def inc(self, amount: float = 1.0, *, labels: Mapping[str, str] | None = None) -> None:
        if amount < 0 or math.isnan(amount) or math.isinf(amount):
            raise ValueError("counter increment must be a finite non-negative number")
        key = _label_key(self.label_names, labels)
        with self._lock:
            self._values[key] = self._values.get(key, 0.0) + amount

    def render_lines(self) -> list[str]:
        with self._lock:
            snapshot = sorted(self._values.items())
        lines = [
            f"# HELP {self.name} {_escape_help(self.help_text)}",
            f"# TYPE {self.name} counter",
        ]
        if not snapshot and not self.label_names:
            lines.append(f"{self.name} 0")
            return lines
        for key, value in snapshot:
            lbl = _format_labels(list(zip(self.label_names, key)))
            lines.append(f"{self.name}{lbl} {_format_number(value)}")
        return lines


class Gauge:
    def __init__(self, name: str, help_text: str, label_names: Sequence[str] = ()) -> None:
        self.name = _validate_metric_name(name)
        self.help_text = help_text
        self.label_names = _validate_label_names(label_names)
        self._lock = threading.Lock()
        self._values: dict[tuple[str, ...], float] = {}

    def set(self, value: float, *, labels: Mapping[str, str] | None = None) -> None:
        if math.isnan(value):
            raise ValueError("gauge value must not be NaN")
        key = _label_key(self.label_names, labels)
        with self._lock:
            self._values[key] = float(value)

    def inc(self, amount: float = 1.0, *, labels: Mapping[str, str] | None = None) -> None:
        key = _label_key(self.label_names, labels)
        with self._lock:
            self._values[key] = self._values.get(key, 0.0) + amount

    def dec(self, amount: float = 1.0, *, labels: Mapping[str, str] | None = None) -> None:
        self.inc(-amount, labels=labels)

    def render_lines(self) -> list[str]:
        with self._lock:
            snapshot = sorted(self._values.items())
        lines = [
            f"# HELP {self.name} {_escape_help(self.help_text)}",
            f"# TYPE {self.name} gauge",
        ]
        if not snapshot and not self.label_names:
            lines.append(f"{self.name} 0")
            return lines
        for key, value in snapshot:
            lbl = _format_labels(list(zip(self.label_names, key)))
            lines.append(f"{self.name}{lbl} {_format_number(value)}")
        return lines


class Histogram:
    def __init__(
        self,
        name: str,
        help_text: str,
        label_names: Sequence[str] = (),
        *,
        buckets: Sequence[float] = DEFAULT_BUCKETS,
    ) -> None:
        self.name = _validate_metric_name(name)
        self.help_text = help_text
        self.label_names = _validate_label_names(label_names, reserved=("le",))
        if any(math.isnan(b) for b in buckets):
            raise ValueError("histogram buckets must not be NaN")
        sorted_buckets = tuple(sorted(set(float(b) for b in buckets if not math.isinf(b))))
        if not sorted_buckets:
            raise ValueError("histogram requires at least one finite bucket")
        self.buckets = sorted_buckets
        self._lock = threading.Lock()
        self._counts: dict[tuple[str, ...], list[int]] = {}
        self._totals: dict[tuple[str, ...], int] = {}
        self._sums: dict[tuple[str, ...], float] = {}
        if not self.label_names:
            # Like an unlabelled Counter/Gauge, expose zero samples before the first observation.
            self._counts[()] = [0] * len(self.buckets)
            self._totals[()] = 0
            self._sums[()] = 0.0

    def observe(self, value: float, *, labels: Mapping[str, str] | None = None) -> None:
        if math.isnan(value) or math.isinf(value):
            raise ValueError("histogram observation must be finite")
        key = _label_key(self.label_names, labels)
        with self._lock:
            bucket_counts = self._counts.get(key)
            if bucket_counts is None:
                bucket_counts = [0] * len(self.buckets)
                self._counts[key] = bucket_counts
            for idx, upper in enumerate(self.buckets):
                if value <= upper:
                    bucket_counts[idx] += 1
            self._totals[key] = self._totals.get(key, 0) + 1
            self._sums[key] = self._sums.get(key, 0.0) + value

    def render_lines(self) -> list[str]:
        with self._lock:
            keys = sorted(self._totals.keys())
            counts = {k: list(self._counts[k]) for k in keys}
            totals = {k: self._totals[k] for k in keys}
            sums = {k: self._sums[k] for k in keys}
        lines = [
            f"# HELP {self.name} {_escape_help(self.help_text)}",
            f"# TYPE {self.name} histogram",
        ]
        for key in keys:
            base = list(zip(self.label_names, key))
            for idx, upper in enumerate(self.buckets):
                lbl = _format_labels([*base, ("le", _format_number(upper))])
                lines.append(f"{self.name}_bucket{lbl} {counts[key][idx]}")
            inf_lbl = _format_labels([*base, ("le", "+Inf")])
            lines.append(f"{self.name}_bucket{inf_lbl} {totals[key]}")
            base_lbl = _format_labels(base)
            lines.append(f"{self.name}_sum{base_lbl} {_format_number(sums[key])}")
            lines.append(f"{self.name}_count{base_lbl} {totals[key]}")
        return lines


def _sample_names(metric: Counter | Gauge | Histogram) -> set[str]:
    if isinstance(metric, Histogram):
        return {metric.name, f"{metric.name}_bucket", f"{metric.name}_sum", f"{metric.name}_count"}
    return {metric.name}


class MetricsRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._metrics: dict[str, Counter | Gauge | Histogram] = {}
        self._sample_names: set[str] = set()

    def _register(self, metric: Counter | Gauge | Histogram) -> None:
        names = _sample_names(metric)
        with self._lock:
            # A histogram `x` and a gauge `x_count` would emit two families for one series name.
            if metric.name in self._metrics or names & self._sample_names:
                raise ValueError(f"metric already registered: {metric.name}")
            self._metrics[metric.name] = metric
            self._sample_names |= names

    def counter(self, name: str, help_text: str, label_names: Sequence[str] = ()) -> Counter:
        metric = Counter(name, help_text, label_names)
        self._register(metric)
        return metric

    def gauge(self, name: str, help_text: str, label_names: Sequence[str] = ()) -> Gauge:
        metric = Gauge(name, help_text, label_names)
        self._register(metric)
        return metric

    def histogram(
        self,
        name: str,
        help_text: str,
        label_names: Sequence[str] = (),
        *,
        buckets: Sequence[float] = DEFAULT_BUCKETS,
    ) -> Histogram:
        metric = Histogram(name, help_text, label_names, buckets=buckets)
        self._register(metric)
        return metric

    def render_prometheus(self) -> str:
        with self._lock:
            ordered = [self._metrics[k] for k in sorted(self._metrics)]
        blocks = ["\n".join(m.render_lines()) for m in ordered]
        return ("\n\n".join(blocks) + "\n") if blocks else ""
