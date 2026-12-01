import pytest

from telemetry import PROMETHEUS_CONTENT_TYPE, MetricsRegistry


def test_metrics_registry_counter_gauge_histogram_and_escaping() -> None:
    reg = MetricsRegistry()
    reqs = reg.counter("hb_runs_total", "Total runs\nper outcome", ("outcome", "note"))
    reqs.inc(labels={"outcome": "ok", "note": 'a"b\\c\nd'})
    reqs.inc(2, labels={"outcome": "ok", "note": 'a"b\\c\nd'})

    queue = reg.gauge("hb_inbox_pending", "Pending events")
    queue.set(5)
    queue.dec(2)

    dur = reg.histogram("hb_run_duration_seconds", "Run duration", ("executor",), buckets=(1.0, 5.0))
    dur.observe(0.5, labels={"executor": "claude"})
    dur.observe(3.0, labels={"executor": "claude"})
    dur.observe(10.0, labels={"executor": "claude"})

    text = reg.render_prometheus()
    assert PROMETHEUS_CONTENT_TYPE.startswith("text/plain;")
    assert "# HELP hb_runs_total Total runs\\nper outcome" in text
    assert 'hb_runs_total{outcome="ok",note="a\\"b\\\\c\\nd"} 3' in text
    assert "hb_inbox_pending 3" in text
    assert 'hb_run_duration_seconds_bucket{executor="claude",le="1"} 1' in text
    assert 'hb_run_duration_seconds_bucket{executor="claude",le="5"} 2' in text
    assert 'hb_run_duration_seconds_bucket{executor="claude",le="+Inf"} 3' in text
    assert 'hb_run_duration_seconds_sum{executor="claude"} 13.5' in text
    assert 'hb_run_duration_seconds_count{executor="claude"} 3' in text


def test_histogram_rejects_nan_bucket_and_exposes_zero_samples() -> None:
    reg = MetricsRegistry()
    with pytest.raises(ValueError, match="NaN"):
        reg.histogram("hb_bad_seconds", "Bad", buckets=(1.0, float("nan")))
    reg.histogram("hb_wait_seconds", "Wait", buckets=(1.0,))
    text = reg.render_prometheus()
    assert 'hb_wait_seconds_bucket{le="1"} 0' in text
    assert 'hb_wait_seconds_bucket{le="+Inf"} 0' in text
    assert "hb_wait_seconds_sum 0" in text
    assert "hb_wait_seconds_count 0" in text
