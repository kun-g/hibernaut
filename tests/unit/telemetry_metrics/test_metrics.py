import threading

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


def test_metrics_validation_and_thread_safety() -> None:
    reg = MetricsRegistry()
    c = reg.counter("hb_concurrent_total", "Concurrent counter")
    with pytest.raises(ValueError, match="already registered"):
        reg.counter("hb_concurrent_total", "Duplicate")
    with pytest.raises(ValueError, match="invalid prometheus metric name"):
        reg.counter("1bad-name", "Bad")
    with pytest.raises(ValueError, match="invalid prometheus label name"):
        reg.histogram("hb_bad_hist", "Bad", ("le",))
    with pytest.raises(ValueError, match="non-negative"):
        c.inc(-1)

    def worker() -> None:
        for _ in range(100):
            c.inc()

    threads = [threading.Thread(target=worker) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert "hb_concurrent_total 500" in reg.render_prometheus()


def test_registry_rejects_histogram_sample_name_collisions() -> None:
    reg = MetricsRegistry()
    reg.histogram("items", "Items")
    with pytest.raises(ValueError, match="already registered"):
        reg.gauge("items_count", "Clashes with the histogram count series")
    reg2 = MetricsRegistry()
    reg2.counter("jobs_sum", "Clashes with the histogram sum series")
    with pytest.raises(ValueError, match="already registered"):
        reg2.histogram("jobs", "Jobs")


@pytest.mark.parametrize("name", ["hb_runs_total\n", "hb runs"])
def test_metric_and_label_names_reject_trailing_newline(name: str) -> None:
    reg = MetricsRegistry()
    with pytest.raises(ValueError, match="invalid prometheus metric name"):
        reg.counter(name, "Bad")
    with pytest.raises(ValueError, match="invalid prometheus label name"):
        reg.counter("hb_ok_total", "Bad label", (name,))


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
