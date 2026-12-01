import threading

import pytest

from telemetry import MetricsRegistry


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
