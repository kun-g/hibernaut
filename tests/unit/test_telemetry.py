from __future__ import annotations

import io
import json
import logging
import threading

import pytest

from telemetry import (
    PROMETHEUS_CONTENT_TYPE,
    REDACTED,
    JsonLogFormatter,
    MetricsRegistry,
    TextLogFormatter,
    clear_log_context,
    clip_message,
    configure_logging,
    current_log_context,
    emit_event,
    log_context,
    scrub_text,
)


def test_scrub_text_redacts_tokens_secrets_and_url_passwords() -> None:
    raw = (
        "Authorization: Bearer super_secret_token_12345 "
        "ghp_abcdefghijklmnopqrstuvwxyz012345 "
        "sk-proj-1234567890abcdef123456 "
        "token=my_inline_secret_value "
        "https://alice:topsecret@example.com/repo.git "
        "custom=MY_CUSTOM_VAL"
    )
    cleaned = scrub_text(raw, secrets=("MY_CUSTOM_VAL",))
    assert "super_secret_token_12345" not in cleaned
    assert "ghp_abcdefghijklmnopqrstuvwxyz012345" not in cleaned
    assert "sk-proj-1234567890abcdef123456" not in cleaned
    assert "my_inline_secret_value" not in cleaned
    assert "topsecret" not in cleaned
    assert "MY_CUSTOM_VAL" not in cleaned
    assert cleaned.count(REDACTED) >= 6


def test_clip_message_collapses_newlines_and_truncates() -> None:
    assert clip_message("line1\n  line2  \n\nline3", limit=50) == "line1 line2 line3"
    clipped = clip_message("a" * 30, limit=10)
    assert len(clipped) == 10
    assert clipped.endswith("…")


def test_log_context_nests_and_restores_cleanly() -> None:
    clear_log_context()
    assert current_log_context() == {}
    with log_context(inbox_id="proj:hibernaut", run_id="run_1"):
        assert current_log_context() == {"inbox_id": "proj:hibernaut", "run_id": "run_1"}
        with log_context(run_id="run_2", session_id="sess_9"):
            assert current_log_context() == {
                "inbox_id": "proj:hibernaut",
                "run_id": "run_2",
                "session_id": "sess_9",
            }
        assert current_log_context() == {"inbox_id": "proj:hibernaut", "run_id": "run_1"}
    assert current_log_context() == {}


def test_log_context_rejects_unknown_fields() -> None:
    with pytest.raises(ValueError, match="unsupported log context fields"):
        with log_context(unknown_key="x"):
            pass


def test_json_log_formatter_and_configure_logging(monkeypatch: pytest.MonkeyPatch) -> None:
    clear_log_context()
    buf = io.StringIO()
    monkeypatch.setenv("HB_LOG_FORMAT", "json")
    configure_logging("hb", level="INFO", secrets=("S3CR3T_VALUE",), stream=buf)

    logger = logging.getLogger("telemetry.test.json")
    with log_context(inbox_id="proj:demo", session_id="sess_1", run_id="run_42"):
        emit_event(
            logger,
            logging.INFO,
            "run.finished",
            "completed with Bearer abcdef1234567890 and S3CR3T_VALUE",
            duration_ms=123.456,
            err_kind="none",
            fields={"attempt": 2, "note": "token=secret_field_val"},
        )

    lines = [line for line in buf.getvalue().splitlines() if line.strip()]
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["ts"].endswith("Z")
    assert payload["level"] == "INFO"
    assert payload["service"] == "hb"
    assert payload["event"] == "run.finished"
    assert payload["inbox_id"] == "proj:demo"
    assert payload["session_id"] == "sess_1"
    assert payload["run_id"] == "run_42"
    assert payload["duration_ms"] == 123.46
    assert payload["err_kind"] == "none"
    assert payload["attempt"] == 2
    assert "abcdef1234567890" not in payload["msg"]
    assert "S3CR3T_VALUE" not in payload["msg"]
    assert "secret_field_val" not in payload["note"]


def test_text_log_formatter_and_invalid_format() -> None:
    buf = io.StringIO()
    configure_logging("switchboard", level="DEBUG", log_format="text", stream=buf)
    logger = logging.getLogger("telemetry.test.text")
    with log_context(event_id="evt_9"):
        emit_event(logger, logging.WARNING, "relay.disconnected", "peer closed")
    out = buf.getvalue().strip()
    assert "[switchboard]" in out
    assert "relay.disconnected" in out
    assert "event_id=evt_9" in out
    assert "peer closed" in out

    with pytest.raises(ValueError, match="unsupported log format"):
        configure_logging("hb", log_format="xml", stream=buf)


def test_formatter_instances_direct() -> None:
    record = logging.LogRecord(
        name="demo",
        level=logging.ERROR,
        pathname=__file__,
        lineno=1,
        msg="failed",
        args=(),
        exc_info=None,
    )
    json_line = JsonLogFormatter(service="taskboard").format(record)
    assert json.loads(json_line)["event"] == "demo.error"
    text_line = TextLogFormatter(service="taskboard").format(record)
    assert "[taskboard]" in text_line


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
