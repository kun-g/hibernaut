import io
import json
import logging
from collections.abc import Iterator

import pytest

from telemetry import (
    JsonLogFormatter,
    TextLogFormatter,
    clear_log_context,
    configure_logging,
    current_log_context,
    emit_event,
    log_context,
)


@pytest.fixture(autouse=True)
def restore_root_logger() -> Iterator[None]:
    # configure_logging replaces the root handlers; keep that from leaking into other tests on this worker.
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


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


def test_json_log_redacts_sensitive_fields_and_explicit_secrets_everywhere() -> None:
    clear_log_context()
    buf = io.StringIO()
    configure_logging("hb", level="INFO", log_format="json", secrets=("S3CR3T_VALUE",), stream=buf)
    logger = logging.getLogger("telemetry.test.fields")
    with log_context(run_id="run_S3CR3T_VALUE"):
        emit_event(
            logger,
            logging.INFO,
            "run.finished",
            "done",
            err_kind="auth S3CR3T_VALUE",
            fields={"token": "demoOpaqueValue", "password": 123456, "ratio": float("inf"), "attempt": 2},
        )
    line = buf.getvalue().strip()
    payload = json.loads(line)
    assert "S3CR3T_VALUE" not in line
    assert "demoOpaqueValue" not in line
    assert payload["password"] == "[REDACTED]"
    assert payload["ratio"] == "inf"
    assert payload["attempt"] == 2


def test_configure_logging_rejects_bad_level_before_replacing_handlers() -> None:
    root = logging.getLogger()
    sentinel = logging.NullHandler()
    root.handlers[:] = [sentinel]
    with pytest.raises(ValueError, match="unsupported log level"):
        configure_logging("hb", level="LOUD", stream=io.StringIO())
    assert root.handlers == [sentinel]
    configure_logging("hb", level="debug", stream=io.StringIO())
    assert root.level == logging.DEBUG
