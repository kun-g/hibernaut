import io
import json
import logging

from telemetry import clear_log_context, configure_logging, emit_event, log_context
from tests.support.telemetry_logging import restore_root_logger  # noqa: F401 -- autouse pytest fixture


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


def test_json_log_keeps_identifiers_whole_and_huge_ints_exact() -> None:
    clear_log_context()
    buf = io.StringIO()
    configure_logging("hb", level="INFO", log_format="json", stream=buf, max_message_chars=15)
    run_id = "run_0f8fad5b-d9cb-469f-a165-70867728950e"
    with log_context(run_id=run_id, session_id="sess\nsplit"):
        emit_event(
            logging.getLogger("telemetry.test.ids"),
            logging.INFO,
            "delivery.pull_request.opened",
            "a message longer than fifteen characters",
            fields={"big": 10**309, "huge": 10**5000},
        )
    payload = json.loads(buf.getvalue())
    assert payload["run_id"] == run_id
    assert payload["session_id"] == "sess split"
    assert payload["event"] == "delivery.pull_request.opened"
    assert payload["big"] == 10**309
    assert payload["huge"].startswith("<int of ")
    assert len(payload["msg"]) == 15
