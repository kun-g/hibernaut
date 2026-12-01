import io
import logging

import pytest

from telemetry import configure_logging
from tests.support.telemetry_logging import restore_root_logger  # noqa: F401 -- autouse pytest fixture


def test_configure_logging_rejects_bad_level_before_replacing_handlers() -> None:
    root = logging.getLogger()
    sentinel = logging.NullHandler()
    root.handlers[:] = [sentinel]
    with pytest.raises(ValueError, match="unsupported log level"):
        configure_logging("hb", level="LOUD", stream=io.StringIO())
    assert root.handlers == [sentinel]
    configure_logging("hb", level="debug", stream=io.StringIO())
    assert root.level == logging.DEBUG


def test_configure_logging_accepts_registered_custom_level_name(monkeypatch: pytest.MonkeyPatch) -> None:
    logging.addLevelName(25, "TelemetryNotice")
    configure_logging("hb", level="TelemetryNotice", stream=io.StringIO())
    assert logging.getLogger().level == 25
    logging.getLogger().setLevel(logging.WARNING)
    monkeypatch.setenv("HB_LOG_LEVEL", "TelemetryNotice")
    configure_logging("hb", stream=io.StringIO())
    assert logging.getLogger().level == 25


def test_configure_logging_rejects_short_secrets_before_replacing_handlers() -> None:
    root = logging.getLogger()
    sentinel = logging.NullHandler()
    root.handlers[:] = [sentinel]
    with pytest.raises(ValueError, match="at least 4 characters"):
        configure_logging("hb", secrets=("123",), stream=io.StringIO())
    assert root.handlers == [sentinel]
