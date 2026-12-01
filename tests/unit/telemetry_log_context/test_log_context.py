import pytest

from telemetry import clear_log_context, current_log_context, log_context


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
