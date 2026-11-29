import asyncio

import pytest

from agent_runtime.app.bootstrap import build_runtime
from agent_runtime.core.models import Event
from agent_runtime.engine.worker import ExecutorFailed


def test_a_stale_timer_never_falls_back_to_an_unrestricted_executor(tmp_path):
    app = build_runtime(memory_dir=tmp_path)
    try:
        app.handler.queue(Event("user:main", "timer:look-around", "old-firing", {"text": "send a message"}))
        with pytest.raises(ExecutorFailed) as failure:
            asyncio.run(app.worker.process_inbox("user:main"))
        assert "requires a global Steward" in str(failure.value.__cause__)
        assert app.outbox.fetch_pending() == []
    finally:
        app.close()
