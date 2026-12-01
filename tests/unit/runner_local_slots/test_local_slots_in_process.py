# In in_process mode the Runner executes on this host: its capacity follows this host's slots, reloads included.
from pathlib import Path

from agent_runtime.app.bootstrap import InProcessRunnerHandle
from agent_runtime.app.config import parse_config
from tests.support.runner_composition import in_process, raw_config


def _config(tmp_path: Path, slots: int, **runner: object):
    raw = raw_config(tmp_path, {**in_process(**runner), "local": {"max_concurrent": slots}})
    del raw["runtime"]["max_concurrency"]
    return parse_config(raw)


def _capacity(handle: InProcessRunnerHandle) -> int:
    return handle._daemon.capabilities_sync().slots.max_concurrent  # pyright: ignore[reportPrivateUsage]


def test_a_reload_resizes_the_in_process_runner(tmp_path: Path) -> None:
    handle = InProcessRunnerHandle(_config(tmp_path, 1))
    try:
        assert _capacity(handle) == 1
        handle.apply(_config(tmp_path, 2))
        assert _capacity(handle) == 2
    finally:
        handle._daemon.close()  # pyright: ignore[reportPrivateUsage]


def test_its_own_max_concurrent_still_wins_on_reload(tmp_path: Path) -> None:
    handle = InProcessRunnerHandle(_config(tmp_path, 1, max_concurrent=1))
    try:
        handle.apply(_config(tmp_path, 4, max_concurrent=3))
        assert _capacity(handle) == 3
    finally:
        handle._daemon.close()  # pyright: ignore[reportPrivateUsage]
