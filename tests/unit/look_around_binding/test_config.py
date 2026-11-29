import pytest

from agent_runtime.app.config import parse_config
from tests.support.collaboration_wiring import config_of


def test_timer_requires_hub_and_a_steward(tmp_path):
    raw = config_of(tmp_path, timers=[{"name": "look-around", "inbox_id": "user:main", "interval_seconds": 60}])
    with pytest.raises(ValueError, match="enabled collaboration hub"):
        parse_config(raw)
    raw["collaboration"]["hub"] = {"enabled": True, "listen_port": 0}
    with pytest.raises(ValueError, match="bound global Steward"):
        parse_config(raw)
