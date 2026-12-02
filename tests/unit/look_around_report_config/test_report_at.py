from datetime import time, timedelta, timezone

import pytest

from agent_runtime.app.config import parse_config
from tests.support.collaboration_wiring import config_of


def report_at(tmp_path, value=None):
    raw = config_of(tmp_path)
    if value is not None:
        raw["collaboration"]["look_around_report_at"] = value
    return parse_config(raw).collaboration.look_around_report_at


def test_the_report_is_due_at_half_past_eight_beijing_time_unless_set_otherwise(tmp_path):
    assert report_at(tmp_path) == time(8, 30, tzinfo=timezone(timedelta(hours=8)))
    assert report_at(tmp_path, "07:15+02:00") == time(7, 15, tzinfo=timezone(timedelta(hours=2)))
    assert report_at(tmp_path, "") is None


@pytest.mark.parametrize("value", ["08:30", time(8, 30), "morning", 830])
def test_a_report_time_without_its_offset_is_refused(tmp_path, value):
    with pytest.raises(ValueError, match="look_around_report_at"):
        report_at(tmp_path, value)
