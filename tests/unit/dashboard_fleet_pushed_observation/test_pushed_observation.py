import json
from datetime import UTC, datetime, timedelta

import pytest

from dashboard.observations import read_node


def _write(tmp_path, node, *, age=0.0, **fields):
    sample = {"id": node, "observed_at": (datetime.now(UTC) - timedelta(seconds=age)).isoformat(),
              "links": ["h:1->hub:8790"], "used": 1, "capacity": 2, **fields}
    path = tmp_path / f"{node}.json"
    path.write_text(json.dumps({node: sample}))
    return path


def test_fresh_sample_is_read(tmp_path):
    node = read_node(_write(tmp_path, "mm5-auto"), "mm5-auto", "mm5")
    assert node["name"] == "mm5" and node["used"] == 1 and node["capacity"] == 2
    assert node["links"] == ["h:1->hub:8790"] and "error" not in node


@pytest.mark.parametrize("age", [95.0, -30.0])
def test_stale_or_future_sample_is_unknown(tmp_path, age):
    node = read_node(_write(tmp_path, "mm5-auto", age=age), "mm5-auto", "mm5")
    assert node == {"name": "mm5", "error": "观测未知（数据过期）"}


@pytest.mark.parametrize("fields", [{"used": -1}, {"capacity": True}, {"links": [1]}, {"id": "other"}])
def test_malformed_sample_is_unknown(tmp_path, fields):
    node = read_node(_write(tmp_path, "mm5-auto", **fields), "mm5-auto", "mm5")
    assert node == {"name": "mm5", "error": "观测未知（数据源不可达）"}


def test_missing_file_is_unknown(tmp_path):
    assert read_node(tmp_path / "none.json", "mm5-auto", "mm5")["error"] == "观测未知（数据源不可达）"
