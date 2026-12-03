import pytest

from dashboard.fleet import FleetMonitor, correlate


@pytest.mark.parametrize("hub_links, links, expected", [
    (["hub:8790->host:5000"], ["host:5000->hub:8790"], True),
    (["hub:8790->host:5001"], ["host:5000->hub:8790"], False),
    ([], [], False),
    (None, ["host:5000->hub:8790"], None),
    (["hub:8790->host:5000"], None, None),
])
def test_exact_connection_or_unknown(hub_links, links, expected):
    hub = {"links": hub_links, "registered": ["a", "b"]}
    nodes = [{"id": "a", "links": links}, {"id": "b", "error": "unavailable"}]
    correlate(hub, nodes)
    assert [n["online"] for n in nodes] == [expected, None]
    assert "links" not in nodes[0] and "registered" not in hub


def test_unreadable_inventory_does_not_fall_back_to_local(tmp_path):
    assert FleetMonitor(tmp_path / "missing").snapshot()["error"]
