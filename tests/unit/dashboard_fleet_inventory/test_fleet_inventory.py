from dashboard.fleet import FleetMonitor


def test_unreadable_inventory_does_not_fall_back_to_local(tmp_path):
    assert FleetMonitor(tmp_path / "missing").snapshot()["error"]
