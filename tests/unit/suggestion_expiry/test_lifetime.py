from concurrent.futures import ThreadPoolExecutor

import pytest

from collaboration.suggestions import SuggestionStore


def test_lifetime_survives_restarts_and_stale_page_actions(tmp_path):
    path = tmp_path / "suggestions.db"
    day = 86400
    now = 0
    store = SuggestionStore(path, clock=lambda: now)
    title = "检查 API"
    with ThreadPoolExecutor(4) as writers:
        list(writers.map(lambda _: store.publish([(title, "原始依据")]), range(8)))
    first, = store.active()
    now = day * 2
    store.publish([("检查   ａｐｉ", "同标题")])
    assert store.active() == [first]
    now = day * 3
    assert store.active() == []
    store.publish([(title, "新依据")])
    second, = store.active()
    with pytest.raises(KeyError):
        store.dismiss(first["id"])
    store.dismiss(second["id"])
    store = SuggestionStore(path, clock=lambda: now)
    now += day * 30 - 1
    store.dismiss(second["id"])  # A retried POST does not extend the cooldown.
    store.publish([(title, "同标题")])
    assert store.active() == []
    now += 1
    store.publish([(title, "冷却已过")])
    third, = store.active()
    assert third["detail"] == "冷却已过" and second["id"] != third["id"]
