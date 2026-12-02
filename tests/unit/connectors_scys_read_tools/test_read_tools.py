# Every read-only SCYS tool is reachable through the host connector, each against its pinned upstream schema;
# write tools stay off the hard whitelist. Nothing here imports agent_runtime.
import asyncio
import json

import pytest

from connectors import scys
from connectors.guard import MAX_ITEMS, MAX_STRING, Allowlist, schema_arguments
from connectors.host import SERVICES, HostBroker

READS = frozenset(f"scys.{t}" for t in scys.SERVICE.tools)


class Upstream:
    def __init__(self):
        self.calls = []

    async def call(self, server, tool, arguments):
        self.calls.append((server, tool, arguments))
        return {"content": [{"type": "text", "text": "fixture"}]}

    async def close(self):
        pass


@pytest.fixture
def broker(tmp_path):
    (tmp_path / "grant").write_text("g")
    (tmp_path / "grant").chmod(0o600)
    upstream = Upstream()
    return HostBroker(tmp_path, {"scys": upstream}, Allowlist(READS), audit=lambda r: None), upstream


def call(broker, tool, arguments):
    message = {"grant": "g", "service": "scys", "tool": tool, "arguments": arguments}
    return asyncio.run(broker.answer(json.dumps(message).encode()))


def test_every_upstream_tool_is_classified_once():
    pinned = json.loads((scys.Path(scys.__file__).parent / "scys_tools.json").read_text())
    reads, writes = set(SERVICES["scys"].tools), set(scys.WRITES)
    assert not reads & writes
    assert reads | writes == set(pinned["upstream_tools"])
    assert {"activityManualToc", "activityManualDetail", "topicDetail", "pageTopicComment", "searchTopic",
            "getMyActivityProgress", "searchVisibleActivitySubmissions", "getDeepseaCourseChapterContent"} <= reads
    assert {"topicLike", "addFavorite", "addCoinToTopic", "startAiYiRenChat", "updateMySetting"} <= writes
    assert all(t.read_only for t in SERVICES["scys"].tools.values())


@pytest.mark.parametrize("tool", ["topicLike", "addFavorite", "addCoinToTopic", "skillhubPublish", "unknownTool"])
def test_write_tools_never_reach_upstream(broker, tool):
    host, upstream = broker
    assert call(host, tool, {"entityId": "1", "entityType": "1"})["content"] == [
        {"type": "text", "text": "Action refused"}]
    assert upstream.calls == []


def test_read_tools_pass_arguments_through(broker):
    host, upstream = broker
    toc = {"activityId": "10486"}
    chapter = {"activityId": "10486", "itemId": "15508", "maxChars": 50000, "format": "markdown"}
    assert call(host, "activityManualToc", toc) == {"content": [{"type": "text", "text": "fixture"}]}
    assert call(host, "activityManualDetail", chapter)["content"][0]["text"] == "fixture"
    assert upstream.calls == [("scys-mcp", "activityManualToc", toc), ("scys-mcp", "activityManualDetail", chapter)]


@pytest.mark.parametrize("arguments,message", [
    ({"itemId": "15508", "extra": 1}, "Unknown argument: extra"),
    ({"activityId": "10486"}, "Missing argument: itemId"),
    ({"itemId": "0"}, "Argument out of bounds: itemId"),
    ({"itemId": "15508\n"}, "Argument out of bounds: itemId"),
    ({"itemId": "１５５０８"}, "Argument out of bounds: itemId"),
    ({"itemId": 15508}, "Argument out of bounds: itemId"),
    ({"itemId": "1", "maxChars": 50001}, "Argument out of bounds: maxChars"),
    ({"itemId": "1", "maxChars": True}, "Argument out of bounds: maxChars"),
    ({"itemId": "1", "offset": -1}, "Argument out of bounds: offset"),
    ({"itemId": "1", "format": "html"}, "Argument out of bounds: format"),
])
def test_arguments_outside_the_pinned_schema_are_refused(broker, arguments, message):
    host, upstream = broker
    assert call(host, "activityManualDetail", arguments)["content"] == [{"type": "text", "text": message}]
    assert upstream.calls == []


def test_open_values_are_bounded():
    normalize = schema_arguments({"type": "object", "properties": {
        "q": {"type": "string"}, "ids": {"type": "array", "items": {"type": "integer", "format": "int32"}},
    }})
    assert normalize({"q": "x" * MAX_STRING, "ids": [2**31 - 1] * MAX_ITEMS})
    for bad in ({"q": "x" * (MAX_STRING + 1)}, {"ids": [1] * (MAX_ITEMS + 1)}, {"ids": [2**31]}, {"ids": "1"}):
        with pytest.raises(scys.ArgumentRefused):
            normalize(bad)


@pytest.mark.parametrize("prop", [
    {"type": "object"}, {"type": "string", "oneOf": []}, {"type": "string", "format": "uri"},
    {"type": "array", "items": {"type": "number"}},
])
def test_unenforced_constraints_fail_closed(prop):
    with pytest.raises(ValueError):
        schema_arguments({"type": "object", "properties": {"p": prop}})


def test_policy_still_decides_each_tool(tmp_path):
    (tmp_path / "grant").write_text("g")
    upstream = Upstream()
    host = HostBroker(tmp_path, {"scys": upstream}, Allowlist(frozenset({"scys.contentSearch"})), audit=lambda r: None)
    assert call(host, "activityManualToc", {"activityId": "10486"})["isError"]
    assert upstream.calls == []
