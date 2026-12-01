# The host connector on its own: an Allowlist instead of Hibernaut's PermissionPort, a signed call grant per call,
# a real Unix socket and receipts. Nothing here imports agent_runtime.
import asyncio
import base64
import json
import re
import tempfile
from pathlib import Path

import pytest

from connectors.grant import GrantSigner, GrantVerifier, args_sha256
from connectors.guard import Allowlist
from connectors.host import HostBroker
from connectors.transport import ask, line_server
from memory_hub.schema_validate import validate_against_schema

REPO = Path(__file__).resolve().parents[3]
SCHEMAS = REPO / "schemas/connectors/v1"
KEY = b"s" * 32
KEYWORD = "private keyword"


class Upstream:
    def __init__(self):
        self.calls = []

    async def call(self, server, tool, arguments):
        self.calls.append((server, tool, arguments))
        return {"content": [{"type": "text", "text": "one result"}], "_meta": {"owner": "private"}}

    async def close(self):
        pass


def conforms(instance, schema_name):
    schema = json.loads((SCHEMAS / schema_name).read_text())
    assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    validate_against_schema(instance, SCHEMAS / schema_name)
    for key, rule in schema["properties"].items():
        if "pattern" in rule and isinstance(instance.get(key), str):
            assert re.search(rule["pattern"], instance[key]), (key, instance[key])


@pytest.fixture
def profile():
    # Unix socket paths are short; pytest's tmp_path may not be.
    with tempfile.TemporaryDirectory(prefix="cx-", dir="/tmp") as tmp:
        path = Path(tmp)
        (path / "grant").write_text("profile-grant")
        (path / "grant").chmod(0o600)
        yield path


def run(profile, broker, requests):
    async def main():
        async with line_server(str(profile / "host.sock"), broker.answer):
            return [await asyncio.to_thread(ask, str(profile / "host.sock"), r) for r in requests]
    return asyncio.run(main())


def test_standalone_broker_enforces_grants_and_writes_receipts(profile):
    upstream, receipts = Upstream(), []
    broker = HostBroker(profile, {"scys": upstream}, Allowlist(frozenset({"scys.contentSearch"})),
                        grants=GrantVerifier(KEY), audit=receipts.append)
    signer = GrantSigner(KEY)
    args = {"keyword": KEYWORD}
    base = {"grant": "profile-grant", "service": "scys", "tool": "contentSearch", "arguments": args}
    good = signer.issue("scys", "contentSearch", args)
    replies = run(profile, broker, [
        {**base, "call_grant": good},
        {**base, "call_grant": good},
        {**base},
        {**base, "call_grant": signer.issue("scys", "contentSearch", {"keyword": "other"})},
        {**base, "tool": "startAiYiRenChat", "call_grant": signer.issue("scys", "startAiYiRenChat", args)},
        {**base, "grant": "wrong", "call_grant": signer.issue("scys", "contentSearch", args)},
    ])
    assert replies[0] == {"content": [{"type": "text", "text": "one result"}]}
    assert all(reply["isError"] for reply in replies[1:])
    assert upstream.calls == [("scys-mcp", "contentSearch", {"keyword": KEYWORD, "pageSize": 1, "displayMode": 1})]
    assert [(r["outcome"], r["reason"]) for r in receipts] == [
        ("ok", None), ("refused", "call_grant_replayed"), ("refused", "call_grant_malformed"),
        ("refused", "call_grant_arguments"), ("refused", "whitelist"), ("refused", "profile_grant")]
    claims = json.loads(base64.urlsafe_b64decode(good.split(".")[1] + "=="))
    assert receipts[0]["grant_nonce"] == claims["nonce"]
    assert receipts[0]["args_sha256"] == claims["args_sha256"] == args_sha256(args)
    for record in receipts:
        conforms(record, "receipt.schema.json")
        assert KEYWORD not in json.dumps(record) and "one result" not in json.dumps(record)
    conforms(claims, "grant.schema.json")


def test_allowlist_is_the_standalone_policy(profile):
    upstream, receipts = Upstream(), []
    broker = HostBroker(profile, {"scys": upstream}, Allowlist(frozenset()), audit=receipts.append)
    request = {"grant": "profile-grant", "service": "scys", "tool": "contentSearch", "arguments": {"keyword": "k"}}
    assert run(profile, broker, [request])[0]["isError"]
    assert upstream.calls == [] and receipts[0]["reason"] == "policy"
