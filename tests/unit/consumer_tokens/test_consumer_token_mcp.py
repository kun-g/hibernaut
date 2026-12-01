"""/mcp: a caller names itself in X-Switchboard-Consumer; a consumer listed in [auth.mcp] must present its own
token, while the shared SWITCHBOARD_MCP_WEBHOOK_SECRET covers callers that name no consumer or an unlisted one."""
from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from agent_runtime.adapters.channels.switchboard_relay import SwitchboardRelayLink
from switchboard.envelope import CanonicalEvent
from switchboard.mcp_publisher import PublishError, SwitchboardMCPPublisher
from taskboard.adapters.remote_bus import SwitchboardRemoteBus
from tests.support.consumer_tokens import MCP_HB, MCP_TB, both_consumers, hibernaut_only, without_shared
from tests.support.switchboard_support import MCP_TOKEN, Harness, StaticCredentials, make_harness, mcp_call

_ARGS = {"external_id": "x", "subject": "s"}


@pytest.fixture
def harnesses() -> Iterator[list[Harness]]:
    made: list[Harness] = []
    yield made
    for h in made:
        h.close()


def make(made: list[Harness], auth: dict[str, Any] | None, credentials: StaticCredentials | None = None) -> Harness:
    sections: dict[str, Any] = {"auth": auth} if auth is not None else {}
    h = make_harness(credentials=credentials, **sections)
    made.append(h)
    return h


def status(h: Harness, token: str, consumer: str | None) -> int:
    code, _ = mcp_call(h.url, "submit_work", {**_ARGS, "external_id": f"x:{token}:{consumer}"}, token=token, consumer=consumer)
    return code


def test_two_consumers_call_with_their_own_tokens_and_cannot_swap(harnesses: list[Harness]) -> None:
    h = make(harnesses, both_consumers(), without_shared())
    assert status(h, MCP_HB, "hibernaut") == 200
    assert status(h, MCP_TB, "taskboard") == 200
    assert status(h, MCP_HB, "taskboard") == 401
    assert status(h, MCP_TB, "hibernaut") == 401
    # Without the shared secret, a caller that names no consumer has nothing to be checked against.
    assert status(h, MCP_HB, None) == 401


def test_coexistence_shared_token_covers_unlisted_and_unnamed_callers(harnesses: list[Harness]) -> None:
    h = make(harnesses, hibernaut_only())
    assert status(h, MCP_HB, "hibernaut") == 200
    assert status(h, MCP_TOKEN, "taskboard") == 200
    assert status(h, MCP_TOKEN, None) == 200
    assert status(h, MCP_TOKEN, "hibernaut") == 401
    assert status(h, MCP_HB, "taskboard") == 401
    assert status(h, MCP_HB, None) == 401


def test_revoking_one_consumer_keeps_the_other(harnesses: list[Harness]) -> None:
    auth = both_consumers()
    auth["mcp"]["hibernaut"] = []
    h = make(harnesses, auth)
    assert status(h, MCP_HB, "hibernaut") == 401
    assert status(h, MCP_TOKEN, "hibernaut") == 401
    assert status(h, MCP_TB, "taskboard") == 200


def test_only_the_shared_secret_behaves_as_before(harnesses: list[Harness]) -> None:
    h = make(harnesses, None)
    assert status(h, MCP_TOKEN, None) == 200
    # A consumer header changes nothing while no consumer is listed.
    assert status(h, MCP_TOKEN, "hibernaut") == 200
    assert status(h, "nope", None) == 401


class _Broker:
    def __init__(self, token: str) -> None:
        self.token = token

    def get_webhook_secret(self, channel: str) -> str | None:
        return None

    def issue_ephemeral(self, channel: str) -> str | None:
        return self.token if channel == "mcp" else None


def _report() -> CanonicalEvent:
    return CanonicalEvent(
        source="hibernaut",
        event_type="execution.reported",
        external_id="outbox:consumer-token",
        scope="proj:hibernaut",
        correlation_key="github:kun-g/hibernaut#183",
        subject="Run finished",
        metadata={"run_id": "run-1", "session_id": "s-1", "outcome_kind": "emit"},
    )


def test_publisher_names_its_consumer(harnesses: list[Harness]) -> None:
    h = make(harnesses, both_consumers(), without_shared())
    own = SwitchboardMCPPublisher(f"{h.url}/mcp", _Broker(MCP_HB), consumer_id="hibernaut")
    assert own.publish(_report()).status == "accepted"
    posing = SwitchboardMCPPublisher(f"{h.url}/mcp", _Broker(MCP_HB), consumer_id="taskboard")
    with pytest.raises(PublishError, match="HTTP 401"):
        posing.publish(_report())


def test_hibernaut_and_taskboard_links_publish_as_their_consumer_id() -> None:
    link = SwitchboardRelayLink(
        relay_url="ws://127.0.0.1:1/ws/relay", mcp_url="http://127.0.0.1:1/mcp", consumer_id="hb-linux",
        credentials=_Broker(MCP_HB),
    )
    bus = SwitchboardRemoteBus(mcp_url="http://127.0.0.1:1/mcp", credentials=_Broker(MCP_TB), consumer_id="tb")
    assert (link.publisher.consumer_id, bus.publisher.consumer_id) == ("hb-linux", "tb")
