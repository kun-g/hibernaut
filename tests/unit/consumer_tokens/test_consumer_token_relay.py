"""Relay hello: each consumer listed in [auth.relay] is checked against its own token hashes; the shared
SWITCHBOARD_RELAY_WEBHOOK_SECRET only covers consumers that are not listed."""
from __future__ import annotations

import json
from collections.abc import Iterator

import pytest

from switchboard.relay_protocol import CLOSE_AUTH_FAILED, Close, Hello, connect, encode_message
from tests.support.consumer_tokens import (
    RELAY_HB,
    RELAY_TB,
    both_consumers,
    digest,
    hibernaut_only,
    without_shared,
)
from tests.support.switchboard_relay import RelayHarness, handshake, recv_message
from tests.support.switchboard_support import RELAY_TOKEN, StaticCredentials


def accepted(h: RelayHarness, consumer_id: str, token: str) -> bool:
    ws = connect(h.url, timeout=5)
    try:
        ws.send_text(encode_message(Hello(consumer_id=consumer_id, token=token)))
        reply = recv_message(ws)
    finally:
        ws.close()
    if isinstance(reply, Close):
        assert reply == Close(CLOSE_AUTH_FAILED, "authentication failed")
        return False
    return True


@pytest.fixture
def harness_factory() -> Iterator[list[RelayHarness]]:
    made: list[RelayHarness] = []
    yield made
    for h in made:
        h.close()


def make(made: list[RelayHarness], auth: dict[str, object] | None, credentials: StaticCredentials | None = None) -> RelayHarness:
    h = RelayHarness(relay={"heartbeat_sec": 30}, auth=auth, credentials=credentials)
    made.append(h)
    return h


def test_two_consumers_connect_with_their_own_tokens_and_cannot_swap(harness_factory: list[RelayHarness]) -> None:
    h = make(harness_factory, both_consumers(), without_shared())
    hb, _ = handshake(h.url, token=RELAY_HB, consumer_id="hibernaut")
    tb, _ = handshake(h.url, token=RELAY_TB, consumer_id="taskboard")
    assert h.hub.is_online("hibernaut") and h.hub.is_online("taskboard")
    hb.close()
    tb.close()

    assert not accepted(h, "taskboard", RELAY_HB)
    assert not accepted(h, "hibernaut", RELAY_TB)
    rejected = [r["consumer_id"] for r in h.relay_audits("auth_failed")]
    assert rejected == ["taskboard", "hibernaut"]
    assert RELAY_HB not in json.dumps(h.audit.records)


def test_coexistence_shared_token_covers_only_unlisted_consumers(harness_factory: list[RelayHarness]) -> None:
    h = make(harness_factory, hibernaut_only())
    assert accepted(h, "hibernaut", RELAY_HB)
    assert accepted(h, "taskboard", RELAY_TOKEN)
    # Once hibernaut has its own token, the shared one (still on the old machine) no longer works as hibernaut.
    assert not accepted(h, "hibernaut", RELAY_TOKEN)
    # hibernaut's own token is not a shared one either.
    assert not accepted(h, "taskboard", RELAY_HB)


def test_revoking_one_consumer_keeps_the_other_and_never_falls_back_to_shared(
    harness_factory: list[RelayHarness],
) -> None:
    auth = both_consumers()
    auth["relay"]["hibernaut"] = []
    h = make(harness_factory, auth)
    assert not accepted(h, "hibernaut", RELAY_HB)
    assert not accepted(h, "hibernaut", RELAY_TOKEN)
    assert accepted(h, "taskboard", RELAY_TB)


def test_two_hashes_for_one_consumer_allow_a_rotation_overlap(harness_factory: list[RelayHarness]) -> None:
    auth = both_consumers()
    auth["relay"]["hibernaut"] = [digest("test-relay-hibernaut-mac"), digest(RELAY_HB)]
    h = make(harness_factory, auth, without_shared())
    assert accepted(h, "hibernaut", "test-relay-hibernaut-mac")
    assert accepted(h, "hibernaut", RELAY_HB)
    assert not accepted(h, "taskboard", "test-relay-hibernaut-mac")


def test_only_the_shared_secret_behaves_as_before(harness_factory: list[RelayHarness]) -> None:
    h = make(harness_factory, None)
    assert accepted(h, "hibernaut", RELAY_TOKEN)
    assert accepted(h, "taskboard", RELAY_TOKEN)
    assert not accepted(h, "hibernaut", RELAY_HB)
    assert h.board.config.auth.relay == {}
