"""[auth.relay] / [auth.mcp] hold per-consumer token hashes; parse_config validates them and --check reports
setups that would leave consumers sharing a token or nobody able to connect."""
from __future__ import annotations

import pytest

from switchboard.config import ConfigError, parse_config
from tests.support.consumer_tokens import RELAY_HB, RELAY_TB, digest
from tests.support.switchboard_check import CheckHarness

_HEX = "ab" * 32


def test_hashes_parse_to_lowercase_digests_and_an_empty_list_is_a_revocation() -> None:
    config = parse_config(
        {
            "auth": {
                "relay": {"hibernaut": f"sha256:{_HEX.upper()}", "old-mac": []},
                "mcp": {"taskboard": [f"sha256:{_HEX}", digest(RELAY_TB)]},
            }
        }
    )
    assert config.auth.relay == {"hibernaut": (_HEX,), "old-mac": ()}
    assert config.auth.mcp == {"taskboard": (_HEX, digest(RELAY_TB).removeprefix("sha256:"))}
    assert parse_config({}).auth.relay == {} and parse_config({}).auth.mcp == {}


@pytest.mark.parametrize(
    ("auth", "message"),
    [
        ({"relay": {"hibernaut": RELAY_HB}}, "auth.relay.'hibernaut'"),
        ({"relay": {"hibernaut": "sha256:abc"}}, "auth.relay.'hibernaut'"),
        ({"mcp": {"hibernaut": [f"sha256:{_HEX}", 5]}}, "auth.mcp.'hibernaut'"),
        ({"relay": {"": f"sha256:{_HEX}"}}, "auth.relay"),
        ({"github": {"hibernaut": f"sha256:{_HEX}"}}, "auth.github"),
        ({"relay": "x"}, "[auth.relay]"),
        # One token for two consumers would let either connect as the other.
        ({"relay": {"hibernaut": f"sha256:{_HEX}", "taskboard": [f"sha256:{_HEX.upper()}"]}}, "'hibernaut' and 'taskboard'"),
    ],
)
def test_invalid_auth_tables_are_rejected(auth: dict[str, object], message: str) -> None:
    with pytest.raises(ConfigError, match=message.replace("[", r"\[").replace(".", r"\.")):
        parse_config({"auth": auth})


class ConsumerTokenCheckTests(CheckHarness):
    def test_relay_with_only_consumer_tokens_passes_and_lists_them(self) -> None:
        toml = (
            "[relay]\nenabled = true\n"
            f'[auth.relay]\nhibernaut = "{digest(RELAY_HB)}"\ntaskboard = "{digest(RELAY_TB)}"\nold-mac = []\n'
            f'[auth.mcp]\nhibernaut = "{digest("test-mcp")}"\n'
        )
        code, out, err = self.check(toml)
        self.assertEqual((code, err), (0, ""))
        self.assertIn("inbound mcp", out)
        self.assertIn("consumer tokens: relay hibernaut, taskboard; mcp hibernaut; revoked: relay old-mac", out)
        self.assertNotIn(RELAY_HB, out)

    def test_relay_with_only_revoked_consumers_and_no_shared_secret_is_a_problem(self) -> None:
        code, out, err = self.check("[relay]\nenabled = true\n[auth.relay]\nold-mac = []\n")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("SWITCHBOARD_RELAY_WEBHOOK_SECRET", err)
        self.assertIn("[auth.relay]", err)

    def test_a_consumer_hash_of_the_shared_secret_is_not_a_separate_token(self) -> None:
        toml = f'[auth.relay]\nhibernaut = "{digest("test-relay")}"\n[auth.mcp]\ntaskboard = "{digest("test-mcp")}"\n'
        code, _, err = self.check(
            toml, {"SWITCHBOARD_RELAY_WEBHOOK_SECRET": "test-relay", "SWITCHBOARD_MCP_WEBHOOK_SECRET": "test-mcp"}
        )
        self.assertEqual(code, 1)
        self.assertIn("auth.relay.'hibernaut'", err)
        self.assertIn("auth.mcp.'taskboard'", err)
        self.assertNotIn("test-relay\n", err)

    def test_without_auth_tables_the_summary_is_unchanged(self) -> None:
        code, out, _ = self.check("[relay]\nenabled = true\n", {"SWITCHBOARD_RELAY_WEBHOOK_SECRET": "test-relay"})
        self.assertEqual(code, 0)
        self.assertNotIn("consumer tokens", out)
