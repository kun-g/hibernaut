# [runner] sde_roles: SDE roles whose project Runs go to writable relay nodes. Off unless named.
from __future__ import annotations

from typing import Any

import pytest

from agent_runtime.app.config import parse_config, remote_executors

_RELAY = {"enabled": True, "mode": "relay", "listen_port": 0, "token_file": "/tmp/t"}


def _parse(runner: dict[str, Any] | None, **sde: Any):
    raw: dict[str, Any] = {
        "launchers": {"sg": {"command": "claude-sg"}},
        "executors": {"claude-code": {"launcher": "sg"}, "claude": {"command": "claude", "max_concurrency": 1}},
        "agents": {
            "sde": {"role": "sde", "executor": "claude-code", "review": False, "max_concurrency": 2, **sde},
            "steward": {"role": "steward", "executor": "claude-code", "max_concurrency": 1},
        },
    }
    if runner is not None:
        raw["runner"] = runner
    return parse_config(raw)


def test_no_sde_role_leaves_this_host_by_default() -> None:
    assert _parse(None).runner.sde_roles == ()
    # A relay for CLI executors alone keeps the SDE role here.
    with_relay = _parse({**_RELAY, "executors": ["claude"]})
    assert with_relay.runner.sde_roles == () and "sde" not in remote_executors(with_relay.runner)


def test_a_named_sde_role_goes_to_the_relay_nodes_and_takes_no_local_slot() -> None:
    cfg = _parse({**_RELAY, "executors": [], "sde_roles": ["sde"]})
    assert cfg.runner.sde_roles == ("sde",)
    assert remote_executors(cfg.runner) == ("sde",)
    with pytest.raises(ValueError, match="both name sde"):
        _parse({**_RELAY, "executors": ["sde"], "sde_roles": ["sde"]})


@pytest.mark.parametrize(("runner", "message"), [
    ({"enabled": True, "mode": "in_process", "sde_roles": ["sde"]}, 'mode = "relay"'),
    ({**_RELAY, "enabled": False, "sde_roles": ["sde"]}, "enabled = true"),
    ({**_RELAY, "readonly_only": True, "sde_roles": ["sde"]}, "readonly_only"),
    ({**_RELAY, "sde_roles": ["nobody"]}, "'nobody' is not an SDE role"),
    ({**_RELAY, "sde_roles": ["steward"]}, "'steward' is not an SDE role"),
    ({**_RELAY, "sde_roles": "sde"}, "list of names"),
])
def test_unusable_sde_roles_are_refused(runner: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        _parse(runner)


def test_a_remote_sde_role_needs_a_limit_of_its_own() -> None:
    with pytest.raises(ValueError, match=r"runner.sde_roles: 'sde'.*max_concurrency"):
        _parse({**_RELAY, "sde_roles": ["sde"]}, max_concurrency=None)
