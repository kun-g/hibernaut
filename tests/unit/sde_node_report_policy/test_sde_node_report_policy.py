# The developer's StructuredOutput report runs without asking where the host policy would ask a person about it, and
# stays blocked where the policy blocks it by name ([runner] block_tools = ["StructuredOutput"]); a command the report
# quotes as evidence is text, not a call.
from __future__ import annotations

from typing import Any

from agent_runtime.adapters.executor_cli.remote_dev import RemoteDevelopment
from agent_runtime.adapters.permissions.security import AutoModePermissionAdapter
from agent_runtime.core.models import PermissionDecision


class Fixed:
    def __init__(self, action: str) -> None:
        self.action = action

    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        return PermissionDecision(action=self.action, reason=f"policy says {self.action}")  # type: ignore[arg-type]


def decide(action: str) -> str:
    remote = RemoteDevelopment(runner=None, executor_id="sde", project_key="p",  # type: ignore[arg-type]
                               timeout_seconds=1.0, node_wait_seconds=1.0)
    policy = remote.policy(Fixed(action), allowed=("Write",), denied=("Agent",))
    return policy.permissions.check("StructuredOutput", {"status": "done"}).action


def test_a_deferred_report_runs_and_a_blocked_one_stays_blocked() -> None:
    assert decide("defer") == "allow"
    assert decide("block") == "block"
    assert decide("allow") == "allow"


def test_a_report_quoting_a_dangerous_command_still_returns() -> None:
    remote = RemoteDevelopment(runner=None, executor_id="sde", project_key="p",  # type: ignore[arg-type]
                               timeout_seconds=1.0, node_wait_seconds=1.0)
    report = {"status": "done", "test_evidence": "$ rm -rf build && pytest\n3 passed"}
    named = remote.policy(AutoModePermissionAdapter(block_tools=frozenset({"StructuredOutput"}))).permissions
    assert named.check("StructuredOutput", report).action == "block"
    unnamed = remote.policy(AutoModePermissionAdapter()).permissions
    assert unnamed.check("StructuredOutput", report).action == "allow"
    assert unnamed.check("Bash", {"command": "rm -rf build"}).action == "block"
