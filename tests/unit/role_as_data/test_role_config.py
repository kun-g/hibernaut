# A role written as data ([roles.<name>]) loads without code changes and is assembled onto the generic role executor;
# the built-in roles are the same kind of data and keep their own executors.
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.delivery import CHANGE_KINDS
from agent_runtime.adapters.executor_cli.reviewer import REVIEW_SCHEMA, CoderReviewerExecutor
from agent_runtime.adapters.executor_cli.review_scope import BASES
from agent_runtime.adapters.executor_cli.role_executor import RoleExecutor
from agent_runtime.adapters.executor_cli.peer_handoff import RESULT_IDS
from agent_runtime.adapters.executor_cli.role_spec import BUILTIN_ROLE_SPECS, RESERVED_FIELDS
from agent_runtime.adapters.executor_cli.sde import SDE_SCHEMA, SDEExecutor
from agent_runtime.adapters.executor_cli.steward import STEWARD_SCHEMA, StewardExecutor
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import permission_scope
from tests.support.role_as_data import ALLOW, executor, raw


@pytest.fixture
def root(tmp_path: Path) -> Path:
    (tmp_path / "checkout").mkdir()
    return tmp_path


def test_a_role_declared_as_data_gets_the_generic_executor_and_built_in_roles_keep_theirs(root: Path) -> None:
    cfg = parse_config(raw(root, root / "checkout", permissions=ALLOW), base_dir=root)
    assert type(executor(cfg, "tester-1")) is RoleExecutor
    assert type(executor(cfg, "sde")) is SDEExecutor
    assert type(executor(cfg, "code-reviewer")) is CoderReviewerExecutor
    assert type(executor(cfg, "steward")) is StewardExecutor
    spec = cfg.role_specs["tester"]
    assert (spec.builtin, spec.launch_tool, spec.tools, spec.interactive) == (
        False, "tester.launch", ("Read", "Grep", "Glob"), False)
    assert cfg.roles["tester-1"].profile.skills == ((root / "roles" / "SKILL.md").resolve(),)
    # Data roles read the checkout and never take a worktree lease.
    assert "tester-1" in cfg.workspace_free and "sde" not in cfg.workspace_free
    assert cfg.agents["tester-1"].checkout_access == "readonly"


def test_the_role_s_permission_table_tiers_its_launch_tool(root: Path) -> None:
    def tier(permissions: dict[str, Any] | None) -> str:
        cfg = parse_config(raw(root, root / "checkout", permissions=permissions), base_dir=root)
        decision = permission_scope(cfg)("proj:demo", "tester-1").check("tester.launch", {})
        return decision.ask if decision.action == "defer" else decision.action

    # A launch tool the code does not know waits for a person until a table says otherwise.
    assert tier(None) == "person"
    assert tier(ALLOW) == "allow"
    assert tier({"roles": {"tester": {"steward": ["tester.launch"]}}}) == "steward"
    assert tier({"allow": ["tester.launch"], "roles": {"tester": {"block": ["tester.launch"]}}}) == "block"


@pytest.mark.parametrize(("role", "error"), [
    ({"instructions": ["roles/SKILL.md"], "report": "roles/report.json", "tools": ["Edit"]}, "can change the checkout"),
    ({"instructions": ["roles/SKILL.md"], "report": "roles/report.json", "tools": ["Bash"]}, "can change the checkout"),
    ({"instructions": ["roles/SKILL.md"], "report": "roles/report.json", "tools": ["Bash(git log:*)"]},
     "can change the checkout"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "properties": {"n": {"type": "number"}}}},
     "type must be one of"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "properties": {"s": {"minLength": 3}}}},
     "minLength cannot be checked"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "properties": {"turn": {"type": "string"}}}},
     "turn is reserved"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "required": ["turn"]}}, "turn is reserved"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "if": {}, "then": {"required": ["turn"]}}},
     "turn is reserved"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "required": ["task_id"]}},
     "task_id is reserved"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "properties": {"s": {"pattern": 17}}}},
     "pattern must be a string"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "required": [[]]}},
     "required must be a list of strings"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "properties": {"b": {"enum": [True]}}}},
     "enum must be a list of strings"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "object", "properties": {"s": {"pattern": "("}}}},
     "not a regular expression"),
    ({"instructions": ["roles/SKILL.md"], "report": "roles/report.json", "checkout": "worktree"}, "read-only"),
    ({"instructions": ["roles/missing.md"], "report": "roles/report.json"}, "no file at"),
    ({"instructions": ["roles/SKILL.md"]}, "report is required"),
    ({"instructions": ["roles/SKILL.md"], "report": {"type": "array"}}, "JSON schema of an object"),
    ({"instructions": ["roles/SKILL.md"], "report": "roles/report.json", "model": "x"}, "model not supported"),
])
def test_a_role_that_could_write_or_is_incomplete_is_refused_at_load(
    root: Path, role: dict[str, Any], error: str
) -> None:
    with pytest.raises(ValueError, match=error):
        parse_config(raw(root, root / "checkout", role=role), base_dir=root)


def test_built_in_names_unknown_roles_and_runner_nodes_are_refused(root: Path) -> None:
    taken = raw(root, root / "checkout")
    taken["roles"]["sde"] = taken["roles"]["tester"]
    with pytest.raises(ValueError, match="'sde' is a built-in role"):
        parse_config(taken, base_dir=root)
    unknown = raw(root, root / "checkout")
    unknown["agents"]["tester-1"]["role"] = "nobody"
    with pytest.raises(ValueError, match="unsupported role 'nobody'"):
        parse_config(unknown, base_dir=root)
    with pytest.raises(ValueError, match="nobody"):
        parse_config(raw(root, root / "checkout", permissions={"roles": {"nobody": {"allow": ["x"]}}}), base_dir=root)
    node = raw(root, root / "checkout")
    node["runner"] = {"enabled": True, "mode": "relay", "autonomous": {"executors": ["tester-1"]}}
    with pytest.raises(ValueError, match="runs only on this host"):
        parse_config(node, base_dir=root)


def test_the_built_in_roles_are_the_same_kind_of_data() -> None:
    sde, reviewer, steward = (BUILTIN_ROLE_SPECS[n] for n in ("sde", "code-reviewer", "steward"))
    assert all(s.builtin and s.instructions[0].name == "SKILL.md" for s in (sde, reviewer, steward))
    assert (sde.launch_tool, reviewer.launch_tool, steward.launch_tool) == (
        "sde.launch", "code_reviewer.launch", "steward.launch")
    assert (sde.report, reviewer.report, steward.report) == (SDE_SCHEMA, REVIEW_SCHEMA, STEWARD_SCHEMA)
    # The schema files repeat two enums the code defines; they must not drift apart.
    assert SDE_SCHEMA["properties"]["change_kind"]["enum"] == list(CHANGE_KINDS)
    assert REVIEW_SCHEMA["properties"]["blocking"]["items"]["properties"]["basis"]["enum"] == list(BASES)
    assert sde.checkout == "worktree" and reviewer.checkout == steward.checkout == "readonly"
    assert "Edit" in sde.tools and "Edit" in reviewer.denied_tools and steward.tools == ()
    # The fields a transport sets beside the report stay reserved.
    assert set(RESULT_IDS) <= set(RESERVED_FIELDS)


def test_an_autonomous_node_named_a_data_role_says_it_runs_only_on_the_hub(root: Path) -> None:
    from agent_runtime.app.autonomous_node import _build_node_executors  # pyright: ignore[reportPrivateUsage]

    cfg = parse_config(raw(root, root / "checkout"), base_dir=root)
    with pytest.raises(ValueError, match="runs only on the hub"):
        _build_node_executors(cfg, state_dir=root / "node", project_filter=(), role_filter=(),
                              executor_filter=("tester-1",))
