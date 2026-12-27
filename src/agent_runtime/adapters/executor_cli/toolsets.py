from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ToolsetValidationContext:
    workspace: str
    ops_dokploy_script: str = ""
    repo_owner: str = ""
    gdrive_proxy_url: str = ""
    gdrive_proxy_token_file: str = ""


@dataclass(frozen=True, slots=True)
class ToolsetDefinition:
    name: str
    description: str = ""
    builtin_tools: tuple[str, ...] = ()
    mcp_tools: tuple[str, ...] = ()
    permission_tools: tuple[str, ...] = ()
    # Only a toolset that explicitly opts in gets its tools added to the declarative agent's default allow list;
    # every other toolset leaves the AutoModePermissionAdapter defaults in force.
    default_allow: bool = False
    allowed_workspaces: frozenset[str] = frozenset({"none", "readonly", "worktree"})
    validate: Callable[[ToolsetValidationContext], None] | None = None

    @property
    def permission_tool_names(self) -> tuple[str, ...]:
        if self.permission_tools:
            return self.permission_tools
        return tuple(dict.fromkeys((*self.builtin_tools, *self.mcp_tools)))


_REGISTRY: dict[str, ToolsetDefinition] = {}


def register_toolset(definition: ToolsetDefinition, *, replace: bool = False) -> None:
    if not definition.name or definition.name.strip() != definition.name:
        raise ValueError("a toolset name must be a non-empty string without surrounding whitespace")
    if not replace and definition.name in _REGISTRY:
        raise ValueError(f"toolset '{definition.name}' is already registered")
    _REGISTRY[definition.name] = definition


def registered_toolsets() -> tuple[str, ...]:
    return tuple(sorted(_REGISTRY))


def resolve_toolsets(names: Iterable[str]) -> tuple[ToolsetDefinition, ...]:
    wanted = tuple(names)
    unknown = sorted({name for name in wanted if name not in _REGISTRY})
    if unknown:
        raise ValueError(
            f"unknown toolset(s): {', '.join(unknown)} (supported toolsets: {', '.join(registered_toolsets())})"
        )
    return tuple(dict.fromkeys(_REGISTRY[name] for name in wanted))


def validate_toolset_workspaces(definitions: Iterable[ToolsetDefinition], workspace: str) -> None:
    for definition in definitions:
        if workspace not in definition.allowed_workspaces:
            allowed = ", ".join(sorted(definition.allowed_workspaces))
            raise ValueError(
                f"toolset '{definition.name}' cannot be used with workspace = \"{workspace}\" "
                f"(allowed: {allowed})"
            )


def validate_toolset_requirements(
    definitions: Iterable[ToolsetDefinition], context: ToolsetValidationContext
) -> None:
    validate_toolset_workspaces(definitions, context.workspace)
    for definition in definitions:
        if definition.validate is not None:
            definition.validate(context)


def _validate_dokploy(context: ToolsetValidationContext) -> None:
    if not context.ops_dokploy_script:
        raise ValueError("toolset 'dokploy' needs [ops_tools] dokploy_script")


def _validate_github_repo(context: ToolsetValidationContext) -> None:
    if not context.repo_owner:
        raise ValueError("toolset 'github_repo' needs [repo_tools] owner")
    if not (context.gdrive_proxy_url and context.gdrive_proxy_token_file):
        raise ValueError("toolset 'github_repo' needs [gdrive] proxy_url and proxy_token_file")


_READONLY = frozenset({"readonly"})
_ALL_WORKSPACES = frozenset({"none", "readonly", "worktree"})

register_toolset(ToolsetDefinition(
    name="read_files",
    description="Read, Grep and Glob within the workspace boundary",
    builtin_tools=("Read", "Grep", "Glob"),
    default_allow=True,
    allowed_workspaces=frozenset({"readonly", "worktree"}),
))
register_toolset(ToolsetDefinition(
    name="memory",
    description="Memory Hub read and write tools",
    mcp_tools=("read_memory", "write_memory", "memory_search", "memory_read", "memory_propose_write"),
    allowed_workspaces=_ALL_WORKSPACES,
))
register_toolset(ToolsetDefinition(
    name="forward",
    description="forward_to_inbox, limited by the binding's forward_to whitelist",
    mcp_tools=("forward_to_inbox",),
    permission_tools=("inbox.forward",),
    allowed_workspaces=_READONLY,
))
register_toolset(ToolsetDefinition(
    name="system_ops",
    description="Project onboarding, configuration checks and runtime status",
    mcp_tools=("check_projects", "onboard_project", "complete_project", "runtime_status"),
    allowed_workspaces=_READONLY,
))
register_toolset(ToolsetDefinition(
    name="dokploy",
    description="Dokploy pre-release direct deployment with production approval",
    mcp_tools=("dokploy",),
    allowed_workspaces=_READONLY,
    validate=_validate_dokploy,
))
register_toolset(ToolsetDefinition(
    name="github_repo",
    description="Create a private repository from a Drive source folder",
    mcp_tools=("create_repo",),
    allowed_workspaces=_READONLY,
    validate=_validate_github_repo,
))
