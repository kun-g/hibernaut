from __future__ import annotations

from collections.abc import Mapping, Sequence
from importlib import import_module
from pathlib import Path
from typing import Protocol, cast

from agent_runtime.adapters.autonomous_reclaim import ManagedNodeWorkspaces
from agent_runtime.adapters.executor_cli.executor import LocalCLIExecutor
from agent_runtime.adapters.executor_cli.orca import OrcaVisibleRunner
from agent_runtime.adapters.executor_cli.reviewer import CoderReviewerExecutor
from agent_runtime.adapters.executor_cli.worktree import OrcaWorktreeManager
from agent_runtime.app.config import HibernautConfig, ProjectConfig
from agent_runtime.app.projects import ProjectRouter
from agent_runtime.app.readonly_agents import ReadonlyAgents
from agent_runtime.core.ports import ExecutorPort


class NodeExecutorFactory(Protocol):
    def __call__(self, name: str, project: ProjectConfig, /) -> ExecutorPort: ...


def node_project_executors(
    config: HibernautConfig, project: ProjectConfig, names: Sequence[str], *, roles: Mapping[str, ExecutorPort],
    worktrees: OrcaWorktreeManager, visible: OrcaVisibleRunner, managed: ManagedNodeWorkspaces,
    readonly: ReadonlyAgents | None = None,
) -> dict[str, ExecutorPort]:
    checkouts = ProjectRouter([project]).inbox_map(lambda p: p.checkout)
    managed.register(project.name, checkout=Path(project.checkout), backend=project.worktree_backend,
                     storage_key=worktrees.workspace_key, remote=project.delivery.remote if project.delivery else "origin")
    built: dict[str, ExecutorPort] = {}
    for name in names:
        if target := config.factories.get(name):
            module, symbol = target.split(":")
            factory = cast(NodeExecutorFactory, getattr(import_module(module), symbol))
            executor = factory(name, project)
            if executor.executor_id != name or not callable(executor.execute):
                raise ValueError(f"{target} did not build executor '{name}'")
            built[name] = executor
        elif (template := config.executors.get(name)) is not None and template.readonly:
            # Without a read-only runner (the control host's own node) the agent is not offered here at all.
            if readonly is not None:
                built[name] = readonly.bridge(template, project)
        elif name in config.executors:
            built[name] = LocalCLIExecutor(
                templates=config.executors, default_executor=name, worktree_manager=worktrees,
                inbox_checkout_map=checkouts, visible_runner=visible, orca_workspace=project.worktree_backend == "orca",
                host_mcp_profile=config.runtime.host_mcp_profile, gitlab_merge_profile=config.runtime.gitlab_merge_profile,
                node_local=True,
            )
        else:
            role = roles[name]
            built[name] = role.for_node(Path(project.checkout), project.inbox_id) if isinstance(
                role, CoderReviewerExecutor) else role
    return built
