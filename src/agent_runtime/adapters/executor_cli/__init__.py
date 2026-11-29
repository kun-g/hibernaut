from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agent_runtime.adapters.executor_cli.claude_code import (
        ClaudeCodeLauncher,
        ClaudeCodeProfile,
    )
    from agent_runtime.adapters.executor_cli.cli_reviewer import CLIReviewer
    from agent_runtime.adapters.executor_cli.executor import (
        DEFAULT_CLI_TEMPLATES,
        CLITemplate,
        LocalCLIExecutor,
    )
    from agent_runtime.adapters.executor_cli.reviewer import (
        CODE_REVIEWER_ROLE,
        CoderReviewerExecutor,
        Reviewer,
    )
    from agent_runtime.adapters.executor_cli.sde import (
        SDE_ROLE,
        SDEExecutor,
        SDEOptions,
    )
    from agent_runtime.adapters.executor_cli.steward import STEWARD_ROLE, StewardExecutor
    from agent_runtime.adapters.executor_cli.worktree import (
        CommandResult,
        OrcaWorktreeManager,
        ReclaimResult,
        WorkspaceIsolationError,
        derive_worktree_names,
    )

__all__ = [
    "CODE_REVIEWER_ROLE",
    "CLIReviewer",
    "CLITemplate",
    "ClaudeCodeLauncher",
    "ClaudeCodeProfile",
    "CoderReviewerExecutor",
    "CommandResult",
    "DEFAULT_CLI_TEMPLATES",
    "LocalCLIExecutor",
    "OrcaWorktreeManager",
    "ReclaimResult",
    "Reviewer",
    "SDE_ROLE",
    "SDEExecutor",
    "SDEOptions",
    "STEWARD_ROLE",
    "StewardExecutor",
    "WorkspaceIsolationError",
    "derive_worktree_names",
]

_MODULES = {
    "ClaudeCodeLauncher": "claude_code",
    "ClaudeCodeProfile": "claude_code",
    "CLIReviewer": "cli_reviewer",
    "DEFAULT_CLI_TEMPLATES": "executor",
    "CLITemplate": "executor",
    "LocalCLIExecutor": "executor",
    "CODE_REVIEWER_ROLE": "reviewer",
    "CoderReviewerExecutor": "reviewer",
    "Reviewer": "reviewer",
    "SDE_ROLE": "sde",
    "SDEExecutor": "sde",
    "SDEOptions": "sde",
    "STEWARD_ROLE": "steward",
    "StewardExecutor": "steward",
    "CommandResult": "worktree",
    "OrcaWorktreeManager": "worktree",
    "ReclaimResult": "worktree",
    "WorkspaceIsolationError": "worktree",
    "derive_worktree_names": "worktree",
}


def __getattr__(name: str) -> object:
    module = _MODULES.get(name)
    if module is None:
        raise AttributeError(name)
    value: object = getattr(import_module(f".{module}", __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
