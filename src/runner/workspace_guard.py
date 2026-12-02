# What a read-only agent node lets its CLI do, whatever Hibernaut's policy says: read files of the run's workspace.
# The CLI runs as the node's own user, so a path outside the workspace may be the relay token or another login.
from __future__ import annotations

from pathlib import Path
from typing import Any, Final
from collections.abc import Mapping

# Claude Code's read tools and the arguments they are known to take; another argument could name another file.
_TOOL_ARGS: Final[Mapping[str, frozenset[str]]] = {
    "Read": frozenset({"file_path", "offset", "limit", "pages", "allow_large"}),
    "Grep": frozenset(
        {"pattern", "path", "glob", "type", "output_mode", "-A", "-B", "-C", "-i", "-n", "-o", "context", "head_limit",
         "offset", "multiline"}
    ),
    "Glob": frozenset({"pattern", "path"}),
}
_PATHS: Final[Mapping[str, str]] = {"Read": "file_path", "Grep": "path", "Glob": "path"}
_GLOBS: Final[Mapping[str, str]] = {"Grep": "glob", "Glob": "pattern"}

WORKSPACE_READ_TOOLS: Final = tuple(_TOOL_ARGS)


def workspace_read_refusal(workdir: Path, tool_name: str, args: Mapping[str, Any]) -> str | None:
    known = _TOOL_ARGS.get(tool_name)
    if known is None:
        return f"this node only runs {', '.join(WORKSPACE_READ_TOOLS)}"
    if extra := sorted(set(args) - known):
        return f"this node does not know the {tool_name} arguments {', '.join(extra)}"
    path_key = _PATHS[tool_name]
    if (path_key in args or tool_name == "Read") and not _inside(workdir, args.get(path_key)):
        return f"{path_key} must be a path inside the workspace"
    glob_key = _GLOBS.get(tool_name)
    if glob_key is not None and glob_key in args and not _relative_glob(args[glob_key]):
        return f"{glob_key} must be a pattern inside the workspace"
    return None


def _plain(value: object) -> str | None:
    # The CLI trims a path before it opens it, so it is judged as written or not at all.
    if not isinstance(value, str) or not value or value != value.strip() or not value.isprintable():
        return None
    return value


def _inside(workdir: Path, value: object) -> bool:
    path = _plain(value)
    if path is None or path.startswith("~"):
        return False
    root = workdir.resolve()
    try:
        resolved = (root / path).resolve()
    except (OSError, RuntimeError, ValueError):
        return False
    # resolve() leaves a symlink loop as it is.
    return not resolved.is_symlink() and resolved.is_relative_to(root)


def _relative_glob(value: object) -> bool:
    pattern = _plain(value)
    return pattern is not None and not pattern.startswith(("/", "~")) and ".." not in pattern


# Writable SDE node tools: file tools are confined to the run's hb-* worktree; Bash is screened for pushes and PR
# commands here and then sent to Hibernaut's PermissionPort for allow/block/defer.
_WRITE_TOOL_ARGS: Final[Mapping[str, frozenset[str]]] = {
    **_TOOL_ARGS,
    "Edit": frozenset({"file_path", "old_string", "new_string", "replace_all"}),
    "Write": frozenset({"file_path", "content"}),
    "MultiEdit": frozenset({"file_path", "edits"}),
    "NotebookEdit": frozenset({"notebook_path", "new_source", "cell_id", "cell_type", "edit_mode"}),
    "Bash": frozenset({"command", "description", "timeout", "run_in_background"}),
}
_WRITE_PATHS: Final[Mapping[str, str]] = {
    **_PATHS,
    "Edit": "file_path",
    "Write": "file_path",
    "MultiEdit": "file_path",
    "NotebookEdit": "notebook_path",
}
# How the CLI hands back the report its --json-schema asks for; it touches nothing, and its arguments are the report.
STRUCTURED_OUTPUT_TOOL: Final = "StructuredOutput"
WORKSPACE_WRITE_TOOLS: Final = tuple(_WRITE_TOOL_ARGS)

# The Run's commits go back to Hibernaut as a bundle and Hibernaut pushes, opens and merges, so the CLI does none of it.
# A text match is only a first screen: what holds is that the node has no push credential
# (docs/requirements/writable-sde.md).
_FORBIDDEN_BASH_TOKENS: Final[tuple[str, ...]] = (
    "git push",
    "gh pr merge",
    "gh pr create",
)


def workspace_write_refusal(workdir: Path, tool_name: str, args: Mapping[str, Any]) -> str | None:
    if tool_name == STRUCTURED_OUTPUT_TOOL:
        return None
    known = _WRITE_TOOL_ARGS.get(tool_name)
    if known is None:
        return f"this writable node only runs {', '.join(WORKSPACE_WRITE_TOOLS)}"
    if extra := sorted(set(args) - known):
        return f"this node does not know the {tool_name} arguments {', '.join(extra)}"
    if tool_name == "Bash":
        cmd = args.get("command")
        if not isinstance(cmd, str) or not cmd.strip():
            return "Bash command must be a non-empty string"
        lowered = " ".join(cmd.lower().split())
        for bad in _FORBIDDEN_BASH_TOKENS:
            if bad in lowered:
                return f"Bash command containing {bad!r} is forbidden on writable runner nodes"
        return None
    path_key = _WRITE_PATHS[tool_name]
    required_path = tool_name in ("Read", "Edit", "Write", "MultiEdit", "NotebookEdit")
    if (path_key in args or required_path) and not _inside(workdir, args.get(path_key)):
        return f"{path_key} must be a path inside the workspace"
    glob_key = _GLOBS.get(tool_name)
    if glob_key is not None and glob_key in args and not _relative_glob(args[glob_key]):
        return f"{glob_key} must be a pattern inside the workspace"
    return None
