# What a read-only agent node lets its CLI do, whatever Hibernaut's policy says: read files of the run's workspace.
# The CLI runs as the node's own user, so a path outside the workspace may be the relay token or another login.
from __future__ import annotations

import re
import shlex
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


# A writable SDE node: file tools stay inside the run's hb-* worktree and keep out of git's own files there. The node
# pushes the task branch itself once the run succeeds, so the CLI never pushes or merges; every Bash call that passes
# here still goes to Hibernaut's PermissionPort (allow / block / defer).
_WRITE_TOOL_ARGS: Final[Mapping[str, frozenset[str]]] = {
    **_TOOL_ARGS,
    "Edit": frozenset({"file_path", "old_string", "new_string", "replace_all"}),
    "Write": frozenset({"file_path", "content"}),
    "MultiEdit": frozenset({"file_path", "edits"}),
    "Bash": frozenset({"command", "description", "timeout", "run_in_background"}),
}
_WRITE_PATHS: Final[Mapping[str, str]] = {**_PATHS, "Edit": "file_path", "Write": "file_path", "MultiEdit": "file_path"}
_NEEDS_PATH: Final = frozenset({"Read", "Edit", "Write", "MultiEdit"})
_WRITES: Final = frozenset({"Edit", "Write", "MultiEdit"})
WORKSPACE_WRITE_TOOLS: Final = tuple(_WRITE_TOOL_ARGS)

# A screen, not the gate: what it lets through still meets the PermissionPort. Every simple command of the line is
# read (after ;, &&, ||, |, &, newlines, ( ), $( ), backticks and redirections), past variable assignments and wrappers
# such as env or nohup, and into sh -c / eval scripts. A line it cannot read is refused.
_WRAPPERS: Final = frozenset({"env", "command", "builtin", "exec", "nohup", "time", "nice", "timeout", "stdbuf",
                              "xargs", "sudo", "doas"})
_SHELLS: Final = frozenset({"sh", "bash", "zsh", "dash", "ksh"})
# git global options whose value is the next word.
_GIT_VALUE_OPTIONS: Final = frozenset({"-c", "-C", "--git-dir", "--work-tree", "--namespace", "--exec-path",
                                       "--config-env", "--super-prefix"})
_GH_VALUE_OPTIONS: Final = frozenset({"-R", "--repo", "--hostname"})
_ASSIGNMENT: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
_MAX_NESTING: Final = 3


def _bash_refusal(script: str, depth: int = 0) -> str | None:
    if depth > _MAX_NESTING:
        return "Bash nested this deep is not read on writable runner nodes"
    lexer = shlex.shlex(script.replace("\n", ";").replace("`", ";"), posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    try:
        tokens = list(lexer)
    except ValueError:
        return "Bash this node cannot read (unbalanced quotes) is not run on writable runner nodes"
    words: list[str] = []
    for token in [*tokens, ";"]:
        if token and all(c in "();<>|&" for c in token):
            if refusal := _command_refusal(words, depth):
                return refusal
            words = []
        else:
            words.append(token)
    return None


def _command_refusal(words: list[str], depth: int) -> str | None:
    i = 0
    while i < len(words):
        name = words[i].rsplit("/", 1)[-1].lower()
        if _ASSIGNMENT.match(words[i]):
            i += 1
        elif name in _WRAPPERS:
            i += 1
            # The wrapper's own options and values (env -i, nice -n 5, timeout 30).
            while i < len(words) and (words[i].startswith("-") or words[i].replace(".", "").isdigit()):
                i += 1
        else:
            break
    if i >= len(words):
        return None
    program, args = words[i].rsplit("/", 1)[-1].lower(), words[i + 1:]
    if program in _SHELLS:
        for j, arg in enumerate(args[:-1]):
            if arg.startswith("-") and not arg.startswith("--") and "c" in arg:
                return _bash_refusal(args[j + 1], depth + 1)
        return None
    if program == "eval":
        return _bash_refusal(" ".join(args), depth + 1)
    if program == "git" and _positional(args, _GIT_VALUE_OPTIONS)[:1] == ["push"]:
        return "git push is not run on writable runner nodes (the node pushes the task branch itself)"
    if program == "gh":
        positional = _positional(args, _GH_VALUE_OPTIONS)
        if positional[:2] in (["pr", "merge"], ["pr", "create"]) or positional[:1] == ["api"]:
            return f"gh {' '.join(positional[:2])} is not run on writable runner nodes"
    return None


def _positional(args: list[str], value_options: frozenset[str]) -> list[str]:
    out: list[str] = []
    skip = False
    for arg in args:
        if skip:
            skip = False
        elif arg in value_options:
            skip = True
        elif not arg.startswith("-"):
            out.append(arg.lower())
    return out


def workspace_write_refusal(workdir: Path, tool_name: str, args: Mapping[str, Any]) -> str | None:
    known = _WRITE_TOOL_ARGS.get(tool_name)
    if known is None:
        return f"this writable node only runs {', '.join(WORKSPACE_WRITE_TOOLS)}"
    if extra := sorted(set(args) - known):
        return f"this node does not know the {tool_name} arguments {', '.join(extra)}"
    if tool_name == "Bash":
        cmd = args.get("command")
        if not isinstance(cmd, str) or not cmd.strip():
            return "Bash command must be a non-empty string"
        return _bash_refusal(cmd)
    path_key = _WRITE_PATHS[tool_name]
    if (path_key in args or tool_name in _NEEDS_PATH) and not _inside(workdir, args.get(path_key)):
        return f"{path_key} must be a path inside the workspace"
    if tool_name in _WRITES and _in_git_dir(workdir, args[path_key]):
        return f"{path_key} must not be in .git: hooks and config there run on the node and the main checkout"
    glob_key = _GLOBS.get(tool_name)
    if glob_key is not None and glob_key in args and not _relative_glob(args[glob_key]):
        return f"{glob_key} must be a pattern inside the workspace"
    return None


def _in_git_dir(workdir: Path, value: str) -> bool:
    root = workdir.resolve()
    return ".git" in (root / value).resolve().relative_to(root).parts
