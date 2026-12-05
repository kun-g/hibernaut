from __future__ import annotations

import ast
import dataclasses
import json
import os
import re
import shlex
import signal
import subprocess
import tempfile
import threading
import time
import warnings
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, Literal, cast

from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.core.models import DeliveryOutcome, DeliveryState, Event, MergeHold, new_id
from agent_runtime.core.ports import PermissionPort

ChangeKind = Literal["breaking", "feature", "fix", "test_docs"]
CHANGE_KINDS: tuple[ChangeKind, ...] = ("breaking", "feature", "fix", "test_docs")
Bump = Literal["major", "minor", "patch", "skip"]
BUMP_FOR_KIND: dict[str, Bump] = {"breaking": "major", "feature": "minor", "fix": "patch", "test_docs": "skip"}
MergeMethod = Literal["squash", "merge", "rebase"]
MERGE_METHODS: tuple[MergeMethod, ...] = ("squash", "merge", "rebase")
IssueLink = Literal["closes", "refs", "none"]
ISSUE_LINKS: tuple[IssueLink, ...] = ("closes", "refs", "none")
# Who calls the delivery tools: Hibernaut's code in its fixed order, or the developer session itself ("" = the sde
# role's default, role.toml delivery).
Driver = Literal["code", "agent"]
DRIVERS: tuple[Driver, ...] = ("code", "agent")
DELIVERY_TOOLS = ("open_pr", "wait_ci", "merge")
ToolStatus = Literal["done", "held", "waiting", "passed", "stale", "moved", "merged", "problem"]
_ISSUE_SOURCES = frozenset({"github:issue_poll", "github:issues", "github:issue_comment"})
_REPO = r"[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9._-]+"
_ISSUE_KEY = re.compile(rf"github:(?P<repo>{_REPO})#(?P<number>[1-9][0-9]*)")
_ISSUE_REF = re.compile(rf"(?P<repo>{_REPO})#(?P<number>[1-9][0-9]*)")
OPEN_PR_TOOL = "delivery.open_pr"
MERGE_TOOL = "delivery.merge"
# The version declaration of a version file, a whole line each. `quoted` is the string as written, `version` the X.Y.Z
# alone, so a bump keeps whatever surrounds it.
_PY_VERSION = re.compile(r"""^__version__[ \t]*=[ \t]*(?P<q>["'])(?P<quoted>v?(?P<version>[0-9]+\.[0-9]+\.[0-9]+))(?P=q)"""
                         r"""[ \t]*(?:#.*)?$""", re.MULTILINE)
_GO_VERSION = re.compile(r"""^[ \t]*(?P<const>const[ \t]+)?Version(?:[ \t]+string)?[ \t]*=[ \t]*"""
                         r'"(?P<quoted>v?(?P<version>[0-9]+\.[0-9]+\.[0-9]+))"[ \t]*$', re.MULTILINE)
_GO_NAME = re.compile(r"(?<![\w.])Version(?!\w)")
_GO_CONST_GROUP = re.compile(r"(?<!\w)const[ \t\n]*\(")


def check_version_file(where: str, value: str) -> str:
    # A path inside the repository. Its kind is not checked here, so a config naming another kind still loads; such a
    # file has no version declarations (see below), and the delivery or release that needs one stops there.
    posix = PurePosixPath(value)
    if posix.is_absolute() or ".." in posix.parts or "\\" in value:
        raise ValueError(f"{where}: version_file must be a path inside the repository, got {value!r}")
    return str(posix)


def version_declarations(text: str, path: str) -> list[re.Match[str]]:
    # The version declarations of a version file, read the way its language reads it; callers take anything but
    # exactly one as unreadable, and none is what an ambiguous file gives. Python (.py, .pyw): `__version__ = "X.Y.Z"`
    # in a module of literals only (see _python_version_line). Go: a package-level `const Version = "X.Y.Z"` (a const
    # cannot be changed by init() or -ldflags), and only when the identifier `Version` appears nowhere else outside
    # strings and function bodies. Any other file: none.
    # A match's positions index `text` itself.
    if path.endswith((".py", ".pyw")):
        line = _python_version_line(text)
        return [m for m in _PY_VERSION.finditer(text) if text.count("\n", 0, m.start()) + 1 == line]
    if path.endswith(".go"):
        code, tokens = _go_package_level(text)
        groups = [(m.end(), _closing_paren(tokens, m.end())) for m in _GO_CONST_GROUP.finditer(tokens)]
        found = [m for m in _GO_VERSION.finditer(code)
                 if m.group("const") or any(a <= m.start() < b for a, b in groups)]
        return found if len(_GO_NAME.findall(tokens)) == len(found) else []
    return []


def _python_version_line(text: str) -> int:
    # The line of the one `__version__ = "<str>"`, read only from a module that is nothing but literals: a docstring,
    # `name = <literal or a name set above>` / `name: <name> = ...`, `from __future__ import ...`. Nothing in such a
    # module runs code, so the value written is the value it has. Any other statement (an import, a call, if, def,
    # try), a second `__version__`, or a file that does not compile: 0.
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            module = ast.parse(text)
            compile(text, "<version file>", "exec", dont_inherit=True)  # compiled, never run: __future__ placement
    except (SyntaxError, ValueError):
        return 0
    lines: list[int] = []
    assigned: set[str] = set()
    for stmt in module.body:
        if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant):
            continue
        if isinstance(stmt, ast.ImportFrom) and stmt.module == "__future__" and stmt.level == 0:
            continue
        if isinstance(stmt, ast.Assign) and all(isinstance(t, ast.Name) for t in stmt.targets):
            names, value = [cast(ast.Name, t).id for t in stmt.targets], stmt.value
        elif (isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None
              and isinstance(stmt.annotation, (ast.Name, ast.Constant))):
            names, value = [stmt.target.id], stmt.value
        else:
            return 0
        if not (_literal(value) or (isinstance(value, ast.Name) and value.id in assigned)):
            return 0
        assigned.update(names)
        if "__version__" in names:
            if not (names == ["__version__"] and isinstance(stmt, ast.Assign) and isinstance(value, ast.Constant)
                    and isinstance(value.value, str)):
                return 0
            lines.append(stmt.lineno)
    return lines[0] if len(lines) == 1 else 0


def _literal(node: ast.expr) -> bool:
    try:
        ast.literal_eval(node)
    except (ValueError, TypeError, SyntaxError, MemoryError, RecursionError):
        return False
    return True


def _closing_paren(code: str, i: int) -> int:
    depth = 1
    while i < len(code) and depth:
        depth += {"(": 1, ")": -1}.get(code[i], 0)
        i += 1
    return i


def _go_package_level(text: str) -> tuple[str, str]:
    # Two views of `text`, newlines kept so offsets hold: `code` with comments, raw-string contents and everything
    # inside braces blanked; `tokens` with the contents of every string and rune blanked as well, so a parenthesis or
    # a name inside one is not taken for code. Strings and runes are stepped over whole, so a comment marker inside
    # one is not one.
    out = list(text)
    n, i, depth = len(text), 0, 0
    literals: list[tuple[int, int]] = []

    def blank(a: int, b: int, view: list[str] | None = None) -> None:
        into = out if view is None else view
        for k in range(a, min(b, n)):
            if into[k] != "\n":
                into[k] = " "

    while i < n:
        start, c = i, text[i]
        if text.startswith("//", i):
            end = text.find("\n", i)
            i = n if end < 0 else end
            blank(start, i)
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            i = n if end < 0 else end + 2
            blank(start, i)
        elif c == "`":
            end = text.find("`", i + 1)
            i = n if end < 0 else end + 1
            blank(start + 1, i - 1 if end >= 0 else n)
            if depth:
                blank(start, i)
        elif c in "\"'":
            i += 1
            while i < n and text[i] not in (c, "\n"):
                i += 2 if text[i] == "\\" else 1
            i += 1
            literals.append((start + 1, i - 1))
            if depth:
                blank(start, i)
        else:
            depth = depth + 1 if c == "{" else max(depth - 1, 0) if c == "}" else depth
            if depth or c == "}":
                blank(i, i + 1)
            i += 1
    tokens = out.copy()
    for a, b in literals:
        blank(a, b, tokens)
    return "".join(out), "".join(tokens)
# Tokens in the daemon environment never reach git, gh or the checks: remote calls authenticate through the host's
# own credential store (gh auth login, a git credential helper, an SSH agent) or a trusted wrapper in
# gh_command / git_command, outside this process.
TOKEN_ENV = ("GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN")
_SEMVER = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
_MAX_MAIN_MOVES = 3
_TAIL = 4000
# GitHub rejects a longer PR body; the Outbox message always has every follow-up in full.
_MAX_BODY = 65_536
# A follow-up that does not fit is cut, unless so little would be left that it says nothing.
_MIN_CUT = 80
# The rest of a full body gives way until the follow-ups have this much room; what is cut first, and down to what.
_MIN_FOLLOWUPS = 2_000
_SHRINKABLE = (("evidence", 500), ("summary", 1_000), ("review", 1_000), ("rationale", 500))
# No CI result for this long while the base has moved past the PR: GitHub may never run CI for it.
_EMPTY_CHECKS_GRACE = 300.0
# How often a running repository check looks whether the delivery was stopped.
_CHECK_POLL_SECONDS = 1.0
CIResult = Literal["passed", "stale"]
MergeStep = Literal["merged", "moved", "held"]
_RUN_ID = re.compile(r"/actions/runs/([0-9]+)")
# gh run view --log-failed prefixes each line with the job, the step and a timestamp.
_LOG_PREFIX = re.compile(r"^[^\t\n]*\t[^\t\n]*\t[0-9TZ:.-]+ ?", re.M)
_FAILED_TEST = re.compile(r"^(?:FAILED|ERROR) (\S+)", re.M)
_NO_RERUN = re.compile(r"HTTP 403\b|admin rights|not accessible|permission", re.I)
_MAX_TESTS = 20
COMMENT_PLACEHOLDERS = ("{head_sha}", "{pr_url}", "{pr_number}", "{version}")
# Waits before each retry of a PR comment after a transient remote error (_REMOTE_TRANSIENT). Kept short and inside
# the delivery: the comment never changes the delivery's result, so it does not use the delivery's 1/5/15 min retry.
_COMMENT_RETRY_SECONDS = (10.0, 30.0, 90.0)


def bump_version(version: str, bump: Bump) -> str:
    m = _SEMVER.fullmatch(version.strip())
    if m is None:
        raise ValueError(f"version {version!r} is not MAJOR.MINOR.PATCH")
    major, minor, patch = (int(x) for x in m.groups())
    if bump == "major":
        return f"{major + 1}.0.0"
    if bump == "minor":
        return f"{major}.{minor + 1}.0"
    if bump == "patch":
        return f"{major}.{minor}.{patch + 1}"
    return f"{major}.{minor}.{patch}"


@dataclass(frozen=True, slots=True)
class DeliveryConfig:
    repo: str = ""
    # Two separate grants: pushing the task branch and opening its PR, and merging that PR.
    open_pr: bool = False
    auto_merge: bool = False
    base_branch: str = "main"
    remote: str = "origin"
    version_file: str = ""
    checks: tuple[tuple[str, ...], ...] = ()
    check_timeout_seconds: float = 1800.0
    require_review: bool = True
    require_ci: bool = True
    ci_timeout_seconds: float = 1800.0
    ci_poll_seconds: float = 30.0
    merge_method: MergeMethod = "squash"
    git_command: str = "git"
    gh_command: str = "gh"
    # Release the resumable SDE terminal after verified PR delivery or a verified no-change result.
    close_terminal: bool = True
    # Merge conflicts with the base and failing checks go back to the developer this many times per delivery.
    max_handbacks: int = 2
    # After a merge, delete the source branch on the remote and, when the worktree is reclaimed, locally.
    delete_branch: bool = True
    # How a PR for a task from a GitHub Issue names that issue: closes it on merge, only refers to it, or neither.
    issue_link: IssueLink = "refs"
    # Who calls open_pr, wait_ci and merge; "" leaves it to the sde role (role.toml delivery).
    driver: Driver | Literal[""] = ""


_DELIVERY_KEYS = frozenset(f.name for f in dataclasses.fields(DeliveryConfig)) - {"repo"}
# Keys that are gone, and what replaced them.
_REMOVED = {
    "version_pattern": "version_pattern: the version line is Python __version__ = \"X.Y.Z\" or Go Version = \"X.Y.Z\"",
    "title_template": "title_template: the PR title is the task title",
}


def _flag(where: str, raw: Mapping[str, Any], key: str, default: bool) -> bool:
    value = raw.get(key, default)
    if not isinstance(value, bool):
        raise ValueError(f"{where}: {key} must be true or false")
    return value


def _text(where: str, raw: Mapping[str, Any], key: str, default: str) -> str:
    value = raw.get(key, default)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{where}: {key} must be a non-empty string")
    return value.strip()


def _seconds(where: str, raw: Mapping[str, Any], key: str, default: float) -> float:
    value = raw.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not value > 0 or value == float("inf"):
        raise ValueError(f"{where}: {key} must be a positive number of seconds")
    return float(value)


def _count(where: str, raw: Mapping[str, Any], key: str, default: int) -> int:
    value = raw.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{where}: {key} must be a non-negative integer")
    return value


def parse_delivery(where: str, raw: object, *, repo: str) -> DeliveryConfig:
    if not isinstance(raw, dict):
        raise ValueError(f"{where} must be a table")
    item = cast(dict[str, Any], raw)
    unknown = sorted(set(item) - _DELIVERY_KEYS)
    if unknown:
        moved = "; ".join(_REMOVED[k] for k in unknown if k in _REMOVED)
        raise ValueError(f"{where}: unknown key(s) {', '.join(unknown)}" + (f" ({moved})" if moved else ""))
    d = DeliveryConfig()
    open_pr = _flag(where, item, "open_pr", d.open_pr)
    auto_merge = _flag(where, item, "auto_merge", d.auto_merge)
    if auto_merge and not open_pr:
        raise ValueError(f"{where}: auto_merge needs open_pr = true")
    version_file = str(item.get("version_file", "")).strip()
    if version_file:
        version_file = check_version_file(where, version_file)
    checks_raw = item.get("checks", [])
    if not isinstance(checks_raw, list):
        raise ValueError(f"{where}: checks must be a list of commands, each a list of strings")
    checks: list[tuple[str, ...]] = []
    for cmd in cast(list[object], checks_raw):
        argv = cast(list[object], cmd) if isinstance(cmd, list) else None
        if not argv or not all(isinstance(a, str) and a for a in argv):
            raise ValueError(f"{where}: checks must be a list of commands, each a non-empty list of strings")
        checks.append(tuple(str(a) for a in argv))
    method = item.get("merge_method", d.merge_method)
    if method not in MERGE_METHODS:
        raise ValueError(f"{where}: merge_method must be one of {', '.join(MERGE_METHODS)}")
    issue_link = item.get("issue_link", d.issue_link)
    if not isinstance(issue_link, str) or issue_link not in ISSUE_LINKS:
        raise ValueError(f"{where}: issue_link must be one of {', '.join(ISSUE_LINKS)}, got {issue_link!r}")
    driver = item.get("driver", d.driver)
    if driver != d.driver and driver not in DRIVERS:
        raise ValueError(f"{where}: driver must be one of {', '.join(DRIVERS)}, got {driver!r}")
    return DeliveryConfig(
        repo=repo,
        open_pr=open_pr,
        auto_merge=auto_merge,
        base_branch=_text(where, item, "base_branch", d.base_branch),
        remote=_text(where, item, "remote", d.remote),
        version_file=version_file,
        checks=tuple(checks),
        check_timeout_seconds=_seconds(where, item, "check_timeout_seconds", d.check_timeout_seconds),
        require_review=_flag(where, item, "require_review", d.require_review),
        require_ci=_flag(where, item, "require_ci", d.require_ci),
        ci_timeout_seconds=_seconds(where, item, "ci_timeout_seconds", d.ci_timeout_seconds),
        ci_poll_seconds=_seconds(where, item, "ci_poll_seconds", d.ci_poll_seconds),
        merge_method=method,
        git_command=_text(where, item, "git_command", d.git_command),
        gh_command=_text(where, item, "gh_command", d.gh_command),
        close_terminal=_flag(where, item, "close_terminal", d.close_terminal),
        max_handbacks=_count(where, item, "max_handbacks", d.max_handbacks),
        delete_branch=_flag(where, item, "delete_branch", d.delete_branch),
        issue_link=issue_link,
        driver=driver,
    )


# What a runner node keeps from its own [projects.<p>.delivery]: the remote of its checkout and the programs it runs.
# The rest of a project's delivery is the control host's: it travels with every Run (autonomous_envelope.delivery).
NODE_DELIVERY_KEYS = ("remote", "git_command", "gh_command")


def delivery_settings(config: DeliveryConfig) -> dict[str, Any]:
    out = {f.name: getattr(config, f.name) for f in dataclasses.fields(config) if f.name not in NODE_DELIVERY_KEYS}
    out["checks"] = [list(argv) for argv in config.checks]
    return out


def node_delivery(where: str, settings: Mapping[str, Any], local: DeliveryConfig | None) -> DeliveryConfig:
    # The host's settings with this node's NODE_DELIVERY_KEYS; validated like the host's table, so a key this node does
    # not know (a newer host) refuses the Run instead of being dropped.
    item = {k: v for k, v in settings.items() if k != "repo"}
    if moved := sorted(set(item) & set(NODE_DELIVERY_KEYS)):
        raise ValueError(f"{where} sends {', '.join(moved)}, which each node sets for itself")
    base = local or DeliveryConfig()
    item.update({k: getattr(base, k) for k in NODE_DELIVERY_KEYS})
    repo = settings.get("repo", "")
    if not isinstance(repo, str):
        raise ValueError(f"{where}: repo must be a string")
    return parse_delivery(where, item, repo=repo)


def policy_keys_set(local: DeliveryConfig) -> list[str]:
    # Policy keys a node's own table sets that the host's settings replace (logged at node start).
    d = DeliveryConfig(repo=local.repo)
    return [f.name for f in dataclasses.fields(local)
            if f.name not in (*NODE_DELIVERY_KEYS, "repo") and getattr(local, f.name) != getattr(d, f.name)]


def _issue_number(raw: object) -> int | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if raw > 0 else None
    if isinstance(raw, str) and raw.strip().isdigit():
        number = int(raw.strip())
        return number if number > 0 else None
    return None


def _key_issue(correlation_key: str | None) -> str:
    m = _ISSUE_KEY.fullmatch(correlation_key or "")
    return f"{m.group('repo')}#{m.group('number')}" if m else ""


def _event_issue(evt: Event) -> str:
    from_key = _key_issue(evt.correlation_key)
    if evt.source not in _ISSUE_SOURCES:
        return from_key
    issue = evt.payload.get("issue")
    number = _issue_number(cast(dict[str, Any], issue).get("number")) if isinstance(issue, dict) else None
    repo_obj = evt.payload.get("repository")
    repo = cast(dict[str, Any], repo_obj).get("full_name") if isinstance(repo_obj, dict) else None
    if number is None:
        return ""
    if not isinstance(repo, str):
        return f"{from_key.split('#', 1)[0]}#{number}" if from_key else ""
    ref = f"{repo}#{number}"
    return ref if _ISSUE_REF.fullmatch(ref) else ""


def _about_pull_request(evt: Event) -> bool:
    # GitHub sends issues / issue_comment events for pull requests too (issue.pull_request is set), and Switchboard
    # marks relayed PR events in its metadata; all of them carry the PR's number in the github:<repo>#<n> key.
    if evt.source.startswith("github:pull_request"):
        return True
    issue = evt.payload.get("issue")
    if isinstance(issue, dict) and "pull_request" in issue:
        return True
    meta = evt.payload.get("metadata")
    if isinstance(meta, dict):
        info = cast(dict[str, Any], meta)
        event = info.get("github_event")
        return info.get("work_kind") == "pull_request" or (isinstance(event, str)
                                                            and event.startswith("pull_request"))
    return False


def source_issue(events: Sequence[Event], correlation_key: str | None = None) -> str:
    # The GitHub Issue a task came from, as "owner/repo#n", or "" when the task did not come from one. A task
    # started by events about a pull request names no issue, and its key is not read as one.
    if any(_about_pull_request(e) for e in events):
        return ""
    for evt in events:
        ref = _event_issue(evt)
        if ref:
            return ref
    return _key_issue(correlation_key)


@dataclass(frozen=True, slots=True)
class DeliveryRequest:
    work_key: str
    workdir: Path
    title: str
    summary: str
    test_evidence: str
    change_kind: str
    rationale: str
    # pass | off | pending, as the SDE delivered it
    review: str
    review_detail: str = ""
    # "owner/repo#n" of the GitHub Issue the task came from (source_issue); "" for any other source.
    issue: str = ""
    # Review notes that did not block, listed in the PR body.
    followups: tuple[str, ...] = ()
    # The developer's comment for the PR, posted once per pushed head; may use COMMENT_PLACEHOLDERS.
    pr_comment: str = ""
    inbox_id: str = ""
    session_id: str = ""
    resume_wait: bool = False


def _strs() -> list[str]:
    return []


def _checks() -> list[dict[str, Any]]:
    return []


def _detail() -> dict[str, Any]:
    return {}


@dataclass(slots=True)
class DeliveryRecord:
    state: DeliveryState = "local"
    branch: str = ""
    change_kind: str = ""
    bump: str = ""
    base_sha: str = ""
    base_version: str = ""
    version: str = ""
    head_sha: str = ""
    checked_sha: str = ""
    checks: list[dict[str, Any]] = field(default_factory=_checks)
    pushed_sha: str = ""
    # The head GitHub reports for the PR, confirmed equal to pushed_sha after the PR step.
    verified_sha: str = ""
    pr_number: int = 0
    pr_url: str = ""
    wait_repo: str = ""
    wait_inbox: str = ""
    wait_session: str = ""
    wait_id: str = ""
    base_moves: int = 0
    review_decision: str = ""
    ci: str = ""
    # When the wait for CI on ci_head began (epoch seconds), so a wait resumed after a restart keeps its deadline.
    ci_head: str = ""
    ci_since: float = 0.0
    # The head whose CI passed; merge refuses any other head.
    ci_passed_sha: str = ""
    # The one re-run of failed CI jobs a head gets: which head, the failed links it replaced, and what happened.
    ci_rerun_head: str = ""
    ci_rerun_links: list[str] = field(default_factory=_strs)
    ci_rerun_runs: list[str] = field(default_factory=_strs)
    # A remote error stopped the re-run of ci_rerun_head: it is not used up and runs again on the next attempt.
    ci_rerun_retry: bool = False
    ci_rerun: str = ""
    merge_sha: str = ""
    attempts: int = 0
    # Per attempt: final outcomes that a retry cannot change (not authorized, review not passed, CI failed).
    notes: list[str] = field(default_factory=_strs)
    # Per attempt: why an authorized merge stopped at the review or CI gate, as said in notes.
    merge_hold: MergeHold = ""
    merge_hold_detail: str = ""
    # Recoverable: approving a retry runs the step again from the recorded state.
    problem: str = ""
    problem_summary: str = ""
    transient: bool = False
    # The permission tool that deferred to a person in this attempt.
    approval: str = ""
    # Who that tool goes to first ("steward" or "person"), from the permission table.
    approval_ask: str = ""
    # Set with problem when the developer can fix it (a base merge conflict, failing checks): what went wrong.
    handback: dict[str, Any] = field(default_factory=_detail)
    history: list[str] = field(default_factory=_strs)
    # Where the developer conversation can be resumed, recorded before its terminal closes.
    session_id: str = ""
    native_session_id: str = ""
    terminal: str = ""
    # The developer's PR comment: the head it was posted for (never twice for one head), its URL, and what
    # happened in this attempt.
    comment_head: str = ""
    comment_url: str = ""
    comment: str = ""
    # state abandoned: why, by whom, when, and the worktree HEAD then; the reclaim keeps that HEAD in a local ref.
    abandon_reason: str = ""
    abandon_by: str = ""
    abandon_at: str = ""
    abandon_head: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {f.name: getattr(self, f.name) for f in dataclasses.fields(self)}

    @staticmethod
    def from_dict(raw: Mapping[str, Any] | None) -> DeliveryRecord:
        if not raw:
            return DeliveryRecord()
        known = {f.name for f in dataclasses.fields(DeliveryRecord)}
        try:
            return DeliveryRecord(**{k: v for k, v in raw.items() if k in known})
        except TypeError:
            return DeliveryRecord()

    def version_line(self) -> str:
        source = f" for {self.change_kind}" if self.change_kind else ""
        if not self.bump:
            return "not decided"
        if not self.version:
            return f"{self.bump}{source} (not applied: no version_file configured)"
        if self.version == self.base_version:
            return f"unchanged {self.version} ({self.bump}{source})"
        return f"{self.base_version} -> {self.version} ({self.bump}{source})"

    def render(self) -> list[str]:
        label = {"local": "local commits only (no PR)", "pr_open": "PR created", "merged": "merged",
                 "abandoned": "abandoned (nothing pushed)"}[self.state]
        lines = [f"Delivery: {self.state} - {label}"]
        if self.state == "abandoned":
            lines.append(f"Abandoned by {self.abandon_by} at {self.abandon_at}: {self.abandon_reason} "
                         f"(HEAD {self.abandon_head[:12] or 'unknown'})")
        if self.pr_url:
            lines.append(f"PR: {self.pr_url}")
        lines.append(f"Version: {self.version_line()}")
        if self.base_sha:
            lines.append(f"Base: {self.base_sha[:12]}")
        if self.checks:
            lines.append("Checks: " + "; ".join(
                f"`{c['command']}` " + ("passed" if c["exit_code"] == 0 else f"failed (exit {c['exit_code']})")
                for c in self.checks
            ))
        if self.ci:
            lines.append(f"CI: {self.ci}")
        if self.merge_sha:
            lines.append(f"Merge commit: {self.merge_sha}")
        if self.comment:
            lines.append(f"PR comment: {self.comment}")
        lines += [f"Note: {n}" for n in self.notes]
        lines += [f"History: {h}" for h in self.history[-5:]]
        if self.problem:
            lines.append(f"Problem: {self.problem}")
        return lines


class DeliveryWaiting(Exception):
    def __init__(self, request_id: str, remaining: float, reason: str) -> None:
        super().__init__(reason)
        self.request_id = request_id
        self.remaining = remaining


class DeliveryInterrupted(Exception):
    pass


class DeliveryDetached(Exception):
    # The process is stopping and the delivery stopped at a checkpoint; the record holds everything a later
    # delivery of the same task needs to continue from there.
    pass


class _Problem(Exception):
    def __init__(self, detail: str, summary: str) -> None:
        super().__init__(detail)
        self.summary = summary


class _TransientRemoteError(_Problem):
    pass


_DISCONNECT = (r"\b(?:unexpected EOF|connection (?:was )?closed|broken pipe)\b|"
               r"\bSSL_connect: SSL_ERROR_SYSCALL in connection to\b|"
               r"""(?:https?://[^\s"']+["']?|\bHTTP request(?: failed)?): EOF[ \t\r]*$""")
_REMOTE_TRANSIENT = re.compile(
    rf"{_DISCONNECT}|"
    r"could not resolve (?:host(?:name)?|proxy)|temporary failure in name resolution|no such host|"
    r"name or service not known|nodename nor servname provided|connection (?:timed out|timeout|reset)|"
    r"error connecting to (?:api\.)?github\.com|"
    r"^GraphQL: Something went wrong while executing your query on \d{4}-\d{2}-\d{2}T|"
    r"(?:i/o|tls handshake) timeout|operation timed out|timed out (?:while |after )?connect|"
    r"(?:http(?:/\d(?:\.\d)?)?|returned error:|status code[: ]+)\s*(?:429|5\d\d)\b|"
    r"(?:api |secondary )?rate limit exceeded|exceeded (?:a |the |your )?(?:secondary )?rate limit|"
    r"rate[- ]limited|too many requests", re.I | re.M,
)


def _operation(argv: Sequence[str]) -> str:
    if argv[1] == "run":
        return "重跑失败的 CI 检查"
    if argv[1] == "pr":
        return {"checks": "查询合并前的检查状态", "create": "创建 PR", "edit": "更新 PR", "list": "查询 PR",
                "view": "核对 PR 状态", "merge": "合并 PR", "comment": "在 PR 上发评论"}.get(argv[2], "访问 GitHub")
    return {"push": "推送任务分支", "fetch": "获取最新基线", "ls-remote": "核对远端分支"}.get(argv[1], "准备交付")


def _remote_problem(prefix: str, proc: subprocess.CompletedProcess[str]) -> _Problem:
    output = proc.stderr or proc.stdout
    error = _TransientRemoteError if _REMOTE_TRANSIENT.search(output) else _Problem
    if re.search(_DISCONNECT, output, re.I | re.M):
        why = "与远端的连接中断了"
    elif error is _TransientRemoteError:
        why = "远端服务暂时不可用"
    elif re.search(r"HTTP (?:401|403)\b|permission denied|authentication failed", output, re.I):
        why = "远端拒绝了访问，请核对账号权限"
    else:
        why = "远端返回了错误"
    return error(f"{prefix}: {_tail(output, 800)}", f"{_operation(proc.args)}时，{why}")


# gh's words for a merge GitHub could not build. "not mergeable" alone also covers review, draft and branch-policy
# refusals, so it counts as a conflict only when GitHub reports the PR CONFLICTING / DIRTY.
_CONFLICT_REFUSAL = re.compile(r"cannot be cleanly created", re.I)
_NOT_MERGEABLE = re.compile(r"\bnot mergeable\b", re.I)

_HANDBACK_SUMMARY = {"conflict": "合入最新基线时出现了冲突", "checks": "推送前的仓库检查未通过",
                     "ci": "合并前的 CI 检查未通过"}


class _Handback(_Problem):
    def __init__(self, message: str, detail: dict[str, Any]) -> None:
        super().__init__(message, _HANDBACK_SUMMARY[detail["kind"]])
        self.detail = detail


_LOCKS: dict[str, threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()


def remote_env(base: Mapping[str, str]) -> dict[str, str]:
    env = {k: v for k, v in base.items() if k not in TOKEN_ENV}
    env.update({"GIT_TERMINAL_PROMPT": "0", "GH_PROMPT_DISABLED": "1", "GH_NO_UPDATE_NOTIFIER": "1"})
    return env


def _followup_list(notes: Sequence[str], room: int) -> str:
    # One line each, at most `room` characters; "" when not even the notice of a cut list fits.
    # A zero-width space keeps a quoted decorator or number from pinging a person or closing an issue.
    lines = ["- " + re.sub(r"([@#])(?=\w)", "\\1\u200b", " ".join(note.split())) for note in notes]
    full = "\n".join(lines)
    if len(full) <= room:
        return full

    def ending(missing: int) -> str:
        return f"- 已截断，另有 {missing} 条未列；全文见 Hibernaut 完成消息"

    shown: list[str] = []
    left = room - len(ending(len(lines)))
    if left < 0:
        return ""
    for line in lines:
        if len(line) + 1 > left:
            if left > _MIN_CUT:
                shown.append(line[:left - 2] + "…")
            break
        shown.append(line)
        left -= len(line) + 1
    return "\n".join([*shown, ending(len(lines) - len(shown))])


def _kill_group(proc: subprocess.Popen[str]) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        proc.kill()


def _tail(text: str, limit: int = _TAIL) -> str:
    text = text.strip()
    return text if len(text) <= limit else "..." + text[-limit:]


def _runs(checks: Sequence[Mapping[str, Any]]) -> list[str]:
    # The GitHub Actions runs behind failed checks, from their links; checks of other CI systems name none.
    return sorted({m.group(1) for c in checks if (m := _RUN_ID.search(str(c.get("link") or "")))})


def _never() -> bool:
    return False


def merged_head(config: DeliveryConfig | None, store: SQLiteDeliveryStore, work_key: str) -> str | None:
    # The head this delivery saw GitHub merge: the evidence that lets a worktree reclaim delete the task's local
    # branch. None when branches are kept or nothing was merged.
    if config is None or not config.delete_branch:
        return None
    rec = DeliveryRecord.from_dict(store.get(work_key))
    return rec.pushed_sha if rec.state == "merged" and rec.pushed_sha else None


def abandoned_head(store: SQLiteDeliveryStore, work_key: str) -> str | None:
    # The worktree HEAD a person abandoned the delivery at: the only HEAD whose unpushed commits a reclaim may leave
    # behind in a local ref. None when the delivery is not abandoned or the HEAD was not known then.
    rec = DeliveryRecord.from_dict(store.get(work_key))
    return rec.abandon_head if rec.state == "abandoned" and rec.abandon_head else None


class PRDelivery:
    # Hibernaut's delivery step for a finished SDE task: merge the latest remote base into the task branch, set the
    # SemVer version from the reported change kind, run the configured checks, push without force, create or reuse
    # the PR and, only when separately authorized, merge it after review and CI. Every step is idempotent, so a
    # retry resumes from what is already true locally and remotely.
    def __init__(
        self,
        config: DeliveryConfig,
        store: SQLiteDeliveryStore,
        *,
        env: Mapping[str, str] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._config = config
        self._store = store
        self._env = remote_env(os.environ if env is None else env)
        self._sleep = sleep
        # Wall clock: a CI deadline outlives the process that started the wait.
        self._clock = clock

    @property
    def config(self) -> DeliveryConfig:
        return self._config

    def record(self, work_key: str) -> DeliveryRecord:
        return DeliveryRecord.from_dict(self._store.get(work_key))

    def continue_pr(self, work_key: str, *, branch: str, pr_url: str) -> None:
        # A task that moved here with its PR open starts its record with that PR, unless it has one already.
        rec = self.record(work_key)
        number = pr_url.rstrip("/").rsplit("/", 1)[-1]
        if rec.pr_number or not number.isdigit():
            return
        # Only the PR's identity: nothing has been pushed from here yet, so the state stays as it is.
        rec.branch, rec.pr_number, rec.pr_url = branch, int(number), pr_url
        rec.history.append(f"continues PR #{number} of {branch}")
        self._store.save(work_key, rec.to_dict())

    def open_pr_of(self, work_key: str) -> tuple[str, str] | None:
        # (branch, URL) of the PR this delivery goes on with: recorded, neither merged nor abandoned.
        rec = self.record(work_key)
        if rec.pr_number and rec.pr_url and rec.branch and rec.state not in ("merged", "abandoned"):
            return rec.branch, rec.pr_url
        return None

    def add_history(self, work_key: str, line: str) -> None:
        rec = self.record(work_key)
        rec.history.append(line)
        self._store.save(work_key, rec.to_dict())

    def record_session(self, work_key: str, *, session_id: str, native_session_id: str, terminal: str) -> None:
        rec = self.record(work_key)
        rec.session_id, rec.native_session_id, rec.terminal = session_id, native_session_id, terminal
        self._store.save(work_key, rec.to_dict())

    def unverified(self, rec: DeliveryRecord) -> list[str]:
        # What is still missing before the change counts as delivered to this project's target: an open PR whose
        # head GitHub reports at the pushed and checked commit, or the merge itself where merging is authorized.
        cfg = self._config
        if not cfg.open_pr:
            return ["this project delivers local commits, so there is no PR to confirm"]
        gaps: list[str] = []
        if rec.problem:
            gaps.append(f"delivery problem: {rec.problem}")
        if rec.state not in ("pr_open", "merged") or not rec.pr_url:
            gaps.append("no PR is recorded")
        elif cfg.auto_merge and rec.state != "merged":
            gaps.append("merging is authorized but the PR is not merged")
        if not rec.pushed_sha or rec.verified_sha != rec.pushed_sha:
            gaps.append("GitHub has not confirmed the PR head at the pushed commit")
        if cfg.checks and (rec.checked_sha != rec.pushed_sha or not rec.checks
                           or any(c.get("exit_code") != 0 for c in rec.checks)):
            gaps.append("the required checks have not passed on the pushed commit")
        return gaps

    def instructions(self, *, agent: bool = False) -> str:
        # agent: the developer session calls the delivery tools itself (driver "agent").
        cfg = self._config
        version = (
            f" and sets the version in {cfg.version_file} from your change_kind; do not edit the version yourself"
            if cfg.version_file else ""
        )
        if not cfg.open_pr:
            return ("## Delivery\nThis project delivers local commits: Hibernaut does not push the task branch or open "
                    "a pull request. Report change_kind and change_rationale for the whole change.")
        merge = ("merges it after the independent review and CI pass" if cfg.auto_merge
                 else "leaves merging to a person")
        if agent:
            merging = ("wait_ci waits for CI on the PR head and merge merges it" if cfg.auto_merge
                       else "this project leaves merging to a person, so you only open the PR")
            how = (
                f"## Delivery\nAfter you report done and the review passes, Hibernaut gives you a delivery turn with "
                f"the hibernaut_delivery tools: open_pr merges the latest {cfg.remote}/{cfg.base_branch} into this "
                f"branch{version}, runs the repository checks, pushes the branch and opens the pull request; "
                f"{merging}. Each tool holds its own gates (the passed review, CI on the current head, the "
                "permission table) and says what stopped it. Until then commit your work; never push, open or merge "
                "a pull request another way.\n"
            )
        else:
            how = (
                f"## Delivery\nAfter you report done (and the review passes), Hibernaut merges the latest "
                f"{cfg.remote}/{cfg.base_branch} into this branch{version}, runs the repository checks, pushes the "
                f"branch, opens the pull request and {merge}. Commit your work; do not push, open a pull request or "
                "merge.\n"
            )
        return (
            how +
            "When the task asks you to report back on the pull request (for example the new head and the result), "
            "put that comment in pr_comment instead of the summary: Hibernaut posts it on the pull request once "
            "for each pushed head, after pushing, with the delivery's gh account, replacing {head_sha}, {pr_url}, "
            "{pr_number} and {version} with the delivered values. Everyone who can see the pull request reads it, "
            "so leave out anything private (local paths, session IDs, internal notes, credentials). Leave "
            "pr_comment out otherwise."
        )

    def deliver(
        self,
        req: DeliveryRequest,
        *,
        permissions: PermissionPort,
        approved: frozenset[str] = frozenset(),
        is_interrupted: Callable[[], bool] = _never,
        should_detach: Callable[[], bool] = _never,
    ) -> DeliveryRecord:
        # Raises DeliveryDetached at a checkpoint once should_detach() is true; every step before it is recorded.
        rec = self.record(req.work_key)
        if rec.state == "abandoned":
            # A later task on this work_key delivers afresh; the abandonment stays in the history.
            rec = DeliveryRecord(history=rec.history)

        def stop() -> bool:
            if should_detach():
                raise DeliveryDetached("delivery stopped at a checkpoint: the process is stopping")
            return is_interrupted()

        rec.notes, rec.problem, rec.approval, rec.handback = [], "", "", {}
        rec.merge_hold, rec.merge_hold_detail = "", ""
        rec.problem_summary = ""
        rec.transient = False
        rec.comment = ""
        rec.attempts += 1
        if rec.state == "merged":
            rec.notes.append("already merged; nothing to do")
            self._store.save(req.work_key, rec.to_dict())
            return rec
        try:
            if self._publish(req, rec, permissions, approved, stop):
                self._post_comment(req, rec, should_detach)
            # _publish moves rec.state on; the narrowing from the early return above no longer holds.
            if cast(str, rec.state) == "merged":
                self._delete_remote_branch(req, rec)
            rec.wait_id = ""
        except _Problem as exc:
            rec.wait_id = ""
            rec.problem = str(exc)
            rec.problem_summary = exc.summary
            rec.transient = isinstance(exc, _TransientRemoteError)
            if isinstance(exc, _Handback):
                rec.handback = exc.detail
        finally:
            self._store.save(req.work_key, rec.to_dict())
        return rec

    def _publish(
        self, req: DeliveryRequest, rec: DeliveryRecord, permissions: PermissionPort, approved: frozenset[str],
        is_interrupted: Callable[[], bool],
    ) -> bool:
        # True once this attempt passed the open_pr gate; rec.state then says whether a PR is open or merged.
        cfg = self._config
        if not self.open_pr(req, rec, permissions=permissions, approved=approved, is_interrupted=is_interrupted):
            return False
        if rec.state != "pr_open":
            return True
        if not cfg.auto_merge:
            rec.notes.append("not merged: this project does not authorize merging (delivery.auto_merge = false)")
            return True
        self._merge(req, rec, permissions, approved, is_interrupted)
        return True

    # --- delivery tools: each step holds its own gates, so it is safe whoever calls it and in whatever order ---

    def open_pr(
        self, req: DeliveryRequest, rec: DeliveryRecord, *, permissions: PermissionPort,
        approved: frozenset[str] = frozenset(), is_interrupted: Callable[[], bool] = _never, exact: bool = False,
        vet: Callable[[str, str], str] | None = None,
    ) -> bool:
        # Merges the latest base in, sets the version, runs the checks, pushes without force, opens or reuses the PR
        # and confirms GitHub reports the pushed head. Gate: the permission table's tier for delivery.open_pr. False
        # when the gate stops it; rec says why. exact: push the commit the checks ran on, refusing when the branch
        # moved meanwhile (a developer session can commit while the checks run). vet(base_sha, commit): what it has
        # beyond the passed review, "" when nothing; anything stops the push.
        if req.change_kind not in BUMP_FOR_KIND:
            raise _Problem(f"unknown change kind {req.change_kind!r} (expected {', '.join(CHANGE_KINDS)})",
                           "准备交付时无法识别改动类型")
        rec.change_kind, rec.bump = req.change_kind, BUMP_FOR_KIND[req.change_kind]
        if not self._config.open_pr:
            rec.notes.append("not pushed: this project does not authorize opening pull requests "
                             "(delivery.open_pr = false)")
            return False
        if not self._gate(OPEN_PR_TOOL, req, rec, permissions, approved):
            return False
        if rec.pushed_sha and self._merged_elsewhere(req, rec):
            return True
        resuming = req.resume_wait and rec.wait_id and rec.wait_session == req.session_id
        if resuming:
            if self._git(req.workdir, "rev-parse", "HEAD").stdout.strip() != rec.head_sha:
                raise _Problem("worktree HEAD changed while waiting for the PR", "等待 PR 时工作区提交已变化")
        else:
            rec.wait_id, rec.base_moves = "", 0
            self._refuse_closed(req, rec)
            self._prepare(req, rec, is_interrupted)
            self._push(req, rec, is_interrupted, exact=exact, vet=vet)
            self._open_pr(req, rec)
        self._confirm(req, rec)
        return True

    def wait_ci(
        self, req: DeliveryRequest, rec: DeliveryRecord, *, is_interrupted: Callable[[], bool] = _never
    ) -> CIResult:
        # Waits for the CI of the PR's head: "passed" (recorded in ci_passed_sha, which merge requires) or "stale"
        # (the PR must be brought up to its base first). A failure goes back to the developer, a wait that needs a
        # GitHub event raises DeliveryWaiting, a timeout is a problem to approve.
        # A pass counts only for the head GitHub was confirmed to show (open_pr's last step).
        if not rec.head_sha or rec.verified_sha != rec.head_sha:
            rec.ci_passed_sha = ""
            raise _Problem(f"PR #{rec.pr_number} is not confirmed at {rec.head_sha[:12] or '(no head)'}; open_pr first",
                           "等待 CI 前，PR 的提交还没有核对")
        return self._ci(req, rec, is_interrupted)

    def _ci(self, req: DeliveryRequest, rec: DeliveryRecord, is_interrupted: Callable[[], bool]) -> CIResult:
        # wait_ci without its precondition, for the delivery's own loop, which confirms the head right before. A pass
        # counts only until the next wait: a later failure on the same head withdraws it.
        rec.ci_passed_sha = ""
        ci = self._wait_for_ci(req, rec, req.workdir, is_interrupted)
        if ci == "passed":
            rec.ci_passed_sha = rec.head_sha
        return ci

    def merge(
        self, req: DeliveryRequest, rec: DeliveryRecord, *, permissions: PermissionPort,
        approved: frozenset[str] = frozenset(),
    ) -> MergeStep:
        # Merges the PR at its recorded head. Gates, all checked here: a passing independent review (require_review),
        # the permission table's tier for delivery.merge, CI passed on this very head, and GitHub's own review
        # decision. "held": a gate stopped it (rec says which); "moved": the base moved or conflicts, so the PR must
        # be brought up to date (open_pr) and its CI waited for again.
        cfg, cwd = self._config, req.workdir
        if not cfg.auto_merge:
            self._hold(rec, "other", "this project does not authorize merging (delivery.auto_merge = false)")
            return "held"
        if not self._merge_gates(req, rec, permissions, approved):
            return "held"
        if not rec.head_sha or rec.ci_passed_sha != rec.head_sha or rec.verified_sha != rec.head_sha:
            self._hold(rec, "ci", f"merging needs CI passed on the PR head {rec.head_sha[:12] or '(none)'}")
            return "held"
        if rec.review_decision in ("REVIEW_REQUIRED", "CHANGES_REQUESTED"):
            if not rec.wait_id:
                # Nothing would wake a wait for GitHub's review: stop here instead of asking GitHub to merge.
                self._hold(rec, "other", f"PR #{rec.pr_number} review: {rec.review_decision}")
                return "held"
            remaining = self._deadline(req, rec) - self._clock()
            reason = f"PR #{rec.pr_number} review: {rec.review_decision}"
            if remaining <= 0:
                rec.ci_since = 0.0
                raise _Problem(reason, "等待合并时，GitHub 评审未在规定时间内通过")
            raise DeliveryWaiting(rec.wait_id, remaining, reason)
        with self._repo_lock(cwd):
            base_sha = self._fetch_base(cwd)
            if base_sha != rec.base_sha and bool(cfg.version_file) and self._version_at(cwd, base_sha) != rec.base_version:
                return "moved"
            method = f"--{cfg.merge_method}"
            merged = self._gh(cwd, "pr", "merge", str(rec.pr_number), method, "--match-head-commit",
                              rec.head_sha, check=False)
            refusal = merged.stderr or merged.stdout
            if merged.returncode != 0 and (_CONFLICT_REFUSAL.search(refusal) or (
                    _NOT_MERGEABLE.search(refusal) and self._conflicting(cwd, rec.pr_number))):
                # The base moved into a conflict after CI passed; GitHub's mergeability was not known yet.
                rec.history.append(f"PR #{rec.pr_number} could not be merged into {cfg.remote}/"
                                   f"{cfg.base_branch}; merging {cfg.remote}/{cfg.base_branch} again")
                return "moved"
            if merged.returncode != 0:
                raise _remote_problem("gh pr merge failed", merged)
            view = self._gh(cwd, "pr", "view", str(rec.pr_number), "--json", "state,mergeCommit")
            try:
                data = cast(dict[str, Any], json.loads(view.stdout))
            except (json.JSONDecodeError, TypeError):
                raise _Problem(f"gh pr view returned no JSON: {_tail(view.stdout, 300)}",
                               "核对 PR 时无法读取 GitHub 返回的状态") from None
            if data.get("state") != "MERGED":
                raise _Problem(f"PR #{rec.pr_number} is {data.get('state')} after merging",
                               "请求合并后，GitHub 尚未确认 PR 已合并")
            rec.state, rec.merge_sha = "merged", self._merge_oid(data)
            rec.verified_sha = rec.pushed_sha
            rec.history.append(f"PR #{rec.pr_number} merged as {rec.merge_sha[:12]}")
            return "merged"

    def run_tool(
        self,
        name: str,
        req: DeliveryRequest,
        *,
        permissions: PermissionPort,
        approved: frozenset[str] = frozenset(),
        is_interrupted: Callable[[], bool] = _never,
        should_detach: Callable[[], bool] = _never,
        vet: Callable[[str, str], str] | None = None,
    ) -> tuple[ToolStatus, DeliveryWaiting | None]:
        # One delivery tool called by the developer session (driver "agent"), with deliver()'s bookkeeping: the record
        # is loaded and saved around the call, a problem is recorded on it, and a wait comes back instead of blocking.
        # The gates are the tools' own; wait_ci also passes the merge gates first, as the code order asks for the
        # merge approval before waiting for CI.
        if name not in DELIVERY_TOOLS:
            raise ValueError(f"unknown delivery tool {name!r} (expected {', '.join(DELIVERY_TOOLS)})")
        rec = self.record(req.work_key)
        if rec.state == "abandoned":
            rec = DeliveryRecord(history=rec.history)

        def stop() -> bool:
            if should_detach():
                raise DeliveryDetached("delivery stopped at a checkpoint: the process is stopping")
            return is_interrupted()

        rec.notes, rec.problem, rec.approval, rec.handback = [], "", "", {}
        rec.merge_hold, rec.merge_hold_detail = "", ""
        rec.problem_summary, rec.transient = "", False
        status: ToolStatus = "done"
        already = rec.state == "merged"
        try:
            # A stop that came before the call holds even for a step (merge) that never looks at it.
            self._checkpoint(stop)
            if already:
                rec.notes.append("already merged; nothing to do")
                status = "merged"
            elif name == "open_pr":
                rec.comment = ""
                rec.attempts += 1
                if not self.open_pr(req, rec, permissions=permissions, approved=approved, is_interrupted=stop,
                                    exact=True, vet=vet):
                    status = "held"
                else:
                    self._post_comment(req, rec, should_detach)
                    status = "merged" if rec.state == "merged" else "done"
            elif name == "wait_ci":
                if not self._config.auto_merge:
                    self._hold(rec, "other", "this project does not authorize merging (delivery.auto_merge = false), "
                                             "so there is no CI to wait for")
                    status = "held"
                elif not self._merge_gates(req, rec, permissions, approved):
                    status = "held"
                elif self._ahead_of_pr(req, rec):
                    status = "moved"
                else:
                    if rec.state == "pr_open" and rec.head_sha and rec.verified_sha == rec.head_sha:
                        # GitHub must still show the head, and the wait be registered for this session.
                        self._confirm(req, rec)
                    status = self.wait_ci(req, rec, is_interrupted=stop)
            elif self._ahead_of_pr(req, rec):
                status = "moved"
            else:
                status = self.merge(req, rec, permissions=permissions, approved=approved)
            if status == "merged" and not already:
                self._delete_remote_branch(req, rec)
            if status in ("merged", "held"):
                # Nothing waits any more: a later PR event must not wake this session.
                rec.wait_id = ""
        except DeliveryWaiting as wait:
            return "waiting", wait
        except _Problem as exc:
            rec.wait_id = ""
            rec.problem, rec.problem_summary = str(exc), exc.summary
            rec.transient = isinstance(exc, _TransientRemoteError)
            if isinstance(exc, _Handback):
                rec.handback = exc.detail
            status = "problem"
        finally:
            self._store.save(req.work_key, rec.to_dict())
        return status, None

    def _local_head(self, req: DeliveryRequest) -> str:
        return self._git(req.workdir, "rev-parse", "HEAD").stdout.strip()

    def _ahead_of_pr(self, req: DeliveryRequest, rec: DeliveryRecord) -> bool:
        # The branch gained commits after the PR was pushed: CI and a merge of the PR would be for the older head.
        if rec.state != "pr_open" or not rec.head_sha:
            return False
        head = self._local_head(req)
        if head == rec.head_sha:
            return False
        rec.notes.append(f"the branch is at {head[:12]}, past the PR head {rec.head_sha[:12]}; open_pr publishes it")
        return True

    def outcome(self, rec: DeliveryRecord) -> DeliveryOutcome:
        # What the Outbox shows a person: an authorized merge that did not happen always names a reason.
        auto_merge = self._config.auto_merge
        pr_url = rec.pr_url if rec.state != "local" else ""
        if not (auto_merge and rec.state == "pr_open"):
            return DeliveryOutcome(state=rec.state, pr_url=pr_url, auto_merge=auto_merge)
        if rec.merge_hold:
            hold, detail = rec.merge_hold, rec.merge_hold_detail
        else:
            hold, detail = "other", rec.problem or "; ".join(rec.notes)
        return DeliveryOutcome(state=rec.state, pr_url=pr_url, auto_merge=True, hold=hold, hold_detail=detail)

    @staticmethod
    def _hold(rec: DeliveryRecord, hold: MergeHold, detail: str) -> None:
        rec.merge_hold, rec.merge_hold_detail = hold, detail
        rec.notes.append(f"not merged: {detail}")

    # --- permission ---

    def _gate(
        self, tool: str, req: DeliveryRequest, rec: DeliveryRecord, permissions: PermissionPort,
        approved: frozenset[str],
    ) -> bool:
        cfg = self._config
        decision = permissions.check(tool, {
            "repo": cfg.repo, "remote": cfg.remote, "base": cfg.base_branch, "work_key": req.work_key,
            "workdir": str(req.workdir), "branch": rec.branch, "pr": rec.pr_url, "review": req.review,
        })
        # An approval answers a wait, never a block: a gate tightened since then still holds.
        if decision.action == "allow" or (decision.action == "defer" and tool in approved):
            return True
        if decision.action == "defer":
            rec.approval, rec.approval_ask = tool, decision.ask
            rec.problem_summary = "合并 PR 需要你的授权" if tool == MERGE_TOOL else "推送分支并创建 PR 需要你的授权"
            rec.problem = f"{tool} needs approval: {decision.reason}"
            return False
        rec.notes.append(f"{tool} blocked: {decision.reason}")
        return False

    # --- commands ---

    def _run(self, argv: list[str], cwd: Path, *, timeout: float = 300.0) -> subprocess.CompletedProcess[str]:
        try:
            return subprocess.run(argv, cwd=cwd, env=self._env, capture_output=True, text=True, timeout=timeout,
                                  check=False)
        except FileNotFoundError:
            raise _Problem(f"{argv[0]} is not installed or not on PATH",
                           f"{_operation(argv)}所需的工具未安装或找不到") from None
        except subprocess.TimeoutExpired:
            remote = argv[0] == self._config.gh_command or argv[1] in ("fetch", "ls-remote", "push")
            error = _TransientRemoteError if remote else _Problem
            raise error(f"`{shlex.join(argv[:3])} ...` timed out after {timeout:g}s",
                        f"{_operation(argv)}超时了") from None

    def _git(self, cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        proc = self._run([self._config.git_command, *args], cwd)
        if check and proc.returncode != 0:
            if args[0] in ("fetch", "ls-remote"):
                raise _remote_problem(f"git {args[0]} failed", proc)
            raise _Problem(f"git {args[0]} failed: {_tail(proc.stderr or proc.stdout, 800)}",
                           "准备交付时，本地 Git 操作失败了")
        return proc

    def _gh(self, cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        repo = ("-R", self._config.repo) if self._config.repo else ()
        proc = self._run([self._config.gh_command, *args, *repo], cwd)
        if check and proc.returncode != 0:
            raise _remote_problem(f"gh {' '.join(args[:2])} failed", proc)
        return proc

    @contextmanager
    def _repo_lock(self, cwd: Path) -> Generator[None]:
        # Fetching, merging the base and merging the PR are serialized per repository in this process, so two task
        # worktrees never update the shared remote-tracking ref or read the base version at the same time.
        common = self._git(cwd, "rev-parse", "--git-common-dir").stdout.strip()
        key = str((cwd / common).resolve())
        with _LOCKS_GUARD:
            lock = _LOCKS.setdefault(key, threading.Lock())
        with lock:
            yield

    @staticmethod
    def _checkpoint(is_interrupted: Callable[[], bool]) -> None:
        if is_interrupted():
            raise DeliveryInterrupted("delivery interrupted by a new event")

    # --- prepare: base, version, checks ---

    def _base_ref(self) -> str:
        return f"refs/remotes/{self._config.remote}/{self._config.base_branch}"

    def _fetch_base(self, cwd: Path) -> str:
        cfg = self._config
        self._git(cwd, "fetch", "--quiet", cfg.remote, f"+refs/heads/{cfg.base_branch}:{self._base_ref()}")
        return self._git(cwd, "rev-parse", "--verify", f"{self._base_ref()}^{{commit}}").stdout.strip()

    @property
    def base_ref(self) -> str:
        return self._base_ref()

    def same_but_version(self, before: str, after: str) -> bool:
        # Whether a version file's two texts differ in the version alone, as the delivery step leaves it.
        def rest(text: str) -> tuple[str, str] | None:
            found = version_declarations(text, self._config.version_file)
            return (text[:found[0].start("version")], text[found[0].end("version"):]) if len(found) == 1 else None

        return rest(before) is not None and rest(before) == rest(after)

    def base_tip(self, workdir: Path) -> str:
        # The base branch as the remote has it now; "" when it cannot be fetched.
        try:
            with self._repo_lock(workdir):
                return self._fetch_base(workdir)
        except _Problem:
            return ""

    def _prepare(self, req: DeliveryRequest, rec: DeliveryRecord, is_interrupted: Callable[[], bool]) -> None:
        cfg, cwd = self._config, req.workdir
        self._checkpoint(is_interrupted)
        dirty = self._git(cwd, "status", "--porcelain", "--untracked-files=all").stdout
        if dirty.strip():
            raise _Problem("the worktree has uncommitted changes; commit or remove them, then approve to retry:\n"
                           + _tail(dirty, 1500),
                           "推送前发现工作区还有未提交的改动")
        head_ref = self._git(cwd, "symbolic-ref", "--quiet", "--short", "HEAD", check=False)
        branch = head_ref.stdout.strip()
        if head_ref.returncode != 0 or not branch:
            raise _Problem("the worktree is on a detached HEAD; check out the task branch, then approve to retry",
                           "准备推送时发现工作区没有切到任务分支")
        if branch == cfg.base_branch:
            raise _Problem(f"the worktree is on {cfg.base_branch}; delivery needs a task branch",
                           "准备推送时发现工作区还在基线分支")
        rec.branch = branch
        with self._repo_lock(cwd):
            base_sha = self._fetch_base(cwd)
            merged = self._git(cwd, "merge-base", "--is-ancestor", base_sha, "HEAD", check=False).returncode == 0
            if not merged:
                self._integrate(cwd, branch, base_sha)
            self._apply_version(req, rec, base_sha)
            rec.base_sha = base_sha
        rec.head_sha = self._git(cwd, "rev-parse", "HEAD").stdout.strip()
        self._run_checks(rec, cwd, is_interrupted, f"{cfg.remote}/{cfg.base_branch}")

    def _integrate(self, cwd: Path, branch: str, base_sha: str) -> None:
        cfg = self._config
        ref = self._base_ref()
        label = f"{cfg.remote}/{cfg.base_branch}"
        proc = self._git(cwd, "merge", "--no-ff", "--no-edit", "-m", f"Merge {label} into {branch}", ref, check=False)
        if proc.returncode == 0:
            return
        listed = self._git(cwd, "diff", "--name-only", "--diff-filter=U", "-z", check=False).stdout
        conflicted = [p for p in listed.split("\0") if p]
        if conflicted == [cfg.version_file] and self._resolve_version_conflict(cwd):
            return
        # HEAD is still the task branch's tip while the merge is in progress.
        commits = self._git(cwd, "log", "--oneline", "--no-merges", "-n", "20", f"HEAD..{base_sha}", "--",
                            *conflicted, check=False).stdout.strip() if conflicted else ""
        self._git(cwd, "merge", "--abort", check=False)
        raise _Handback(
            f"merging {label} into {branch} conflicts in {', '.join(conflicted) or '(unknown files)'}; "
            "resolve it on the task branch, then approve to retry",
            {"kind": "conflict", "base": label, "base_sha": base_sha, "branch": branch, "files": conflicted,
             "commits": commits},
        )

    def _version_path(self, cwd: Path) -> Path:
        # The task's worktree is the agent's to shape: a version file that is a link, or leads out of the worktree,
        # would have the bump write somewhere else.
        vf = self._config.version_file
        path = cwd / vf
        if path.is_symlink() or not path.resolve().is_relative_to(cwd.resolve()):
            raise _Problem(f"{vf} in the worktree is a link or lies outside it; the version is not set through it",
                           "设置交付版本时版本文件不是工作区里的普通文件")
        return path

    def _write_version_file(self, cwd: Path, text: str) -> None:
        # A new file renamed over the old one: a hard link to the old one, elsewhere, keeps its content.
        path = self._version_path(cwd)
        fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(text)
            os.chmod(tmp, path.stat().st_mode & 0o7777)
            os.replace(tmp, path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise

    def _resolve_version_conflict(self, cwd: Path) -> bool:
        # Only the version line conflicts (another PR set it first): keep the base's side of the conflicting hunks
        # and every other edit; the bump below is recomputed from the base's version.
        vf = self._config.version_file
        stages: list[str] = []
        with tempfile.TemporaryDirectory() as tmp:
            for n in (2, 1, 3):
                shown = self._git(cwd, "show", f":{n}:{vf}", check=False)
                if shown.returncode != 0:
                    return False
                path = Path(tmp) / f"stage{n}"
                path.write_text(shown.stdout, encoding="utf-8")
                stages.append(str(path))
            merged = self._git(cwd, "merge-file", "-p", "--theirs", *stages, check=False)
            if merged.returncode != 0:
                return False
        self._write_version_file(cwd, merged.stdout)
        self._git(cwd, "add", "--", vf)
        self._git(cwd, "commit", "--no-edit", "--quiet")
        return True

    def _read_version(self, text: str, where: str) -> tuple[str, re.Match[str]]:
        found = version_declarations(text, self._config.version_file)
        if len(found) > 1:
            raise _Problem(f"more than one version line in {where}: {', '.join(m.group('quoted') for m in found)}",
                           "设置交付版本时发现不止一个版本号")
        m = found[0] if found else None
        if m is None:
            raise _Problem(f"no version line (__version__ = \"X.Y.Z\" or Version = \"X.Y.Z\") in {where}",
                           "设置交付版本时找不到匹配的版本号")
        version = m.group("version")
        if _SEMVER.fullmatch(version) is None:
            raise _Problem(f"version {version!r} in {where} is not MAJOR.MINOR.PATCH",
                           "设置交付版本时发现版本号格式有误")
        return version, m

    def _version_at(self, cwd: Path, sha: str) -> str:
        cfg = self._config
        shown = self._git(cwd, "show", f"{sha}:{cfg.version_file}", check=False)
        if shown.returncode != 0:
            raise _Problem(f"{cfg.version_file} is missing on {cfg.remote}/{cfg.base_branch} ({sha[:12]})",
                           "设置交付版本时找不到基线的版本文件")
        return self._read_version(shown.stdout, f"{cfg.version_file} on {cfg.remote}/{cfg.base_branch}")[0]

    def _apply_version(self, req: DeliveryRequest, rec: DeliveryRecord, base_sha: str) -> None:
        cfg, cwd = self._config, req.workdir
        if not cfg.version_file:
            rec.base_version = rec.version = ""
            return
        bump = BUMP_FOR_KIND[req.change_kind]
        base_version = self._version_at(cwd, base_sha)
        target = bump_version(base_version, bump)
        path = self._version_path(cwd)
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise _Problem(f"cannot read {cfg.version_file} in the worktree ({exc.strerror})",
                           "设置交付版本时无法读取工作区的版本文件") from None
        current, m = self._read_version(text, f"{cfg.version_file} on {rec.branch}")
        if current != target:
            self._write_version_file(cwd, text[: m.start("version")] + target + text[m.end("version"):])
            self._git(cwd, "add", "--", cfg.version_file)
            self._git(cwd, "commit", "--quiet", "-m",
                      f"Set version {target} ({bump} for {req.change_kind}, from {base_version})")
        if rec.version and rec.version != target:
            rec.history.append(f"version recomputed from {base_version} on {cfg.remote}/{cfg.base_branch}: "
                               f"{rec.version} -> {target}")
        rec.base_version, rec.version = base_version, target

    def _run_checks(self, rec: DeliveryRecord, cwd: Path, is_interrupted: Callable[[], bool], label: str) -> None:
        cfg = self._config
        if rec.checked_sha == rec.head_sha and rec.checks and all(c["exit_code"] == 0 for c in rec.checks):
            return
        results: list[dict[str, Any]] = []
        for argv in cfg.checks:
            self._checkpoint(is_interrupted)
            try:
                code, output = self._check(list(argv), cwd, is_interrupted)
            except FileNotFoundError:
                code, output = 127, f"{argv[0]}: command not found"
            results.append({"command": shlex.join(argv), "exit_code": code, "output": _tail(output)})
        # A stop that came while the last check ran ends the delivery here, not after a push.
        self._checkpoint(is_interrupted)
        rec.checks, rec.checked_sha = results, rec.head_sha
        failed = [r for r in results if r["exit_code"] != 0]
        if failed:
            detail = "\n".join(f"$ {r['command']} (exit {r['exit_code']})\n{_tail(r['output'], 1500)}" for r in failed)
            message = f"repository checks failed on {rec.head_sha[:12]}; nothing was pushed:\n{detail}"
            if all(r["exit_code"] == 127 for r in failed):
                # A missing check command is the host's to fix, not the developer's.
                raise _Problem(message, "推送前的仓库检查因找不到命令而失败")
            raise _Handback(message, {"kind": "checks", "base": label, "base_sha": rec.base_sha,
                                      "branch": rec.branch, "head": rec.head_sha, "failed": detail})

    def _check(self, argv: list[str], cwd: Path, is_interrupted: Callable[[], bool]) -> tuple[int, str]:
        # A check is stopped as soon as the delivery is (a new event, the Run's time limit), not after it finishes:
        # a full test run can take many minutes. Its own process group, so test workers it started go with it.
        limit = self._config.check_timeout_seconds
        deadline = time.monotonic() + limit
        with subprocess.Popen(argv, cwd=cwd, env=self._env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, errors="replace", start_new_session=True) as proc:
            finished = False
            try:
                while True:
                    try:
                        out, err = proc.communicate(timeout=max(0.0, min(_CHECK_POLL_SECONDS,
                                                                        deadline - time.monotonic())))
                        finished = True
                        return proc.returncode, out + err
                    except subprocess.TimeoutExpired:
                        self._checkpoint(is_interrupted)
                        if time.monotonic() >= deadline:
                            return 124, f"timed out after {limit:g}s"
            finally:
                if not finished:
                    _kill_group(proc)

    # --- push and PR ---

    def _push(
        self, req: DeliveryRequest, rec: DeliveryRecord, is_interrupted: Callable[[], bool] = _never, *,
        exact: bool = False, vet: Callable[[str, str], str] | None = None,
    ) -> None:
        cfg, cwd = self._config, req.workdir
        if exact and self._local_head(req) != rec.head_sha:
            raise _Problem(f"the branch moved from {rec.head_sha[:12]} while the checks ran; nothing was pushed",
                           "检查运行期间分支有了新提交，未推送")
        unseen = vet(rec.base_sha, rec.head_sha) if vet is not None else ""
        if unseen:
            raise _Problem(f"the branch has changes the passed review has not seen ({unseen}); nothing was pushed",
                           "分支上有评审没看过的改动，未推送")
        listed = self._git(cwd, "ls-remote", cfg.remote, f"refs/heads/{rec.branch}").stdout.split()
        # The last moment a stop can still keep the branch off the remote, or a PR from being opened for it.
        self._checkpoint(is_interrupted)
        if (listed[0] if listed else "") != rec.head_sha:
            # Never forced: a branch that gained commits elsewhere is reported instead of overwritten.
            source = rec.head_sha if exact else "HEAD"
            proc = self._git(cwd, "push", "--quiet", cfg.remote, f"{source}:refs/heads/{rec.branch}", check=False)
            if proc.returncode != 0:
                raise _remote_problem(f"push of {rec.branch} to {cfg.remote} was rejected", proc)
        rec.pushed_sha = rec.head_sha
        self._store.save(req.work_key, rec.to_dict())

    def _title(self, req: DeliveryRequest) -> str:
        return " ".join(req.title.split())[:120] or f"Task {req.work_key}"

    def _issue_line(self, issue: str) -> str:
        # GitHub closes the issue on merge for "Closes", and only links it for "Refs".
        cfg = self._config
        m = _ISSUE_REF.fullmatch(issue)
        if cfg.issue_link == "none" or m is None:
            return ""
        same_repo = bool(cfg.repo) and m.group("repo").lower() == cfg.repo.lower()
        ref = f"#{m.group('number')}" if same_repo else issue
        return f"{'Closes' if cfg.issue_link == 'closes' else 'Refs'} {ref}"

    def _body(self, req: DeliveryRequest, rec: DeliveryRecord) -> str:
        cfg = self._config
        checks = "\n".join(
            f"- `{c['command']}`: " + ("passed" if c["exit_code"] == 0 else f"failed (exit {c['exit_code']})")
            for c in rec.checks
        ) or "- (no checks configured)"
        version = rec.version_line()
        if rec.version:
            version += (f"\n\nComputed from `{cfg.version_file}` on {cfg.remote}/{cfg.base_branch} at "
                        f"{rec.base_sha[:12]}. If another pull request changes the version first, Hibernaut "
                        "recomputes it before merging.")
        review = f"review={req.review}" + (f"\n\n{req.review_detail}" if req.review_detail else "")
        issue = self._issue_line(req.issue)
        text = {"summary": req.summary or "(none)", "rationale": req.rationale or "(none)", "review": review,
                "evidence": _tail(req.test_evidence, 20000)}

        def compose(followups: str | None) -> str:
            return "\n\n".join([
                *([issue] if issue else []),
                f"## Summary\n{text['summary']}",
                f"## Change\nKind: {req.change_kind}\n\nRationale: {text['rationale']}",
                f"## Version\n{version}",
                f"## Checks (run by Hibernaut on {rec.head_sha[:12]})\n{checks}",
                f"## Review\n{text['review']}",
                *([f"## 跟进\n{followups}"] if followups is not None else []),
                f"## Test evidence (from the developer)\n```text\n{text['evidence']}\n```",
                f"Delivered by Hibernaut for task `{req.work_key}`.",
            ])

        if not req.followups:
            return compose(None)
        wanted = min(len(_followup_list(req.followups, _MAX_BODY)), _MIN_FOLLOWUPS)
        for part, floor in _SHRINKABLE:
            short = wanted + len(compose("")) - _MAX_BODY
            if short <= 0:
                break
            keep = max(floor, len(text[part]) - short - 3)
            if keep + 3 < len(text[part]):
                text[part] = _tail(text[part], keep) if part == "evidence" else text[part][:keep] + "..."
        return compose(_followup_list(req.followups, _MAX_BODY - len(compose(""))) or None)

    def _list_prs(self, cwd: Path, branch: str) -> list[dict[str, Any]]:
        proc = self._gh(cwd, "pr", "list", "--head", branch, "--base", self._config.base_branch, "--state", "all",
                        "--json", "number,url,state,headRefOid,mergeCommit", "--limit", "50")
        try:
            data: object = json.loads(proc.stdout or "[]")
        except json.JSONDecodeError:
            raise _Problem(f"gh pr list returned no JSON: {_tail(proc.stdout, 300)}",
                           "查询 PR 时无法读取 GitHub 返回的列表") from None
        if not isinstance(data, list):
            raise _Problem("gh pr list returned no list",
                           "查询 PR 时无法读取 GitHub 返回的列表")
        return [cast(dict[str, Any], p) for p in cast(list[object], data) if isinstance(p, dict)]

    @staticmethod
    def _merge_oid(pr: Mapping[str, Any]) -> str:
        commit = pr.get("mergeCommit")
        oid = cast(dict[str, Any], commit).get("oid") if isinstance(commit, dict) else None
        return oid if isinstance(oid, str) else ""

    def _adopt_merged(self, rec: DeliveryRecord, prs: list[dict[str, Any]], head: str) -> bool:
        for pr in prs:
            if pr.get("state") == "MERGED" and pr.get("headRefOid") == head:
                rec.state, rec.pr_number, rec.pr_url = "merged", int(pr["number"]), str(pr["url"])
                rec.merge_sha = self._merge_oid(pr)
                rec.history.append(f"PR #{rec.pr_number} was merged outside this delivery")
                return True
        return False

    def _merged_elsewhere(self, req: DeliveryRequest, rec: DeliveryRecord) -> bool:
        # Checked before preparing: once the pushed head is merged, merging the base back in would bump again.
        return self._adopt_merged(rec, self._list_prs(req.workdir, rec.branch), rec.pushed_sha)

    def _refuse_closed(self, req: DeliveryRequest, rec: DeliveryRecord) -> None:
        # Before anything is pushed: the branch may carry another PR too, which a push would change.
        if not rec.pr_number or rec.state == "merged":
            return
        view = self._gh(req.workdir, "pr", "view", str(rec.pr_number), "--json", "state")
        try:
            state = cast(dict[str, Any], json.loads(view.stdout)).get("state")
        except (json.JSONDecodeError, TypeError, AttributeError):
            state = None
        if state == "CLOSED":
            raise self._closed(rec)

    @staticmethod
    def _closed(rec: DeliveryRecord) -> _Problem:
        # A person closed this delivery's PR without merging it; another one on the branch is not ours to change.
        return _Problem(f"PR #{rec.pr_number} of {rec.branch} was closed without merging, so no new PR was opened; "
                        "reopen it and approve to retry, or abandon the delivery",
                        f"本任务的 PR #{rec.pr_number} 已被关闭，没有再开新 PR")

    def _open_pr(self, req: DeliveryRequest, rec: DeliveryRecord) -> None:
        cwd = req.workdir
        if req.session_id and self._config.auto_merge:
            # A labelled review can arrive as soon as GitHub creates the PR, before create returns its number.
            rec.wait_repo = (self._config.repo or self._gh(
                cwd, "repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner"
            ).stdout.strip()).lower()
            rec.wait_inbox, rec.wait_session = req.inbox_id, req.session_id
            rec.wait_id = ""
            self._store.save(req.work_key, rec.to_dict())
        prs = self._list_prs(cwd, rec.branch)
        if self._adopt_merged(rec, prs, rec.head_sha):
            return
        body = self._body(req, rec)
        recorded = next((p for p in prs if rec.pr_number and int(p["number"]) == rec.pr_number), None)
        if recorded is not None and recorded.get("state") == "CLOSED":
            raise self._closed(rec)
        existing = next((p for p in prs if p.get("state") == "OPEN"), None)
        if existing is not None:
            found = rec.pr_number != int(existing["number"])
            rec.pr_number, rec.pr_url = int(existing["number"]), str(existing["url"])
            rec.state = "pr_open"
            self._store.save(req.work_key, rec.to_dict())
            # The PR keeps its title: a later task on its branch (the next message of the same work) is not its name.
            self._gh(cwd, "pr", "edit", str(rec.pr_number), "--body", body)
            if found:
                rec.history.append(f"PR #{rec.pr_number} updated")
            return
        title = self._title(req)
        proc = self._gh(cwd, "pr", "create", "--base", self._config.base_branch, "--head", rec.branch,
                        "--title", title, "--body", body)
        url = next((line.strip() for line in reversed(proc.stdout.splitlines()) if line.strip()), "")
        number = url.rstrip("/").rsplit("/", 1)[-1]
        if not number.isdigit():
            raise _Problem(f"gh pr create did not return a PR URL: {_tail(proc.stdout, 300)}",
                           "创建 PR 后没有收到 GitHub 返回的链接")
        rec.pr_number, rec.pr_url, rec.state = int(number), url, "pr_open"
        rec.history.append(f"PR #{rec.pr_number} created")

    def _confirm(self, req: DeliveryRequest, rec: DeliveryRecord) -> None:
        # A gh result alone is not evidence: GitHub must report the pushed commit as the PR's head.
        if rec.state == "merged" and rec.verified_sha == rec.pushed_sha:
            return
        listed = self._git(req.workdir, "ls-remote", self._config.remote, f"refs/heads/{rec.branch}").stdout.split()
        remote = listed[0] if listed else ""
        if req.session_id and self._config.auto_merge and rec.state == "pr_open":
            # Register before reading GitHub: an earlier update is reflected in the read; a later one
            # queues against this request even before the worker commits its Suspend and releases the lease.
            if not rec.wait_id or rec.wait_session != req.session_id or rec.ci_head != rec.head_sha:
                rec.wait_id = new_id("req")
            rec.wait_inbox, rec.wait_session = req.inbox_id, req.session_id
            self._store.save(req.work_key, rec.to_dict())
        view = self._gh(req.workdir, "pr", "view", str(rec.pr_number), "--json", "headRefOid,state,url,reviewDecision")
        try:
            data = cast(dict[str, Any], json.loads(view.stdout))
        except (json.JSONDecodeError, TypeError):
            raise _Problem(f"gh pr view returned no JSON: {_tail(view.stdout, 300)}",
                           "核对 PR 时无法读取 GitHub 返回的状态") from None
        rec.review_decision = str(data.get("reviewDecision") or "")
        if rec.state == "pr_open" and data.get("state") != "OPEN":
            raise _Problem(f"PR #{rec.pr_number} is {data.get('state')}; retry to confirm its state",
                           "等待的 PR 已关闭或合并，需要重新核对")
        head = str(data.get("headRefOid") or "")
        if rec.state == "merged":
            head = head or rec.pushed_sha
        elif remote != rec.pushed_sha or head != rec.pushed_sha:
            rec.verified_sha = ""
            raise _Problem(
                f"PR #{rec.pr_number} is not at the pushed commit: expected {rec.pushed_sha[:12]}, "
                f"{self._config.remote}/{rec.branch} is {remote[:12] or '(missing)'}, the PR head is {head[:12] or '(unknown)'}",
                "核对 PR 时发现远端提交与本次推送不一致",
            )
        rec.verified_sha = head

    # --- merge ---

    def _merge_gates(
        self, req: DeliveryRequest, rec: DeliveryRecord, permissions: PermissionPort, approved: frozenset[str]
    ) -> bool:
        if self._config.require_review and req.review != "pass":
            self._hold(rec, "review", f"merging needs a passing independent review (review={req.review})")
            return False
        return self._gate(MERGE_TOOL, req, rec, permissions, approved)

    def _merge(
        self, req: DeliveryRequest, rec: DeliveryRecord, permissions: PermissionPort, approved: frozenset[str],
        is_interrupted: Callable[[], bool],
    ) -> None:
        # The delivery step's own order of the tools: the merge gates before any wait (an approval is asked for
        # first), then CI and merge until the PR is merged or the base keeps moving.
        cfg, cwd = self._config, req.workdir
        if not self._merge_gates(req, rec, permissions, approved):
            return
        while rec.base_moves < _MAX_MAIN_MOVES:
            if self._ci(req, rec, is_interrupted) == "passed":
                if self.merge(req, rec, permissions=permissions, approved=approved) != "moved":
                    return
            else:
                with self._repo_lock(cwd):
                    self._fetch_base(cwd)
            # The base's version changed after this PR computed its own (a concurrent PR merged first), or the PR
            # conflicts with the base: GitHub will not run CI for it or refused the merge. A conflict that git cannot
            # resolve here goes back to the developer as a hand-back.
            rec.base_moves += 1
            self._prepare(req, rec, is_interrupted)
            self._push(req, rec, is_interrupted)
            self._open_pr(req, rec)
            self._confirm(req, rec)
            if rec.state == "merged":
                return
        raise _Problem(f"{cfg.remote}/{cfg.base_branch} kept changing its version; approve to retry the merge",
                       "合并前基线版本多次变化，需要重新核对")

    def _delete_remote_branch(self, req: DeliveryRequest, rec: DeliveryRecord) -> None:
        # Runs only once GitHub reports the PR MERGED. A failure never undoes the merge: it is a note in the message.
        cfg = self._config
        if not cfg.delete_branch or not rec.branch:
            return
        label = f"{cfg.remote}/{rec.branch}"

        def remote_tip() -> str:
            listed = self._git(req.workdir, "ls-remote", cfg.remote, f"refs/heads/{rec.branch}").stdout.split()
            return listed[0] if listed else ""

        try:
            tip = remote_tip()
            if not tip:
                rec.history.append(f"{label} was already deleted")
                return
            if tip != rec.pushed_sha:
                # Commits pushed after the merged head would be lost with the branch.
                rec.notes.append(f"branch kept: {label} is at {tip[:12]}, not the merged head {rec.pushed_sha[:12]}")
                return
            proc = self._git(req.workdir, "push", "--quiet", cfg.remote, "--delete", rec.branch, check=False)
            if proc.returncode != 0:
                if not remote_tip():
                    rec.history.append(f"{label} was already deleted")
                    return
                rec.notes.append(f"branch kept: deleting {label} failed: {_tail(proc.stderr or proc.stdout, 800)}")
                return
            rec.history.append(f"deleted {label}")
        except _Problem as exc:
            rec.notes.append(f"branch kept: {exc}")

    # --- PR comment ---

    def _post_comment(self, req: DeliveryRequest, rec: DeliveryRecord, should_detach: Callable[[], bool]) -> None:
        # Raises no _Problem: whatever happens to the comment is reported, and the delivery's result stands.
        if (not req.pr_comment.strip() or rec.problem or rec.state not in ("pr_open", "merged")
                or not rec.pr_number or not rec.pushed_sha):
            return
        head = rec.pushed_sha
        if rec.comment_head == head:
            rec.comment = f"already posted for {head[:12]}: {rec.comment_url}"
            return
        # A hidden marker finds a comment the record lost, or one GitHub took before the reply was cut off.
        marker = f"<!-- hibernaut:pr-comment {head} -->"
        body = self._comment_body(req, rec, marker)
        failure = ""
        for tries, wait in enumerate((*_COMMENT_RETRY_SECONDS, None), start=1):
            try:
                url = self._find_comment(req.workdir, rec.pr_number, marker) or self._send_comment(
                    req.workdir, rec.pr_number, body)
            except _TransientRemoteError as exc:
                if wait is not None and self._pause(wait, should_detach):
                    continue
                stopped = " (the process is stopping)" if wait is not None else ""
                failure = f" after {tries} attempt(s){stopped}: {exc}"
                break
            except _Problem as exc:
                failure = f": {exc}"
                break
            rec.comment_head, rec.comment_url = head, url
            rec.comment = f"posted for {head[:12]}: {url}"
            rec.history.append(f"PR comment posted for {head[:12]}")
            self._store.save(req.work_key, rec.to_dict())
            return
        rec.comment = " ".join(f"not posted for {head[:12]}{failure}".split())
        rec.history.append(f"PR comment {rec.comment}")

    @staticmethod
    def _comment_body(req: DeliveryRequest, rec: DeliveryRecord, marker: str) -> str:
        values = {"{head_sha}": rec.pushed_sha, "{pr_url}": rec.pr_url, "{pr_number}": str(rec.pr_number),
                  "{version}": rec.version}
        pattern = "|".join(re.escape(p) for p in COMMENT_PLACEHOLDERS)
        text = re.sub(pattern, lambda m: values[m.group(0)], req.pr_comment.strip())
        room = _MAX_BODY - len(marker) - 2
        if len(text) > room:
            text = text[:room - 1] + "…"
        return f"{text}\n\n{marker}"

    def _find_comment(self, cwd: Path, number: int, marker: str) -> str:
        view = self._gh(cwd, "pr", "view", str(number), "--json", "comments")
        try:
            data: object = json.loads(view.stdout)
        except json.JSONDecodeError:
            raise _Problem(f"gh pr view returned no JSON: {_tail(view.stdout, 300)}",
                           "核对 PR 评论时无法读取 GitHub 返回的内容") from None
        found = cast(dict[str, Any], data).get("comments") if isinstance(data, dict) else None
        for comment in cast(list[object], found) if isinstance(found, list) else []:
            if isinstance(comment, dict) and marker in str(cast(dict[str, Any], comment).get("body") or ""):
                return str(cast(dict[str, Any], comment).get("url") or "") or "(URL not reported)"
        return ""

    def _send_comment(self, cwd: Path, number: int, body: str) -> str:
        proc = self._gh(cwd, "pr", "comment", str(number), "--body", body)
        return next((line.strip() for line in reversed(proc.stdout.splitlines()) if line.strip()),
                    "(URL not reported)")

    def _pause(self, seconds: float, should_detach: Callable[[], bool]) -> bool:
        # False once the process is stopping: the comment then gives up instead of holding the stop.
        left = seconds
        while left > 0:
            if should_detach():
                return False
            self._sleep(min(1.0, left))
            left -= 1.0
        return not should_detach()

    def _pr_checks(self, cwd: Path, number: int) -> list[dict[str, Any]]:
        proc = self._gh(cwd, "pr", "checks", str(number), "--json", "name,state,bucket,link", check=False)
        try:
            data: object = json.loads(proc.stdout) if proc.stdout.strip() else None
        except json.JSONDecodeError:
            data = None
        if isinstance(data, list):
            return [cast(dict[str, Any], c) for c in cast(list[object], data) if isinstance(c, dict)]
        if "no checks reported" in proc.stderr:
            return []
        raise _remote_problem("gh pr checks failed", proc)

    def _conflicting(self, cwd: Path, number: int) -> bool:
        view = self._gh(cwd, "pr", "view", str(number), "--json", "mergeable,mergeStateStatus", check=False)
        try:
            data: object = json.loads(view.stdout) if view.returncode == 0 else None
        except json.JSONDecodeError:
            data = None
        if not isinstance(data, dict):
            return False
        info = cast(dict[str, Any], data)
        return info.get("mergeStateStatus") == "DIRTY" or info.get("mergeable") == "CONFLICTING"

    def _behind(self, cwd: Path) -> bool:
        with self._repo_lock(cwd):
            base_sha = self._fetch_base(cwd)
        return self._git(cwd, "merge-base", "--is-ancestor", base_sha, "HEAD", check=False).returncode != 0

    def _rerun(self, req: DeliveryRequest, rec: DeliveryRecord, cwd: Path, failed: list[dict[str, Any]]) -> bool:
        # A failure may be a flaky test: each head gets one re-run of its failed jobs before anyone is asked to fix it.
        if rec.ci_rerun_head == rec.head_sha and not rec.ci_rerun_retry:
            return False
        if rec.ci_rerun_head != rec.head_sha:
            rec.ci_rerun_head, rec.ci_rerun_links, rec.ci_rerun_runs = rec.head_sha, [], []
        rec.ci_rerun_retry = False
        outside = [str(c.get("name")) for c in failed if not _runs([c])]
        if outside:
            # Re-running the Actions jobs cannot make these pass, so the developer gets every failure now.
            rec.ci_rerun = f"not re-run: {', '.join(outside)} names no GitHub Actions run to re-run"
            rec.ci_rerun_links = []
        elif self._rerun_runs(rec, cwd, failed):
            rec.ci_rerun = f"re-ran the failed jobs of run {', '.join(rec.ci_rerun_runs)} once on {rec.head_sha[:12]}"
            # The re-run gets a full wait and deadline timer of its own.
            if rec.wait_id:
                rec.wait_id = new_id("req")
            rec.ci_since = self._clock()
        rec.history.append(rec.ci_rerun)
        self._store.save(req.work_key, rec.to_dict())
        return bool(rec.ci_rerun_links)

    def _rerun_runs(self, rec: DeliveryRecord, cwd: Path, failed: list[dict[str, Any]]) -> bool:
        for run in _runs(failed):
            if run in rec.ci_rerun_runs:
                continue
            try:
                proc = self._gh(cwd, "run", "rerun", run, "--failed", check=False)
            except _TransientRemoteError:
                rec.ci_rerun_retry = True
                raise
            if proc.returncode != 0:
                if _REMOTE_TRANSIENT.search(proc.stderr or proc.stdout):
                    # Not a refusal: the delivery retries later as for any transient remote error, re-run still owed.
                    rec.ci_rerun_retry = True
                    raise _remote_problem(f"gh run rerun {run} failed", proc)
                output = _tail(proc.stderr or proc.stdout, 300)
                why = "no permission to re-run" if _NO_RERUN.search(output) else "re-run failed for"
                rec.ci_rerun = f"not re-run: {why} run {run} with this gh account ({output})"
                rec.ci_rerun_links = []
                return False
            rec.ci_rerun_runs.append(run)
            # Only checks of a re-run job get a new link; every other failure still counts.
            rec.ci_rerun_links += [str(c.get("link")) for c in failed if _runs([c]) == [run]]
        return True

    def _ci_failure(self, rec: DeliveryRecord, cwd: Path, failed: list[dict[str, Any]]) -> dict[str, Any]:
        cfg = self._config
        tests: list[str] = []
        excerpts: list[str] = []
        for run in _runs(failed)[:3]:
            proc = self._gh(cwd, "run", "view", run, "--log-failed", check=False)
            if proc.returncode != 0:
                continue
            text = _LOG_PREFIX.sub("", proc.stdout)
            tests += [t for t in _FAILED_TEST.findall(text) if t not in tests]
            start = text.find("= FAILURES =")
            excerpts.append(text[text.rfind("\n", 0, start) + 1:][:_TAIL] if start >= 0 else _tail(text))
        return {"kind": "ci", "base": f"{cfg.remote}/{cfg.base_branch}", "base_sha": rec.base_sha,
                "branch": rec.branch, "head": rec.head_sha, "pr": rec.pr_url,
                "checks": [{"name": str(c.get("name")), "link": str(c.get("link") or "")} for c in failed],
                "tests": tests[:_MAX_TESTS], "rerun": "done" if rec.ci_rerun_links else "skipped",
                "rerun_note": rec.ci_rerun, "failed": "\n\n".join(excerpts)}

    def _deadline(self, req: DeliveryRequest, rec: DeliveryRecord) -> float:
        if rec.ci_head != rec.head_sha or not rec.ci_since:
            rec.ci_head, rec.ci_since = rec.head_sha, self._clock()
            self._store.save(req.work_key, rec.to_dict())
        return rec.ci_since + self._config.ci_timeout_seconds

    def _wait_for_ci(
        self, req: DeliveryRequest, rec: DeliveryRecord, cwd: Path, is_interrupted: Callable[[], bool]
    ) -> CIResult:
        cfg = self._config
        if not cfg.require_ci:
            rec.ci = "not required"
            return "passed"
        label = f"{cfg.remote}/{cfg.base_branch}"
        deadline = self._deadline(req, rec)
        start = rec.ci_since
        grace = min(_EMPTY_CHECKS_GRACE, cfg.ci_timeout_seconds / 2)
        while True:
            self._checkpoint(is_interrupted)
            checks = self._pr_checks(cwd, rec.pr_number)
            # A job that was re-run still shows its old failure until GitHub registers the new attempt.
            replaced = set(rec.ci_rerun_links) if rec.ci_rerun_head == rec.head_sha else set[str]()
            failed = [c for c in checks
                      if c.get("bucket") in ("fail", "cancel") and str(c.get("link") or "") not in replaced]
            if failed:
                if self._rerun(req, rec, cwd, failed):
                    deadline = rec.ci_since + cfg.ci_timeout_seconds
                    continue
                names = ", ".join(str(c.get("name")) for c in failed)
                rec.ci = f"failed on {rec.head_sha[:12]}: {names}"
                self._hold(rec, "ci", f"CI failed ({names})")
                raise _Handback(f"CI failed on {rec.head_sha[:12]} for PR #{rec.pr_number} ({names}); "
                                f"{rec.ci_rerun}; handed back to the developer to fix",
                                self._ci_failure(rec, cwd, failed))
            # GitHub runs no pull_request CI for a PR that conflicts with its base: waiting would only time out.
            if self._conflicting(cwd, rec.pr_number):
                rec.history.append(f"PR #{rec.pr_number} conflicts with {label} while waiting for CI; "
                                   f"merging {label} again")
                return "stale"
            pending = [str(c.get("name")) for c in checks if c.get("bucket") not in ("pass", "skipping")]
            if checks and not pending:
                rec.ci = f"passed on {rec.head_sha[:12]} ({len(checks)} check(s))"
                return "passed"
            if not checks and self._clock() - start >= grace and self._behind(cwd):
                rec.history.append(f"no CI reported for PR #{rec.pr_number} after {grace:g}s and {label} has moved; "
                                   f"merging {label} again")
                return "stale"
            remaining = deadline - self._clock()
            if remaining <= 0:
                waiting = f"pending: {', '.join(pending)}" if pending else "no checks reported"
                rec.ci = f"not finished on {rec.head_sha[:12]} ({waiting})"
                # An approved retry waits a full period again.
                rec.ci_since = 0.0
                raise _Problem(f"CI has not finished for PR #{rec.pr_number} after {cfg.ci_timeout_seconds:g}s "
                               f"({waiting}); approve to check again",
                               "等待合并时，CI 未在规定时间内给出结果")
            if rec.wait_id:
                rec.ci = f"waiting on {rec.head_sha[:12]} ({', '.join(pending) or 'no checks reported'})"
                raise DeliveryWaiting(rec.wait_id, remaining, rec.ci)
            # In slices of at most a second, each a checkpoint, so a stop does not wait out a whole poll interval.
            left = min(cfg.ci_poll_seconds, remaining)
            while left > 0:
                self._sleep(min(1.0, left))
                left -= 1.0
                if left > 0:
                    self._checkpoint(is_interrupted)
