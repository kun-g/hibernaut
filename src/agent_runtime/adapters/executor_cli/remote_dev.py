# The SDE's development turn on a writable Runner node (docs/requirements/writable-sde.md): the node runs the CLI in its
# own hb-* worktree and sends its new commits back as a git bundle; this host takes them into the task's local worktree,
# where the review and the delivery work as they do for a local turn, and is the only side that pushes hb/* (publish).
from __future__ import annotations

import asyncio
import base64
import os
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from agent_runtime.adapters.delivery.pr_delivery import remote_env
from agent_runtime.adapters.executor_cli.node_reclaim import send_pending
from agent_runtime.adapters.storage_sqlite.node_workspaces import SQLiteNodeWorkspaceStore
from agent_runtime.adapters.runner_bridge import (
    Grant,
    ToolPolicy,
    follow_run,
    run_telemetry,
    submit_waiting,
)
from agent_runtime.core.models import PermissionDecision, RunCancelled, new_id
from agent_runtime.core.ports import PermissionPort, RunCapabilities
from runner.workspace_guard import STRUCTURED_OUTPUT_TOOL
from runner.protocol import (
    RETURN_BUNDLE_KEY,
    SESSION_RUNNER_KEY,
    TRACK_BRANCH_KEY,
    ReclaimRequest,
    ReclaimResult,
    RunRequest,
)
from runner.registry import NoEligibleRunnerError, NodeAffinityOfflineError
from runner.transport.relay_hub import RunnerConnectionLostError, RunnerRelayHub

NAMESPACE = "hb"
BashPolicy = Literal["defer", "policy"]


class RemoteWait(Exception):
    # The turn did not finish and the task waits; it is not a failure.
    pass


class NodeUnavailable(RemoteWait):
    def __init__(self, message: str, *, started: bool = False) -> None:
        super().__init__(message)
        # The turn reached the node before it went away: a grant it was given may have been used.
        self.started = started


class ToolDeferred(RemoteWait):
    def __init__(self, *, tool_name: str, args: Mapping[str, Any], reason: str, grants: Sequence[Grant],
                 native: str | None, runner_id: str) -> None:
        super().__init__(f"{tool_name} deferred: {reason}")
        self.tool_name = tool_name
        self.call_args = dict(args)
        self.reason = reason
        self.grants = tuple(grants)
        self.native = native
        self.runner_id = runner_id


class RemoteDevError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class RemoteTurn:
    runner_id: str
    report: object
    # "<executor>:<id>@<runner_id>": a session resumes only on the node that made it.
    native: str | None
    branch: str
    head: str
    # Uncommitted changes were left on the node; nothing of the turn came back.
    dirty: bool
    # The turn's new commits as a git bundle; None when it made none.
    bundle: bytes | None = None


@dataclass(frozen=True, slots=True)
class ToolAccess:
    # Answers a person gave to deferred calls, for the next turn: each grant allows one exact call once, a rejection
    # blocks the call for that turn.
    grants: tuple[Grant, ...] = ()
    rejected: Mapping[str, str] = field(default_factory=lambda: dict[str, str]())


class _AsLocalSDE:
    # The tools a local SDE's CLI runs without asking (its --allowedTools) run so on the node too, and the ones it
    # denies are blocked; a block from the policy still blocks (docs/requirements/writable-sde.md R9: no limit the
    # local SDE does not have).
    def __init__(self, inner: PermissionPort, allowed: frozenset[str], denied: frozenset[str]) -> None:
        self._inner = inner
        self._allowed = allowed
        self._denied = denied

    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        if tool_name in self._denied:
            return PermissionDecision(action="block", reason=f"{tool_name} is denied to an SDE developer")
        report = tool_name == STRUCTURED_OUTPUT_TOOL
        # StructuredOutput is the CLI's report for --json-schema: it acts on nothing, and without it the turn
        # returns no report. Only its name is judged: a report quoting a command (rm -rf in test evidence) is text.
        decision = self._inner.check(tool_name, {} if report else args)
        if decision.action == "defer" and (tool_name in self._allowed or report):
            return PermissionDecision(action="allow", reason=f"{tool_name} runs without asking, as on this host")
        return decision


class _BashWaits:
    # runner.sde.bash = "defer": every Bash call a policy would allow goes to a person; a block still blocks.
    def __init__(self, inner: PermissionPort) -> None:
        self._inner = inner

    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        decision = self._inner.check(tool_name, args)
        if tool_name == "Bash" and decision.action == "allow":
            return PermissionDecision(action="defer", reason="Bash on a writable node waits for a person "
                                                             "(runner.sde.bash = \"defer\")")
        return decision


class RemoteDevelopment:
    def __init__(
        self,
        *,
        runner: RunnerRelayHub,
        executor_id: str,
        project_key: str,
        timeout_seconds: float,
        node_wait_seconds: float,
        bash: BashPolicy = "policy",
        poll_interval: float = 0.05,
        ledger: SQLiteNodeWorkspaceStore | None = None,
    ) -> None:
        self._runner = runner
        # Which task worktrees are on a node, for the reclaim when the task ends (node_reclaim.py).
        self._ledger = ledger
        # The executor as the nodes name it ([executors.<id>] of worker-runner.toml).
        self._executor_id = executor_id
        self._project_key = project_key
        self._timeout = timeout_seconds
        self._node_wait = node_wait_seconds
        self._bash = bash
        self._poll = poll_interval
        # Approvals already used, as in RunnerExecutorBridge: a turn retried after an error does not use one again.
        self._spent: set[str] = set()

    @property
    def executor_id(self) -> str:
        return self._executor_id

    def policy(self, permissions: PermissionPort, *, allowed: Sequence[str] = (),
               denied: Sequence[str] = ()) -> ToolPolicy:
        local = _AsLocalSDE(permissions, frozenset(allowed), frozenset(denied))
        return ToolPolicy(permissions=_BashWaits(local) if self._bash == "defer" else local, spent=self._spent)

    async def develop(
        self,
        *,
        owner_scope: str,
        work_key: str,
        name_hint: str | None,
        track_branch: str,
        allowed_tools: Sequence[str] = (),
        denied_tools: Sequence[str] = (),
        prompt: str,
        system: str,
        schema: Mapping[str, Any],
        native: str | None,
        caps: RunCapabilities,
        access: ToolAccess | None = None,
    ) -> RemoteTurn:
        owner, bare = _owned_session(native)
        policy = self.policy(caps.permissions, allowed=allowed_tools, denied=denied_tools)
        if access is not None:
            policy.grants.extend(access.grants)
            policy.rejected.update(access.rejected)
        req = RunRequest(
            run_id=new_id("run"),
            namespace=NAMESPACE,
            project_key=self._project_key,
            owner_scope=owner_scope,
            work_key=work_key,
            name_hint=name_hint,
            executor_id=self._executor_id,
            executor_session_id=bare,
            readonly=False,
            # Headless only for now; a terminal a person can take over comes later.
            interactive=False,
            prompt=prompt,
            system_prompt_append=system,
            output_schema=dict(schema),
            timeout_seconds=self._timeout,
            authorize_tools=True,
            # The node holds no push credential: it fast-forwards to track_branch, which this host pushes, and
            # returns its commits as a bundle.
            metadata={**({SESSION_RUNNER_KEY: owner} if owner else {}), RETURN_BUNDLE_KEY: True,
                      TRACK_BRANCH_KEY: track_branch},
        )
        if self._ledger is not None:
            # Reopening cancels a queued reclaim even while the node is away. An in-flight reclaim finishes first.
            async with self._runner.dispatch_gate(req):
                self._ledger.note(owner_scope=owner_scope, work_key=work_key, project_key=self._project_key)
        stop = asyncio.Event()
        run_task = asyncio.create_task(submit_waiting(self._runner, req, policy.authorize, stop, self._node_wait))
        interrupted = await follow_run((self._runner,), run_task, req.run_id, caps, stop, self._poll)
        try:
            result = run_task.result()
        except (NoEligibleRunnerError, NodeAffinityOfflineError) as exc:
            raise NodeUnavailable(str(exc)) from None
        except RunnerConnectionLostError as exc:
            raise NodeUnavailable(f"lost the connection to {exc.runner_id or 'the node'} during the turn",
                                  started=True) from None
        owned = f"{result.executor_session_id}@{result.runner_id}" if result.executor_session_id else native
        if policy.deferred is not None and result.status == "interrupted" and not interrupted:
            call, reason = policy.deferred
            raise ToolDeferred(tool_name=call.tool_name, args=call.args, reason=reason, grants=policy.grants,
                               native=owned, runner_id=result.runner_id)
        if result.status == "interrupted":
            raise RunCancelled(result.error_summary or "interrupted", telemetry=run_telemetry(result))
        if result.status == "refused" and result.error_kind == "rate_limit":
            raise NodeUnavailable(result.error_summary or "no node had a free slot")
        if result.status != "succeeded":
            raise RemoteDevError(f"development turn on {result.runner_id or 'the runner'} {result.status} "
                                 f"({result.error_kind or 'unknown'}): {result.error_summary or ''}".strip())
        ref = result.worktree_ref
        if ref is None or not ref.branch or not ref.head_sha:
            raise RemoteDevError(f"{result.runner_id} reported no branch and HEAD for {work_key}")
        if result.bundle is None and not ref.dirty:
            # A dirty tree is not bundled (the turn goes back to commit). Otherwise nodes that cannot return a bundle
            # are not offered the Run, so this is a replay whose bundle the cache dropped: the commits never arrived.
            raise RemoteDevError(f"{result.runner_id} returned no bundle for {work_key}; its commits did not arrive")
        try:
            bundle = base64.b64decode(result.bundle, validate=True) if result.bundle else None
        except ValueError:
            raise RemoteDevError(f"{result.runner_id} returned a malformed bundle for {work_key}") from None
        return RemoteTurn(runner_id=result.runner_id, report=result.structured_output, native=owned,
                          branch=ref.branch, head=ref.head_sha, dirty=bool(ref.dirty), bundle=bundle)

    async def reclaim(self, *, owner_scope: str, work_key: str, merged_head: str | None, runner_id: str = "") -> ReclaimResult:
        req = ReclaimRequest(namespace=NAMESPACE, project_key=self._project_key, owner_scope=owner_scope,
                             work_key=work_key, merged_head_sha=merged_head)
        ledger = self._ledger
        if ledger is None:
            return await self._runner.reclaim_workspace(req)
        async with self._runner.dispatch_gate(req):
            row = ledger.request_merged(owner_scope=owner_scope, project_key=self._project_key, work_key=work_key,
                                        runner_id=runner_id, merged_head=merged_head)
        if row.status == "reclaimed":
            return ReclaimResult(reclaimed=True, status="reclaimed", reason=row.result)
        try:
            res = await send_pending(self._runner, ledger, row)
        except Exception as exc:
            ledger.settle(row, reclaimed=False, result=f"PR merged: {type(exc).__name__}: {exc}")
            raise
        if res.status == "not_found":
            res = ReclaimResult(reclaimed=True, status="reclaimed", reason=res.reason, runner_id=res.runner_id)
        ledger.settle(row, reclaimed=res.reclaimed, runner_id=res.runner_id or "",
                      result=f"PR merged: {res.reason}")
        return res


def _owned_session(native: str | None) -> tuple[str | None, str | None]:
    # A local session (no "@<runner>") cannot be resumed on a node; nor can a node's be resumed here.
    if not native:
        return None, None
    bare, sep, owner = native.rpartition("@")
    return (owner, bare) if sep and bare and owner else (None, None)


def is_remote_session(native: str | None) -> bool:
    return _owned_session(native)[0] is not None


def _git(workdir: Path, *args: str, env: Mapping[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=workdir, capture_output=True, text=True, check=False,
                          env=dict(env) if env is not None else None)


def local_branch(workdir: Path) -> str:
    head = _git(workdir, "symbolic-ref", "--quiet", "--short", "HEAD")
    if head.returncode != 0 or not head.stdout.strip():
        raise RemoteDevError(f"the task worktree {workdir} is not on a branch")
    return head.stdout.strip()


def name_hint(branch: str) -> str:
    # The node names its branch <namespace>/<hint>: the same name as the local branch where the node has it free.
    return branch.removeprefix(f"{NAMESPACE}/")


def _take_in(workdir: Path, *, remote: str, branch: str, head: str, bundle: bytes | None, runner_id: str) -> None:
    env = remote_env(os.environ)
    # The bundle's prerequisites are commits the node had from the remote: fetch them first.
    fetched = _git(workdir, "fetch", "--quiet", remote, env=env)
    if fetched.returncode != 0:
        raise RemoteDevError(f"cannot fetch {remote} before taking in {runner_id}'s commits: "
                             f"{(fetched.stderr or fetched.stdout).strip()[:300]}")
    if bundle is None:
        # No new commits on the node: its HEAD is something the remote already has.
        if _has_commit(workdir, head):
            return
        got = _git(workdir, "fetch", "--quiet", remote, f"refs/heads/{branch}", env=env)
    else:
        with tempfile.TemporaryDirectory(prefix="hb-bundle-") as tmp:
            path = Path(tmp) / "turn.bundle"
            path.write_bytes(bundle)
            got = _git(workdir, "fetch", "--quiet", str(path), "HEAD")
    if got.returncode != 0 or not _has_commit(workdir, head):
        raise RemoteDevError(f"cannot take in {head[:12]} from {runner_id}: "
                             f"{(got.stderr or got.stdout).strip()[:300] or 'the commit is not in what it sent'}")


def _has_commit(workdir: Path, sha: str) -> bool:
    return _git(workdir, "cat-file", "-e", f"{sha}^{{commit}}").returncode == 0


def _identity(workdir: Path) -> tuple[str, ...]:
    # The merge commit this host makes: the repository's own identity where one is set, never the host's guess.
    args: list[str] = []
    for key, fallback in (("user.name", "hibernaut"), ("user.email", "hibernaut@localhost")):
        if not _git(workdir, "config", "--get", key).stdout.strip():
            args += ["-c", f"{key}={fallback}"]
    return tuple(args)


def _ancestor(workdir: Path, older: str, newer: str) -> bool:
    return _git(workdir, "merge-base", "--is-ancestor", older, newer).returncode == 0


def holds(workdir: Path, merged: str, node_head: str) -> bool:
    return _ancestor(workdir, node_head, merged)


def publish(workdir: Path, *, remote: str, branch: str, base: str) -> str:
    # Pushes the local task branch when it holds commits of the task the remote branch lacks. Never forced: a remote
    # branch that diverged is an error. Returns what was done, "" when nothing was.
    if not branch.startswith(f"{NAMESPACE}/"):
        raise RemoteDevError(f"the task worktree is on {branch}, not an {NAMESPACE}/* branch; nothing is pushed")
    counted = _git(workdir, "rev-list", "--count", f"{base}..HEAD")
    if counted.returncode != 0:
        raise RemoteDevError(f"cannot count the task's commits since {base[:12]}: "
                             f"{(counted.stderr or counted.stdout).strip()[:300]}")
    if counted.stdout.strip() == "0":
        return ""
    local = _git(workdir, "rev-parse", "HEAD").stdout.strip()
    env = remote_env(os.environ)
    listed = _git(workdir, "ls-remote", remote, f"refs/heads/{branch}", env=env)
    if listed.returncode != 0:
        raise RemoteDevError(f"cannot read {branch} on {remote}: {(listed.stderr or listed.stdout).strip()[:300]}")
    there = listed.stdout.split()[0] if listed.stdout.split() else ""
    if there == local:
        return ""
    if there and _git(workdir, "cat-file", "-e", f"{there}^{{commit}}").returncode != 0:
        fetched = _git(workdir, "fetch", "--quiet", remote, f"refs/heads/{branch}", env=env)
        if fetched.returncode != 0:
            raise RemoteDevError(f"cannot fetch {branch} from {remote}: "
                                 f"{(fetched.stderr or fetched.stdout).strip()[:300]}")
    if there and _ancestor(workdir, local, there):
        # The remote branch is already past this host: nothing to send, and the next turn takes it in.
        return ""
    if there and not _ancestor(workdir, there, local):
        raise RemoteDevError(f"{branch} on {remote} ({there[:12]}) has commits this worktree lacks; not pushed")
    pushed = _git(workdir, "push", "--quiet", remote, f"HEAD:refs/heads/{branch}", env=env)
    if pushed.returncode != 0:
        raise RemoteDevError(f"push of {branch} to {remote} was rejected: "
                             f"{(pushed.stderr or pushed.stdout).strip()[:300]}")
    return f"pushed {branch} at {local[:12]}"


def mirror(workdir: Path, *, remote: str, branch: str, head: str, bundle: bytes | None, base: str,
           runner_id: str) -> str:
    # Brings the node's head into the local task worktree, from the bundle it returned (or from the remote branch
    # when it made no new commits). Returns what was done, for the task's log.
    local = _git(workdir, "rev-parse", "HEAD").stdout.strip()
    if local == head:
        return "up to date"
    if not _has_commit(workdir, head):
        _take_in(workdir, remote=remote, branch=branch, head=head, bundle=bundle, runner_id=runner_id)
    if _ancestor(workdir, head, local):
        return "nothing new"
    if _git(workdir, "status", "--porcelain").stdout.strip():
        raise RemoteDevError(f"the local worktree {workdir} has uncommitted changes; {runner_id}'s commits were "
                             "not taken in")
    if _ancestor(workdir, local, head):
        done = _git(workdir, "merge", "--ff-only", "--quiet", head)
        how = "fast-forwarded"
    elif _git(workdir, "rev-list", "--count", f"{base}..HEAD").stdout.strip() == "0":
        # Nothing of the task here yet: the branch moves to the node's work, whatever base the node started from.
        done = _git(workdir, "reset", "--keep", "--quiet", head)
        how = "moved"
    else:
        # The delivery step committed here (base merge, version) and the node has not seen it.
        done = _git(workdir, *_identity(workdir), "merge", "--no-edit", "--quiet", "-m",
                    f"Merge {branch} from {runner_id}", head)
        how = "merged"
        if done.returncode != 0:
            _git(workdir, "merge", "--abort")
    if done.returncode != 0:
        raise RemoteDevError(f"cannot take in {branch} ({head[:12]}) from {runner_id}: "
                             f"{(done.stderr or done.stdout).strip()[:300]}")
    return f"{how} to {head[:12]}"
