# An SDE role run on a writable relay node (runner.worker_service, docs/runner.md §11) instead of this host. Everything
# RunnerExecutorBridge does holds: each tool call goes to the PermissionPort, a defer suspends with its approval, Runs
# wait node_wait_seconds for a node, and a CLI session resumes only on the node that made it. This adds the writable
# side: the node pushes the hb/* task branch of a successful Run, the outcome names that branch and HEAD, and a
# workspace whose node is offline suspends the Run rather than letting it start over on another machine.
from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from typing import Any, cast

from agent_runtime.adapters.runner_bridge import RunnerExecutorBridge, render_events_prompt, translate_run_result
from agent_runtime.core.models import Emit, Event, RunOutcome, SessionRef, Silent, Suspend, new_id
from agent_runtime.core.ports import RunCapabilities
from runner.protocol import PUSH_BRANCH_KEY, ReclaimRequest, ReclaimResult, RunnerPort, RunRequest, RunResult
from runner.registry import NodeAffinityOfflineError

_OFFLINE_KIND = "remote_sde_affinity_offline"


@dataclass(frozen=True, slots=True)
class RemoteBranchArtifact:
    runner_id: str
    work_key: str
    branch: str
    head_sha: str
    summary: str


BranchReviewCallback = Callable[[RemoteBranchArtifact, RunCapabilities], Awaitable[tuple[bool, str]]]


class RemoteSDEExecutor(RunnerExecutorBridge):
    def __init__(
        self,
        *,
        runner: RunnerPort,
        executor_id: str,
        project_key: str,
        interactive: bool = False,
        push_branch: bool = True,
        executor_calls_tools: bool | None = True,
        authorize_tools: bool = True,
        timeout_seconds: float = 1800.0,
        interrupt_poll_interval: float = 0.05,
        node_wait_seconds: float = 60.0,
        on_branch_ready: BranchReviewCallback | None = None,
    ) -> None:
        super().__init__(
            runner=runner,
            executor_id=executor_id,
            project_key=project_key,
            timeout_seconds=timeout_seconds,
            interrupt_poll_interval=interrupt_poll_interval,
            executor_calls_tools=executor_calls_tools,
            authorize_tools=authorize_tools,
            node_wait_seconds=node_wait_seconds,
            # Writable work never falls back to this host, and several nodes run the same executor.
            session_owners=True,
        )
        self._interactive = interactive
        self._push_branch = push_branch
        self._on_branch_ready = on_branch_ready
        # Keyed by session: an inbox runs one batch at a time, so a session never has two Runs here at once.
        self._branches: dict[str, RemoteBranchArtifact] = {}

    async def execute(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
    ) -> RunOutcome:
        if session is None:
            session = SessionRef(
                session_id=new_id("sess"), inbox_id=events[0].inbox_id, correlation_key=events[0].correlation_key
            )
        carried = _offline_prompt(session)
        if carried is not None:
            pending = session.pending_request_id
            answers = [ev for ev in events if ev.payload.get("approval_request_id") == pending]
            if any(ev.payload.get("approved") is not True for ev in answers):
                return Emit(
                    messages=(f"[{self.executor_id}] 已拒绝在原节点上线后续跑；工作区留在原节点，未迁移。",),
                    session_id=session.session_id,
                    executor_session_id=session.executor_session_id,
                    status="stopped",
                )
            # The task the suspended Run was given comes first, then whatever arrived since.
            events = [
                Event(inbox_id=session.inbox_id, source="remote_sde", external_id=pending or new_id("apr"),
                      payload={"body": carried}, session_id=session.session_id),
                *(ev for ev in events if ev not in answers),
            ]
            session = replace(session, pending_request_id=None, checkpoint=None)
        try:
            outcome = await super().execute(events, session, caps)
        except NodeAffinityOfflineError as exc:
            # The workspace holds commits only that node has; another node would start the work over.
            request_id = new_id("apr")
            return Suspend(
                request_id=request_id,
                prompt=(
                    f"需要人工确认（{request_id}）：[{self.executor_id}] 任务 {exc.work_key} 的工作区在节点 "
                    f"{exc.runner_id} 上，该节点离线。节点重新连上后批准，就在原节点续跑；拒绝则停止，不迁移到其他机器。"
                ),
                session_checkpoint=json.dumps(
                    {"kind": _OFFLINE_KIND, "runner_id": exc.runner_id, "prompt": render_events_prompt(events)},
                    ensure_ascii=False,
                ),
                session_id=session.session_id,
                executor_session_id=session.executor_session_id,
            )
        finally:
            branch = self._branches.pop(session.session_id, None)
        if branch is not None and self._on_branch_ready is not None and isinstance(outcome, Emit):
            passed, detail = await self._on_branch_ready(branch, caps)
            verdict = f"Review: {'pass' if passed else 'changes_requested'} — {detail}"
            outcome = replace(outcome, messages=(*outcome.messages[:-1], f"{outcome.messages[-1]}\n{verdict}"))
        return outcome

    async def reclaim_merged(self, *, owner_scope: str, work_key: str, merged_head_sha: str) -> ReclaimResult:
        return await self._runner.reclaim_workspace(
            ReclaimRequest(
                namespace="hb",
                project_key=self._project_key,
                owner_scope=owner_scope,
                work_key=work_key,
                merged_head_sha=merged_head_sha,
            )
        )

    def _prepare_request(self, req: RunRequest, events: Sequence[Event], session: SessionRef) -> RunRequest:
        # A read-only Run (an event may ask for one) has nothing to push.
        return replace(
            req,
            interactive=req.interactive or self._interactive,
            metadata={**req.metadata, PUSH_BRANCH_KEY: self._push_branch and not req.readonly},
        )

    def _translate(self, result: RunResult, session: SessionRef, events: Sequence[Event]) -> RunOutcome:
        outcome = translate_run_result(result, session_id=session.session_id)
        ref = result.worktree_ref
        if (
            result.status != "succeeded" or ref is None or not ref.branch or not ref.head_sha
            or not isinstance(outcome, (Emit, Silent))
        ):
            return outcome
        body = outcome.messages if isinstance(outcome, Emit) else ()
        self._branches[session.session_id] = RemoteBranchArtifact(
            runner_id=result.runner_id, work_key=ref.work_key, branch=ref.branch, head_sha=ref.head_sha,
            summary="\n".join(body),
        )
        header = f"[{self.executor_id}] done on runner={result.runner_id}\nBranch: {ref.branch} | HEAD: {ref.head_sha}"
        return Emit(
            messages=("\n".join((header, *body)),),
            session_id=session.session_id,
            executor_session_id=result.executor_session_id,
            status="done",
            telemetry=outcome.telemetry,
        )


def _offline_prompt(session: SessionRef) -> str | None:
    if not session.pending_request_id:
        return None
    try:
        parsed: object = json.loads(session.checkpoint or "")
    except ValueError:
        return None
    if not isinstance(parsed, dict):
        return None
    raw = cast(dict[str, Any], parsed)
    prompt = raw.get("prompt")
    return prompt if raw.get("kind") == _OFFLINE_KIND and isinstance(prompt, str) else None
