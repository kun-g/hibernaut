# Multi-machine writable SDE executor over RunnerPort (W1-W4):
# Dispatches writable coding runs (with optional Orca visible terminal) to MBP / Mac Mini worker_service nodes,
# pushes restricted hb/* task branches for control-plane review & PRDelivery, preserves hard affinity when the
# assigned node goes offline, and supports merged_head_sha remote worktree reclaim.
from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

from agent_runtime.adapters.runner_bridge import run_telemetry
from agent_runtime.core.models import (
    Emit,
    Event,
    RunCancelled,
    RunOutcome,
    SessionRef,
    Suspend,
    new_id,
)
from agent_runtime.core.ports import PermissionPort, RunCapabilities
from runner.protocol import (
    InterruptRequest,
    ReclaimRequest,
    ReclaimResult,
    RunRequest,
    RunResult,
    RunnerPort,
    ToolCall,
    ToolDecision,
)
from runner.registry import AffinityBusyError, NoEligibleRunnerError, NodeAffinityOfflineError


class _RemoteToolPolicy:
    def __init__(self, permissions: PermissionPort) -> None:
        self._permissions = permissions
        self.deferred: tuple[ToolCall, str] | None = None

    async def authorize(self, call: ToolCall) -> ToolDecision:
        decision = self._permissions.check(call.tool_name, call.args)
        if decision.action == "defer":
            self.deferred = (call, decision.reason)
        return ToolDecision(action=decision.action, reason=decision.reason)


@dataclass(frozen=True, slots=True)
class RemoteBranchArtifact:
    runner_id: str
    work_key: str
    branch: str
    head_sha: str
    summary: str


BranchReviewCallback = Callable[[RemoteBranchArtifact, RunCapabilities], Awaitable[tuple[bool, str]]]


class RemoteSDEExecutor:
    def __init__(
        self,
        *,
        runner: RunnerPort,
        executor_id: str,
        project_key: str,
        interactive: bool = True,
        push_branch: bool = True,
        authorize_tools: bool = True,
        timeout_seconds: float = 1800.0,
        interrupt_poll_interval: float = 0.05,
        on_branch_ready: BranchReviewCallback | None = None,
    ) -> None:
        self._runner = runner
        self._executor_id = executor_id
        self._project_key = project_key
        self._interactive = interactive
        self._push_branch = push_branch
        self._authorize_tools = authorize_tools
        self._timeout_seconds = timeout_seconds
        self._interrupt_poll_interval = interrupt_poll_interval
        self._on_branch_ready = on_branch_ready

    @property
    def executor_id(self) -> str:
        return self._executor_id

    async def execute(
        self,
        events: Sequence[Event],
        session: SessionRef,
        caps: RunCapabilities,
    ) -> RunOutcome:
        run_id = new_id("run")
        work_key = session.work_key or session.correlation_key or session.session_id
        prompt = _render_sde_prompt(events)
        name_hint = _derive_name_hint(work_key)

        policy = _RemoteToolPolicy(caps.permissions)
        req = RunRequest(
            run_id=run_id,
            namespace="hb",
            project_key=self._project_key,
            owner_scope=session.inbox_id,
            work_key=work_key,
            name_hint=name_hint,
            executor_id=self._executor_id,
            executor_session_id=session.executor_session_id,
            readonly=False,
            interactive=self._interactive,
            authorize_tools=self._authorize_tools,
            prompt=prompt,
            timeout_seconds=self._timeout_seconds,
            metadata={
                "session_id": session.session_id,
                "correlation_key": session.correlation_key,
                "push_branch": self._push_branch,
                "event_ids": [ev.event_id for ev in events],
            },
        )

        try:
            result = await self._run_with_interrupt(req, policy=policy, caps=caps)
        except NodeAffinityOfflineError as exc:
            # W4-2: Assigned write tasks stay pinned to their original machine; never drift to another node.
            checkpoint = json.dumps(
                {
                    "kind": "remote_sde_affinity_offline",
                    "runner_id": exc.runner_id,
                    "work_key": work_key,
                    "prompt": prompt,
                },
                ensure_ascii=False,
            )
            return Suspend(
                request_id=new_id("apr"),
                prompt=(
                    f"[{self._executor_id}] 任务 {work_key} 已绑定节点 {exc.runner_id}，该节点当前离线。"
                    "已保持写亲和不迁移，等节点开盖重连后批准或重放即可原地续跑。"
                ),
                session_checkpoint=checkpoint,
                session_id=session.session_id,
                executor_session_id=session.executor_session_id,
            )
        except (AffinityBusyError, NoEligibleRunnerError) as exc:
            return Emit(
                messages=(f"[{self._executor_id}] failed (rate_limit): {exc}",),
                session_id=session.session_id,
                executor_session_id=session.executor_session_id,
                status="failed",
            )

        if policy.deferred is not None:
            call, reason = policy.deferred
            checkpoint = json.dumps(
                {
                    "kind": "remote_sde_tool_defer",
                    "tool_name": call.tool_name,
                    "args": dict(call.args),
                    "reason": reason,
                    "prompt": prompt,
                },
                ensure_ascii=False,
            )
            return Suspend(
                request_id=new_id("apr"),
                prompt=f"[{self._executor_id}] 节点 {result.runner_id} 请求执行工具 {call.tool_name}（原因：{reason}），请批准或拒绝。",
                session_checkpoint=checkpoint,
                session_id=session.session_id,
                executor_session_id=result.executor_session_id,
                telemetry=run_telemetry(result),
            )

        if result.status == "interrupted":
            raise RunCancelled(result.error_summary or "interrupted", telemetry=run_telemetry(result))

        if result.status == "refused":
            return Emit(
                messages=(f"[{self._executor_id}] refused ({result.runner_id}): {result.error_summary or 'refused'}",),
                session_id=session.session_id,
                executor_session_id=result.executor_session_id,
                status="refused",
                telemetry=run_telemetry(result),
            )

        if result.status in ("failed", "timed_out"):
            return Emit(
                messages=(
                    f"[{self._executor_id}] failed on {result.runner_id} ({result.error_kind or result.status}): "
                    f"{result.error_summary or ''}".strip(),
                ),
                session_id=session.session_id,
                executor_session_id=result.executor_session_id,
                status="failed",
                telemetry=run_telemetry(result),
            )

        branch = result.worktree_ref.branch if result.worktree_ref else None
        head_sha = result.worktree_ref.head_sha if result.worktree_ref else None
        # final_text is the CLI's own reply; the excerpt only keeps the start of a long stream.
        summary = (result.final_text or result.stdout_excerpt).strip()
        if result.structured_output and isinstance(result.structured_output.get("summary"), str):
            summary = str(result.structured_output["summary"])

        review_note = ""
        if self._on_branch_ready is not None and branch and head_sha:
            artifact = RemoteBranchArtifact(
                runner_id=result.runner_id,
                work_key=work_key,
                branch=branch,
                head_sha=head_sha,
                summary=summary,
            )
            passed, detail = await self._on_branch_ready(artifact, caps)
            review_note = f"\nReview: {'pass' if passed else 'changes_requested'} — {detail}"

        lines = [
            f"[{self._executor_id}] done on runner={result.runner_id}",
            f"Branch: {branch or 'n/a'} | HEAD: {head_sha or 'n/a'}",
        ]
        if summary:
            lines.append(summary)
        if review_note:
            lines.append(review_note.strip())

        return Emit(
            messages=("\n".join(lines),),
            session_id=session.session_id,
            executor_session_id=result.executor_session_id,
            status="done",
            telemetry=run_telemetry(result),
        )

    async def reclaim_merged(
        self,
        *,
        owner_scope: str,
        work_key: str,
        merged_head_sha: str,
    ) -> ReclaimResult:
        return await self._runner.reclaim_workspace(
            ReclaimRequest(
                namespace="hb",
                project_key=self._project_key,
                owner_scope=owner_scope,
                work_key=work_key,
                merged_head_sha=merged_head_sha,
            )
        )

    async def _run_with_interrupt(
        self,
        req: RunRequest,
        *,
        policy: _RemoteToolPolicy,
        caps: RunCapabilities,
    ) -> RunResult:
        run_task = asyncio.create_task(self._runner.run(req, authorizer=policy.authorize if self._authorize_tools else None))
        sent_interrupt = False
        try:
            while not run_task.done():
                if not sent_interrupt and caps.is_interrupted():
                    sent_interrupt = True
                    await self._runner.interrupt(InterruptRequest(run_id=req.run_id, reason="new_event"))
                await asyncio.sleep(self._interrupt_poll_interval)
            return await run_task
        except asyncio.CancelledError:
            if not run_task.done():
                await self._runner.interrupt(InterruptRequest(run_id=req.run_id, reason="shutdown"))
                try:
                    await run_task
                except BaseException:
                    pass
            raise


def _render_sde_prompt(events: Sequence[Event]) -> str:
    parts: list[str] = []
    for ev in events:
        title = ev.payload.get("title") or ev.payload.get("subject")
        body = ev.payload.get("requirements") or ev.payload.get("body") or ev.payload.get("text")
        if title and body:
            parts.append(f"# {title}\n\n{body}")
        elif body:
            parts.append(str(body))
        elif title:
            parts.append(str(title))
        else:
            parts.append(json.dumps(ev.payload, ensure_ascii=False))
    return "\n\n---\n\n".join(parts)


def _derive_name_hint(work_key: str) -> str | None:
    if "#" in work_key:
        num = work_key.rsplit("#", 1)[1].strip()
        if num.isdigit():
            return f"issue-{num}"
    return None
