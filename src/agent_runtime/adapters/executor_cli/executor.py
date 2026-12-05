from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import re
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal, cast

from agent_runtime.adapters.autonomous_protocol import serialize_event
from agent_runtime.adapters.executor_cli.orca import OrcaVisibleRunner
from agent_runtime.adapters.executor_cli.host_mcp import injected_args
from agent_runtime.adapters.executor_cli.process import (
    ProcessTimeout,
    last_text,
    names_path,
    relayed_work_key,
    supervise,
    target_events,
    task_work_key,
)
from agent_runtime.adapters.executor_cli.worktree import OrcaWorktreeManager, WorkspaceIsolationError
from agent_runtime.adapters.gitlab_merge_mcp import merge_client_env, merge_launch
from agent_runtime.adapters.memory_fs import baseline_segments
from agent_runtime.adapters.storage_sqlite.terminals import SQLiteTerminalBindingStore
from agent_runtime.core.models import (
    Emit,
    Event,
    RunOutcome,
    RunTelemetry,
    SessionRef,
    Silent,
    Suspend,
    new_id,
)
from agent_runtime.core.ports import RunCapabilities


def _empty_env() -> dict[str, str]:
    return {}


@dataclass(frozen=True, slots=True)
class CLITemplate:
    name: str
    command: str
    args: tuple[str, ...] = ()
    resume_args: tuple[str, ...] = ()
    env: dict[str, str] = field(default_factory=_empty_env)
    timeout_seconds: float = 300.0
    orca_agent: str | None = None
    # Only CLIReviewer reads it: "orca" runs the review in a visible Orca terminal of the worktree.
    terminal: Literal["none", "orca"] = "none"
    # Read by the worker pool: inboxes running this executor at once, across all projects; None leaves it unlimited.
    max_concurrency: int | None = None
    # Regular expressions; a review that exits non-zero and prints a match has no quota left.
    quota_errors: tuple[str, ...] = ()
    # "stdin": the prompt is written to the CLI's stdin and a bare "{prompt}" argument is dropped, because Linux refuses
    # any single argument of 128 KiB or more and a review prompt carries the whole diff. "argv" for a CLI that cannot
    # read stdin.
    prompt_via: Literal["stdin", "argv"] = "stdin"
    workspace: Literal["managed", "snapshot", "none"] = "managed"
    # A read-only agent (Read / Grep / Glob in a throwaway worktree, each call checked on the node and by the
    # PermissionPort) runs only through app.readonly_agents; this generic CLI executor refuses it.
    readonly: bool = False


# The account's answer once the plan's balance is used up (seen on 2026-11-23). Other CLIs have no default: what they
# print is not known.
_GROK_QUOTA_ERRORS = (r"status 402 Payment Required\): Grok Build usage balance exhausted",)

CLI_TERMINALS: tuple[Literal["none", "orca"], ...] = ("none", "orca")
PROMPT_VIAS: tuple[Literal["stdin", "argv"], ...] = ("stdin", "argv")
# Linux MAX_ARG_STRLEN: 32 pages, the terminating NUL included.
MAX_ARG_BYTES = 32 * 4096

DEFAULT_CLI_TEMPLATES: dict[str, CLITemplate] = {
    "claude": CLITemplate(name="claude", command="claude", args=("-p",)),
    "cursor-agent": CLITemplate(name="cursor-agent", command="cursor-agent", args=("-p",)),
    "grok": CLITemplate(name="grok", command="grok", args=("-p",), quota_errors=_GROK_QUOTA_ERRORS),
    "dsh": CLITemplate(name="dsh", command="dsh", args=("-c",), prompt_via="argv"),
}


_PLACEHOLDER = re.compile(r"\{(prompt|executor_session_id|review_schema)\}")


def render_cli_args(
    args: Sequence[str], *, prompt: str, executor_session_id: str = "", review_schema: str | None = None,
    append_prompt: bool = True,
) -> list[str]:
    # {prompt} is substituted in place; without one the prompt is the last argument. One pass per token, so a
    # placeholder quoted inside the prompt stays as written. {review_schema} is filled only for a review; any
    # other run passes it through literally.
    values = {"prompt": prompt, "executor_session_id": executor_session_id}
    if review_schema is not None:
        values["review_schema"] = review_schema
    rendered: list[str] = []
    prompt_inserted = False
    for token in args:
        if "{prompt}" in token:
            prompt_inserted = True
        rendered.append(_PLACEHOLDER.sub(lambda m: values.get(m.group(1), m.group(0)), token))
    if not prompt_inserted and append_prompt:
        rendered.append(prompt)
    return rendered


class PromptTooLong(ValueError):
    pass


@dataclass(frozen=True)
class CLICall:
    argv: list[str]
    stdin: str | None


def render_cli_call(
    args: Sequence[str], *, prompt: str, prompt_via: Literal["stdin", "argv"] = "stdin",
    executor_session_id: str = "", review_schema: str | None = None,
) -> CLICall:
    # With "stdin" a bare {prompt} argument is dropped and the prompt goes on stdin; a {prompt} inside a longer argument
    # ("--prompt={prompt}") stays in argv as the template asks. Fails before exec rather than with E2BIG.
    if prompt_via == "stdin" and not any("{prompt}" in token and token != "{prompt}" for token in args):
        argv = render_cli_args([t for t in args if t != "{prompt}"], prompt="", executor_session_id=executor_session_id,
                               review_schema=review_schema, append_prompt=False)
        call = CLICall(argv=argv, stdin=prompt)
    else:
        call = CLICall(argv=render_cli_args(args, prompt=prompt, executor_session_id=executor_session_id,
                                            review_schema=review_schema), stdin=None)
    for arg in call.argv:
        if len(arg.encode()) + 1 > MAX_ARG_BYTES:
            raise PromptTooLong(f"an argument of {len(arg.encode())} bytes is over the 128 KiB Linux allows for one "
                                "argument; set prompt_via = \"stdin\" and pass the prompt as a bare \"{prompt}\"")
    return call


class LocalCLIExecutor:
    def __init__(
        self,
        *,
        worktree_manager: OrcaWorktreeManager,
        inbox_checkout_map: Mapping[str, str | Path],
        templates: Mapping[str, CLITemplate] | None = None,
        default_executor: str = "claude",
        interrupt_poll_interval: float = 0.05,
        orca_workspace: bool = False,
        terminal_bindings: SQLiteTerminalBindingStore | None = None,
        visible_runner: OrcaVisibleRunner | None = None,
        # Set for an inbox of no project: every run starts here, without a worktree.
        bound_workdir: str | Path | None = None,
        readonly: bool = False,
        node_local: bool = False,
        host_mcp_profile: Path | None = None,
        gitlab_merge_profile: Path | None = None,
    ) -> None:
        self._bound_workdir = Path(bound_workdir).resolve() if bound_workdir is not None else None
        self._readonly = readonly
        self._node_local = node_local
        self._gitlab_merge_profile = gitlab_merge_profile
        self._host_mcp_profile = host_mcp_profile
        self._orca_workspace = orca_workspace
        self._visible = visible_runner or OrcaVisibleRunner(bindings=terminal_bindings)
        self._worktree_manager = worktree_manager
        # Looked up per run: the configured map also answers inboxes matched by a project's pattern.
        self._inbox_checkout_map = inbox_checkout_map
        merged = dict(DEFAULT_CLI_TEMPLATES)
        if templates:
            merged.update(templates)
        self._templates = merged
        self._default_executor = default_executor
        self._interrupt_poll_interval = interrupt_poll_interval

    @property
    def executor_id(self) -> str:
        return self._default_executor

    async def execute(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
    ) -> RunOutcome:
        if not events:
            return Silent()

        session_id = session.session_id if session is not None else new_id("sess")
        named = self._extract_executor(target_events(events)) or self._default_executor
        if any(t.readonly for n in {named, self._default_executor} if (t := self._templates.get(n)) is not None):
            return Emit(messages=(f"[LocalCLIExecutor] refused: '{named}' is a read-only agent and runs only on a "
                                  "read-only runner",), session_id=session_id, status="refused")

        if self._node_local:
            return await self._node_launch(events, session, caps, session_id)
        return await self._execute_cli(events, session, caps, session_id)

    async def _node_launch(
        self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities, session_id: str,
    ) -> RunOutcome:
        template = self._templates[self._default_executor]
        targets = target_events(events)
        if last_text(targets, "executor") not in (None, template.name):
            return Emit(messages=("CLI template does not match dispatched executor",), status="refused")
        explicit = last_text(targets, "explicit_workdir")
        if explicit:
            inbox = events[0].inbox_id
            key = self._worktree_manager.workspace_key(inbox, task_work_key(events, session))
            record = self._worktree_manager.workspace_record(key)
            if (template.workspace != "managed" or record is None or record.inbox_id != inbox
                    or record.status != "ready" or str(Path(explicit).resolve()) != record.workdir):
                return Emit(messages=("explicit_workdir must be this task's managed workspace",), status="refused")
        envelope = [serialize_event(e) for e in targets]
        # Bind the approval to this deployment command, its arguments, the input and the project.
        digest = hashlib.sha256(json.dumps([template.command, template.args, template.resume_args, template.env,
                                            template.workspace, envelope], sort_keys=True).encode()).hexdigest()
        checkout = self._inbox_checkout_map.get(events[0].inbox_id)
        decision = caps.permissions.check("cli.launch", {
            "executor": template.name, "command": template.command, "args": list(template.args),
            "checkout": str(checkout), "input_hash": digest,
        })
        if decision.action == "block":
            return Emit(messages=(decision.reason,), status="refused", session_id=session_id)
        if decision.action == "defer":
            return Suspend(
                request_id=decision.request_id or new_id("req"), prompt=f"{decision.reason} ({template.name}: {template.command})",
                session_checkpoint=session.checkpoint or "" if session else "", session_id=session_id,
            )
        if template.workspace == "managed":
            return await self._execute_cli(events, session, caps, session_id)
        # Snapshot CLIs never share a mutable directory or Git index with a writer (or another inbox).
        with tempfile.TemporaryDirectory(prefix="hb-cli-") as directory:
            workdir = Path(directory)
            if template.workspace == "snapshot":
                if checkout is None:
                    return Emit(messages=("Snapshot needs a project checkout",), status="failed")
                # git fetches a local repository without sharing objects, refs, configuration or credentials.
                for args in (("clone", "--no-local", "--quiet", "--", str(Path(checkout).resolve()), directory),
                             ("-C", directory, "remote", "remove", "origin")):
                    proc = await asyncio.create_subprocess_exec("git", *args, stdout=asyncio.subprocess.PIPE,
                                                                stderr=asyncio.subprocess.PIPE)
                    _, stderr, code = await self._wait_with_interrupt(proc, caps=caps, timeout_seconds=template.timeout_seconds)
                    if code:
                        return Emit(messages=(f"Cannot prepare CLI snapshot: {stderr.decode(errors='replace')}",),
                                    status="failed", session_id=session_id)
            return await self._execute_cli(events, session, caps, session_id, isolated=workdir)

    async def _execute_cli(
        self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities, session_id: str,
        *, isolated: Path | None = None,
    ) -> RunOutcome:
        inbox_id = events[0].inbox_id
        targets = target_events(events)
        explicit_workdir = self._extract_explicit_workdir(targets)
        if self._bound_workdir is not None:
            refusal = self._bound_refusal(explicit_workdir)
            if refusal is not None:
                return Emit(messages=(f"[LocalCLIExecutor] refused: {refusal}",), session_id=session_id, status="refused")
        work_key = (
            relayed_work_key(targets, session)
            or events[0].correlation_key
            or (session.correlation_key if session is not None else None)
            or f"task:{inbox_id}:{events[0].event_id}"
        )
        if self._node_local:
            work_key = task_work_key(events, session)
        configured = isolated or self._bound_workdir or self._inbox_checkout_map.get(inbox_id)
        primary_checkout = Path(configured).resolve() if configured is not None else None
        if explicit_workdir is None and primary_checkout is None:
            return Emit(
                messages=(f"[LocalCLIExecutor] No primary checkout configured for '{inbox_id}'",),
                session_id=session_id,
                status="failed",
            )

        try:
            workdir = isolated or self._bound_workdir or await asyncio.to_thread(
                self._worktree_manager.resolve_workdir,
                work_key=work_key,
                primary_checkout=primary_checkout or Path(str(explicit_workdir)),
                explicit_workdir=explicit_workdir,
                inbox_id=inbox_id,
            )
        except WorkspaceIsolationError as exc:
            return Emit(messages=(f"[LocalCLIExecutor] refused: {exc}",), session_id=session_id, status="refused")

        executor_name = self._extract_executor(targets) or self._default_executor
        template = self._templates.get(executor_name)
        if template is None:
            return Emit(
                messages=(f"[LocalCLIExecutor] Unknown CLI template '{executor_name}'",),
                session_id=session_id,
                status="failed",
            )

        prompt = self._build_prompt(events, session, caps)
        if self._orca_workspace and template.orca_agent and explicit_workdir is None and isolated is None:
            config_dir = template.env.get("CLAUDE_CONFIG_DIR")
            return await self._visible.run(
                executor_id=template.name,
                agent=template.orca_agent,
                command=template.command,
                workdir=workdir,
                prompt=prompt,
                session=session,
                session_id=session_id,
                events=events,
                caps=caps,
                timeout=template.timeout_seconds,
                transcript_dirs=(config_dir,) if config_dir else (),
            )
        env = dict(os.environ)
        env.update(template.env)
        async with contextlib.AsyncExitStack() as stack:
            raw, native_id = self._selected_args(template, session)
            args = list(raw)
            client = Path(template.command).name
            if client in {"claude", "codex"}:
                if self._gitlab_merge_profile is not None:
                    env = merge_client_env(env)
                try:
                    if self._host_mcp_profile is not None:
                        args = await asyncio.to_thread(injected_args, self._host_mcp_profile, template.command,
                                                       args, workdir, env)
                    if self._gitlab_merge_profile is not None:
                        args = await stack.enter_async_context(merge_launch(
                            self._gitlab_merge_profile, f"hb/{client}/{inbox_id}", session_id,
                            template.command, args, workdir, env, caps.permissions))
                except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
                    return Emit(messages=("Host MCP configuration could not be verified",), session_id=session_id,
                                status="failed")
            try:
                call = render_cli_call(args, prompt=prompt, prompt_via=template.prompt_via,
                                       executor_session_id=native_id)
            except PromptTooLong as exc:
                return Emit(messages=(f"[CLI:{template.name}] {exc}",), session_id=session_id, status="failed")
            proc = await asyncio.create_subprocess_exec(
                template.command,
                *call.argv,
                cwd=str(workdir),
                env=env,
                # An argv prompt leaves stdin inherited, as it was before prompts went on stdin.
                stdin=None if call.stdin is None else asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )

            stdout_bytes, stderr_bytes, returncode = await self._wait_with_interrupt(
                proc,
                caps=caps,
                timeout_seconds=template.timeout_seconds,
                stdin=None if call.stdin is None else call.stdin.encode(),
            )

        stdout = stdout_bytes.decode("utf-8", errors="replace").strip()
        stderr = stderr_bytes.decode("utf-8", errors="replace").strip()

        # For the run ledger: the process's output becomes the Run's log, its exit code and stderr classify a failure.
        telemetry = RunTelemetry(stdout=stdout, stderr=stderr, exit_code=returncode)
        if returncode != 0:
            detail = stderr or stdout or "unknown error"
            return Emit(
                messages=(f"[CLI:{template.name} exit={returncode}] {detail}",),
                session_id=session_id,
                status="failed",
                telemetry=telemetry,
            )

        return replace(self._parse_outcome(stdout, session_id=session_id), telemetry=telemetry)

    def _bound_refusal(self, explicit_workdir: str | None) -> str | None:
        assert self._bound_workdir is not None
        if explicit_workdir is not None and not names_path(explicit_workdir, self._bound_workdir):
            return f"explicit_workdir {explicit_workdir} is not this inbox's workdir {self._bound_workdir}"
        return None if self._bound_workdir.is_dir() else f"workdir {self._bound_workdir} is not a directory"

    def _render_cli_call(
        self,
        template: CLITemplate,
        *,
        prompt: str,
        session: SessionRef | None,
    ) -> CLICall:
        args, native_id = self._selected_args(template, session)
        return render_cli_call(args, prompt=prompt, prompt_via=template.prompt_via, executor_session_id=native_id)

    def _selected_args(self, template: CLITemplate, session: SessionRef | None) -> tuple[tuple[str, ...], str]:
        # Only resume natively when executor_id matches and executor_session_id is present.
        can_resume = (
            session is not None
            and session.executor_id == template.name
            and bool(session.executor_session_id)
            # "<driver>:<id>" is a session of the Runner, held in the Runner's own worktree.
            and not str(session.executor_session_id).startswith(f"{template.name}:")
            and bool(template.resume_args)
        )
        raw_args = template.resume_args if can_resume else template.args
        exec_sid = session.executor_session_id if (can_resume and session is not None) else ""
        return raw_args, exec_sid or ""

    async def _wait_with_interrupt(
        self,
        proc: asyncio.subprocess.Process,
        *,
        caps: RunCapabilities,
        timeout_seconds: float,
        stdin: bytes | None = None,
    ) -> tuple[bytes, bytes, int]:
        try:
            stdout, stderr = await supervise(
                proc,
                proc.communicate(stdin),
                is_interrupted=caps.is_interrupted,
                timeout_seconds=timeout_seconds,
                poll_interval=self._interrupt_poll_interval,
            )
        except ProcessTimeout:
            return b"", f"CLI timed out after {timeout_seconds}s".encode(), 124
        return stdout, stderr, int(proc.returncode or 0)

    def _extract_explicit_workdir(self, events: Sequence[Event]) -> str | None:
        return last_text(events, "explicit_workdir")

    def _extract_executor(self, events: Sequence[Event]) -> str | None:
        return last_text(events, "executor")

    def _build_prompt(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
    ) -> str:
        # The CLI caches the prompt's unchanged start, so what varies between Runs comes after the stable memory.
        baseline = baseline_segments(caps.memory)
        parts = [f"## {name}\n{text}" for name, text in baseline.stable if text]
        if self._bound_workdir is not None and self._readonly:
            parts.append(f"## workdir\n{self._bound_workdir} is shared and read-only: change no file in it.")
        parts.extend(f"## {name}\n{text}" for name, text in baseline.volatile if text)
        if session is not None and session.checkpoint:
            parts.append(f"## session_checkpoint\n{session.checkpoint}")
        serialized_events = [
            {
                "source": e.source,
                "external_id": e.external_id,
                "correlation_key": e.correlation_key,
                "payload": e.payload,
            }
            for e in events
        ]
        parts.append(f"## events\n{json.dumps(serialized_events, ensure_ascii=False)}")
        return "\n\n".join(parts)

    def _parse_outcome(self, stdout: str, *, session_id: str) -> RunOutcome:
        if not stdout:
            return Silent()
        try:
            decoded: object = json.loads(stdout)
        except json.JSONDecodeError:
            return Emit(messages=(stdout,), session_id=session_id)

        if isinstance(decoded, dict):
            parsed = cast(dict[str, Any], decoded)
            raw_exec_sid = parsed.get("executor_session_id") or parsed.get("session_id")
            native_sid = str(raw_exec_sid) if isinstance(raw_exec_sid, str) and raw_exec_sid else None
            kind = str(parsed.get("outcome", "")).lower()
            if kind == "silent":
                return Silent(executor_session_id=native_sid)
            if kind == "suspend":
                return Suspend(
                    request_id=str(parsed.get("request_id") or new_id("req")),
                    prompt=str(parsed.get("prompt") or "需要人工确认"),
                    session_checkpoint=str(parsed.get("session_checkpoint") or "{}"),
                    session_id=session_id,
                    executor_session_id=native_sid,
                )
            if kind == "emit":
                msgs = parsed.get("messages")
                if isinstance(msgs, list) and msgs:
                    return Emit(
                        messages=tuple(str(m) for m in cast(list[object], msgs)),
                        session_id=session_id,
                        executor_session_id=native_sid,
                    )
                return Silent(executor_session_id=native_sid)
            # Support native Claude Code `--output-format json` envelope (`{"result": "...", "session_id": "..."}`).
            result = parsed.get("result")
            if isinstance(result, str):
                text = result.strip()
                if text:
                    return Emit(
                        messages=(text,),
                        session_id=session_id,
                        executor_session_id=native_sid,
                    )
                return Silent(executor_session_id=native_sid)

        return Emit(messages=(stdout,), session_id=session_id)

