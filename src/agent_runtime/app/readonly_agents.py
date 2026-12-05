# Read-only agents ([executors.<id>] readonly = true) on an autonomous node: the shape of the old read-only Runner
# node (docs/runner.md §10) inside the node process. Each Run gets a detached worktree of the project's base branch,
# removed afterwards; the CLI starts with fixed arguments (Read / Grep / Glob only, --restricted, no MCP servers, no
# slash commands); every tool call is refused here unless it is one of those three tools with paths inside that
# worktree, and is then put to the PermissionPort of the Run (the control host's, through the relay).
from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Sequence
from pathlib import Path

from agent_runtime.adapters.executor_cli.executor import CLITemplate
from agent_runtime.adapters.runner_bridge import RunnerExecutorBridge
from agent_runtime.app.config import ProjectConfig
from agent_runtime.core.models import Event, RunOutcome, SessionRef
from agent_runtime.core.ports import ExecutorPort, RunCapabilities
from runner.agent_service import agent_driver
from runner.config import NamespacePolicy, ProjectCheckout, RunnerConfig
from runner.daemon import RunnerDaemon
from runner.transport.in_process import InProcessRunnerClient
from runner.workspace_guard import workspace_read_refusal

# Same caller and namespace as the control host's Runner (app.bootstrap).
_CALLER = "hibernaut"
_NAMESPACE = "hb"
# The node's own slots admit each Run; this only keeps the inner daemon from being the limit.
_CEILING = 1024
_FETCH_SECONDS = 60.0

_log = logging.getLogger(__name__)


class _FreshBase:
    # A query reads origin/<base> as it is now: the node fetches it first (the CLI itself cannot reach the network
    # through its tools). A failed fetch is logged and the Run reads what the checkout already has.
    def __init__(self, inner: RunnerExecutorBridge, checkout: Path, base: str) -> None:
        self._inner = inner
        self._checkout = checkout
        self._base = base

    @property
    def executor_id(self) -> str:
        return self._inner.executor_id

    async def execute(self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities) -> RunOutcome:
        await self._fetch()
        return await self._inner.execute(events, session, caps)

    async def _fetch(self) -> None:
        refspec = f"+refs/heads/{self._base}:refs/remotes/origin/{self._base}"
        try:
            proc = await asyncio.create_subprocess_exec(
                "git", "-C", str(self._checkout), "fetch", "--quiet", "--no-tags", "origin", refspec,
                stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
                env={**os.environ, "GIT_TERMINAL_PROMPT": "0"})
            try:
                _, err = await asyncio.wait_for(proc.communicate(), _FETCH_SECONDS)
            except TimeoutError:
                proc.kill()
                await proc.wait()
                _log.warning("read-only agent: fetching origin/%s in %s timed out", self._base, self._checkout)
                return
        except OSError as exc:
            _log.warning("read-only agent: cannot fetch origin/%s in %s: %s", self._base, self._checkout, exc)
            return
        if proc.returncode:
            _log.warning("read-only agent: fetching origin/%s in %s failed: %s", self._base, self._checkout,
                         err.decode(errors="replace").strip())


class ReadonlyAgents:
    def __init__(self, *, runner_id: str, state_dir: Path) -> None:
        self._runner_id = runner_id
        self._state_dir = state_dir
        self._projects: dict[str, ProjectCheckout] = {}
        self._templates: dict[str, CLITemplate] = {}
        self._daemon: RunnerDaemon | None = None

    def bridge(self, template: CLITemplate, project: ProjectConfig) -> ExecutorPort:
        if not template.readonly:
            raise ValueError(f"executor '{template.name}' is not a read-only agent")
        base = project.delivery.base_branch if project.delivery is not None else "main"
        checkout = Path(project.checkout).expanduser().resolve()
        self._projects[project.name] = ProjectCheckout(
            project_key=project.name, checkout_path=checkout, default_base_ref=f"origin/{base}")
        self._templates[template.name] = template
        daemon = self._runner()
        daemon.reconfigure(projects=self._projects, drivers={
            name: agent_driver(name, t.command) for name, t in self._templates.items()})
        return _FreshBase(RunnerExecutorBridge(
            runner=InProcessRunnerClient(daemon, caller_id=_CALLER, bound_namespace=_NAMESPACE),
            executor_id=template.name,
            project_key=project.name,
            timeout_seconds=template.timeout_seconds,
            executor_calls_tools=True,
            authorize_tools=True,
            readonly=True,
        ), checkout, base)

    def close(self) -> None:
        if self._daemon is not None:
            self._daemon.close()

    def _runner(self) -> RunnerDaemon:
        if self._daemon is None:
            self._state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            self._daemon = RunnerDaemon(
                RunnerConfig(
                    runner_id=self._runner_id,
                    max_concurrent=_CEILING,
                    worktree_backend="git",
                    interactive_surface="none",
                    namespaces={_NAMESPACE: NamespacePolicy(namespace=_NAMESPACE, prefix=_NAMESPACE,
                                                            allowed_callers=(_CALLER,))},
                    projects={},
                    state_dir=self._state_dir,
                    logs_dir=self._state_dir / "logs",
                    readonly_only=True,
                ),
                drivers={},
                tool_guard=workspace_read_refusal,
            )
        return self._daemon
