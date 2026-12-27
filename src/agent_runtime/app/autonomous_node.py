from __future__ import annotations

import argparse
import asyncio
import fcntl
import json
import logging
import os
import resource
import signal
import ssl
import sys
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, cast
from urllib.parse import urlsplit

from agent_runtime import __version__
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon, notice_run_id
from agent_runtime.adapters.autonomous_reclaim import ManagedNodeWorkspaces
from agent_runtime.adapters.autonomous_node import DeliveryAdopter
from agent_runtime.adapters.delivery import NODE_DELIVERY_KEYS, PRDelivery, node_delivery, policy_keys_set
from agent_runtime.adapters.executor_cli.cli_reviewer import CLIReviewer
from agent_runtime.adapters.executor_cli.executor import DEFAULT_CLI_TEMPLATES
from agent_runtime.adapters.executor_cli.orca import OrcaCommandTerminal, OrcaVisibleRunner, TerminalUnavailable
from agent_runtime.adapters.executor_cli.reviewer import CODE_REVIEWER_ROLE, CoderReviewerExecutor, Reviewer
from agent_runtime.adapters.executor_cli.reviewer_pool import ReviewerPool, SwitchNotice
from agent_runtime.adapters.executor_cli.sde import SDEExecutor
from agent_runtime.adapters.executor_cli.worktree import OrcaWorktreeManager
from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.adapters.storage_sqlite.reviewers import SQLiteReviewerStore
from agent_runtime.adapters.storage_sqlite.stores import SQLiteOutboxAdapter, SQLiteSessionStoreAdapter
from agent_runtime.adapters.storage_sqlite.tasks import SQLiteTaskMetadataStore
from agent_runtime.adapters.storage_sqlite.terminals import SQLiteTerminalBindingStore
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore
from agent_runtime.app.config import HibernautConfig, ProjectConfig, RoleConfig, STEWARD_ROLE, load_config, validate_node_executor
from agent_runtime.app.node_executors import node_project_executors
from agent_runtime.app.node_update import (
    COMMIT_LABEL,
    RESTART_EXIT,
    UPDATE_MODES,
    UPDATE_OFF,
    VERSION_LABEL,
    CheckoutFollower,
    NodeUpdateConfig,
    checkout_root,
    follow_main,
    running_commit,
)
from agent_runtime.app.projects import ProjectRouter
from agent_runtime.app.readonly_agents import ReadonlyAgents
from agent_runtime.core.ports import ExecutorPort
from runner.protocol import InteractiveSurfaceKind, WorktreeBackendKind
from runner.service import RELAY_PATH
from runner.transport.auth import read_relay_token
from runner.transport.relay_client import RunnerRelayAgent

_log = logging.getLogger("agent_runtime.autonomous_node")
_LOOPBACK: Final = "127.0.0.1"
_TABLES: Final[Mapping[str, frozenset[str]]] = {
    "runner": frozenset(
        {"runner_id", "max_concurrent", "worktree_backend", "interactive_surface", "state_dir", "labels"}
    ),
    "relay": frozenset({"url", "token_file", "ca_file"}),
    "hibernaut": frozenset({"config_path", "projects", "roles", "executors"}),
    "update": frozenset({"mode", "interval_seconds"}),
}
_OPTIONAL: Final = frozenset({"update"})


@dataclass(frozen=True, slots=True)
class AutonomousNodeServiceConfig:
    runner_id: str
    max_concurrent: int
    worktree_backend: WorktreeBackendKind
    interactive_surface: InteractiveSurfaceKind
    state_dir: Path
    labels: Mapping[str, str]
    relay_url: str
    token_file: Path
    ca_file: Path | None
    hibernaut_config_path: Path
    projects: tuple[str, ...]
    roles: tuple[str, ...]

    executors: tuple[str, ...] = ()
    update: NodeUpdateConfig = UPDATE_OFF

    def ssl_context(self) -> ssl.SSLContext | None:
        if self.ca_file is None:
            return None
        return ssl.create_default_context(cafile=str(self.ca_file))


def _under(base_dir: Path, raw: str) -> Path:
    p = Path(raw).expanduser()
    return p if p.is_absolute() else (base_dir / p).resolve()


def parse_autonomous_node_config(raw: Mapping[str, Any], *, base_dir: Path) -> AutonomousNodeServiceConfig:
    unknown = sorted(set(raw) - set(_TABLES))
    if unknown:
        raise ValueError(f"unknown tables: {', '.join(unknown)}")
    for name, keys in _TABLES.items():
        table = raw.get(name, {} if name in _OPTIONAL else None)
        if not isinstance(table, Mapping):
            raise ValueError(f"[{name}] is required" if table is None else f"[{name}] must be a table")
        extra = sorted(str(k) for k in cast(Mapping[str, Any], table) if k not in keys)
        if extra:
            raise ValueError(f"[{name}] has unknown keys: {', '.join(extra)}")

    runner = cast(Mapping[str, Any], raw["runner"])
    runner_id = str(runner.get("runner_id", "")).strip()
    if not runner_id or "@" in runner_id:
        raise ValueError('runner.runner_id must be a non-empty string without "@"')
    max_concurrent = runner.get("max_concurrent", 2)
    if isinstance(max_concurrent, bool) or not isinstance(max_concurrent, int) or max_concurrent < 1:
        raise ValueError("runner.max_concurrent must be an integer >= 1")
    wb_raw = str(runner.get("worktree_backend", "git"))
    if wb_raw not in ("git", "orca"):
        raise ValueError('runner.worktree_backend must be "git" or "orca"')
    surf_raw = str(runner.get("interactive_surface", "none"))
    if surf_raw not in ("none", "orca"):
        raise ValueError('runner.interactive_surface must be "none" or "orca"')
    state_raw = str(runner.get("state_dir", "")).strip()
    if not state_raw:
        raise ValueError("runner.state_dir is required")
    labels_raw = runner.get("labels", {})
    if not isinstance(labels_raw, Mapping):
        raise ValueError("runner.labels must be a table")
    labels = {str(k): str(v) for k, v in cast(Mapping[Any, Any], labels_raw).items()}

    relay = cast(Mapping[str, Any], raw["relay"])
    url = str(relay.get("url", "")).strip()
    ca_raw = str(relay.get("ca_file", "")).strip()
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        parsed, port = None, None
    loopback = parsed is not None and (parsed.scheme, parsed.netloc) == ("ws", f"{_LOOPBACK}:{port}")
    internal_mesh = (
        parsed is not None
        and parsed.scheme == "ws"
        and bool(parsed.hostname)
        and str(parsed.hostname).endswith(".k3s.internal")
        and not (parsed.username or parsed.password)
    )
    direct = (
        parsed is not None
        and parsed.scheme == "wss"
        and bool(parsed.hostname)
        and port is not None
        and not (parsed.username or parsed.password)
    )
    if parsed is None or not (loopback or internal_mesh or direct) or parsed.path != RELAY_PATH or parsed.query or parsed.fragment:
        raise ValueError(f"relay.url must be ws://{_LOOPBACK}:<port>{RELAY_PATH}, ws://<host>.k3s.internal{RELAY_PATH}, or wss://<host>:<port>{RELAY_PATH}")
    if direct and not ca_raw:
        raise ValueError("relay.ca_file is required with wss")
    if (loopback or internal_mesh) and ca_raw:
        raise ValueError("relay.ca_file is for wss only")
    token_raw = str(relay.get("token_file", "")).strip()
    if not token_raw:
        raise ValueError("relay.token_file is required")

    hb = cast(Mapping[str, Any], raw["hibernaut"])
    hb_cfg_raw = str(hb.get("config_path", "")).strip()
    if not hb_cfg_raw:
        raise ValueError("hibernaut.config_path is required")
    proj_raw = hb.get("projects", [])
    if not isinstance(proj_raw, list) or not all(isinstance(x, str) and x.strip() for x in cast(list[object], proj_raw)):
        raise ValueError("hibernaut.projects must be a list of project names")
    roles_raw = hb.get("roles", [])
    if not isinstance(roles_raw, list) or not all(isinstance(x, str) and x.strip() for x in cast(list[object], roles_raw)):
        raise ValueError("hibernaut.roles must be a list of role names")

    exec_raw = hb.get("executors", [])
    if not isinstance(exec_raw, list) or not all(isinstance(x, str) and x.strip() for x in cast(list[object], exec_raw)):
        raise ValueError("hibernaut.executors must be a list of executor names")
    upd = cast(Mapping[str, Any], raw.get("update", {}))
    mode_raw = upd.get("mode", "off")
    if mode_raw not in UPDATE_MODES:
        raise ValueError(f"update.mode must be one of {', '.join(UPDATE_MODES)}")
    interval = upd.get("interval_seconds", 300)
    if isinstance(interval, bool) or not isinstance(interval, int | float) or interval < 30:
        raise ValueError("update.interval_seconds must be a number >= 30")
    return AutonomousNodeServiceConfig(
        update=NodeUpdateConfig(mode=mode_raw, interval_seconds=float(interval)),
        executors=tuple(str(x).strip() for x in cast(list[object], exec_raw)),
        runner_id=runner_id,
        max_concurrent=max_concurrent,
        worktree_backend=wb_raw,
        interactive_surface=surf_raw,
        state_dir=_under(base_dir, state_raw),
        labels=labels,
        relay_url=url,
        token_file=_under(base_dir, token_raw),
        ca_file=_under(base_dir, ca_raw) if ca_raw else None,
        hibernaut_config_path=_under(base_dir, hb_cfg_raw),
        projects=tuple(str(x).strip() for x in cast(list[object], proj_raw)),
        roles=tuple(str(x).strip() for x in cast(list[object], roles_raw)),
    )


def load_autonomous_node_config(path: Path) -> AutonomousNodeServiceConfig:
    resolved = path.expanduser().resolve()
    return parse_autonomous_node_config(tomllib.loads(resolved.read_text(encoding="utf-8")), base_dir=resolved.parent)


class NodeReviewNotices:
    def __init__(self, db: SQLiteDatabase) -> None:
        self._outbox = SQLiteOutboxAdapter(db)

    def enqueue(self, notice: SwitchNotice, text: str) -> None:
        self._outbox.enqueue(notice.inbox_id, text, metadata={**notice.metadata, "run_id": notice_run_id.get()})

    def pending(self) -> list[dict[str, Any]]:
        return [{"notice_id": msg.message_id, "run_id": msg.metadata["run_id"], "text": msg.content,
                 "task_context": msg.metadata.get("task_context", {}), "session_id": msg.metadata.get("session_id")}
                for msg in self._outbox.fetch_pending()]

    def acknowledged(self, notice_id: str) -> None:
        self._outbox.mark_sent(notice_id)


def _build_node_executors(
    hb_config: HibernautConfig,
    *,
    state_dir: Path,
    project_filter: tuple[str, ...],
    role_filter: tuple[str, ...],
    executor_filter: tuple[str, ...] = (),
    readonly: ReadonlyAgents | None = None,
) -> tuple[dict[str, dict[str, ExecutorPort]], SQLiteDatabase, ManagedNodeWorkspaces]:
    for name in role_filter:
        if name not in hb_config.roles or hb_config.roles[name].sde is None:
            raise ValueError(f"hibernaut.roles: '{name}' must be a configured SDE executor")
    names = (*role_filter, *executor_filter) or hb_config.runner.autonomous.selected or tuple(
        # A Steward needs the hub's state; a [roles] role runs only on the hub.
        name for name, agent in hb_config.agents.items()
        if agent.role != STEWARD_ROLE and not agent.orca_bot
        and (agent.role is None or hb_config.role_specs[agent.role].builtin)
    )
    for name in names:
        validate_node_executor(name, hb_config.agents)
        role = hb_config.agents[name].role
        if role is not None and not hb_config.role_specs[role].builtin:
            raise ValueError(f"autonomous executor '{name}' has role '{role}' from [roles], which runs only on the hub")
    if unknown := set(project_filter) - hb_config.projects.keys():
        raise ValueError(f"unknown autonomous projects: {', '.join(sorted(unknown))}")
    state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    db = SQLiteDatabase(state_dir / "node_runtime.db")
    managed = ManagedNodeWorkspaces(db)
    workspaces = SQLiteWorkspaceStore(db)
    sessions = SQLiteSessionStoreAdapter(db)
    tasks = SQLiteTaskMetadataStore(db)
    deliveries = SQLiteDeliveryStore(db)
    reviewers_store = SQLiteReviewerStore(db)
    notices = NodeReviewNotices(db)
    terminals = SQLiteTerminalBindingStore(db)

    terminal_runner = OrcaVisibleRunner(bindings=terminals)
    cli_terminal = OrcaCommandTerminal()
    templates = {**DEFAULT_CLI_TEMPLATES, **hb_config.executors}

    selected_projects: list[ProjectConfig] = (
        [hb_config.projects[p] for p in project_filter if p in hb_config.projects]
        if project_filter
        else list(hb_config.projects.values())
    )
    if not selected_projects:
        raise ValueError("no matching projects found in hibernaut.config_path")

    executors_by_project: dict[str, dict[str, ExecutorPort]] = {}

    for proj in selected_projects:
        if proj.delivery is not None and (ignored := policy_keys_set(proj.delivery)):
            _log.info("projects.%s.delivery: %s follow the control host, which sends the project's delivery with each "
                      "Run; this node uses only its own %s", proj.name, ", ".join(ignored), ", ".join(NODE_DELIVERY_KEYS))
        wt_mgr = OrcaWorktreeManager(
            workspace_store=workspaces,
            session_store=sessions,
            backend=proj.worktree_backend,
            create_terminal=proj.orca_create_terminal,
            primary_inbox_id=proj.inbox_id,
            isolate_inboxes=proj.serves_multiple_inboxes,
        )
        no_terminal = None if proj.terminal_backend == "orca" else f"project '{proj.name}' has terminal_backend = \"none\""

        def _terminal(role: RoleConfig, *, nt: str | None = no_terminal) -> OrcaVisibleRunner | TerminalUnavailable | None:
            if not role.interactive:
                return None
            return terminal_runner if nt is None else TerminalUnavailable(nt)

        reviewers: dict[str, CoderReviewerExecutor] = {
            name: CoderReviewerExecutor(
                profile=role.profile,
                workspaces=workspaces,
                terminal=_terminal(role),
                tasks=tasks,
                workspace_key=wt_mgr.workspace_key,
            )
            for name, role in hb_config.roles.items()
            if role.role == CODE_REVIEWER_ROLE
        }

        def _reviewer_for(
            name: str,
            *,
            revs: Mapping[str, CoderReviewerExecutor] = reviewers,
            nt: str | None = no_terminal,
        ) -> Reviewer | None:
            if name in revs:
                return revs[name]
            tpl = templates.get(name)
            if tpl is None:
                return None
            return CLIReviewer(template=tpl, terminal=cli_terminal if nt is None else TerminalUnavailable(nt))

        proj_execs: dict[str, ExecutorPort] = dict(reviewers)
        for name, role in hb_config.roles.items():
            if name not in names:
                continue
            if role.sde is not None:
                proj_execs[name] = SDEExecutor(
                    profile=role.profile,
                    options=role.sde,
                    reviewer=(
                        _reviewer_for(role.sde.reviewer)
                        if role.sde.review and isinstance(role.sde.reviewer, str)
                        else None
                    ),
                    pool=(
                        ReviewerPool(
                            configured=role.sde.reviewer,
                            lookup=_reviewer_for,
                            store=reviewers_store,
                            owner=name,
                            table=hb_config.availability.file,
                            cooldown_seconds=hb_config.availability.quota_cooldown_seconds,
                            notify=notices.enqueue,
                        )
                        if role.sde.review
                        else None
                    ),
                    peer_reviewer=next((n for n in (*role.sde.candidates, *reviewers) if n in reviewers), None),
                    worktree_manager=wt_mgr,
                    inbox_checkout_map=ProjectRouter([proj]).inbox_map(lambda project: project.checkout),
                    terminal=_terminal(role),
                    tasks=tasks,
                    delivery=PRDelivery(proj.delivery, deliveries) if proj.delivery is not None else None,
                )
        if names:
            executors_by_project[proj.name] = node_project_executors(
                hb_config, proj, names, roles=proj_execs, worktrees=wt_mgr, visible=terminal_runner, managed=managed,
                readonly=readonly,
            )

    if not executors_by_project:
        raise ValueError("no autonomous executors matched the configured projects and roles")
    return executors_by_project, db, managed


def host_delivery(projects: Mapping[str, ProjectConfig], db: SQLiteDatabase) -> DeliveryAdopter:
    # An SDE on this node delivers by the project's delivery on the control host; this node adds only the remote of its
    # checkout and its git and gh programs (NODE_DELIVERY_KEYS) from its own [projects.<p>.delivery].
    store = SQLiteDeliveryStore(db)

    def adopt(project: str, executor: ExecutorPort, settings: Mapping[str, Any] | None) -> ExecutorPort:
        if not isinstance(executor, SDEExecutor):
            return executor
        if settings is None:
            return executor.with_delivery(None)
        local = projects[project].delivery
        config = node_delivery(f"the control host's projects.{project}.delivery", settings, local)
        return executor.with_delivery(PRDelivery(config, store))

    return adopt


def _lock_state_dir(state_dir: Path) -> int:
    state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(state_dir / "runner.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        raise ValueError(f"another autonomous node holds {state_dir}/runner.lock") from None
    return fd


def _build_daemon(
    config: AutonomousNodeServiceConfig, running: str | None = None,
) -> tuple[AutonomousNodeDaemon, SQLiteDatabase, ReadonlyAgents]:
    hb_config = load_config(config.hibernaut_config_path)
    readonly = ReadonlyAgents(runner_id=config.runner_id, state_dir=config.state_dir / "readonly")
    executors_by_project, db, managed = _build_node_executors(
        hb_config,
        state_dir=config.state_dir,
        project_filter=config.projects,
        role_filter=config.roles, executor_filter=config.executors,
        readonly=readonly,
    )
    daemon = AutonomousNodeDaemon(
        runner_id=config.runner_id,
        max_concurrent=config.max_concurrent,
        executors_by_project=executors_by_project, workspace_free=hb_config.workspace_free,
        worktree_backend=config.worktree_backend,
        interactive_surface=config.interactive_surface,
        # What code the node runs, for the control host's runtime_status.
        labels={**config.labels, VERSION_LABEL: __version__, **({COMMIT_LABEL: running} if running else {})},
        reclaim_handler=managed.reclaim,
        state_dir=config.state_dir,
        adopt_delivery=host_delivery(hb_config.projects, db),
    )
    return daemon, db, readonly


async def serve(config: AutonomousNodeServiceConfig, token: str, stop: asyncio.Event) -> int:
    root = checkout_root()
    running = await asyncio.to_thread(running_commit)
    daemon, db, readonly = _build_daemon(config, running)
    agent = RunnerRelayAgent(
        daemon=daemon,
        hub_url=config.relay_url,
        token=token,
        ssl_context=config.ssl_context(),
        notices=NodeReviewNotices(db),
    )
    stopping = asyncio.ensure_future(stop.wait())
    updating: asyncio.Future[bool] | None = None
    try:
        await agent.start()
        _log.info("autonomous node %s serving %s", config.runner_id, config.relay_url)
        finished = asyncio.ensure_future(agent.wait_finished())
        waits: set[asyncio.Future[Any]] = {stopping, finished}
        if config.update.mode != "off" and running is not None:
            updating = asyncio.ensure_future(follow_main(
                daemon, CheckoutFollower(root, config.update.mode), running,
                host=lambda: agent.host_labels.get(COMMIT_LABEL) or None,
                interval=config.update.interval_seconds, stop=stop,
            ))
            waits.add(updating)
        elif config.update.mode != "off":
            _log.warning("not following main: %s is not a git checkout", root)
        await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        if updating is not None and updating.done() and not updating.cancelled() and updating.result():
            return RESTART_EXIT
        return 0 if stop.is_set() else 1
    finally:
        if updating is not None:
            updating.cancel()
        stopping.cancel()
        await agent.stop()
        await daemon.stop_runs()
        daemon.close()
        readonly.close()
        db.close()
        _log.info("autonomous node %s stopped", config.runner_id)


async def _run(config: AutonomousNodeServiceConfig, token: str) -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    return await serve(config, token, stop)


OPEN_FILES_WANTED: Final = 65536


def raise_open_file_limit(wanted: int = OPEN_FILES_WANTED) -> tuple[int, int] | None:
    # launchd starts a job with a soft limit of 256 open files. The repository checks a delivery runs inherit it, and
    # pytest -n auto then fails with EMFILE in the daemon tests: every delivery from the MBP node failed this way (12-05).
    # Returns (old, new) when the soft limit was raised.
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY or soft >= wanted:
        return None
    for target in (wanted if hard == resource.RLIM_INFINITY else min(wanted, hard), 10240):
        if target <= soft:
            return None
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
        except (ValueError, OSError):
            continue  # macOS refuses more than kern.maxfilesperproc
        return soft, target
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m agent_runtime.app.autonomous_node",
        description="Standalone autonomous executor node",
    )
    parser.add_argument("--config", required=True, type=Path, help="Path to autonomous-node.toml")
    parser.add_argument("--check", action="store_true", help="Validate config, print capabilities JSON, exit")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stderr)
    if (raised := raise_open_file_limit()) is not None:
        logging.getLogger(__name__).info("open file limit raised from %d to %d", *raised)
    try:
        config = load_autonomous_node_config(args.config)
        config.ssl_context()
        token = read_relay_token(config.token_file)
        lock = _lock_state_dir(config.state_dir)
    except (OSError, ValueError, KeyError) as exc:
        print(f"[autonomous-node] {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 2
    try:
        if args.check:
            daemon, db, readonly = _build_daemon(config)
            print(json.dumps(daemon.capabilities_sync().to_dict(), ensure_ascii=False, indent=2))
            daemon.close()
            readonly.close()
            db.close()
            return 0
        return asyncio.run(_run(config, token))
    except (ImportError, AttributeError, ValueError, OSError) as exc:
        print(f"[autonomous-node] {exc}", file=sys.stderr, flush=True)
        return 2
    finally:
        os.close(lock)


if __name__ == "__main__":
    sys.exit(main())
