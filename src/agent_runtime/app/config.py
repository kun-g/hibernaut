from __future__ import annotations

import asyncio
import dataclasses
import ipaddress
import json
import logging
import math
import re
import sys
import tomllib
import warnings
from collections.abc import AsyncGenerator, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, cast
from urllib.parse import urlparse

from agent_runtime.adapters.channels.ingress import FeishuGroup
from agent_runtime.adapters.delivery import DeliveryConfig, parse_delivery
from agent_runtime.adapters.executor_cli.claude_code import (
    AGENT_PROFILE_KEYS,
    EXECUTOR_KEYS,
    ClaudeCodeLauncher,
    ClaudeCodeProfile,
    parse_launchers,
    parse_profile,
)
from agent_runtime.adapters.executor_cli.declarative import (
    DIRECTORY_KEYS,
    SOUL_FILE,
    DeclarativeSource,
    load_declarative,
    validate_declarative_inline_keys,
)
from agent_runtime.adapters.executor_cli.role_skills import SKILL_FILE
from agent_runtime.adapters.executor_cli.toolsets import (
    ToolsetValidationContext,
    validate_toolset_requirements,
)
from agent_runtime.adapters.executor_cli.executor import CLI_TERMINALS, DEFAULT_CLI_TEMPLATES, PROMPT_VIAS, CLITemplate
from agent_runtime.adapters.executor_cli.orca import registered_checkout
from agent_runtime.adapters.executor_cli.peer_handoff import PeerHandoffConfig
from agent_runtime.adapters.executor_cli.quota import parse_quota_errors
from agent_runtime.adapters.executor_cli.reviewer import CODE_REVIEWER_ROLE
from agent_runtime.adapters.executor_cli.role_spec import BUILTIN_ROLE_SPECS, BUILTIN_ROLES, RoleSpec, parse_role_spec
from agent_runtime.adapters.executor_cli.sde import SDE_OPTION_KEYS, SDE_ROLE, SDEOptions
from agent_runtime.adapters.executor_cli.steward import STEWARD_ROLE
from agent_runtime.adapters.executor_cli.reclaim_sweep import DEFAULT_SWEEP_INTERVAL_SECONDS
from agent_runtime.adapters.executor_cli.worktree import WorktreeBackend
from agent_runtime.adapters.memory_bridge import DEFAULT_GC_INTERVAL_SECONDS
from agent_runtime.adapters.memory_fs import check_inbox_id
from agent_runtime.adapters.permissions.security import (
    PERMISSION_TIERS,
    AutoModePermissionAdapter,
    PermissionTable,
    PermissionTier,
    proxy_service_url,
)
from agent_runtime.app.config_redaction import scrub
from agent_runtime.app.projects import (
    AgentConfig,
    AmbiguousProjectMatch,
    ExpertBinding,
    InboxRule,
    ProjectBinding,
    ProjectRouter,
    SYSTEM_INBOX_PREFIX,
    WorkdirBinding,
    draft_experts,
    parse_inbox_bindings,
    parse_inbox_rules,
    parse_workdir_bindings,
    project_memory_key,
    validate_project_bindings,
    validate_project_rules,
    validate_workdir_bindings,
)
from agent_runtime.app.release_tools import ReleaseConfig, parse_release
from agent_runtime.app.reload import ReloadStatus
from agent_runtime.core.models import (
    LOOK_AROUND, ConfiguredTimer, InboxBinding, InboxRoute, NewEventPolicy, resolve_agent_id, to_utc_iso,
)
from collaboration import ExpertPoolRegistry, ExpertProfile, MemoryMountPlan, default_expert_profiles
from memory_hub import BaselineBudgetConfig, KnowledgeMountConfig, MemoryHubConfig
from memory_hub.models import AccessRole
from memory_hub.partition import sanitize_segment
from runner.cli_drivers import TemplateCLIDriver, ToolHookStyle

_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    db_path: str = "./hibernaut.db"
    # The run ledger's own SQLite file (runs, audits); "" puts ledger.db beside db_path.
    ledger_db_path: str = ""
    memory_root: str = "./agent_memory"
    # The slots of this host as a Runner: [runner.local] max_concurrent ([runtime] max_concurrency is its old name).
    # Runs on relay nodes take none of them.
    max_concurrency: int = 4
    new_event_policy: NewEventPolicy = "defer"
    # default_agent; default_executor is its old name and always holds the same value.
    default_agent: str = "claude"
    default_executor: str = "claude"
    # Background reclaim of merged task worktrees a delivery-time reclaim had to skip; 0 turns it off.
    worktree_sweep_interval_seconds: float = DEFAULT_SWEEP_INTERVAL_SECONDS
    # Inboxes of no project, each with the directory its agents start in; the first that matches applies.
    inbox_bindings: tuple[WorkdirBinding, ...] = ()
    host_mcp_profile: Path | None = None
    gitlab_merge_profile: Path | None = None
    # Time of day (with a UTC offset) when approvals escalated to a person go out with the morning report, unless
    # they block a release or touch data safety; None sends them at once.
    approval_digest_at: time | None = None

    def workdir_binding(self, inbox_id: str) -> WorkdirBinding | None:
        return next((b for b in self.inbox_bindings if b.rule.matches(inbox_id)), None)


@dataclass(frozen=True, slots=True)
class ChannelsConfig:
    host: str = "127.0.0.1"
    port: int = 8080
    mcp_enabled: bool = False
    mcp_token_env: str = "HIBERNAUT_MCP_TOKEN"
    # Directory for the file Outbox (one Markdown file per delivered message); "" leaves it off.
    outbox_dir: str = ""


TerminalBackend = Literal["orca", "none"]
TERMINAL_BACKENDS: tuple[TerminalBackend, ...] = ("orca", "none")
@dataclass(frozen=True, slots=True)
class RepoToolsConfig:
    # Default GitHub owner when the person did not name one.
    owner: str = ""
    allowed_owners: tuple[str, ...] = ()
    # Most bytes the unpacked first version may take on disk.
    max_bytes: int = 512 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class OpsToolsConfig:
    # The workspace's Dokploy script: on macOS it reads its token from the keychain; it redacts what it prints.
    dokploy_script: str = ""
    # Environments that count as staging; every other one, and one that cannot be told, counts as production.
    staging_environments: tuple[str, ...] = ("staging",)
    timeout_seconds: float = 120.0
    # Linux: the Dokploy credential proxy on loopback (deploy/dokploy-proxy) and the file with its client token. Set
    # both or neither; with neither the script uses the macOS keychain.
    dokploy_proxy_url: str = ""
    dokploy_proxy_token_file: str = ""


@dataclass(frozen=True, slots=True)
class OnboardingConfig:
    # Lower-cased GitHub owners in whose repositories the system tools may create the trigger label.
    label_owners: tuple[str, ...] = ()


Handoff = Literal["mcp", "peer"]
HANDOFFS: tuple[Handoff, ...] = ("mcp", "peer")


@dataclass(frozen=True, slots=True)
class ProjectConfig:
    name: str
    # The first literal of inbox_id is the primary inbox for project mappings.
    inbox_id: str
    repo: str
    checkout: str
    worktree_backend: WorktreeBackend = "orca"
    # Where interactive role sessions open; "none" makes interactive roles stop with the reason instead.
    terminal_backend: TerminalBackend = "orca"
    orca_create_terminal: bool = False
    # How interactive Claude Code role sessions get their task and return the result: "mcp" (the launcher's
    # hibernaut_handoff server) or "peer" (peer messages through the [peer] receiver).
    handoff: Handoff = "mcp"
    # Agent of inboxes no binding covers.
    default_agent: str | None = None
    # Hibernaut's PR delivery step for finished SDE tasks; None ends a task with local commits.
    delivery: DeliveryConfig | None = None
    # The project Steward's release_tag; None: the project is not released by Hibernaut.
    release: ReleaseConfig | None = None
    # Every rule routing an inbox to this project; empty means just the primary inbox_id.
    rules: tuple[InboxRule, ...] = ()
    # Which agents each inbox of the project may run; the first binding matching an inbox applies.
    inbox_bindings: tuple[ProjectBinding, ...] = ()
    # The shared experts this project drafts; they come before its own bindings.
    expert_bindings: tuple[ExpertBinding, ...] = ()
    # Every declared agent, for the routing manifest.
    agents: tuple[AgentConfig, ...] = ()
    # Inboxes of this project running at once; None leaves only runtime.max_concurrency.
    max_concurrency: int | None = None
    # What the project is, for a Steward outside it that may send work here.
    description: str = ""
    # [projects.<p>.permissions]: which tools run, go to the Steward first, or wait for a person, over the defaults.
    permissions: PermissionTable | None = None
    # The [bots.<id>] agents this project may hand work to; no other project registers them.
    bots: tuple[str, ...] = ()

    def route(self, inbox_id: str, runtime_default: str | None = None) -> InboxRoute:
        bound = next((b.binding for b in (*self.expert_bindings, *self.inbox_bindings) if b.rule.matches(inbox_id)), None)
        return InboxRoute(project=self.name, binding=bound, has_bindings=bool(self.inbox_bindings),
                          main_inbox=self.inbox_id, entrance=inbox_id == self.inbox_id,
                          steward_inbox=self.inbox_id if self._steward_answers_main(runtime_default) else "")

    def _steward_answers_main(self, runtime_default: str | None) -> bool:
        main = next((b.binding for b in (*self.expert_bindings, *self.inbox_bindings) if b.rule.matches(self.inbox_id)),
                    None)
        name = main.default_agent if main is not None else self.default_agent or runtime_default
        return any(a.name == name and a.role == STEWARD_ROLE for a in self.agents)

    @property
    def inbox_rules(self) -> tuple[InboxRule, ...]:
        return self.rules or (InboxRule.exact(self.inbox_id),)

    @property
    def serves_multiple_inboxes(self) -> bool:
        # Such a project shares one checkout between concurrent inboxes, so every writable task needs its own
        # managed worktree.
        rules = self.inbox_rules
        return len(rules) > 1 or any(r.literal is None for r in rules)


# The built-in roles; a deployment adds its own in [roles.<name>] (adapters/executor_cli/role_spec.py).
ROLES = BUILTIN_ROLES
# Deployment mode shared by every role, as an executor or an agent; visible is the old name of interactive.
ROLE_DEPLOYMENT_KEYS = frozenset({"interactive", "visible"})
# On [executors.<id>] it caps all agents running on that driver together, on [agents.<id>] just that agent.
EXECUTOR_LIMIT_KEYS = frozenset({"max_concurrency"})
# What a read-only agent ([executors.<id>] readonly = true) may set: the CLI it starts and how long and how many.
READONLY_EXECUTOR_KEYS = frozenset({"readonly", "command", "timeout_seconds", "max_concurrency"})
READONLY_CHECKOUT = "readonly"


@dataclass(frozen=True, slots=True)
class RoleConfig:
    role: str
    profile: ClaudeCodeProfile
    sde: SDEOptions | None = None
    # True: every run needs a session a person can join, opened by the project's terminal_backend; without one the
    # run stops with the reason. False: runs are non-interactive.
    interactive: bool = True
    # "readonly": the role works in the main checkout, writes nothing there and never gets a worktree.
    checkout_access: str = ""
    # Steward only: where it runs instead of the project's checkout, and the branch that directory has to be on.
    workdir: str = ""
    branch: str = ""
    max_concurrency: int | None = None


@dataclass(frozen=True, slots=True)
class DeclarativeAgentConfig:
    source: DeclarativeSource
    inbox: str = ""
    workdir: str = ""
    workspace: str = "readonly"
    default_allow_tools: tuple[str, ...] = ()
    toolset_names: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class BotConfig:
    # [bots.<agent_id>]: an agent whose work a bot in Orca does (adapters/executor_cli/orca_bot.py).
    agent_id: str
    bot: str
    # Orca workspace selector, on the bot's machine, where the mailbox terminal opens (e.g. path:/Users/me/workspace).
    worktree: str
    # A paired Orca server (`orca environment list`) when the bot is not on this host's Orca.
    environment: str = ""
    timeout_seconds: float = 8 * 3600.0
    poll_seconds: float = 30.0


_BOT_KEYS = frozenset({"bot", "worktree", "environment", "timeout_minutes", "poll_seconds", "description",
                       "max_concurrency"})


def parse_bots(raw: Any, taken: Iterable[str]) -> tuple[dict[str, BotConfig], dict[str, AgentConfig]]:
    bots: dict[str, BotConfig] = {}
    agents: dict[str, AgentConfig] = {}
    declared = frozenset(taken)
    for name, table in _Table(raw if raw is not None else {}, "bots").tables(_BOT_KEYS).items():
        where = f"bots.{name}"
        if name in declared:
            raise ValueError(f"{where}: an agent or executor named '{name}' is declared already")
        timeout = table.number("timeout_minutes", 480.0)
        poll = table.number("poll_seconds", 30.0)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError(f"{where}.timeout_minutes must be finite and positive")
        if not math.isfinite(poll) or poll <= 0:
            raise ValueError(f"{where}.poll_seconds must be finite and positive")
        bots[name] = BotConfig(agent_id=name, bot=table.text("bot"), worktree=table.text("worktree"),
                               environment=table.text("environment") if "environment" in table.raw else "",
                               timeout_seconds=timeout * 60, poll_seconds=poll)
        agents[name] = AgentConfig(name=name, executor=name, description=table.string("description").strip(),
                                   max_concurrency=_max_concurrency(where, table.raw), orca_bot=bots[name].bot)
    return bots, agents


def _project_bots(name: str, table: _Table, bots: Mapping[str, BotConfig]) -> tuple[str, ...]:
    listed = table.names("bots", ())
    unknown = sorted(set(listed) - bots.keys())
    if unknown:
        raise ValueError(f"projects.{name}.bots: {', '.join(unknown)} not declared in [bots]")
    return tuple(dict.fromkeys(listed))


def _validate_bot_use(projects: Mapping[str, ProjectConfig], runtime: RuntimeConfig,
                      bots: Mapping[str, BotConfig]) -> None:
    # A bot runs only in the projects that list it: a binding elsewhere could never start it.
    for project in projects.values():
        if project.default_agent in bots:
            raise ValueError(f"projects.{project.name}.default_agent '{project.default_agent}' is a bot; a bot takes "
                             "only work forwarded to it, through an inbox binding")
        for bound in (*project.expert_bindings, *project.inbox_bindings):
            named = {bound.binding.default_agent, *bound.binding.agents, *(r.agent for r in bound.binding.rules)}
            stray = sorted(n for n in named if n in bots and n not in project.bots)
            if stray:
                raise ValueError(f"projects.{project.name}.inbox_bindings {bound.binding.inbox!r} names bot "
                                 f"{', '.join(stray)}, which projects.{project.name}.bots does not list")
    if runtime.default_agent in bots:
        raise ValueError(f"runtime.default_agent '{runtime.default_agent}' is a bot")
    for bound in runtime.inbox_bindings:
        named = {bound.binding.default_agent, *bound.binding.agents, *(r.agent for r in bound.binding.rules)}
        stray = sorted(n for n in named if n in bots)
        if stray:
            raise ValueError(f"runtime.inbox_bindings {bound.binding.inbox!r} names bot {', '.join(stray)}; bots "
                             "work only for the projects that list them")


def _max_concurrency(where: str, item: Mapping[str, Any]) -> int | None:
    value = item.get("max_concurrency")
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{where}.max_concurrency must be a positive integer, got {value!r}")
    return value


def _optional_text(where: str, item: Mapping[str, Any], key: str) -> str:
    value = item.get(key)
    if value is None:
        return ""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{where}: {key} must be a non-empty string")
    return value.strip()


def _role_options(role: str) -> frozenset[str]:
    if role == SDE_ROLE:
        return SDE_OPTION_KEYS | ROLE_DEPLOYMENT_KEYS
    if role == STEWARD_ROLE:
        return ROLE_DEPLOYMENT_KEYS | {"checkout_access", "workdir", "branch"}
    return ROLE_DEPLOYMENT_KEYS


def _known_role(raw: object, specs: Mapping[str, RoleSpec]) -> bool:
    return isinstance(raw, str) and raw in specs


def _parse_role(
    name: str, item: dict[str, Any], *, specs: Mapping[str, RoleSpec], launchers: dict[str, ClaudeCodeLauncher],
    anthropic_url: str, base_dir: Path | None, extra_keys: frozenset[str] = frozenset(),
) -> RoleConfig:
    raw_role = item["role"]
    if not _known_role(raw_role, specs):
        raise ValueError(f"executors.{name}: unsupported role '{raw_role}' (supported: {', '.join(sorted(specs))})")
    role = str(raw_role)
    spec = specs[role]
    profile = parse_profile(
        name, item, role=role, launchers=launchers, credential_proxy_url=anthropic_url,
        extra_keys=_role_options(role) | extra_keys, base_dir=base_dir,
        # An agent that lists no skills gets the role's instructions (a built-in role's are its builtin: skill).
        default_skills=spec.instructions,
    )
    if role == STEWARD_ROLE:
        access = item.get("checkout_access", READONLY_CHECKOUT)
        if access != READONLY_CHECKOUT:
            raise ValueError(f"executors.{name}: checkout_access must be \"{READONLY_CHECKOUT}\" for role '{role}'")
        if _interactive(name, {"interactive": False, **item} if "visible" not in item else item):
            raise ValueError(f"executors.{name}: interactive is not supported for role '{role}'; leave it out")
        workdir = _optional_text(f"executors.{name}", item, "workdir")
        return RoleConfig(role=role, profile=profile, interactive=False, checkout_access=access,
                          workdir=_resolve_path(workdir, base_dir) if workdir else "",
                          branch=_optional_text(f"executors.{name}", item, "branch"),
                          max_concurrency=_max_concurrency(f"executors.{name}", item))
    return RoleConfig(role=role, profile=profile, sde=_sde_options(name, item) if role == SDE_ROLE else None,
                      interactive=_interactive(name, item, default=spec.interactive),
                      checkout_access="" if spec.builtin else READONLY_CHECKOUT,
                      max_concurrency=_max_concurrency(f"executors.{name}", item))


_AGENT_KEYS = frozenset({"role", "executor", "description"}) | EXECUTOR_LIMIT_KEYS


def _parse_agent(
    name: str, item: Mapping[str, Any], *, bases: Mapping[str, dict[str, Any]], templates: Mapping[str, CLITemplate],
    specs: Mapping[str, RoleSpec], launchers: dict[str, ClaudeCodeLauncher], anthropic_url: str, base_dir: Path | None,
) -> RoleConfig | CLITemplate:
    # An agent is a role with its own profile on a pure Claude Code executor, or a CLI template under its own name.
    driver = item.get("executor")
    if not isinstance(driver, str) or not driver.strip():
        raise ValueError(f"executors.{name}: executor is required")
    description = item.get("description", "")
    if not isinstance(description, str):
        raise ValueError(f"executors.{name}: description must be a string")
    role = item.get("role")
    if driver in templates:
        if role is not None:
            raise ValueError(
                f"executors.{name}: role '{role}' needs a Claude Code executor; '{driver}' is a CLI template"
            )
        unknown = sorted(set(item) - _AGENT_KEYS)
        if unknown:
            raise ValueError(f"executors.{name}: {', '.join(unknown)} not supported on CLI executor '{driver}'")
        template = templates[driver]
        return dataclasses.replace(template, name=name,
                                   max_concurrency=template.max_concurrency if name == driver else None)
    if driver not in bases:
        raise ValueError(f"executors.{name}: executor '{driver}' is not declared as a role-less [executors.{driver}] "
                         f"(declared: {', '.join(sorted({*bases, *templates})) or 'none'})")
    if role is None:
        raise ValueError(f"executors.{name}: executor '{driver}' needs a role (supported: {', '.join(sorted(specs))})")
    if _known_role(role, specs):
        unknown = sorted(set(item) - _AGENT_KEYS - AGENT_PROFILE_KEYS - _role_options(str(role)))
        if unknown:
            raise ValueError(f"executors.{name}: {', '.join(unknown)} not supported for role '{role}'; "
                             "the driver's own settings belong in [executors]")
    own = {k: v for k, v in item.items() if k not in _AGENT_KEYS or k == "role"}
    merged = {**bases[driver], **own}
    return _parse_role(name, merged, specs=specs, launchers=launchers, anthropic_url=anthropic_url,
                       base_dir=base_dir)


def _as_agent_error(name: str, exc: ValueError) -> ValueError:
    # The profile parsers name their [executors.<id>] table; here the mistake is in [agents.<id>].
    return ValueError(str(exc).replace(f"executors.{name}:", f"agents.{name}:", 1))


def _default_agent(where: str, item: Mapping[str, Any], legacy_key: str) -> str | None:
    found: dict[str, str] = {}
    for key in ("default_agent", legacy_key):
        raw = item.get(key)
        if raw is not None and str(raw).strip():
            found[key] = str(raw).strip()
    if len(set(found.values())) > 1:
        raise ValueError(f"{where}: {legacy_key} is the old name of default_agent and names another agent; keep only "
                         "default_agent")
    return next(iter(found.values()), None)


def _interactive(name: str, item: dict[str, Any], *, default: bool = True) -> bool:
    if "interactive" in item and "visible" in item:
        raise ValueError(f"executors.{name}: both interactive and visible are set; visible is the old name, keep only interactive")
    key = "interactive" if "interactive" in item else "visible"
    value = item.get(key, default)
    if not isinstance(value, bool):
        raise ValueError(f"executors.{name}: {key} must be true or false")
    return value


def _sde_options(name: str, item: dict[str, Any]) -> SDEOptions:
    where = f"executors.{name}"
    defaults = SDEOptions()
    review = item.get("review", defaults.review)
    if not isinstance(review, bool):
        raise ValueError(f"{where}: review must be true or false")
    rounds = item.get("max_review_rounds", defaults.max_review_rounds)
    if isinstance(rounds, bool) or not isinstance(rounds, int) or rounds < 1:
        raise ValueError(f"{where}: max_review_rounds must be a positive integer")
    reviewer = _reviewer_option(where, item.get("reviewer", defaults.reviewer))
    return SDEOptions(review=review, reviewer=reviewer, max_review_rounds=rounds)


def _reviewer_option(where: str, raw: object) -> str | tuple[str, ...]:
    if isinstance(raw, str):
        return raw.strip()
    listed = cast(list[object], raw) if isinstance(raw, list) else []
    names = tuple(n.strip() for n in listed if isinstance(n, str))
    if not names or len(names) != len(listed):
        raise ValueError(f"{where}: reviewer must be an executor name or a non-empty list of them")
    for n, name in enumerate(names):
        if name in names[:n]:
            raise ValueError(f"{where}: reviewer '{name}' is listed twice")
    return names


def _resolve_reviewer(
    name: str, opts: SDEOptions, *, roles: dict[str, RoleConfig], executors: dict[str, CLITemplate],
) -> SDEOptions:
    # A reviewer is a code-reviewer role executor or any CLI template, built-in ones included.
    templates = {**DEFAULT_CLI_TEMPLATES, **executors}
    resolved = SDEOptions(review=opts.review, reviewer=opts.reviewer, max_review_rounds=opts.max_review_rounds)
    if not opts.review:
        return resolved
    choices = sorted({n for n, r in roles.items() if r.role == CODE_REVIEWER_ROLE} | set(templates))
    hint = f"choose a {CODE_REVIEWER_ROLE} executor or a CLI executor ({', '.join(choices)}) or set review = false"
    for target in resolved.candidates:
        where = f"executors.{name}: reviewer '{target}'"
        if target == name:
            raise ValueError(f"{where} is this executor itself; {hint}")
        role = roles.get(target)
        if role is not None and role.role != CODE_REVIEWER_ROLE:
            raise ValueError(f"{where} has role '{role.role}', which cannot review; {hint}")
        if role is None and target not in templates:
            raise ValueError(f"{where} is not a declared executor; {hint}")
    return resolved


@dataclass(frozen=True, slots=True)
class AvailabilityConfig:
    # The availability table another program writes; "" leaves every review candidate available.
    file: str = ""
    # How long a reviewer that ran out of quota is not chosen.
    quota_cooldown_seconds: float = 3600.0


def parse_availability(raw: Any, *, base_dir: Path | None = None) -> AvailabilityConfig:
    defaults = AvailabilityConfig()
    if raw is None:
        return defaults
    if not isinstance(raw, dict):
        raise ValueError("[availability] must be a table")
    section = cast(dict[str, Any], raw)
    unknown = sorted(set(section) - {"file", "quota_cooldown_seconds"})
    if unknown:
        raise ValueError(f"availability: {', '.join(unknown)} not supported")
    path = _optional_text("availability", section, "file")
    cooldown = section.get("quota_cooldown_seconds", defaults.quota_cooldown_seconds)
    if isinstance(cooldown, bool) or not isinstance(cooldown, (int, float)) or not 0 < cooldown < math.inf:
        raise ValueError("availability.quota_cooldown_seconds must be a positive number")
    return AvailabilityConfig(file=_resolve_path(path, base_dir) if path else "",
                              quota_cooldown_seconds=float(cooldown))


@dataclass(frozen=True, slots=True)
class CredentialProxyConfig:
    url: str = ""
    anthropic_service: str = "anthropic"


@dataclass(frozen=True, slots=True)
class GDriveConfig:
    enabled: bool = False
    # The service account key lives only in the external Drive queue proxy; Hibernaut holds a
    # local client token for that proxy and receives queue results, never a Google credential.
    proxy_url: str = ""
    proxy_service: str = "gdrive-queue"
    proxy_token_file: str = ""
    root_folder_id: str = ""
    pending_folder_id: str = ""
    in_progress_folder_id: str = ""
    done_folder_id: str = ""
    failed_folder_id: str = ""
    attachments_folder_id: str = ""
    # Where task attachments are downloaded, outside every worktree; "" puts them next to runtime.db_path.
    attachments_dir: str = ""
    poll_interval_seconds: float = 30.0
    default_inbox_id: str = "default"


SwitchboardMode = Literal["in_process", "relay"]
_SWITCHBOARD_MODES: tuple[SwitchboardMode, ...] = ("in_process", "relay")


@dataclass(frozen=True, slots=True)
class SwitchboardLinkConfig:
    enabled: bool = False
    mode: SwitchboardMode = "in_process"
    # in_process: the switchboard.toml to run inside this process.
    config_path: str | None = None
    consumer_id: str = "hibernaut"
    # relay: the remote hub's ws(s)://.../ws/relay and http(s)://.../mcp endpoints.
    relay_url: str | None = None
    mcp_url: str | None = None
    ca_file: str | None = None


RunnerMode = Literal["in_process", "relay"]
_RUNNER_MODES: tuple[RunnerMode, ...] = ("in_process", "relay")
_TOOL_HOOK_STYLES: tuple[ToolHookStyle, ...] = ("claude", "grok", "cursor-agent")


@dataclass(frozen=True, slots=True)
class RunnerNodeConfig:
    # relay: a node with a token file of its own, and the address it connects from ("" = any address admitted).
    runner_id: str
    token_file: str
    address: str = ""


RemoteBash = Literal["defer", "policy"]


@dataclass(frozen=True, slots=True)
class RunnerSDEConfig:
    # SDE roles whose development turns run on writable relay nodes (runner.worker_service); their review and
    # delivery stay on this host. Empty: every SDE develops here (docs/requirements/writable-sde.md).
    roles: tuple[str, ...] = ()
    # The executor as the nodes declare it ([executors.<id>] in worker-runner.toml).
    executor: str = "sde"
    timeout_seconds: float = 3600.0
    # "policy": the PermissionPort decides, as for a CLI on this host; "defer": every Bash call a policy would allow
    # asks a person instead.
    bash: RemoteBash = "policy"


@dataclass(frozen=True, slots=True)
class RunnerAutonomousConfig:
    # roles preserves the original SDE-only selector. executors accepts all node-local implementations.
    roles: tuple[str, ...] = ()
    timeout_seconds: float = 3600.0
    node_wait_retry_seconds: int = 300
    # N3-A: when True, this host also joins its own Relay Hub as an equalized autonomous peer node.
    include_host_node: bool = False
    executors: tuple[str, ...] = ()

    @property
    def selected(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys((*self.roles, *self.executors)))


@dataclass(frozen=True, slots=True)
class RunnerLinkConfig:
    enabled: bool = False
    mode: RunnerMode = "in_process"
    # The CLI agents that run on the runner; the others keep running as local subprocesses.
    executors: tuple[str, ...] = ()
    timeout_seconds: float = 1800.0
    # How long a Run waits for a node with a free slot (relay: also for nodes to connect) before it fails.
    node_wait_seconds: float = 60.0
    # Added to the permission policy; a tool in neither list, nor in the built-in ones, asks a person.
    allow_tools: frozenset[str] = frozenset()
    block_tools: frozenset[str] = frozenset()
    # Every Run of these executors is read-only, whatever its events ask for.
    readonly_only: bool = False
    # in_process
    runner_id: str = "local"
    max_concurrent: int | None = None
    worktree_backend: WorktreeBackend = "git"
    state_dir: str = ""
    logs_dir: str = ""
    # relay: where this process listens for nodes, and the environment variable (or the owner-only file) holding their
    # shared token.
    listen_host: str = "127.0.0.1"
    listen_port: int = 8790
    token_env: str = "HIBERNAUT_RUNNER_TOKEN"
    token_file: str = ""
    affinity_db_path: str = ""
    # relay beyond loopback: the hub speaks TLS with this certificate and answers only these node addresses.
    tls_cert_file: str = ""
    tls_key_file: str = ""
    allowed_peers: tuple[str, ...] = ()
    # relay: one token per node instead of the shared token_env / token_file.
    nodes: tuple[RunnerNodeConfig, ...] = ()
    # relay, read-only only: a Run no node takes within node_wait_seconds runs here, with the node's fixed read-only
    # CLI (runner.agent_service) at this absolute path. runner_id then names this host in the ledger.
    fallback_command: str = ""
    fallback_model: str = ""
    sde: RunnerSDEConfig = field(default_factory=RunnerSDEConfig)
    autonomous: RunnerAutonomousConfig = field(default_factory=RunnerAutonomousConfig)


_RUNNER_KEYS = frozenset(f.name for f in dataclasses.fields(RunnerLinkConfig))
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})
_RUNNER_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
# A model id as the CLI takes it after --model (sonnet, claude-sonnet-5-5, vendor/model).
_FALLBACK_MODEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/:\[\]-]{0,127}")


@dataclass(frozen=True, slots=True)
class MemoryHTTPToken:
    subject: str
    # The environment variable holding the token; the process takes it out of its environment.
    token_env: str
    role: AccessRole = "readonly"
    allowed_projects: tuple[str, ...] = ("*",)
    allow_kb: bool = False


@dataclass(frozen=True, slots=True)
class MemoryHTTPConfig:
    enabled: bool = False
    listen_host: str = "127.0.0.1"
    listen_port: int = 8795
    tokens: tuple[MemoryHTTPToken, ...] = ()


@dataclass(frozen=True, slots=True)
class MemoryHubLinkConfig:
    default_budget: BaselineBudgetConfig = field(default_factory=BaselineBudgetConfig)
    project_budgets: dict[str, BaselineBudgetConfig] = field(default_factory=dict[str, BaselineBudgetConfig])
    mounts: tuple[KnowledgeMountConfig, ...] = ()
    # inbox_id -> project_key, for inboxes whose id does not name their project.
    inbox_projects: dict[str, str] = field(default_factory=dict[str, str])
    index_dir: str = ""
    max_note_bytes: int = 16_384
    proposal_ttl_days: int = 14
    progress_archive_days: int = 7
    auto_git_commit: bool = False
    # Mechanical GC of every project's memory; 0 turns it off.
    gc_interval_seconds: float = DEFAULT_GC_INTERVAL_SECONDS
    tidy_model: str = ""
    http: MemoryHTTPConfig = field(default_factory=MemoryHTTPConfig)

    def hub_config(self, memory_root: str | Path) -> MemoryHubConfig:
        return MemoryHubConfig(
            memory_root=str(memory_root),
            default_budget=self.default_budget,
            project_budgets=self.project_budgets,
            inbox_project_map=self.inbox_projects,
            mounts=self.mounts,
            index_dir=self.index_dir or None,
            max_note_bytes=self.max_note_bytes,
            proposal_ttl_days=self.proposal_ttl_days,
            progress_archive_days=self.progress_archive_days,
            auto_git_commit=self.auto_git_commit,
        )


@dataclass(frozen=True, slots=True)
class CollaborationTaskboardConfig:
    # Taskboard's MCP endpoint, for follow-up tasks of confirmed closeouts and the digest; "" leaves both without it.
    mcp_url: str = ""
    token_env: str = "HIBERNAUT_TASKBOARD_MCP_TOKEN"


@dataclass(frozen=True, slots=True)
class CollaborationHubConfig:
    enabled: bool = False
    listen_host: str = "127.0.0.1"
    listen_port: int = 8796
    # The path prefix below which a reverse proxy serves it; "" when it has a host name of its own.
    base_path: str = ""
    # The environment variable holding the Owner's token; the process takes it out of its environment.
    token_env: str = "HIBERNAUT_COLLABORATION_TOKEN"
    # Who approvals and confirmations made with that token are recorded as.
    reviewer: str = "owner"


@dataclass(frozen=True, slots=True)
class CollaborationConfig:
    enabled: bool = False
    # Where the Chief of Staff hears of confirmed closeouts: one exact [[runtime.inbox_bindings]] inbox.
    chief_inbox: str = "user:main"
    # Startup memory of one drafted expert, shared out over its mounts.
    expert_budget_chars: int = 6500
    taskboard: CollaborationTaskboardConfig = field(default_factory=CollaborationTaskboardConfig)
    hub: CollaborationHubConfig = field(default_factory=CollaborationHubConfig)
    experts: tuple[ExpertProfile, ...] = ()
    # From when each day the look-around's report is due, a time of day with its UTC offset; None sends none.
    look_around_report_at: time | None = time(8, 30, tzinfo=timezone(timedelta(hours=8)))


@dataclass(frozen=True, slots=True)
class HibernautConfig:
    runtime: RuntimeConfig = field(default_factory=RuntimeConfig)
    channels: ChannelsConfig = field(default_factory=ChannelsConfig)
    executors: dict[str, CLITemplate] = field(default_factory=dict[str, CLITemplate])
    factories: dict[str, str] = field(default_factory=dict[str, str])
    workspace_free: frozenset[str] = frozenset()
    launchers: dict[str, ClaudeCodeLauncher] = field(default_factory=dict[str, ClaudeCodeLauncher])
    credential_proxy: CredentialProxyConfig = field(default_factory=CredentialProxyConfig)
    roles: dict[str, RoleConfig] = field(default_factory=dict[str, RoleConfig])
    # Every role by name: the built-in ones and those of [roles.<name>].
    role_specs: dict[str, RoleSpec] = field(default_factory=lambda: dict(BUILTIN_ROLE_SPECS))
    # Every agent an inbox can run: [agents], [bots], plus [executors] that carry a role or a command (the old form).
    agents: dict[str, AgentConfig] = field(default_factory=dict[str, AgentConfig])
    # Directory-as-Agent / inline declarative agents, loaded fresh on each Run for hot reload.
    declarative_agents: dict[str, DeclarativeAgentConfig] = field(default_factory=dict[str, DeclarativeAgentConfig])
    bots: dict[str, BotConfig] = field(default_factory=dict[str, BotConfig])
    # max_concurrency of the [executors.<id>] that are neither, and only run through agents.
    driver_limits: dict[str, int] = field(default_factory=dict[str, int])
    projects: dict[str, ProjectConfig] = field(default_factory=dict[str, ProjectConfig])
    gdrive: GDriveConfig = field(default_factory=GDriveConfig)
    switchboard: SwitchboardLinkConfig = field(default_factory=SwitchboardLinkConfig)
    peer: PeerHandoffConfig = field(default_factory=PeerHandoffConfig)
    runner: RunnerLinkConfig = field(default_factory=RunnerLinkConfig)
    memory_hub: MemoryHubLinkConfig = field(default_factory=MemoryHubLinkConfig)
    collaboration: CollaborationConfig = field(default_factory=CollaborationConfig)
    onboarding: OnboardingConfig = field(default_factory=OnboardingConfig)
    repo_tools: RepoToolsConfig = field(default_factory=RepoToolsConfig)
    ops_tools: OpsToolsConfig = field(default_factory=OpsToolsConfig)
    availability: AvailabilityConfig = field(default_factory=AvailabilityConfig)
    # The directory relative paths were resolved against (the config file's); "" when parsed without one.
    config_dir: str = ""
    timers: tuple[ConfiguredTimer, ...] = ()
    # Feishu groups whose listed people talk to a system inbox, or to an inbox of one project, directly.
    feishu_groups: tuple[FeishuGroup, ...] = ()

    def expert_plan(self, inbox_id: str) -> MemoryMountPlan | None:
        return next((e.plan for p in self.projects.values() for e in p.expert_bindings if e.rule.matches(inbox_id)), None)


def _parse_timers(raw: object, runtime: RuntimeConfig, projects: Mapping[str, ProjectConfig]) -> tuple[ConfiguredTimer, ...]:
    if not isinstance(raw, list):
        raise ValueError("timers must be an array of tables")
    result: dict[str, ConfiguredTimer] = {}
    router = ProjectRouter(projects.values())
    for i, entry in enumerate(cast(list[object], raw)):
        where = f"timers[{i}]"
        item = _Table(entry, where, frozenset({"name", "inbox_id", "interval_seconds", "enabled", "payload",
                                               "start_at"})).raw
        name = item.get("name")
        if not isinstance(name, str) or not name.strip() or name != name.strip() or name in result:
            raise ValueError(f"{where}.name must be a unique, non-blank name without surrounding whitespace")
        inbox = item.get("inbox_id")
        if not isinstance(inbox, str):
            raise ValueError(f"{where}.inbox_id must be a string")
        sanitize_segment(inbox, field_name=f"{where}.inbox_id")
        bound = runtime.workdir_binding(inbox)
        if bound and bound.person_only:
            raise ValueError(f"{where}: {inbox} has {'system_tools' if bound.system_tools else 'ops_tools'}")
        project = router.resolve(inbox)
        if not bound and (not project or (project.inbox_bindings and not project.route(inbox).binding)):
            raise ValueError(f"{where}.inbox_id {inbox!r} has no binding")
        interval = item.get("interval_seconds")
        if type(interval) is not int or not 1 <= interval <= 2**31 - 1:
            raise ValueError(f"{where}.interval_seconds must be an integer from 1 to 2147483647")
        enabled = item.get("enabled", True)
        if not isinstance(enabled, bool):
            raise ValueError(f"{where}.enabled must be true or false")
        payload = item.get("payload", {})
        if not isinstance(payload, dict):
            raise ValueError(f"{where}.payload must be a table")
        try:
            json.dumps(payload, allow_nan=False)
        except (ValueError, TypeError) as exc:
            raise ValueError(f"{where}.payload must contain JSON values") from exc
        result[name] = ConfiguredTimer(name, inbox, interval, cast(dict[str, Any], payload), enabled,
                                       _timer_start(item.get("start_at"), where))
    return tuple(result.values())


def _validate_pretest_inboxes(runtime: RuntimeConfig, projects: Mapping[str, ProjectConfig]) -> None:
    # Checked like a timer's target: a request queued where nothing is bound would stay pending for good.
    router = ProjectRouter(projects.values())
    for project in projects.values():
        inbox = project.release.pretest_inbox if project.release is not None else ""
        if not inbox:
            continue
        where = f"projects.{project.name}.release.pretest_inbox"
        bound = runtime.workdir_binding(inbox)
        if bound and bound.person_only:
            raise ValueError(f"{where}: {inbox} has {'system_tools' if bound.system_tools else 'ops_tools'}")
        owner = router.resolve(inbox)
        if not bound and (not owner or (owner.inbox_bindings and not owner.route(inbox).binding)):
            raise ValueError(f"{where} {inbox!r} has no binding")


def _timer_start(raw: object, where: str) -> str | None:
    if raw is None:
        return None
    moment: datetime | None = None
    if isinstance(raw, datetime):
        moment = raw
    elif isinstance(raw, str):
        try:
            moment = datetime.fromisoformat(raw)
        except ValueError:
            moment = None
    # A wall-clock time without an offset would move with the host's timezone.
    if moment is None or moment.utcoffset() is None:
        raise ValueError(f"{where}.start_at must be a date and time with a UTC offset, e.g. 2026-12-07T09:40:00+08:00")
    return to_utc_iso(moment)


def _digest_time(raw: object) -> time | None:
    if raw is None:
        return None
    try:
        at = time.fromisoformat(raw) if isinstance(raw, str) else None
    except ValueError:
        at = None
    # A wall-clock time without an offset would move with the host's timezone.
    if at is None or at.utcoffset() is None:
        raise ValueError("runtime.approval_digest_at must be a time of day with a UTC offset, e.g. \"09:00+08:00\"")
    return at


def next_digest_at(at: time, now: datetime) -> str:
    # The first time of day `at` after `now` (an aware datetime), as a to_utc_iso() string.
    local = now.astimezone(at.tzinfo)
    moment = local.replace(hour=at.hour, minute=at.minute, second=at.second, microsecond=0)
    if moment <= local:
        moment += timedelta(days=1)
    return to_utc_iso(moment)


_FEISHU_GROUP_KEYS = frozenset({"chat_id", "inbox_id", "members", "approvers"})


def _open_ids(where: str, raw: object, what: str) -> frozenset[str]:
    names = cast(list[object], raw) if isinstance(raw, list) else []
    if not names or not all(isinstance(m, str) and m.strip() and m == m.strip() for m in names):
        raise ValueError(f"{where} must list the Feishu open ids (ou_...) {what}")
    return frozenset(cast(list[str], names))


def _group_project(
    where: str, inbox: object, runtime: RuntimeConfig, projects: Mapping[str, ProjectConfig],
    agents: Mapping[str, AgentConfig],
) -> str | None:
    # The project whose inbox a group may be bound to; None for no inbox of a project. Its people include partners, so
    # the inbox is one a project Steward alone runs: no shell, and forwards only inside the project.
    if not isinstance(inbox, str) or runtime.workdir_binding(inbox) is not None:
        return None
    try:
        project = ProjectRouter(projects.values()).resolve(inbox)
    except AmbiguousProjectMatch:
        return None
    if project is None:
        return None
    sanitize_segment(inbox, field_name=f"{where}.inbox_id")
    binding = project.route(inbox).binding
    named = (binding.default_agent, *binding.agents) if binding is not None and binding.agents else ()
    if not named or any(name not in agents or agents[name].role != STEWARD_ROLE for name in named):
        raise ValueError(f"{where}.inbox_id {inbox!r} must be covered by an inbox binding of project "
                         f"'{project.name}' whose agents are all listed and all have role = \"{STEWARD_ROLE}\"")
    return project.name


def _parse_feishu_groups(
    raw: object, runtime: RuntimeConfig, projects: Mapping[str, ProjectConfig], agents: Mapping[str, AgentConfig],
) -> tuple[FeishuGroup, ...]:
    if not isinstance(raw, list):
        raise ValueError("feishu_groups must be an array of tables")
    found: dict[str, FeishuGroup] = {}
    for i, item in enumerate(cast(list[object], raw)):
        where = f"feishu_groups[{i}]"
        if not isinstance(item, dict) or cast(dict[str, Any], item).keys() - _FEISHU_GROUP_KEYS:
            raise ValueError(f"{where} must be a table with the known keys {', '.join(sorted(_FEISHU_GROUP_KEYS))}")
        group = cast(dict[str, Any], item)
        chat_id = group.get("chat_id")
        if not isinstance(chat_id, str) or not chat_id.strip() or chat_id != chat_id.strip() or chat_id in found:
            raise ValueError(f"{where}.chat_id must be a unique, non-blank Feishu chat id")
        inbox = group.get("inbox_id")
        bound = runtime.workdir_binding(inbox) if isinstance(inbox, str) else None
        system = bound is not None and bound.system_tools and bound.rule.literal == inbox
        project = None if system else _group_project(where, inbox, runtime, projects, agents)
        # A system inbox admits nothing else from a chat, and a project inbox passes nothing out of its project: an
        # inbox of no project that is no system inbox would take a stranger's words wherever its forward_to reaches.
        if not system and project is None:
            raise ValueError(f"{where}.inbox_id must be the exact pattern of a [[runtime.inbox_bindings]] entry with "
                             f"system_tools, or an inbox of a project, got {inbox!r}")
        assert isinstance(inbox, str)
        members = _open_ids(f"{where}.members", group.get("members"), "whose messages count")
        if system and "approvers" in group:
            raise ValueError(f"{where}.approvers is only for a project group: a system group's members decide")
        # Who decides the approvals of the project's inboxes, outside the group: never a partner just for being in it.
        approvers = (_open_ids(f"{where}.approvers", group.get("approvers"), "who decide the project's approvals")
                     if project is not None else frozenset[str]())
        if any(other.inbox_id == inbox for other in found.values()):
            # A system inbox's cards go to its one group, and a decision counts only from there.
            raise ValueError(f"{where}.inbox_id {inbox!r} already has a group: an inbox takes one group")
        found[chat_id] = FeishuGroup(chat_id=chat_id, inbox_id=inbox, members=members, project=project,
                                     approvers=approvers)
    for project in {g.project for g in found.values() if g.project is not None}:
        # The project's inboxes no group is bound to are decided by who every one of its groups lets decide.
        approvers = [g.approvers for g in found.values() if g.project == project]
        if not approvers[0].intersection(*approvers[1:]):
            raise ValueError(f"feishu_groups of project '{project}' share no approver: nobody could decide the "
                             "approvals of its other inboxes")
    return tuple(found.values())


def _resolve_path(raw: str, base_dir: Path | None) -> str:
    resolved = Path(raw).expanduser()
    if not resolved.is_absolute() and base_dir is not None:
        resolved = base_dir / resolved
    return str(resolved)


def _project_checkout(name: str, item: Mapping[str, Any], repo: str) -> str:
    checkout = str(item.get("checkout") or "").strip()
    if checkout:
        return checkout
    try:
        return registered_checkout(repo)
    except ValueError as exc:
        raise ValueError(f"projects.{name}: checkout is not set, and Orca has none for it: {exc}") from exc


def _outbox_dir(raw: Any, base_dir: Path | None) -> str:
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise ValueError("channels.outbox_dir must be a path string")
    return _resolve_path(raw.strip(), base_dir) if raw.strip() else ""


def _switchboard_url(section: dict[str, Any], key: str, schemes: tuple[str, ...]) -> str | None:
    raw = str(section.get(key) or "").strip()
    if not raw:
        return None
    parsed = urlparse(raw)
    if parsed.scheme not in schemes or not parsed.hostname:
        raise ValueError(f"switchboard.{key} must be a {' or '.join(s + '://' for s in schemes)} URL")
    return raw


_PEER_KEYS = frozenset({"receiver", "state_dir", "config_dirs", "max_resends", "register_timeout_seconds",
                        "exit_timeout_seconds"})


def parse_peer(raw: Any, *, base_dir: Path | None = None) -> PeerHandoffConfig:
    if raw is None:
        return PeerHandoffConfig()
    if not isinstance(raw, dict):
        raise ValueError("[peer] must be a table")
    item = cast(dict[str, Any], raw)
    unknown = sorted(set(item) - _PEER_KEYS)
    if unknown:
        raise ValueError(f"[peer] has unknown keys: {', '.join(unknown)}")
    defaults = PeerHandoffConfig()
    receiver = item.get("receiver", defaults.receiver)
    if not isinstance(receiver, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", receiver):
        raise ValueError("peer.receiver must be a ccpeer receiver name (letters, digits, '_' and '-')")
    state_raw = item.get("state_dir")
    if state_raw is not None and (not isinstance(state_raw, str) or not state_raw.strip()):
        raise ValueError("peer.state_dir must be a path string")
    dirs_raw = item.get("config_dirs")
    if dirs_raw is not None and (not isinstance(dirs_raw, list) or not dirs_raw
                                 or not all(isinstance(d, str) and d.strip() for d in cast(list[object], dirs_raw))):
        raise ValueError("peer.config_dirs must be a non-empty list of paths")

    def number(key: str, default: float) -> float:
        value = item.get(key, default)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"peer.{key} must be a positive number")
        return float(value)

    resends = item.get("max_resends", defaults.max_resends)
    if isinstance(resends, bool) or not isinstance(resends, int) or resends < 0:
        raise ValueError("peer.max_resends must be a non-negative integer")
    return PeerHandoffConfig(
        receiver=receiver,
        state_dir=Path(_resolve_path(state_raw.strip(), base_dir)) if isinstance(state_raw, str) else None,
        config_dirs=(tuple(Path(_resolve_path(str(d).strip(), base_dir)) for d in cast(list[object], dirs_raw))
                     if dirs_raw is not None else defaults.config_dirs),
        max_resends=resends,
        register_timeout=number("register_timeout_seconds", defaults.register_timeout),
        exit_timeout=number("exit_timeout_seconds", defaults.exit_timeout),
    )


def parse_switchboard_link(raw: Any, *, base_dir: Path | None = None) -> SwitchboardLinkConfig:
    if raw is None:
        return SwitchboardLinkConfig()
    if not isinstance(raw, dict):
        raise ValueError("[switchboard] must be a table")
    link = _Table(raw, "switchboard", frozenset(f.name for f in dataclasses.fields(SwitchboardLinkConfig)))
    section = link.raw
    enabled = link.flag("enabled", False)
    mode_raw = str(section.get("mode", "in_process")).strip()
    mode: SwitchboardMode | None = next((m for m in _SWITCHBOARD_MODES if m == mode_raw), None)
    if mode is None:
        raise ValueError('switchboard.mode must be "in_process" or "relay"')
    consumer_id = str(section.get("consumer_id", "hibernaut")).strip()
    if not consumer_id:
        raise ValueError("switchboard.consumer_id must not be empty")
    path_raw = str(section.get("config_path") or "").strip()
    config_path = _resolve_path(path_raw, base_dir) if path_raw else None
    relay_url = _switchboard_url(section, "relay_url", ("ws", "wss"))
    mcp_url = _switchboard_url(section, "mcp_url", ("http", "https"))
    ca_raw = str(section.get("ca_file") or "").strip()
    ca_file = _resolve_path(ca_raw, base_dir) if ca_raw else None
    if enabled and mode == "in_process" and config_path is None:
        raise ValueError("switchboard.enabled needs switchboard.config_path (the switchboard.toml to run in process)")
    if enabled and mode == "relay" and (relay_url is None or mcp_url is None):
        raise ValueError('switchboard.mode = "relay" needs switchboard.relay_url and switchboard.mcp_url')
    return SwitchboardLinkConfig(
        enabled=enabled,
        mode=mode,
        config_path=config_path,
        consumer_id=consumer_id,
        relay_url=relay_url,
        mcp_url=mcp_url,
        ca_file=ca_file,
    )


_OWNER_RE = re.compile(r"[a-z0-9][a-z0-9-]*")


def parse_onboarding(raw: Any) -> OnboardingConfig:
    section = _Table(raw if raw is not None else {}, "onboarding", frozenset({"label_owners"}))
    owners = tuple(dict.fromkeys(owner.lower() for owner in section.names("label_owners", ())))
    for owner in owners:
        if not _OWNER_RE.fullmatch(owner):
            raise ValueError(f"onboarding.label_owners: {owner!r} is not a GitHub owner")
    return OnboardingConfig(label_owners=owners)


def parse_repo_tools(raw: Any, runtime: RuntimeConfig, gdrive: GDriveConfig) -> RepoToolsConfig:
    section = _Table(raw if raw is not None else {}, "repo_tools", frozenset({"owner", "allowed_owners", "max_bytes"}))
    defaults = RepoToolsConfig()
    owner = section.text("owner").lower() if "owner" in section.raw else ""
    if owner and not _OWNER_RE.fullmatch(owner):
        raise ValueError(f"repo_tools.owner: {owner!r} is not a GitHub owner")
    owners = section.names("allowed_owners", (owner,) if owner else ())
    for candidate in owners:
        if not candidate.isascii() or not _OWNER_RE.fullmatch(candidate.lower()):
            raise ValueError(f"repo_tools.allowed_owners: {candidate!r} is not a GitHub owner")
    if "allowed_owners" in section.raw and owner not in {candidate.lower() for candidate in owners}:
        raise ValueError("repo_tools.allowed_owners must include the default [repo_tools] owner")
    found = RepoToolsConfig(owner=owner, allowed_owners=owners, max_bytes=section.count("max_bytes", defaults.max_bytes))
    used = [b.rule.text for b in runtime.inbox_bindings if b.repo_tools]
    if used and not owner:
        raise ValueError(f"repo_tools = true ({', '.join(used)}) needs [repo_tools] owner")
    if used and not (gdrive.proxy_url and gdrive.proxy_token_file):
        # The first version comes from Drive through the credential proxy only; no Google credential is held here.
        raise ValueError(f"repo_tools = true ({', '.join(used)}) needs [gdrive] proxy_url and proxy_token_file")
    return found


_DOKPLOY_PROXY = re.compile(r"http://(127\.0\.0\.1|localhost|\[::1\]):\d{1,5}/?")


def parse_ops_tools(raw: Any, runtime: RuntimeConfig, base_dir: Path | None) -> OpsToolsConfig:
    section = _Table(raw if raw is not None else {}, "ops_tools",
                     frozenset({"dokploy_script", "staging_environments", "timeout_seconds", "dokploy_proxy_url",
                                "dokploy_proxy_token_file"}))
    defaults = OpsToolsConfig()
    script = section.path("dokploy_script", base_dir) if "dokploy_script" in section.raw else ""
    staging = section.names("staging_environments", defaults.staging_environments)
    if not staging:
        raise ValueError("ops_tools.staging_environments must name at least one environment")
    timeout = section.raw.get("timeout_seconds", defaults.timeout_seconds)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout < math.inf:
        raise ValueError("ops_tools.timeout_seconds must be a positive number")
    used = [b.rule.text for b in runtime.inbox_bindings if b.ops_tools]
    if used and not script:
        raise ValueError(f"ops_tools = true ({', '.join(used)}) needs [ops_tools] dokploy_script")
    proxy_url = section.text("dokploy_proxy_url") if "dokploy_proxy_url" in section.raw else ""
    token_file = section.path("dokploy_proxy_token_file", base_dir) if "dokploy_proxy_token_file" in section.raw else ""
    if bool(proxy_url) != bool(token_file):
        missing = "dokploy_proxy_token_file" if proxy_url else "dokploy_proxy_url"
        raise ValueError(f"ops_tools.{missing} is needed as well: the proxy takes both settings or neither")
    if proxy_url and not _DOKPLOY_PROXY.fullmatch(proxy_url):
        raise ValueError(f"ops_tools.dokploy_proxy_url must be http://127.0.0.1:<port> (the proxy is on loopback), "
                         f"got {proxy_url!r}")
    return OpsToolsConfig(dokploy_script=script, staging_environments=tuple(dict.fromkeys(staging)),
                          timeout_seconds=float(timeout), dokploy_proxy_url=proxy_url,
                          dokploy_proxy_token_file=token_file)


def tool_hook_style(agent: AgentConfig, template: CLITemplate) -> ToolHookStyle | None:
    # By the CLI it starts; an executor whose command is a wrapper is recognized by its own name.
    named = (Path(template.command).name, agent.executor)
    return next((style for style in _TOOL_HOOK_STYLES if style in named), None)


def runner_driver(agent: AgentConfig, template: CLITemplate) -> TemplateCLIDriver:
    style = tool_hook_style(agent, template)
    return TemplateCLIDriver(
        executor_id=agent.name,
        driver_kind=style or "custom",
        command=template.command,
        args=template.args,
        resume_args=tuple(a.replace("{executor_session_id}", "{native_session_id}") for a in template.resume_args),
        env=dict(template.env),
        # Claude's json and stream-json output both end in a result object; plain text has no such line.
        supports_stream_json=True,
        calls_tools=True,
        tool_hook=style,
    )


def remote_executors(link: RunnerLinkConfig) -> tuple[str, ...]:
    # Executors whose Runs go to relay nodes; in_process Runs execute on this host.
    return link.executors if link.enabled and link.mode == "relay" else ()


def _remote_limit(name: str, agents: Mapping[str, AgentConfig], templates: Mapping[str, CLITemplate]) -> int | None:
    # [agents.<id>] max_concurrency, or the [executors.<id>] of the same name an agent of the old form is.
    limit = agents[name].max_concurrency
    template = templates.get(name)
    return limit if limit is not None or template is None else template.max_concurrency


def remote_agent_limits(config: HibernautConfig) -> dict[str, int | None]:
    return {n: _remote_limit(n, config.agents, config.executors) for n in remote_executors(config.runner)}


def _local_slots(runner_raw: Any, rt: _Table) -> int:
    local = cast(dict[str, Any], runner_raw).get("local") if isinstance(runner_raw, dict) else None
    legacy = "max_concurrency" in rt.raw
    if local is None:
        if legacy:
            _log.warning("runtime.max_concurrency is the old name of this host's slots; "
                         "write [runner.local] max_concurrent instead")
        return rt.count("max_concurrency", 4)
    if not isinstance(local, dict):
        raise ValueError("[runner.local] must be a table")
    table = cast(dict[str, Any], local)
    unknown = sorted(set(table) - {"max_concurrent"})
    if unknown:
        raise ValueError(f"[runner.local] has unknown keys: {', '.join(unknown)}")
    if legacy:
        raise ValueError("runtime.max_concurrency and runner.local.max_concurrent both set this host's slots; "
                         "keep only [runner.local] max_concurrent")
    value = table.get("max_concurrent", 4)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError("runner.local.max_concurrent must be an integer of at least 1")
    return value


def parse_runner_link(
    raw: Any, *, agents: Mapping[str, AgentConfig], templates: Mapping[str, CLITemplate], base_dir: Path | None = None,
) -> RunnerLinkConfig:
    if raw is None:
        return RunnerLinkConfig()
    if not isinstance(raw, dict):
        raise ValueError("[runner] must be a table")
    # [runner.local] is this host's slots, read into runtime.max_concurrency; it is not part of the link.
    item = {k: v for k, v in cast(dict[str, Any], raw).items() if k != "local"}
    unknown = sorted(set(item) - _RUNNER_KEYS)
    if unknown:
        raise ValueError(f"[runner] has unknown keys: {', '.join(unknown)}")
    defaults = RunnerLinkConfig()
    enabled = item.get("enabled", False)
    if not isinstance(enabled, bool):
        raise ValueError("runner.enabled must be true or false")
    readonly_only = item.get("readonly_only", False)
    if not isinstance(readonly_only, bool):
        raise ValueError("runner.readonly_only must be true or false")
    if "token_env" in item and "token_file" in item:
        raise ValueError("runner.token_env and runner.token_file cannot both be set")
    mode: RunnerMode | None = next((m for m in _RUNNER_MODES if m == item.get("mode", defaults.mode)), None)
    if mode is None:
        raise ValueError('runner.mode must be "in_process" or "relay"')
    backend = item.get("worktree_backend", defaults.worktree_backend)
    if backend not in ("git", "orca"):
        raise ValueError('runner.worktree_backend must be "git" or "orca"')

    def seconds(key: str, default: float, *, zero: bool = False) -> float:
        value = item.get(key, default)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or (
            value < 0 or (value == 0 and not zero)
        ):
            raise ValueError(f"runner.{key} must be a {'non-negative' if zero else 'positive'} number")
        return float(value)

    def text(key: str, default: str) -> str:
        value = item.get(key, default)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"runner.{key} must be a non-empty string")
        return value.strip()

    def path(key: str) -> str:
        return _resolve_path(text(key, ""), base_dir) if key in item else ""

    def names(key: str) -> tuple[str, ...]:
        value = item.get(key, [])
        if not isinstance(value, list) or not all(isinstance(v, str) and v.strip() for v in cast(list[object], value)):
            raise ValueError(f"runner.{key} must be a list of names")
        return tuple(dict.fromkeys(str(v).strip() for v in cast(list[object], value)))

    slots = item.get("max_concurrent")
    if slots is not None and (isinstance(slots, bool) or not isinstance(slots, int) or slots < 1):
        raise ValueError("runner.max_concurrent must be a positive integer")
    port = item.get("listen_port", defaults.listen_port)
    if isinstance(port, bool) or not isinstance(port, int) or not 0 <= port <= 65535:
        raise ValueError("runner.listen_port must be a port number (0 picks a free one)")

    listen_host = text("listen_host", defaults.listen_host)
    tls_cert_file, tls_key_file = path("tls_cert_file"), path("tls_key_file")
    if bool(tls_cert_file) != bool(tls_key_file):
        raise ValueError("runner.tls_cert_file and runner.tls_key_file go together")
    allowed_peers = names("allowed_peers")
    for peer in allowed_peers:
        _ip_address(peer, "runner.allowed_peers")
    nodes = _runner_nodes(item.get("nodes"), base_dir)
    if nodes and ("token_env" in item or "token_file" in item):
        raise ValueError("runner.nodes gives each node its own token; drop runner.token_env and runner.token_file")
    if nodes:
        if "allowed_peers" in item:
            raise ValueError("runner.nodes: write each node's address instead of runner.allowed_peers")
        if any(not n.address for n in nodes) and listen_host not in _LOOPBACK_HOSTS:
            raise ValueError("runner.nodes: beyond loopback every node needs an address")
        allowed_peers = tuple(dict.fromkeys(n.address for n in nodes if n.address))
    if mode == "relay" and listen_host not in _LOOPBACK_HOSTS and not (tls_cert_file and allowed_peers):
        raise ValueError(
            "runner.listen_host beyond loopback needs tls_cert_file, tls_key_file and allowed_peers (or runner.nodes with "
            "an address each): the token would "
            "cross the network in the clear, and any address could try it"
        )
    fallback_command = text("fallback_command", "") if "fallback_command" in item else ""
    fallback_model = text("fallback_model", "") if "fallback_model" in item else ""
    if fallback_model and not fallback_command:
        raise ValueError("runner.fallback_model needs runner.fallback_command")
    if fallback_command:
        if mode != "relay":
            raise ValueError('runner.fallback_command is for mode = "relay" only')
        if not readonly_only:
            raise ValueError("runner.fallback_command needs readonly_only = true: only read-only Runs fall back")
        if not Path(fallback_command).is_absolute():
            raise ValueError("runner.fallback_command must be an absolute path")
        if text("runner_id", defaults.runner_id) == defaults.runner_id:
            raise ValueError(
                'runner.fallback_command needs a runner_id other than "local": it names this host in the ledger, '
                'where "local" means no node answered'
            )
        if "@" in text("runner_id", defaults.runner_id):
            raise ValueError('runner.runner_id cannot contain "@": it ends the session ids made on this host')
        if any(n.runner_id == text("runner_id", defaults.runner_id) for n in nodes):
            raise ValueError("runner.runner_id names this host's fallback; it cannot be a node's runner_id too")
        if fallback_model and not _FALLBACK_MODEL_RE.fullmatch(fallback_model):
            raise ValueError("runner.fallback_model must be a model name")

    sde = _runner_sde(item.get("sde"))
    autonomous = _runner_autonomous(item.get("autonomous"))
    if sde.roles and not (enabled and mode == "relay"):
        raise ValueError('runner.sde.roles needs runner.enabled = true and mode = "relay": writable nodes connect '
                         "through the relay hub")
    if autonomous.selected and not (enabled and mode == "relay"):
        selector = "roles" if autonomous.roles else "executors"
        raise ValueError(f'runner.autonomous.{selector} needs runner.enabled = true and mode = "relay": autonomous nodes '
                         "connect through the relay hub")
    if overlap := sorted(set(sde.roles) & set(autonomous.selected)):
        selector = "roles" if set(overlap) & set(autonomous.roles) else "executors"
        raise ValueError(f"roles {', '.join(overlap)} cannot appear in both runner.sde.roles and runner.autonomous.{selector}")
    gateable = [n for n, t in templates.items() if n in agents and tool_hook_style(agents[n], t) is not None]
    executors = names("executors") if "executors" in item else tuple(n for n in gateable if n not in autonomous.selected)
    if overlap := sorted(set(executors) & set(autonomous.selected)):
        raise ValueError(f"{', '.join(overlap)} cannot appear in both runner.executors and runner.autonomous")
    if enabled:
        if not executors and not sde.roles and not autonomous.selected:
            raise ValueError("runner.executors names no CLI executor to run (claude, grok and cursor-agent have a tool hook)")
        for name in executors:
            if name not in templates or name not in agents:
                reason = "has a role and launches itself" if name in agents else "is not a declared CLI executor"
                raise ValueError(f"runner.executors: '{name}' {reason}")
            if mode == "in_process":
                driver = runner_driver(agents[name], templates[name])  # raises when its arguments override the hook
                if driver.tool_hook is None:
                    raise ValueError(f"runner.executors: '{name}' has no tool hook the runner can authorize its calls with")
    return RunnerLinkConfig(
        enabled=enabled,
        mode=mode,
        executors=executors,
        timeout_seconds=seconds("timeout_seconds", defaults.timeout_seconds),
        node_wait_seconds=seconds("node_wait_seconds", defaults.node_wait_seconds, zero=True),
        allow_tools=frozenset(names("allow_tools")),
        block_tools=frozenset(names("block_tools")),
        readonly_only=readonly_only,
        runner_id=text("runner_id", defaults.runner_id),
        max_concurrent=slots,
        worktree_backend=backend,
        state_dir=path("state_dir"),
        logs_dir=path("logs_dir"),
        listen_host=listen_host,
        listen_port=port,
        token_env=text("token_env", defaults.token_env),
        token_file=path("token_file"),
        affinity_db_path=path("affinity_db_path"),
        tls_cert_file=tls_cert_file,
        tls_key_file=tls_key_file,
        allowed_peers=allowed_peers,
        nodes=nodes,
        fallback_command=fallback_command,
        fallback_model=fallback_model,
        sde=sde,
        autonomous=autonomous,
    )


def _runner_sde(raw: Any) -> RunnerSDEConfig:
    defaults = RunnerSDEConfig()
    if raw is None:
        return defaults
    if not isinstance(raw, dict):
        raise ValueError("[runner.sde] must be a table")
    item = cast(dict[str, Any], raw)
    if extra := sorted(set(item) - {f.name for f in dataclasses.fields(RunnerSDEConfig)}):
        raise ValueError(f"[runner.sde] has unknown keys: {', '.join(extra)}")
    roles = item.get("roles", [])
    if not isinstance(roles, list) or not all(isinstance(r, str) and r.strip() for r in cast(list[object], roles)):
        raise ValueError("runner.sde.roles must be a list of SDE executor names")
    executor = item.get("executor", defaults.executor)
    if not isinstance(executor, str) or not _RUNNER_ID_RE.fullmatch(executor):
        raise ValueError("runner.sde.executor must name the executor the nodes declare")
    timeout = item.get("timeout_seconds", defaults.timeout_seconds)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("runner.sde.timeout_seconds must be a positive number")
    bash = item.get("bash", defaults.bash)
    if bash not in ("defer", "policy"):
        raise ValueError('runner.sde.bash must be "defer" or "policy"')
    return RunnerSDEConfig(roles=tuple(dict.fromkeys(str(r).strip() for r in cast(list[object], roles))),
                           executor=executor, timeout_seconds=float(timeout), bash=bash)


def _validate_runner_sde(runner: RunnerLinkConfig, roles: Mapping[str, RoleConfig]) -> None:
    for name in runner.sde.roles:
        role = roles.get(name)
        if role is None or role.sde is None:
            raise ValueError(f"runner.sde.roles: '{name}' is not an SDE executor")
        if role.interactive:
            # Nodes run headless for now, and interactive work never falls back to a background run.
            raise ValueError(f"runner.sde.roles: '{name}' is interactive; development on a runner node is headless, "
                             f"so set interactive = false on executors.{name}")


def _runner_autonomous(raw: Any) -> RunnerAutonomousConfig:
    defaults = RunnerAutonomousConfig()
    if raw is None:
        return defaults
    if not isinstance(raw, dict):
        raise ValueError("[runner.autonomous] must be a table")
    item = cast(dict[str, Any], raw)
    if extra := sorted(set(item) - {f.name for f in dataclasses.fields(RunnerAutonomousConfig)}):
        raise ValueError(f"[runner.autonomous] has unknown keys: {', '.join(extra)}")
    roles = item.get("roles", [])
    if not isinstance(roles, list) or not all(isinstance(r, str) and r.strip() for r in cast(list[object], roles)):
        raise ValueError("runner.autonomous.roles must be a list of role executor names")
    executors = _Table(item, "runner.autonomous").names("executors", ())
    timeout = item.get("timeout_seconds", defaults.timeout_seconds)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("runner.autonomous.timeout_seconds must be a positive number")
    retry = item.get("node_wait_retry_seconds", defaults.node_wait_retry_seconds)
    if isinstance(retry, bool) or not isinstance(retry, int) or retry <= 0:
        raise ValueError("runner.autonomous.node_wait_retry_seconds must be a positive integer")
    include_host = item.get("include_host_node", defaults.include_host_node)
    if not isinstance(include_host, bool):
        raise ValueError("runner.autonomous.include_host_node must be a boolean")
    return RunnerAutonomousConfig(
        roles=tuple(dict.fromkeys(str(r).strip() for r in cast(list[object], roles))),
        executors=tuple(dict.fromkeys(executors)),
        timeout_seconds=float(timeout),
        node_wait_retry_seconds=retry,
        include_host_node=include_host,
    )


def validate_node_executor(name: str, agents: Mapping[str, AgentConfig]) -> None:
    if name not in agents:
        raise ValueError(f"unknown autonomous executor '{name}'")
    if agents[name].role == STEWARD_ROLE:
        raise ValueError(f"autonomous executor '{name}' requires control hub state (Steward)")


def _validate_runner_autonomous(runner: RunnerLinkConfig, roles: Mapping[str, RoleConfig]) -> None:
    for name in runner.autonomous.roles:
        if name not in roles:
            raise ValueError(f"runner.autonomous.roles: '{name}' is not a declared role executor")
        if roles[name].sde is None:
            raise ValueError(f"runner.autonomous.roles: '{name}' must be an SDE executor")


def _ip_address(value: str, where: str) -> str:
    try:
        ipaddress.ip_address(value)
    except ValueError:
        raise ValueError(f"{where}: {value!r} is not an IP address") from None
    return value


def _runner_nodes(raw: Any, base_dir: Path | None) -> tuple[RunnerNodeConfig, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, dict):
        raise ValueError("[runner.nodes] must be a table of [runner.nodes.<runner_id>]")
    nodes: list[RunnerNodeConfig] = []
    for runner_id, table in cast(dict[str, Any], raw).items():
        where = f"runner.nodes.{runner_id}"
        if not _RUNNER_ID_RE.fullmatch(runner_id):
            raise ValueError(f"{where}: the runner_id cannot be used")
        if not isinstance(table, dict):
            raise ValueError(f"[{where}] must be a table")
        node = cast(dict[str, Any], table)
        if extra := sorted(set(node) - {"token_file", "address"}):
            raise ValueError(f"[{where}] has unknown keys: {', '.join(extra)}")
        token_file = node.get("token_file")
        if not isinstance(token_file, str) or not token_file.strip():
            raise ValueError(f"{where}.token_file is required")
        address = node.get("address", "")
        if not isinstance(address, str):
            raise ValueError(f"{where}.address must be an IP address")
        nodes.append(RunnerNodeConfig(
            runner_id=runner_id, token_file=_resolve_path(token_file.strip(), base_dir),
            address=_ip_address(address.strip(), f"{where}.address") if address.strip() else "",
        ))
    if len({n.token_file for n in nodes}) < len(nodes):
        raise ValueError("runner.nodes: each node needs a token file of its own")
    return tuple(nodes)


def _warn_obsolete(section: dict[str, Any], scope: str, service: str, *keys: str) -> None:
    for key in keys:
        if key in section:
            warnings.warn(
                f"{scope}.{key} is obsolete and ignored. Configure {service} in Switchboard.",
                UserWarning,
                stacklevel=3,
            )


_BUDGET_KEYS = frozenset(f.name for f in dataclasses.fields(BaselineBudgetConfig))
_MOUNT_KEYS = frozenset(f.name for f in dataclasses.fields(KnowledgeMountConfig)) - {"name"}
_MEMORY_HUB_KEYS = frozenset({
    "budget", "projects", "mounts", "inbox_projects", "index_dir", "max_note_bytes", "proposal_ttl_days",
    "progress_archive_days", "auto_git_commit", "gc_interval_seconds", "tidy_model", "http",
})
_MEMORY_ROLES: tuple[AccessRole, ...] = ("readonly", "propose", "admin")


def _permission_tiers(where: str, item: Mapping[str, Any]) -> dict[str, PermissionTier]:
    tiers: dict[str, PermissionTier] = {}
    for tier in PERMISSION_TIERS:
        raw = item.get(tier, [])
        if not isinstance(raw, list) or not all(isinstance(v, str) and v.strip() for v in cast(list[object], raw)):
            raise ValueError(f"{where}.{tier} must be an array of tool names")
        for value in cast(list[str], raw):
            tool = value.strip()
            if tool in tiers:
                raise ValueError(f"{where}: '{tool}' is in both {tiers[tool]} and {tier}")
            tiers[tool] = tier
    return tiers


def _parse_permissions(where: str, raw: object, roles: Iterable[str]) -> PermissionTable:
    table = _Table(raw, where, frozenset({*PERMISSION_TIERS, "roles"}))
    by_role: dict[str, PermissionTable] = {}
    for role, entry in table.table("roles", frozenset(roles)).tables(frozenset(PERMISSION_TIERS)).items():
        by_role[role] = PermissionTable(_permission_tiers(f"{where}.roles.{role}", entry.raw))
    return PermissionTable(_permission_tiers(where, table.raw), by_role)


def _validate_permissions(projects: Mapping[str, ProjectConfig], runner: RunnerLinkConfig) -> None:
    # A project table decides between doing, asking and waiting; it never lifts a block of the code or [runner].
    blocked = AutoModePermissionAdapter.DEFAULT_BLOCK_TOOLS | (runner.block_tools if runner.enabled else frozenset[str]())
    for name, project in projects.items():
        table = project.permissions
        if table is None:
            continue
        for where, tiers in ((f"projects.{name}.permissions", table.tiers),
                             *((f"projects.{name}.permissions.roles.{r}", t.tiers) for r, t in table.roles.items())):
            lifted = sorted(t for t, tier in tiers.items() if tier != "block" and t in blocked)
            if lifted:
                raise ValueError(f"{where}: {', '.join(lifted)} is blocked for every project and stays blocked")
            waitless = sorted(t for t, tier in tiers.items()
                              if tier in ("steward", "person") and t in AutoModePermissionAdapter.WAITLESS_TOOLS)
            if waitless:
                raise ValueError(f"{where}: {', '.join(waitless)} can only be allowed or blocked; its caller never "
                                 "waits for an answer")


class _Table:
    # One table of a section: typed reads that name the offending key.
    def __init__(self, raw: Any, where: str, keys: frozenset[str] | None = None) -> None:
        if not isinstance(raw, dict):
            raise ValueError(f"[{where}] must be a table")
        self.raw = cast(dict[str, Any], raw)
        self.where = where
        unknown = sorted(set(self.raw) - keys) if keys is not None else []
        if unknown:
            raise ValueError(f"[{where}] has unknown keys: {', '.join(unknown)}")

    def table(self, key: str, keys: frozenset[str] | None = None) -> _Table:
        return _Table(self.raw.get(key, {}), f"{self.where}.{key}", keys)

    def tables(self, keys: frozenset[str] | None = None) -> dict[str, _Table]:
        return {str(name): self.table(name, keys) for name in self.raw}

    def string(self, key: str, default: str = "") -> str:
        value = self.raw.get(key, default)
        if not isinstance(value, str):
            raise ValueError(f"{self.where}.{key} must be a string")
        return value

    def text(self, key: str, default: str | None = None) -> str:
        value = self.raw.get(key, default)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{self.where}.{key} must be a non-empty string")
        return value.strip()

    def path(self, key: str, base_dir: Path | None) -> str:
        return _resolve_path(self.text(key), base_dir)

    def flag(self, key: str, default: bool) -> bool:
        value = self.raw.get(key, default)
        if not isinstance(value, bool):
            raise ValueError(f"{self.where}.{key} must be true or false")
        return value

    def count(self, key: str, default: int, *, least: int = 1) -> int:
        value = self.raw.get(key, default)
        if isinstance(value, bool) or not isinstance(value, int) or value < least:
            raise ValueError(f"{self.where}.{key} must be an integer of at least {least}")
        return value

    def number(self, key: str, default: float) -> float:
        value = self.raw.get(key, default)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{self.where}.{key} must be a number")
        try:
            return float(value)
        except OverflowError as exc:
            raise ValueError(f"{self.where}.{key} is too large") from exc

    def names(self, key: str, default: tuple[str, ...]) -> tuple[str, ...]:
        value = self.raw.get(key, list(default))
        if not isinstance(value, list) or not all(isinstance(v, str) and v.strip() for v in cast(list[object], value)):
            raise ValueError(f"{self.where}.{key} must be a list of strings")
        return tuple(str(v).strip() for v in cast(list[object], value))


def _segment(value: str, where: str) -> str:
    # Project keys and mount names are path and URI segments.
    if sanitize_segment(value, field_name=where) != value:
        raise ValueError(f"{where}: '{value}' may only hold letters, digits, '.', '_' and '-'")
    return value


def _memory_budget(table: _Table, base: BaselineBudgetConfig) -> BaselineBudgetConfig:
    return dataclasses.replace(base, **{key: table.count(key, getattr(base, key)) for key in _BUDGET_KEYS})


def _memory_mount(name: str, table: _Table, base_dir: Path | None) -> KnowledgeMountConfig:
    defaults = KnowledgeMountConfig(name=name, root="")
    if table.text("mode", defaults.mode) != "readonly":
        raise ValueError(f'{table.where}.mode must be "readonly"')
    return KnowledgeMountConfig(
        name=_segment(name, table.where),
        root=table.path("root", base_dir),
        include_globs=table.names("include_globs", defaults.include_globs),
        exclude_globs=table.names("exclude_globs", defaults.exclude_globs),
        max_file_bytes=table.count("max_file_bytes", defaults.max_file_bytes),
    )


def _memory_http(table: _Table) -> MemoryHTTPConfig:
    defaults = MemoryHTTPConfig()
    tokens: list[MemoryHTTPToken] = []
    entries = table.table("tokens").tables(frozenset({"token_env", "role", "allowed_projects", "allow_kb"}))
    for subject, entry in entries.items():
        role: AccessRole | None = next((r for r in _MEMORY_ROLES if r == entry.raw.get("role", "readonly")), None)
        if role is None:
            raise ValueError(f"{entry.where}.role must be one of {', '.join(_MEMORY_ROLES)}")
        projects = entry.names("allowed_projects", ("*",))
        if role == "admin" and "*" not in projects:
            # The service lets an admin approve any proposal and collect any project.
            raise ValueError(f"{entry.where}: role \"admin\" reaches every project; leave allowed_projects out")
        tokens.append(MemoryHTTPToken(
            subject=subject, token_env=entry.text("token_env"), role=role, allowed_projects=projects,
            allow_kb=entry.flag("allow_kb", False),
        ))
    enabled = table.flag("enabled", False)
    if enabled and not tokens:
        raise ValueError(f"{table.where}.enabled needs at least one [{table.where}.tokens.<subject>]")
    return MemoryHTTPConfig(
        enabled=enabled, listen_host=table.text("listen_host", defaults.listen_host),
        listen_port=_port(table, defaults.listen_port),
        tokens=tuple(tokens),
    )


def parse_memory_hub(raw: Any, *, base_dir: Path | None = None) -> MemoryHubLinkConfig:
    if raw is None:
        return MemoryHubLinkConfig()
    defaults = MemoryHubLinkConfig()
    section = _Table(raw, "memory_hub", _MEMORY_HUB_KEYS)
    budget = _memory_budget(section.table("budget", _BUDGET_KEYS), defaults.default_budget)
    interval = section.raw.get("gc_interval_seconds", defaults.gc_interval_seconds)
    if isinstance(interval, bool) or not isinstance(interval, (int, float)) or not math.isfinite(interval) or interval < 0:
        raise ValueError("memory_hub.gc_interval_seconds must be finite and not negative (0 turns it off)")
    inbox_projects = section.table("inbox_projects")
    return MemoryHubLinkConfig(
        default_budget=budget,
        project_budgets={
            _segment(key, table.where): _memory_budget(table.table("budget", _BUDGET_KEYS), budget)
            for key, table in section.table("projects").tables(frozenset({"budget"})).items()
        },
        mounts=tuple(
            _memory_mount(name, table, base_dir)
            for name, table in section.table("mounts").tables(_MOUNT_KEYS).items()
        ),
        inbox_projects={
            str(inbox): _segment(inbox_projects.text(inbox), f"memory_hub.inbox_projects.{inbox}")
            for inbox in inbox_projects.raw
        },
        index_dir=section.path("index_dir", base_dir) if "index_dir" in section.raw else "",
        max_note_bytes=section.count("max_note_bytes", defaults.max_note_bytes),
        proposal_ttl_days=section.count("proposal_ttl_days", defaults.proposal_ttl_days),
        progress_archive_days=section.count("progress_archive_days", defaults.progress_archive_days),
        auto_git_commit=section.flag("auto_git_commit", defaults.auto_git_commit),
        gc_interval_seconds=float(interval),
        tidy_model=section.string("tidy_model").strip(),
        http=_memory_http(section.table("http", frozenset({"enabled", "listen_host", "listen_port", "tokens"}))),
    )


def _port(table: _Table, default: int) -> int:
    port = table.count("listen_port", default, least=0)
    if port > 65535:
        raise ValueError(f"{table.where}.listen_port must be a port number (0 picks a free one)")
    return port


def parse_collaboration(
    raw: Any, experts_raw: Any, *, agents: Mapping[str, AgentConfig]
) -> CollaborationConfig:
    if raw is None:
        if experts_raw is not None:
            raise ValueError("[experts] needs [collaboration] enabled = true")
        return CollaborationConfig()
    section = _Table(raw, "collaboration", frozenset({"enabled", "chief_inbox", "expert_budget_chars", "taskboard", "hub",
                                                      "look_around_report_at"}))
    if not section.flag("enabled", False):
        if experts_raw is not None:
            raise ValueError("[experts] needs [collaboration] enabled = true")
        return CollaborationConfig()
    defaults = CollaborationConfig()
    board = section.table("taskboard", frozenset({"mcp_url", "token_env"}))
    mcp_url = board.text("mcp_url") if "mcp_url" in board.raw else ""
    if mcp_url and not mcp_url.startswith(("http://", "https://")):
        raise ValueError(f"{board.where}.mcp_url must be an http(s) URL")
    hub = section.table("hub", frozenset({"enabled", "listen_host", "listen_port", "base_path", "token_env", "reviewer"}))
    base_path = hub.text("base_path") if hub.raw.get("base_path", "") != "" else ""
    if base_path and not re.fullmatch(r"(/[A-Za-z0-9._-]+)+", base_path):
        raise ValueError(f"{hub.where}.base_path must be a path such as \"/hub\", without a slash at the end")
    return CollaborationConfig(
        enabled=True,
        chief_inbox=section.text("chief_inbox", defaults.chief_inbox),
        expert_budget_chars=section.count("expert_budget_chars", defaults.expert_budget_chars, least=1000),
        taskboard=CollaborationTaskboardConfig(
            mcp_url=mcp_url, token_env=board.text("token_env", defaults.taskboard.token_env)
        ),
        hub=CollaborationHubConfig(
            enabled=hub.flag("enabled", False),
            listen_host=hub.text("listen_host", defaults.hub.listen_host),
            listen_port=_port(hub, defaults.hub.listen_port),
            base_path=base_path,
            token_env=hub.text("token_env", defaults.hub.token_env),
            reviewer=hub.text("reviewer", defaults.hub.reviewer),
        ),
        experts=_parse_experts({} if experts_raw is None else experts_raw, agents),
        look_around_report_at=_report_at(section.raw.get("look_around_report_at"), defaults.look_around_report_at),
    )


def _report_at(raw: object, default: time | None) -> time | None:
    if raw is None:
        return default
    if raw == "":
        return None
    try:
        at = time.fromisoformat(raw) if isinstance(raw, str) else raw
    except ValueError:
        at = None
    # A time of day without an offset would move with the host's timezone.
    if not isinstance(at, time) or at.utcoffset() is None:
        raise ValueError('collaboration.look_around_report_at must be a time of day with a UTC offset, such as '
                         '"08:30+08:00", or "" for no report')
    return at


def _parse_experts(raw: Any, agents: Mapping[str, AgentConfig]) -> tuple[ExpertProfile, ...]:
    known = {p.role_id: p for p in default_expert_profiles()}
    keys = frozenset({"agent", "display_name", "skills", "quality_gates", "max_concurrency", "allow_direct_channel"})
    experts: list[ExpertProfile] = []
    for role, table in _Table(raw, "experts").tables(keys).items():
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", role):
            raise ValueError(f"experts.{role}: a role is lower-case letters, digits, '_' and '-'")
        base = known.get(role) or ExpertProfile(
            agent_id=f"pool:{role}", role_id=role, display_name=role, executor_id="", skills=(), quality_gates=()
        )
        agent = table.text("agent", base.agent_id)
        if agent not in agents:
            raise ValueError(f"experts.{role}: agent '{agent}' is not declared in [agents]")
        taken = next((e.role_id for e in experts if e.agent_id == agent), None)
        if taken is not None:
            raise ValueError(f"experts.{role}: agent '{agent}' already is expert '{taken}'")
        experts.append(dataclasses.replace(
            base, agent_id=agent, executor_id=agents[agent].executor,
            display_name=table.text("display_name", base.display_name),
            skills=table.names("skills", base.skills),
            quality_gates=table.names("quality_gates", base.quality_gates),
            max_concurrency=table.count("max_concurrency", base.max_concurrency),
            allow_direct_channel=table.flag("allow_direct_channel", base.allow_direct_channel),
        ))
    return tuple(experts)


def _draft(
    project: ProjectConfig, item: Mapping[str, Any], collaboration: CollaborationConfig, pool: ExpertPoolRegistry,
    memory_keys: Mapping[str, str | None],
) -> ProjectConfig:
    where = f"projects.{project.name}"
    table = _Table(item, where)
    roles, readonly = (table.names(key, ()) for key in ("experts", "expert_readonly_projects"))
    if not roles and not readonly:
        return project
    if not collaboration.enabled:
        raise ValueError(f"{where}.experts needs [collaboration] enabled = true")
    for key, names in (("experts", roles), ("expert_readonly_projects", readonly)):
        twice = sorted({n for n in names if names.count(n) > 1})
        if twice:
            raise ValueError(f"{where}.{key} lists {', '.join(twice)} twice")
    for name in readonly:
        if name == project.name or memory_keys.get(name) is None:
            raise ValueError(f"{where}.expert_readonly_projects: '{name}' is not another project whose primary inbox_id "
                             "is proj:<project>")
    return dataclasses.replace(project, expert_bindings=draft_experts(
        project.name, roles, inbox_id=project.inbox_id, inbox_rules=project.inbox_rules, manual=project.inbox_bindings,
        readonly_projects=tuple(key for name in readonly if (key := memory_keys[name]) is not None),
        pool=pool, budget_chars=collaboration.expert_budget_chars,
    ))


def _validate_collaboration(config: HibernautConfig) -> None:
    link = config.collaboration
    if not link.enabled:
        return
    chief = next((b for b in config.runtime.inbox_bindings if b.rule.literal == link.chief_inbox), None)
    if chief is None or chief.system_tools:
        raise ValueError(f"collaboration.chief_inbox: {link.chief_inbox!r} is not the exact pattern of a "
                         "[[runtime.inbox_bindings]] entry without system_tools")
    if config.runtime.workdir_binding(link.chief_inbox) is not chief:
        raise ValueError(f"collaboration.chief_inbox: an earlier binding matches {link.chief_inbox!r} first")
    for inbox, key in config.memory_hub.inbox_projects.items():
        plan = config.expert_plan(inbox)
        if plan is not None and plan.project_key != key:
            raise ValueError(f"memory_hub.inbox_projects.{inbox}: the inbox belongs to an expert drafted into "
                             f"'{plan.project_key}'")
    if not link.hub.enabled or not link.hub.listen_port:
        return
    http = config.memory_hub.http
    for used, port, where in (
        (http.enabled, http.listen_port, "memory_hub.http.listen_port"),
        (True, config.channels.port, "channels.port"),
    ):
        if used and port == link.hub.listen_port:
            raise ValueError(f"collaboration.hub.listen_port is {where}")


def _parse_contents(contents: bytes, path: Path) -> HibernautConfig:
    raw = tomllib.loads(contents.decode("utf-8"))
    if not raw:
        raise ValueError("empty configuration")
    try:
        return parse_config(raw, base_dir=path.resolve().parent)
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError, RuntimeError, OSError) as exc:
        # Scrub against these exact bytes. The watched file may already be a different revision.
        raise ValueError(scrub(str(exc), raw)) from None


def load_config(path: str | Path, *, reloads: ReloadStatus | None = None) -> HibernautConfig:
    path = Path(path)
    contents = path.read_bytes()
    config = _parse_contents(contents, path)
    if reloads is not None:
        reloads.settle(reloads.seen(contents))
    return config


async def config_changes(
    path: Path,
    stop: asyncio.Event,
    interval: float = 1.0,
    reloads: ReloadStatus | None = None,
) -> AsyncGenerator[HibernautConfig, None]:
    # What is yielded is settled in `reloads` by whoever activates it.
    previous: bytes | None = None
    missing = False
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
            return
        except TimeoutError:
            pass
        try:
            contents = path.read_bytes()
        except OSError as exc:
            if not missing:
                print(
                    f"[config] Cannot read {path}: {exc.strerror}; keeping current settings.",
                    file=sys.stderr,
                    flush=True,
                )
            missing = True
            continue
        missing = False
        if contents == previous:
            continue
        previous = contents
        version = reloads.seen(contents) if reloads is not None else ""
        error = ""
        config: HibernautConfig | None = None
        try:
            # Resolving an implicit project checkout queries the local Orca registry.
            config = await asyncio.to_thread(_parse_contents, contents, path)
        except ValueError as exc:
            error = str(exc)
        # Parsing takes a while, and an editor knows no lock: a version that is gone by now is not used.
        try:
            replaced = path.read_bytes() != contents
        except OSError:
            replaced = True
        if replaced:
            # It may also come back as it was.
            previous = None
            continue
        if config is None:
            print(f"[config] Invalid {path} ({error}); keeping current settings.", file=sys.stderr, flush=True)
            if reloads is not None:
                reloads.settle(version, f"invalid configuration ({error})")
            continue
        yield config
        if reloads is not None and not reloads.settled(version):
            # Dropped, as the file had changed again. It may be back as it was.
            previous = None


def parse_role_specs(table: _Table, base_dir: Path | None) -> dict[str, RoleSpec]:
    # [roles.<name>]: a role written as data, run by the generic role executor; built-in names stay built in.
    specs = dict(BUILTIN_ROLE_SPECS)
    for name, entry in table.tables().items():
        if name in specs:
            raise ValueError(f"roles.{name}: '{name}' is a built-in role; give the new role another name")
        specs[name] = parse_role_spec(name, entry.raw, base_dir=base_dir or Path.cwd(), where=f"roles.{name}")
    return specs


def parse_config(raw: dict[str, Any], *, base_dir: Path | None = None) -> HibernautConfig:
    # base_dir anchors relative paths such as role skills; load_config passes the config file's directory.
    root = _Table(raw, "hibernaut", frozenset({
        "runtime", "channels", "credential_proxy", "launchers", "executors", "agents", "projects", "gdrive",
        "timers", "feishu_groups", "switchboard", "peer", "runner", "memory_hub", "collaboration", "experts",
        "onboarding", "repo_tools", "ops_tools", "availability", "roles", "bots",
    }))
    rt = root.table("runtime", frozenset(f.name for f in dataclasses.fields(RuntimeConfig)) |
                    {"poll_mode", "poll_interval_seconds"})
    rt_raw = rt.raw
    policy = str(rt_raw.get("new_event_policy", "defer"))
    if policy not in ("defer", "fold", "interrupt"):
        raise ValueError(f"Unsupported new_event_policy: {policy}")
    _warn_obsolete(rt_raw, "runtime", "GitHub ingress", "poll_mode", "poll_interval_seconds")

    runtime_default = _default_agent("runtime", rt_raw, "default_executor") or "claude"
    host_profile = rt.text("host_mcp_profile") if "host_mcp_profile" in rt_raw else ""
    if host_profile and not Path(host_profile).is_absolute():
        raise ValueError("runtime.host_mcp_profile must be an absolute path")
    merge_profile = rt.text("gitlab_merge_profile") if "gitlab_merge_profile" in rt_raw else ""
    if merge_profile and not Path(merge_profile).is_absolute():
        raise ValueError("runtime.gitlab_merge_profile must be an absolute path")
    runtime = RuntimeConfig(
        gitlab_merge_profile=Path(merge_profile) if merge_profile else None,
        host_mcp_profile=Path(host_profile) if host_profile else None,
        db_path=rt.string("db_path", "./hibernaut.db"),
        ledger_db_path=rt.string("ledger_db_path"),
        memory_root=rt.string("memory_root", "./agent_memory"),
        max_concurrency=_local_slots(raw.get("runner"), rt),
        new_event_policy=policy,
        default_agent=runtime_default,
        default_executor=runtime_default,
        worktree_sweep_interval_seconds=rt.number("worktree_sweep_interval_seconds", DEFAULT_SWEEP_INTERVAL_SECONDS),
        approval_digest_at=_digest_time(rt_raw.get("approval_digest_at")),
    )

    sweep = runtime.worktree_sweep_interval_seconds
    if not math.isfinite(sweep) or sweep < 0:
        raise ValueError("runtime.worktree_sweep_interval_seconds must be finite and not negative (0 turns it off)")

    ch = root.table("channels", frozenset(f.name for f in dataclasses.fields(ChannelsConfig)) | {
        "github_webhook_secret_env", "github_token_env", "feishu_app_id_env", "feishu_app_secret_env",
        "feishu_verification_token_env", "feishu_default_chat_id",
    })
    ch_raw = ch.raw
    _warn_obsolete(ch_raw, "channels", "GitHub ingress", "github_webhook_secret_env", "github_token_env")
    _warn_obsolete(ch_raw, "channels", "Feishu", "feishu_app_id_env", "feishu_app_secret_env",
                   "feishu_verification_token_env", "feishu_default_chat_id")
    channels = ChannelsConfig(
        host=ch.string("host", "127.0.0.1"),
        port=ch.count("port", 8080, least=0),
        mcp_enabled=ch.flag("mcp_enabled", False),
        mcp_token_env=ch.string("mcp_token_env", "HIBERNAUT_MCP_TOKEN"),
        outbox_dir=_outbox_dir(ch_raw.get("outbox_dir"), base_dir),
    )

    if channels.port > 65535:
        raise ValueError("channels.port must be at most 65535")
    proxy = root.table("credential_proxy", frozenset({"url", "anthropic_service"}))
    credential_proxy = CredentialProxyConfig(
        url=proxy.string("url").strip(),
        anthropic_service=proxy.string("anthropic_service", "anthropic").strip(),
    )
    if credential_proxy.url and not credential_proxy.url.startswith(("http://", "https://")):
        raise ValueError("credential_proxy.url must be an http(s) URL")
    if not credential_proxy.anthropic_service:
        raise ValueError("credential_proxy.anthropic_service must not be empty")
    anthropic_url = (
        proxy_service_url(credential_proxy.url, credential_proxy.anthropic_service) if credential_proxy.url else ""
    )
    # Launchers come only from this trusted deployment file; events cannot name a command.
    launchers = parse_launchers(root.table("launchers").raw)

    role_specs = parse_role_specs(root.table("roles"), base_dir)

    executors: dict[str, CLITemplate] = {}
    factories: dict[str, str] = {}
    free: set[str] = set()
    roles: dict[str, RoleConfig] = {}
    # Pure drivers: no role and no command, so nothing to run until an agent picks them.
    bases: dict[str, dict[str, Any]] = {}
    base_limits: dict[str, int] = {}
    for name, table_entry in root.table("executors").tables().items():
        item = table_entry.raw
        if "factory" in item:
            factory = _Table(item, f"executors.{name}", frozenset({"factory", "workspace_lease"}))
            target = factory.text("factory")
            module, _, symbol = target.partition(":")
            if not symbol.isidentifier() or not all(part.isidentifier() for part in module.split(".")):
                raise ValueError(f"executors.{name}.factory must be module:callable")
            factories[name] = target
            if not factory.flag("workspace_lease", True):
                free.add(name)
            continue
        if item.get("role") is not None:
            roles[str(name)] = _parse_role(str(name), item, specs=role_specs, launchers=launchers,
                                           anthropic_url=anthropic_url, base_dir=base_dir, extra_keys=EXECUTOR_LIMIT_KEYS)
            continue
        if "command" not in item:
            unknown = sorted(set(item) - EXECUTOR_KEYS - EXECUTOR_LIMIT_KEYS)
            if unknown:
                raise ValueError(f"executors.{name}: {', '.join(unknown)} not supported without a role or a command")
            profile_item = {k: v for k, v in item.items() if k not in EXECUTOR_LIMIT_KEYS}
            parse_profile(str(name), profile_item, role=CODE_REVIEWER_ROLE, launchers=launchers,
                          credential_proxy_url=anthropic_url, base_dir=base_dir)
            bases[str(name)] = profile_item
            base_limit = _max_concurrency(f"executors.{name}", item)
            if base_limit is not None:
                base_limits[str(name)] = base_limit
            continue
        cli_keys = frozenset(f.name for f in dataclasses.fields(CLITemplate)) - {"name"}
        readonly = item.get("readonly", False)
        if not isinstance(readonly, bool):
            raise ValueError(f"executors.{name}.readonly must be true or false")
        if readonly:
            # Its launch arguments, tools and workspace are fixed by the read-only runner, not by this table.
            cli_keys = READONLY_EXECUTOR_KEYS
            command = item.get("command")
            if not isinstance(command, str) or not Path(command).is_absolute():
                raise ValueError(f"executors.{name}.command must be an absolute path for a read-only agent")
            free.add(name)
        table_entry = _Table(item, f"executors.{name}", cli_keys)
        env_raw = table_entry.table("env").raw
        args = item.get("args", [])
        resume = item.get("resume_args", [])
        for key, values in (("args", args), ("resume_args", resume)):
            if not isinstance(values, list) or not all(isinstance(arg, str) for arg in cast(list[object], values)):
                raise ValueError(f"executors.{name}.{key} must be an array of strings")
        orca_agent = item.get("orca_agent")
        if orca_agent is not None and (not isinstance(orca_agent, str) or not orca_agent.strip()):
            raise ValueError(f"Invalid orca_agent for '{name}'")
        timeout = table_entry.number("timeout_seconds", 300.0)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError(f"Invalid timeout_seconds for '{name}'")
        cli_terminal = item.get("terminal", "none")
        if cli_terminal not in CLI_TERMINALS:
            raise ValueError(
                f"executors.{name}: unsupported terminal {cli_terminal!r} (supported: {', '.join(CLI_TERMINALS)})"
            )
        prompt_via = item.get("prompt_via", "stdin")
        if prompt_via not in PROMPT_VIAS:
            raise ValueError(
                f"executors.{name}: unsupported prompt_via {prompt_via!r} (supported: {', '.join(PROMPT_VIAS)})"
            )
        workspace = item.get("workspace", "managed")
        if workspace not in ("managed", "snapshot", "none"):
            raise ValueError(f"executors.{name}.workspace must be managed, snapshot or none")
        executors[str(name)] = CLITemplate(
            workspace=workspace,
            name=str(name),
            command=table_entry.text("command"),
            args=tuple(args),
            resume_args=tuple(resume),
            env={str(k): str(v) for k, v in env_raw.items()},
            timeout_seconds=timeout,
            orca_agent=orca_agent,
            terminal=cli_terminal,
            max_concurrency=_max_concurrency(f"executors.{name}", item),
            quota_errors=parse_quota_errors(f"executors.{name}", item.get("quota_errors")),
            prompt_via=prompt_via,
            readonly=readonly,
        )

    agents: dict[str, AgentConfig] = {
        name: AgentConfig(name=name, executor=name, role=role_cfg.role, model=role_cfg.profile.model,
                          effort=role_cfg.profile.effort, checkout_access=role_cfg.checkout_access)
        for name, role_cfg in roles.items()
    }
    agents.update({name: AgentConfig(name=name, executor=name) for name in executors})
    agents.update({name: AgentConfig(name=name, executor=name) for name in factories})
    legacy = frozenset(agents)
    templates = dict(executors)
    declarative_agents: dict[str, DeclarativeAgentConfig] = {}

    def _resolve_from(agent_id: str, raw_path: object) -> Path:
        if not isinstance(raw_path, str) or not raw_path.strip():
            raise ValueError(f"agents.{agent_id}.from must be a non-empty path")
        path = Path(raw_path.strip()).expanduser()
        if path.is_absolute():
            return path.resolve()
        root = (base_dir or Path.cwd()).resolve()
        resolved = (root / path).resolve()
        if not resolved.is_relative_to(root):
            raise ValueError(f"agents.{agent_id}.from: path {raw_path!r} escapes the allowed directory {root}")
        return resolved

    def _executor_base(agent_id: str, raw_name: object, *, declarative: bool) -> tuple[str, dict[str, Any]]:
        if raw_name is None:
            name = "claude-code"
        elif isinstance(raw_name, str) and raw_name.strip():
            name = raw_name.strip()
        else:
            raise ValueError(f"agents.{agent_id}.executor must be a non-empty string")
        if name in templates:
            if declarative:
                raise ValueError(f"agents.{agent_id}: declarative agents need a Claude Code driver, not CLI executor '{name}'")
            return name, {}
        if name in bases:
            return name, bases[name]
        if name == "claude-code":
            return name, {}
        if declarative:
            raise ValueError(f"agents.{agent_id}: executor '{name}' is not a declared Claude Code driver")
        raise ValueError(f"agents.{agent_id}: executor '{name}' is not declared")

    workflow_sde_keys = frozenset({
        "workflow", "executor", "description", "model", "effort", "skills", "interactive", "visible", "review",
        "reviewer", "max_review_rounds", "max_concurrency", "env", "from",
    })
    declarative_markers = frozenset({"from", "inbox", "instructions", "toolsets", "report", "workspace"})
    for name, item in raw.get("agents", {}).items():
        agent_id = str(name)
        if not isinstance(item, dict):
            raise ValueError(f"agents.{agent_id} must be a table")
        entry = cast(dict[str, Any], item)
        if agent_id in legacy and entry.get("executor") != agent_id:
            raise ValueError(f"agents.{agent_id}: [executors.{agent_id}] already declares an agent of that name")
        agent_limit = _max_concurrency(f"agents.{agent_id}", entry)
        if "workflow" in entry:
            if "role" in entry:
                raise ValueError(f"agents.{agent_id}: workflow and role cannot both be set")
            if entry.get("workflow") != "sde":
                raise ValueError(f"agents.{agent_id}.workflow must be \"sde\", got {entry.get('workflow')!r}")
            unknown = sorted(set(entry) - workflow_sde_keys)
            if unknown:
                raise ValueError(f"agents.{agent_id}: {', '.join(unknown)} not supported with workflow = \"sde\"")
            driver, base_item = _executor_base(agent_id, entry.get("executor"), declarative=True)
            own = {k: v for k, v in entry.items() if k not in ("workflow", "max_concurrency", "from")}
            if "from" in entry:
                directory = _resolve_from(agent_id, entry["from"])
                if not directory.is_dir():
                    raise ValueError(f"agents.{agent_id}.from: agent directory {directory} does not exist or is not a directory")
                docs = [p for p in (directory / SOUL_FILE, directory / SKILL_FILE) if p.is_file()]
                if not docs:
                    raise ValueError(f"agents.{agent_id}.from: {directory} needs {SOUL_FILE} or {SKILL_FILE}")
                existing = own.get("skills")
                if existing is not None and (not isinstance(existing, list)
                                             or not all(isinstance(x, str) for x in cast(list[object], existing))):
                    raise ValueError(f"agents.{agent_id}.skills must be a list of paths")
                own["skills"] = [*(cast(list[str], existing) if existing is not None else ()), *(str(p) for p in docs)]
            role_item = {**base_item, **own, "role": "sde"}
            try:
                role_cfg = _parse_role(agent_id, role_item, specs=role_specs, launchers=launchers,
                                       anthropic_url=anthropic_url, base_dir=base_dir)
            except ValueError as exc:
                raise _as_agent_error(agent_id, exc) from exc
            description = str(entry.get("description", "")).strip()
            roles[agent_id] = role_cfg
            agents[agent_id] = AgentConfig(
                name=agent_id, executor=driver, role=role_cfg.role, model=role_cfg.profile.model,
                effort=role_cfg.profile.effort, checkout_access=role_cfg.checkout_access, description=description,
                max_concurrency=agent_limit,
            )
            continue
        is_declarative = "role" not in entry and any(k in entry for k in declarative_markers)
        if is_declarative:
            validate_declarative_inline_keys(agent_id, entry)
            directory = _resolve_from(agent_id, entry["from"]) if "from" in entry else None
            driver, base_item = _executor_base(agent_id, entry.get("executor"), declarative=True)
            inbox_raw = entry.get("inbox")
            if inbox_raw is not None and (not isinstance(inbox_raw, str) or not inbox_raw.strip()):
                raise ValueError(f"agents.{agent_id}.inbox must be a non-empty string")
            inbox = str(inbox_raw).strip() if isinstance(inbox_raw, str) else ""
            inline = {k: entry[k] for k in DIRECTORY_KEYS if k in entry}
            source = DeclarativeSource(
                agent_id=agent_id,
                directory=directory,
                inline=inline,
                instructions_raw=entry.get("instructions"),
                config_dir=(base_dir or Path.cwd()).resolve(),
                launchers=launchers,
                credential_proxy_url=anthropic_url,
                executor_base=base_item,
                executor_name=driver,
            )
            loaded = load_declarative(source)
            default_allow = tuple(dict.fromkeys(
                tool
                for definition in loaded.toolsets if definition.default_allow
                for tool in definition.permission_tool_names
            ))
            declarative_agents[agent_id] = DeclarativeAgentConfig(
                source=source, inbox=inbox, workdir=loaded.workdir, workspace=loaded.workspace,
                default_allow_tools=default_allow, toolset_names=loaded.toolset_names,
            )
            agents[agent_id] = AgentConfig(
                name=agent_id, executor=driver, role=None, model=loaded.profile.model,
                effort=loaded.profile.effort,
                checkout_access="readonly" if loaded.workspace in ("readonly", "none") else "",
                description=loaded.description, max_concurrency=agent_limit,
            )
            if loaded.workspace != "worktree":
                free.add(agent_id)
            continue
        try:
            built = _parse_agent(agent_id, entry, bases=bases, templates=templates, specs=role_specs,
                                 launchers=launchers, anthropic_url=anthropic_url, base_dir=base_dir)
        except ValueError as exc:
            raise _as_agent_error(agent_id, exc) from exc
        description = str(entry.get("description", "")).strip()
        if isinstance(built, CLITemplate):
            executors[agent_id] = built
            agents[agent_id] = AgentConfig(name=agent_id, executor=str(entry["executor"]), description=description,
                                           max_concurrency=agent_limit)
        else:
            roles[agent_id] = built
            agents[agent_id] = AgentConfig(
                name=agent_id, executor=str(entry["executor"]), role=built.role, model=built.profile.model,
                effort=built.profile.effort, checkout_access=built.checkout_access, description=description,
                max_concurrency=agent_limit,
            )
    bots, bot_agents = parse_bots(raw.get("bots"), (*agents, *executors, *roles, *bases))
    agents.update(bot_agents)
    if "default_agent" in rt_raw and runtime.default_agent not in agents:
        raise ValueError(f"runtime.default_agent '{runtime.default_agent}' is not declared in [agents]")

    for name, role_cfg in list(roles.items()):
        if role_cfg.sde is None:
            continue
        try:
            options = _resolve_reviewer(name, role_cfg.sde, roles=roles, executors=executors)
        except ValueError as exc:
            raise (exc if name in legacy else _as_agent_error(name, exc)) from exc
        roles[name] = dataclasses.replace(role_cfg, sde=options)

    collaboration = parse_collaboration(raw.get("collaboration"), raw.get("experts"), agents=agents)
    for profile in collaboration.experts:
        if agents[profile.agent_id].max_concurrency is None:
            agents[profile.agent_id] = dataclasses.replace(
                agents[profile.agent_id], max_concurrency=profile.max_concurrency
            )

    projects: dict[str, ProjectConfig] = {}
    project_keys = frozenset({
        "repo", "checkout", "inbox_id", "inbox_bindings", "default_agent", "description", "max_concurrency",
        "worktree_backend", "terminal_backend", "orca_create_terminal", "handoff", "delivery", "experts",
        "expert_readonly_projects", "github_poll", "poll_labels", "feishu_chat_id", "release", "permissions", "bots",
    })
    for name, table_entry in root.table("projects").tables(project_keys).items():
        item = table_entry.raw
        _warn_obsolete(item, f"projects.{name}", "GitHub ingress", "github_poll", "poll_labels")
        _warn_obsolete(item, f"projects.{name}", "Feishu", "feishu_chat_id")
        backend = str(item.get("worktree_backend", "orca"))
        if backend not in ("orca", "git"):
            raise ValueError(f"Unsupported worktree_backend for '{name}': {backend}")
        terminal = item.get("terminal_backend", "orca" if backend == "orca" else "none")
        if terminal not in TERMINAL_BACKENDS:
            raise ValueError(
                f"Unsupported terminal_backend for '{name}': {terminal!r} (supported: {', '.join(TERMINAL_BACKENDS)})"
            )
        handoff = item.get("handoff", "mcp")
        if handoff not in HANDOFFS:
            raise ValueError(f"Unsupported handoff for '{name}': {handoff!r} (supported: {', '.join(HANDOFFS)})")
        default_agent = str(item["default_agent"]).strip() if "default_agent" in item else None
        if default_agent == "":
            raise ValueError(f"projects.{name}.default_agent must name an agent")
        if default_agent is not None and default_agent not in agents:
            raise ValueError(f"projects.{name}.default_agent '{default_agent}' is not declared in [agents]")
        repo = table_entry.text("repo")
        # Authorization to publish comes only from this deployment file, never from the repository under change.
        delivery = (
            parse_delivery(f"projects.{name}.delivery", item["delivery"], repo=repo) if "delivery" in item else None
        )
        release = parse_release(f"projects.{name}.release", item["release"]) if "release" in item else None
        if release is not None and delivery is None:
            raise ValueError(f"projects.{name}.release needs [projects.{name}.delivery]: its git_command and "
                             "gh_command push the tag")
        rules = parse_inbox_rules(str(name), item.get("inbox_id"))
        primary = next(r.literal for r in rules if r.literal is not None)
        listed_bots = _project_bots(str(name), table_entry, bots)
        projects[str(name)] = ProjectConfig(
            name=str(name),
            inbox_id=primary,
            rules=rules,
            repo=repo,
            checkout=_project_checkout(str(name), item, repo),
            worktree_backend=backend,
            terminal_backend=terminal,
            orca_create_terminal=table_entry.flag("orca_create_terminal", False),
            handoff=handoff,
            default_agent=default_agent,
            delivery=delivery,
            release=release,
            inbox_bindings=parse_inbox_bindings(str(name), item.get("inbox_bindings"), inbox_rules=rules,
                                                declared=agents.keys()),
            # Another project's bots are not this one's to route to.
            agents=tuple(a for a in agents.values() if a.name not in bots or a.name in listed_bots),
            bots=listed_bots,
            max_concurrency=_max_concurrency(f"projects.{name}", item),
            description=_optional_text(f"projects.{name}", item, "description"),
            permissions=_parse_permissions(f"projects.{name}.permissions", item["permissions"], role_specs)
            if "permissions" in item else None,
        )
    pool = ExpertPoolRegistry(collaboration.experts)
    memory_keys = {name: project_memory_key(project.inbox_id) for name, project in projects.items()}
    projects = {
        name: _draft(project, raw["projects"][name], collaboration, pool, memory_keys)
        for name, project in projects.items()
    }
    validate_project_rules(projects.values())
    validate_project_bindings(projects.values())
    explicit_bindings = parse_workdir_bindings(
        rt_raw.get("inbox_bindings"), declared=agents, resolve=lambda path: _resolve_path(path, base_dir),
        stewards={name: role.workdir for name, role in roles.items() if role.role == STEWARD_ROLE},
        main_inboxes={project.inbox_id: project.name for project in projects.values()},
    )
    implicit_bindings: list[WorkdirBinding] = []
    seen_implicit: set[str] = set()
    for agent_id, meta in declarative_agents.items():
        if not meta.inbox:
            continue
        inbox = meta.inbox
        check_inbox_id(inbox)
        if inbox in seen_implicit:
            raise ValueError(f"agents.{agent_id}.inbox {inbox!r} is declared by more than one agent")
        seen_implicit.add(inbox)
        for bound in explicit_bindings:
            if bound.rule.matches(inbox):
                raise ValueError(
                    f"agents.{agent_id}.inbox {inbox!r} conflicts with runtime.inbox_bindings pattern {bound.rule.text!r}"
                )
        for project in projects.values():
            for rule in project.inbox_rules:
                if rule.matches(inbox):
                    raise ValueError(
                        f"agents.{agent_id}.inbox {inbox!r} conflicts with inbox_id of projects.{project.name}"
                    )
        if not meta.workdir and meta.workspace != "none":
            raise ValueError(
                f"agents.{agent_id}.workdir is required for a no-project inbox when workspace != \"none\""
            )
        names = set(meta.toolset_names)
        system_tools = "system_ops" in names
        ops_tools = "dokploy" in names
        repo_tools = "github_repo" in names
        if system_tools and ops_tools:
            raise ValueError(
                f"agents.{agent_id}.toolsets: system_ops and dokploy go to two inboxes of their own, not one"
            )
        if (system_tools or ops_tools) and "forward" in names:
            raise ValueError(
                f"agents.{agent_id}.toolsets: forward cannot be combined with "
                f"{'system_ops' if system_tools else 'dokploy'}; that inbox passes no work on"
            )
        if (system_tools or ops_tools) and not inbox.startswith(SYSTEM_INBOX_PREFIX):
            key = "system_ops" if system_tools else "dokploy"
            raise ValueError(
                f"agents.{agent_id}.inbox: {key} needs an inbox id that starts with {SYSTEM_INBOX_PREFIX}, got {inbox!r}"
            )
        if repo_tools and inbox.startswith(SYSTEM_INBOX_PREFIX):
            raise ValueError(
                f"agents.{agent_id}.inbox: github_repo belongs to a general inbox, not to a {SYSTEM_INBOX_PREFIX} one"
            )
        workdir = meta.workdir or str((meta.source.directory or meta.source.config_dir).resolve())
        binding = InboxBinding(inbox=inbox, default_agent=agent_id, agents=(agent_id,), rules=())
        implicit_bindings.append(WorkdirBinding(
            rule=InboxRule.exact(inbox), binding=binding, workdir=workdir,
            readonly=meta.workspace in ("readonly", "none"),
            system_tools=system_tools, ops_tools=ops_tools, repo_tools=repo_tools,
        ))
    runtime = dataclasses.replace(runtime, inbox_bindings=(*explicit_bindings, *implicit_bindings))
    agent_workdirs = {name: role.workdir for name, role in roles.items() if role.workdir}
    for agent_id, meta in declarative_agents.items():
        if meta.workdir:
            agent_workdirs[agent_id] = meta.workdir
    validate_workdir_bindings(runtime.inbox_bindings, projects.values(), agent_workdirs)
    _validate_pretest_inboxes(runtime, projects)
    _validate_bot_use(projects, runtime, bots)

    runner = parse_runner_link(raw.get("runner"), agents=agents, templates=executors, base_dir=base_dir)
    for name in (*runner.executors, *runner.autonomous.executors, *(p.agent_id for p in collaboration.experts)):
        if name in bots:
            raise ValueError(f"bots.{name} runs only on this host, for the projects that list it: it cannot be a "
                             "runner executor or a shared expert")
    _validate_permissions(projects, runner)
    _validate_runner_sde(runner, roles)
    _validate_runner_autonomous(runner, roles)
    for name in runner.autonomous.executors:
        validate_node_executor(name, agents)
    for name in (*runner.executors, *runner.autonomous.executors):
        role = agents[name].role if name in agents else None
        if role is not None and not role_specs[role].builtin:
            raise ValueError(f"runner: '{name}' has role '{role}' from [roles], which runs only on this host")
    free.update(name for name, template in executors.items() if template.workspace != "managed")
    free.update(name for name, role in roles.items() if role.role == CODE_REVIEWER_ROLE)
    # A [roles] role reads the project's checkout and never takes a worktree.
    free.update(name for name, role in roles.items() if not role_specs[role.role].builtin)
    for name in remote_executors(runner):
        # The pool cannot know the nodes' free slots when it admits a Run: this bounds how many wait for a node or a
        # fallback to this host.
        if _remote_limit(name, agents, executors) is None:
            raise ValueError(f"runner.executors: '{name}' runs on relay nodes and needs max_concurrency in "
                             f"[agents.{name}] or [executors.{name}]")
    # Runs of agents sent to relay nodes take no slot of this host, so this host's slots do not cap their limits, nor
    # those of a project whose Runs may go there. An alias of a remote driver not listed for relay runs here.
    remote = set(remote_executors(runner))
    remote_drivers = remote | {agents[n].executor for n in remote}
    for where, limit in (
        *((f"executors.{n}", e.max_concurrency) for n, e in {**executors, **roles}.items() if n not in remote_drivers),
        *((f"executors.{n}", value) for n, value in base_limits.items() if n not in remote_drivers),
        *((f"agents.{n}", a.max_concurrency) for n, a in agents.items() if n not in remote),
        *((f"projects.{n}", p.max_concurrency) for n, p in projects.items() if not remote),
    ):
        if limit is not None and limit > runtime.max_concurrency:
            _log.warning(
                "%s.max_concurrency = %d is above runner.local.max_concurrent = %d, which caps it",
                where, limit, runtime.max_concurrency,
            )

    gd = root.table("gdrive", frozenset(f.name for f in dataclasses.fields(GDriveConfig)) | {"service_account_key_env"})
    gd_raw = gd.raw
    gd_interval = gd.number("poll_interval_seconds", 30.0)
    if not math.isfinite(gd_interval) or gd_interval <= 0:
        raise ValueError("gdrive.poll_interval_seconds must be finite and positive")
    if "service_account_key_env" in gd_raw:
        raise ValueError(
            "gdrive.service_account_key_env is no longer supported: the service account key belongs to the "
            "external Drive queue proxy (deploy/gdrive-proxy); set gdrive.proxy_url and gdrive.proxy_token_file"
        )
    gd_enabled = gd_raw.get("enabled", False)
    if not isinstance(gd_enabled, bool):
        raise ValueError("gdrive.enabled must be true or false")
    gd_proxy_url = gd.string("proxy_url").strip() or credential_proxy.url
    gd_service = gd.string("proxy_service", "gdrive-queue").strip()
    gd_token_raw = gd.string("proxy_token_file").strip()
    gd_token_file = ""
    if gd_token_raw:
        token_path = Path(gd_token_raw).expanduser()
        if not token_path.is_absolute() and base_dir is not None:
            token_path = base_dir / token_path
        gd_token_file = str(token_path)
    if gd_proxy_url and not gd_proxy_url.startswith(("http://", "https://")):
        raise ValueError("gdrive.proxy_url must be an http(s) URL")
    if gd_enabled:
        if not gd_proxy_url:
            raise ValueError("gdrive.enabled needs gdrive.proxy_url (or [credential_proxy] url) for the Drive queue proxy")
        if not gd_token_file:
            raise ValueError("gdrive.enabled needs gdrive.proxy_token_file (the local client token for the Drive queue proxy)")
        if not gd_service:
            raise ValueError("gdrive.proxy_service must not be empty")
    gd_attachments_dir = gd.string("attachments_dir").strip()
    gdrive = GDriveConfig(
        enabled=gd_enabled,
        proxy_url=gd_proxy_url,
        proxy_service=gd_service,
        proxy_token_file=gd_token_file,
        root_folder_id=gd.string("root_folder_id").strip(),
        pending_folder_id=gd.string("pending_folder_id").strip(),
        in_progress_folder_id=gd.string("in_progress_folder_id").strip(),
        done_folder_id=gd.string("done_folder_id").strip(),
        failed_folder_id=gd.string("failed_folder_id").strip(),
        attachments_folder_id=gd.string("attachments_folder_id").strip(),
        attachments_dir=_resolve_path(gd_attachments_dir, base_dir) if gd_attachments_dir else "",
        poll_interval_seconds=gd_interval,
        default_inbox_id=gd.string("default_inbox_id", "default").strip() or "default",
    )

    memory_hub = parse_memory_hub(raw.get("memory_hub"), base_dir=base_dir)
    if memory_hub.tidy_model and memory_hub.gc_interval_seconds and not credential_proxy.url:
        raise ValueError("memory_hub.tidy_model needs credential_proxy.url")
    repo_tools = parse_repo_tools(raw.get("repo_tools"), runtime, gdrive)
    ops_tools = parse_ops_tools(raw.get("ops_tools"), runtime, base_dir)
    for agent_id, meta in declarative_agents.items():
        loaded = load_declarative(meta.source)
        context = ToolsetValidationContext(
            workspace=meta.workspace,
            ops_dokploy_script=ops_tools.dokploy_script,
            repo_owner=repo_tools.owner,
            gdrive_proxy_url=gdrive.proxy_url,
            gdrive_proxy_token_file=gdrive.proxy_token_file,
        )
        try:
            validate_toolset_requirements(loaded.toolsets, context)
        except ValueError as exc:
            raise ValueError(f"agents.{agent_id}: {exc}") from None
    config = HibernautConfig(
        timers=_parse_timers(raw.get("timers", []), runtime, projects),
        feishu_groups=_parse_feishu_groups(raw.get("feishu_groups", []), runtime, projects, agents),
        runtime=runtime,
        channels=channels,
        executors=executors,
        factories=factories,
        workspace_free=frozenset(free),
        launchers=launchers,
        credential_proxy=credential_proxy,
        roles=roles,
        role_specs=role_specs,
        agents=agents,
        declarative_agents=declarative_agents,
        bots=bots,
        driver_limits=base_limits,
        projects=projects,
        gdrive=gdrive,
        switchboard=parse_switchboard_link(raw.get("switchboard"), base_dir=base_dir),
        peer=parse_peer(raw.get("peer"), base_dir=base_dir),
        runner=runner,
        memory_hub=memory_hub,
        collaboration=collaboration,
        onboarding=parse_onboarding(raw.get("onboarding")),
        repo_tools=repo_tools,
        ops_tools=ops_tools,
        availability=parse_availability(raw.get("availability"), base_dir=base_dir),
        config_dir=str(base_dir) if base_dir is not None else "",
    )
    _validate_collaboration(config)
    for timer in config.timers:
        if timer.name == LOOK_AROUND and timer.enabled:
            bound = runtime.workdir_binding(timer.inbox_id)
            if timer.inbox_id != "user:main" or bound is None or not collaboration.hub.enabled or not collaboration.enabled:
                raise ValueError("look-around requires user:main and an enabled collaboration hub")
            target = resolve_agent_id(None, None, bound.binding, None, runtime.default_agent, source=f"timer:{LOOK_AROUND}")
            if target not in roles or roles[target].role != STEWARD_ROLE or target not in bound.binding.agents:
                raise ValueError("look-around must route to a bound global Steward")
    return config
