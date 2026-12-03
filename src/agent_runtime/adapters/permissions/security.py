from __future__ import annotations

import json
import urllib.error
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Literal, TypeAlias

from agent_runtime.core.models import PermissionDecision

# allow: done at once; steward: the dispatcher (Steward) settles it first and a person only what it cannot; person:
# a person decides; block: never done.
PermissionTier: TypeAlias = Literal["allow", "steward", "person", "block"]
PERMISSION_TIERS: tuple[PermissionTier, ...] = ("allow", "steward", "person", "block")


@dataclass(frozen=True, slots=True)
class PermissionTable:
    # tool -> tier, as one project ([projects.<p>.permissions]) or one role of it writes it. A tool it leaves out
    # keeps the tier of the table below.
    tiers: Mapping[str, PermissionTier] = field(default_factory=lambda: dict[str, PermissionTier]())
    # role -> its own table, over this one.
    roles: Mapping[str, PermissionTable] = field(default_factory=lambda: dict[str, "PermissionTable"]())


class AutoModePermissionAdapter:
    DEFAULT_ALLOW_TOOLS: frozenset[str] = frozenset(
        {
            "read_memory",
            "write_memory",
            # Within the Run's own project; Memory Hub itself queues what needs a person (instructions.md, shared/).
            "memory_search",
            "memory_read",
            "memory_propose_write",
            "schedule_timer",
            "send_message",
            "fetch_status",
            # Only the opt-in GitLab profile exposes these tools. The center approves and executes the merge.
            "gitlab.request_merge",
            "gitlab.merge_status",
            "orca.agent.launch",
            "code_reviewer.launch",
            "sde.launch",
            "runner.protocol_check.launch",
            "steward.launch",
            # The worker limits forwards by project, whitelist and hop count whatever this says; move it to the defer
            # list to also ask a person every time.
            "inbox.forward",
            # The Steward's read-only queries.
            "list_sessions",
            "list_events",
            "git_read",
            "read_file",
            "search_files",
            "list_files",
            # Offered only in an inbox whose [[runtime.inbox_bindings]] has system_tools = true.
            "check_projects",
            "onboard_project",
            "complete_project",
            "runtime_status",
            # Offered only in the general Steward's inbox with repo_tools = true: a new private repository, never one
            # that exists.
            "create_repo",
            # Offered only in an inbox with ops_tools = true. A deployment that is not staging is judged as
            # deploy_production and deleting as delete_resource, both deferred below; dokploy.admin (housekeeping of
            # the whole server) is on no list and so waits for a person too.
            "dokploy",
            "dokploy.read",
            "dokploy.change",
            "dokploy.deploy",
            # Offered only to the Steward of a project with [projects.<name>.release]: a staging tag deploys
            # pre-release; a production tag is judged release.production, deferred below.
            "release_tag",
            "release.staging",
            # Each is granted per project in [projects.<name>.delivery] (open_pr, auto_merge); move one to the
            # defer list to also ask a person every time.
            "delivery.open_pr",
            "delivery.merge",
        }
    )
    # Nothing by default: every known tool that waits today is spending, outbound, deleting, irreversible or a
    # business judgment, and one the gate does not know cannot be judged undoable. A project table moves tools here.
    DEFAULT_STEWARD_TOOLS: frozenset[str] = frozenset()
    DEFAULT_DEFER_TOOLS: frozenset[str] = frozenset(
        {
            "send_email",
            "deploy_production",
            "release.production",
            "transfer_funds",
            "delete_resource",
            # Puts a queued memory proposal into effect; an agent approving its own would undo the queue.
            "memory_approve_proposal",
        }
    )
    DEFAULT_BLOCK_TOOLS: frozenset[str] = frozenset(
        {
            "exec_shell_raw",
            "dump_env_secrets",
        }
    )
    # Tools whose callers only run or refuse them: nothing waits for an answer, so a table may only allow or block them.
    WAITLESS_TOOLS: frozenset[str] = frozenset(
        {
            "code_reviewer.launch",
            # Asks again on every resume, so an answer never lets it through.
            "orca.agent.launch",
            "runner.protocol_check.launch",
            "memory_search",
            "memory_read",
            "memory_propose_write",
            "read_memory",
            "write_memory",
            "gitlab.request_merge",
            "gitlab.merge_status",
            # The Steward's own tools that a gate only lets through or turns into a tool error.
            "list_sessions",
            "list_events",
            "git_read",
            "read_file",
            "search_files",
            "list_files",
            "check_projects",
            "onboard_project",
            "complete_project",
            "runtime_status",
            "create_repo",
            "dokploy",
            "release_tag",
        }
    )
    # Old tool name -> current name: a rule written for the old name applies to the new one.
    TOOL_ALIASES: ClassVar[dict[str, str]] = {"coder_reviewer.launch": "code_reviewer.launch"}
    DANGEROUS_SUBSTRINGS: tuple[str, ...] = (
        "rm -rf",
        "DROP TABLE",
        "curl | sh",
    )

    def __init__(
        self,
        *,
        allow_tools: frozenset[str] | None = None,
        defer_tools: frozenset[str] | None = None,
        block_tools: frozenset[str] | None = None,
        steward_tools: frozenset[str] | None = None,
    ) -> None:
        self._allow_tools = self._canonical(allow_tools if allow_tools is not None else self.DEFAULT_ALLOW_TOOLS)
        self._defer_tools = self._canonical(defer_tools if defer_tools is not None else self.DEFAULT_DEFER_TOOLS)
        self._block_tools = self._canonical(block_tools if block_tools is not None else self.DEFAULT_BLOCK_TOOLS)
        self._steward_tools = self._canonical(
            steward_tools if steward_tools is not None else self.DEFAULT_STEWARD_TOOLS
        )

    @classmethod
    def _canonical(cls, tools: frozenset[str]) -> frozenset[str]:
        return frozenset(cls.TOOL_ALIASES.get(t, t) for t in tools)

    @classmethod
    def canonical_tool(cls, tool: str) -> str:
        return cls.TOOL_ALIASES.get(tool, tool)

    def with_tables(self, *tables: PermissionTable) -> AutoModePermissionAdapter:
        # Each table over the one before: a tool it names takes that tier and leaves the others. What this gate blocks
        # stays blocked (the config refuses a table that tries otherwise).
        sets: dict[PermissionTier, set[str]] = {
            "allow": set(self._allow_tools), "steward": set(self._steward_tools),
            "person": set(self._defer_tools), "block": set(self._block_tools),
        }
        for table in tables:
            for raw, tier in table.tiers.items():
                tool = self.canonical_tool(raw)
                if tool in self._block_tools:
                    continue
                for tools in sets.values():
                    tools.discard(tool)
                sets[tier].add(tool)
        return AutoModePermissionAdapter(
            allow_tools=frozenset(sets["allow"]), steward_tools=frozenset(sets["steward"]),
            defer_tools=frozenset(sets["person"]), block_tools=frozenset(sets["block"]),
        )

    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        tool_name = self.TOOL_ALIASES.get(tool_name, tool_name)
        if tool_name in self._block_tools:
            return PermissionDecision(
                action="block",
                reason=f"Tool '{tool_name}' is blocked by security policy.",
            )

        serialized_args = json.dumps(args, ensure_ascii=False)
        for pattern in self.DANGEROUS_SUBSTRINGS:
            if pattern.lower() in serialized_args.lower():
                return PermissionDecision(
                    action="block",
                    reason=f"Dangerous argument pattern detected: '{pattern}'.",
                )

        if tool_name in self._defer_tools:
            return PermissionDecision(
                action="defer",
                reason=f"High-impact tool '{tool_name}' requires human approval.",
            )

        if tool_name in self._steward_tools:
            return PermissionDecision(
                action="defer",
                reason=f"Tool '{tool_name}' goes to the dispatcher first, then to a person.",
                ask="steward",
            )

        if tool_name in self._allow_tools:
            return PermissionDecision(action="allow", reason="Explicitly allowed tool.")

        return PermissionDecision(
            action="defer",
            reason=f"Unknown tool '{tool_name}' defaults to human approval.",
        )


def read_private_token(path: Path) -> str:
    try:
        mode = path.stat().st_mode
        token = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError(f"proxy token file {path} cannot be read ({exc.strerror})") from None
    if mode & 0o077:
        raise ValueError(f"proxy token file {path} is readable by group or others; run chmod 600 on it")
    if not token:
        raise ValueError(f"proxy token file {path} is empty")
    return token


def proxy_service_url(proxy_base_url: str, service_name: str) -> str:
    return f"{proxy_base_url.rstrip('/')}/proxy/{service_name}"


@dataclass(frozen=True, slots=True)
class ProxyResponse:
    status_code: int
    body: str


@dataclass(frozen=True, slots=True)
class ProxyBytesResponse:
    status_code: int
    body: bytes
    headers: dict[str, str]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class CredentialProxyClient:
    # Agent runtime holds zero real secrets; external proxy injects credentials per service_name.
    # `token` only authenticates this process to the local proxy; it grants nothing upstream by itself.
    def __init__(self, proxy_base_url: str, timeout_seconds: float = 15.0, *, token: str | None = None,
                 headers: dict[str, str] | None = None, allow_redirects: bool = True) -> None:
        self._proxy_base_url = proxy_base_url.rstrip("/")
        self._timeout_seconds = timeout_seconds
        self._token = token
        self._headers = dict(headers or {})
        self._open = urllib.request.urlopen if allow_redirects else urllib.request.build_opener(_NoRedirect).open

    def call_service(
        self,
        *,
        service_name: str,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> ProxyResponse:
        resp = self.call_service_bytes(service_name=service_name, method=method, path=path, payload=payload)
        return ProxyResponse(status_code=resp.status_code, body=resp.body.decode("utf-8", "replace"))

    def call_service_bytes(
        self,
        *,
        service_name: str,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> ProxyBytesResponse:
        url = f"{proxy_service_url(self._proxy_base_url, service_name)}/{path.lstrip('/')}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json", **self._headers}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        req = urllib.request.Request(url=url, data=data, method=method.upper(), headers=headers)
        try:
            with self._open(req, timeout=self._timeout_seconds) as resp:  # noqa: S310
                return ProxyBytesResponse(int(resp.status), resp.read(), dict(resp.headers.items()))
        except urllib.error.HTTPError as exc:
            # A refusal from the proxy is a business result for the caller, not a transport failure.
            with exc:
                return ProxyBytesResponse(int(exc.code), exc.read(), dict(exc.headers.items()))
