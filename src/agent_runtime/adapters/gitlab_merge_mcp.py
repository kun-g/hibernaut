from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import json
import re
import secrets
import sys
import tempfile
import tomllib
from collections.abc import AsyncGenerator, Mapping, Sequence
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

from agent_runtime.adapters.executor_cli.host_mcp import inject_entry
from agent_runtime.adapters.executor_cli.memory_mcp import ask
from agent_runtime.adapters.executor_cli.tool_socket import line_server, request_of
from agent_runtime.adapters.host_mcp import error, private_profile, serve_stdio
from agent_runtime.adapters.permissions import CredentialProxyClient, read_private_token
from agent_runtime.core.ports import PermissionPort

ALIAS = "hb_gitlab"
ROUTE = "/v1/hibernaut/gitlab/merge-requests"
_SUBMIT = "request_merge"
_STATUS = "merge_status"
_HEAD = re.compile(r"[0-9a-f]{40}")
REQUEST_ID = re.compile(r"exec-[A-Za-z0-9_-]{1,120}")
_PROJECT = re.compile(r"[a-zA-Z0-9_.-]+(?:/[a-zA-Z0-9_.-]+)+")
_STATES = {"pending", "approved-executing", "completed", "denied", "expired", "failed", "uncertain"}
_FIELDS = {"project_path", "mr_iid", "expected_head_sha", "summary", "reason", "recovery"}


def _matches(pattern: re.Pattern[str], value: object) -> bool:
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _target(args: dict[str, Any], projects: frozenset[str]) -> bool:
    return (isinstance(args.get("project_path"), str) and args["project_path"] in projects
            and type(args.get("mr_iid")) is int and args["mr_iid"] > 0
            and _matches(_HEAD, args.get("expected_head_sha")))


class MergeSession:
    def __init__(self, profile: Path, caller: str, session: str, permissions: PermissionPort):
        config = tomllib.loads((private_profile(profile) / "merge.toml").read_text())
        url = config.get("proxy_url")
        if not isinstance(url, str):
            raise ValueError("configure the credential proxy URL")
        self.url = url
        parsed = urlsplit(self.url)
        if (not parsed.hostname or parsed.username is not None or parsed.password is not None
                or parsed.query or parsed.fragment or not (parsed.scheme == "https" or
                (parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "::1"}))):
            raise ValueError("use an HTTPS credential proxy or loopback HTTP")
        projects = config["projects"]
        if not isinstance(projects, list) or not projects or not all(
            isinstance(item, str) and len(item) <= 255 and _PROJECT.fullmatch(item)
            for item in cast(list[object], projects)
        ):
            raise ValueError("configure the allowed GitLab project paths")
        self.projects = frozenset(cast(list[str], projects))
        self.token_file = profile / "proxy-token"
        self.headers = {"X-HB-Caller": caller, "X-HB-Session": session}
        self.permissions = permissions

    def call(self, tool: object, raw: object) -> dict[str, Any]:
        if not isinstance(raw, dict) or tool not in (_SUBMIT, _STATUS):
            return error("Unknown GitLab merge tool or arguments")
        args = cast(dict[str, Any], raw)
        headers = self.headers.copy()
        path = ROUTE
        if tool == _SUBMIT:
            if (set(args) != _FIELDS or not _target(args, self.projects)
                    or any(not isinstance(args[key], str) or not args[key].strip() or len(args[key]) > limit
                           for key, limit in (("summary", 60), ("reason", 2000), ("recovery", 2000)))
                    or "\r" in args["summary"] or "\n" in args["summary"]):
                return error("Expected an allowed project, positive MR IID, full lowercase head SHA and approval details")
            identity = [args["project_path"], args["mr_iid"], args["expected_head_sha"]]
            headers["Idempotency-Key"] = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
        else:
            if set(args) != {"id"} or not _matches(REQUEST_ID, args.get("id")):
                return error("Expected one exec request ID")
            path += "/" + args["id"]
        if self.permissions.check(f"gitlab.{tool}", args).action != "allow":
            return error("Host policy refused the call")
        try:
            proxy = CredentialProxyClient(self.url, token=read_private_token(self.token_file),
                                          headers=headers, allow_redirects=False)
            response = proxy.call_service(service_name="grant-console", method="POST" if tool == _SUBMIT else "GET",
                                          path=path, payload=args if tool == _SUBMIT else None)
            if tool == _SUBMIT and response.status_code == 409:
                return error("Grant center HTTP 409. Check that the MR is open on the registered target branch "
                             "and its exact source head has a successful pipeline. For a replay, "
                             "use the original fields and session.")
            if response.status_code not in (200, 201, 202):
                return error(f"Grant center HTTP {response.status_code}. Check this session and v1 route. "
                             "After an uncertain submission, repeat the same request.")
            record = request_of(response.body.encode()) or {}
            return self.receipt(record, args)
        except (ValueError, OSError):
            return error("Grant center unavailable. Retry with the original request ID or identical submission.")

    def receipt(self, record: dict[str, Any], args: dict[str, Any]) -> dict[str, Any]:
        status = record.get("status")
        if (not _matches(REQUEST_ID, record.get("id")) or not isinstance(status, str) or status not in _STATES
                or not _target(record, self.projects)
                or any(record.get(k) != args[k] for k in ("id", "project_path", "mr_iid", "expected_head_sha") if k in args)):
            return error("Invalid grant center receipt")
        receipt = {k: record[k] for k in ("id", "status", "project_path", "mr_iid", "expected_head_sha")}
        if status == "completed":
            result = record.get("result")
            if not isinstance(result, dict):
                return error("Missing GitLab merge evidence")
            merged = cast(dict[str, Any], result)
            if merged.get("state") != "merged" or merged.get("sha") != record["expected_head_sha"]:
                return error("GitLab has not confirmed a merge for this head")
            receipt["result"] = {"state": "merged", "sha": merged["sha"]}
            if _matches(_HEAD, merged.get("merge_commit_sha")):
                receipt["result"]["merge_commit_sha"] = merged["merge_commit_sha"]
        return {"content": [{"type": "text", "text": json.dumps(receipt)}]}


def merge_client_env(env: Mapping[str, str]) -> dict[str, str]:
    secrets = {"GITLAB_TOKEN", "GLAB_TOKEN", "GITLAB_PRIVATE_TOKEN", "WEBHOOK_TOKEN",
               "GRANT_CONSOLE_TOKEN", "GRANT_GITLAB_ADMIN_TOKEN", "GRANT_HB_MERGE_TOKEN",
               "GRANT_REVIEW_TOKEN", "GRANT_RECEIVER_TOKEN", "GRANT_TOKEN_FILE"}
    return {k: v for k, v in env.items() if k not in secrets}


def _header(value: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9._:@/-]{1,128}", value):
        return value
    return "sha256-" + hashlib.sha256(value.encode()).hexdigest()


@contextlib.asynccontextmanager
async def merge_launch(profile: Path, caller: str, session: str, command: str, args: Sequence[str],
                       cwd: Path, env: Mapping[str, str], permissions: PermissionPort) -> AsyncGenerator[list[str]]:
    broker = MergeSession(profile, _header(caller), _header(session), permissions)
    capability = secrets.token_urlsafe(32)

    async def answer(line: bytes) -> dict[str, Any]:
        msg = request_of(line) or {}
        supplied = msg.get("token")
        if not isinstance(supplied, str) or not hmac.compare_digest(capability.encode(), supplied.encode()):
            return error("Merge session refused")
        return await asyncio.to_thread(broker.call, msg.get("tool"), msg.get("arguments"))

    with tempfile.TemporaryDirectory(prefix="hb-m-", dir="/tmp") as directory:
        path = str(Path(directory) / "m.sock")
        spec = {"command": sys.executable, "args": [
            "-I", "-m", "agent_runtime.adapters.gitlab_merge_mcp", path, capability,
        ]}
        launch_args = await asyncio.to_thread(inject_entry, ALIAS, spec, command, args, cwd, env, exclusive=True)
        async with line_server(path, answer):
            yield launch_args


def connect(path: str, capability: str) -> None:
    submit_schema: dict[str, Any] = {
        key: {"type": "string"} for key in _FIELDS
    }
    submit_schema.update(mr_iid={"type": "integer", "minimum": 1},
                         expected_head_sha={"type": "string", "pattern": "^[0-9a-f]{40}$"},
                         summary={"type": "string", "maxLength": 60})
    definitions = [
        {"name": _SUBMIT, "description": "Request the owner's Feishu approval to merge one exact GitLab MR head.",
         "inputSchema": {"type": "object", "properties": submit_schema, "required": sorted(_FIELDS),
                         "additionalProperties": False}},
        {"name": _STATUS, "description": "Read this session's approval and GitLab execution status.",
         "annotations": {"readOnlyHint": True}, "inputSchema": {
             "type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"],
             "additionalProperties": False}},
    ]
    serve_stdio(ALIAS, definitions, lambda tool, args: ask(path, {"token": capability, "tool": tool, "arguments": args}))


if __name__ == "__main__":
    connect(sys.argv[1], sys.argv[2])
