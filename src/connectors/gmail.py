from __future__ import annotations

import asyncio
import base64
import json
import os
import time
from collections.abc import Callable
from email.errors import HeaderParseError
from email.headerregistry import AddressHeader, HeaderRegistry
from email.message import Message
from http.client import HTTPException, HTTPSConnection
from typing import Any, cast
from urllib.parse import urlencode

from connectors.guard import ArgumentRefused, Service, Tool, schema_arguments

ORIGIN = "https://gmail.googleapis.com"
SCOPE = "https://www.googleapis.com/auth/gmail.readonly"
BODY_DOMAINS = frozenset({"12306.cn", "ctrip.com", "fliggy.com", "airchina.com.cn", "marriott.com"})
_METADATA = [("format", "metadata"), ("fields", "id,labelIds,payload/headers"),
             *(("metadataHeaders", name) for name in ("From", "Subject", "Date"))]
_ID = {"type": "string", "pattern": "^[A-Za-z0-9_-]+$", "maxLength": 128}


def _tool(name: str, description: str, properties: dict[str, Any], required: str) -> Tool:
    schema = {"type": "object", "properties": properties, "required": [required], "additionalProperties": False}
    return Tool(name, description, schema, schema_arguments(schema))


_SEARCH = _tool("gmail_search", "Search Gmail and return message IDs, From, Subject, Date and labels.",
                {"query": {"type": "string"}, "max_results": {"type": "integer", "minimum": 1, "maximum": 20}}, "query")
_GET = _tool("gmail_get", "Read the inline text of a message from a permitted sender domain.",
             {"message_id": _ID}, "message_id")
SERVICE = Service("Gmail", "gmail", ORIGIN, {tool.name: tool for tool in (_SEARCH, _GET)})


class SenderRefused(Exception):
    pass


def _request(host: str, method: str, target: str, headers: dict[str, str], body: str | None = None) -> dict[str, Any]:
    # Fixed TLS destinations; never follow redirects with an OAuth credential.
    conn = HTTPSConnection(host, timeout=15)
    try:
        conn.request(method, target, body, headers)
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError("Gmail request failed")
        return cast(dict[str, Any], json.loads(response.read()))
    except HTTPException:
        raise ValueError("Gmail connection failed") from None
    finally:
        conn.close()


class GmailAPI:
    def __init__(self) -> None:
        self.token = ""
        self.expires = 0.0

    def get(self, path: str, params: list[tuple[str, str]]) -> dict[str, Any]:
        if time.monotonic() >= self.expires:
            keys = ("client_id", "client_secret", "refresh_token")
            if saved := os.environ.get("GMAIL_AUTHORIZED_USER_JSON"):
                credentials = json.loads(saved)
                form = {key: credentials.get(key) for key in keys}
            else:
                form = {key: os.environ.get("GMAIL_" + key.upper()) for key in keys}
            if not all(isinstance(value, str) and value for value in form.values()):
                raise ValueError("Missing Gmail authorization")
            form.update(grant_type="refresh_token", scope=SCOPE)
            result = _request("oauth2.googleapis.com", "POST", "/token", {"Content-Type": "application/x-www-form-urlencoded"},
                              urlencode(form))
            token = result.get("access_token")
            if result.get("scope", SCOPE) != SCOPE or not isinstance(token, str) or not token:
                raise ValueError("Gmail readonly authorization required")
            self.token = token
            self.expires = time.monotonic() + max(0, int(result.get("expires_in", 0)) - 60)
        return _request("gmail.googleapis.com", "GET", "/gmail/v1/users/me/" + path + "?" + urlencode(params),
                        {"Authorization": "Bearer " + self.token})


def _headers(part: dict[str, Any], name: str) -> list[str]:
    return [h["value"] for h in part.get("headers", []) if h["name"].lower() == name and isinstance(h["value"], str)]


def _metadata(message: dict[str, Any]) -> dict[str, Any]:
    return {"id": message["id"], "labels": message.get("labelIds", []), **{
        name: ", ".join(_headers(message["payload"], name)) for name in ("from", "subject", "date")}}


def _check_sender(payload: dict[str, Any]) -> None:
    values = _headers(payload, "from")
    if len(values) == 1:
        try:
            header = HeaderRegistry()("From", values[0])
            if (not header.defects and isinstance(header, AddressHeader) and len(header.addresses) == 1
                    and all(group.display_name is None for group in header.groups)):
                address = header.addresses[0]
                if address.username and address.domain.lower() in BODY_DOMAINS:
                    return
        except (ValueError, IndexError, HeaderParseError):
            pass
    raise SenderRefused


def _body(part: dict[str, Any]) -> str:
    mime = part.get("mimeType", "").lower()
    headers = Message()
    for name in ("content-type", "content-disposition"):
        for value in _headers(part, name):
            headers[name] = value
    if part.get("filename") or headers.get_filename() or headers.get_content_disposition() == "attachment":
        return ""
    parts: list[dict[str, Any]] = part.get("parts", [])
    if mime == "multipart/alternative":
        for child in sorted(parts, key=lambda p: p.get("mimeType") != "text/plain"):
            if text := _body(child):
                return text
    elif mime.startswith("multipart/"):
        return "\n".join(text for child in parts if (text := _body(child)))
    elif mime in ("text/plain", "text/html"):
        data = part.get("body", {}).get("data", "")
        return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4)).decode(headers.get_content_charset() or "utf-8", "replace")
    return ""


class GmailClient:
    def __init__(self, get: Callable[[str, list[tuple[str, str]]], dict[str, Any]]) -> None:
        self.get = get

    def _message(self, message_id: str, params: list[tuple[str, str]]) -> dict[str, Any]:
        _GET.normalize({"message_id": message_id})
        message = self.get("messages/" + message_id, params)
        if message.get("id") != message_id:
            raise ValueError("Mismatched Gmail message")
        return message

    def _read(self, tool: str, args: dict[str, Any]) -> dict[str, Any]:
        if tool == _SEARCH.name:
            limit = args.get("max_results", 10)
            listing = self.get("messages", [("q", args["query"]), ("maxResults", str(limit)), ("fields", "messages/id")])
            return {"messages": [_metadata(self._message(m["id"], _METADATA)) for m in listing.get("messages", [])[:limit]]}
        if tool != _GET.name:
            raise ValueError("Unknown Gmail tool")
        message_id = args["message_id"]
        sender_headers = [("format", "metadata"), ("fields", "id,payload/headers"), ("metadataHeaders", "From")]
        # Recheck the same message's From without downloading its body if the sender has changed.
        for _ in range(2):
            _check_sender(self._message(message_id, sender_headers)["payload"])
        message = self._message(message_id, [("format", "full"), ("fields", "id,labelIds,payload")])
        _check_sender(message["payload"])
        return {**_metadata(message), "body": _body(message["payload"])}

    async def call(self, server: str, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
        try:
            data = await asyncio.to_thread(self._read, tool, arguments)
        except (ArgumentRefused, LookupError, AttributeError):
            raise ValueError("Invalid Gmail response") from None
        return {"content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}]}

    async def close(self) -> None:
        pass
