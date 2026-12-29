from __future__ import annotations

import json
import re
import urllib.parse
from collections.abc import Mapping
from typing import Any, cast

_RAW_GITHUB_SIGNED_URL_RE = re.compile(
    r"((?<![A-Za-z0-9.-])(?:https?://)?raw\.githubusercontent\.com/[^\s\"'<>)\]}]*?(?:\?|&|\\u0026)token=)"
    r"([^\s\"'<>)\]&#\\]+)",
    re.IGNORECASE,
)


def is_github_upstream(group_name: str, upstream_name: str, upstream_url: str) -> bool:
    if group_name.lower() == "github" or upstream_name.lower() == "github":
        return True
    host = (urllib.parse.urlsplit(upstream_url).hostname or "").lower()
    return host == "api.githubcopilot.com"


def redact_raw_github_tokens(text: str) -> str:
    if "raw.githubusercontent.com" not in text.lower():
        return text
    return _RAW_GITHUB_SIGNED_URL_RE.sub(r"\g<1>[REDACTED]", text)


def _sanitize_value(value: Any, *, parse_json_strings: bool = False, strip_keys: bool = True) -> Any:
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for k, v in cast(dict[str, Any], value).items():
            if strip_keys and k == "download_url":
                continue
            cleaned[k] = _sanitize_value(v, parse_json_strings=False, strip_keys=strip_keys)
        return cleaned
    if isinstance(value, list):
        return [
            _sanitize_value(item, parse_json_strings=False, strip_keys=strip_keys)
            for item in cast(list[Any], value)
        ]
    if isinstance(value, str):
        if parse_json_strings and strip_keys and "download_url" in value:
            stripped = value.lstrip()
            if stripped.startswith(("{", "[")):
                try:
                    parsed = json.loads(value)
                except json.JSONDecodeError:
                    parsed = None
                if isinstance(parsed, (dict, list)):
                    cleaned_json = _sanitize_value(parsed, parse_json_strings=False, strip_keys=True)
                    return json.dumps(cleaned_json, ensure_ascii=False, separators=(",", ":"))
        return redact_raw_github_tokens(value)
    return value


def _sanitize_content_item(item: Any) -> Any:
    if not isinstance(item, dict):
        return _sanitize_value(item, parse_json_strings=False, strip_keys=True)
    item_map = cast(dict[str, Any], item)
    item_type = item_map.get("type")
    cleaned: dict[str, Any] = {}
    for k, v in item_map.items():
        if k == "download_url":
            continue
        if item_type == "text" and k == "text" and isinstance(v, str):
            # Directory listings and JSON metadata arrive encoded as a JSON string in content[].text.
            cleaned[k] = _sanitize_value(v, parse_json_strings=True, strip_keys=True)
        elif item_type == "resource" and k == "resource" and isinstance(v, dict):
            # Keep fetched file bodies intact (do not JSON-strip keys inside resource.text).
            res_cleaned: dict[str, Any] = {}
            for rk, rv in cast(dict[str, Any], v).items():
                if rk == "download_url":
                    continue
                if rk == "text" and isinstance(rv, str):
                    res_cleaned[rk] = redact_raw_github_tokens(rv)
                else:
                    res_cleaned[rk] = _sanitize_value(rv, parse_json_strings=False, strip_keys=True)
            cleaned[k] = res_cleaned
        else:
            cleaned[k] = _sanitize_value(v, parse_json_strings=False, strip_keys=True)
    return cleaned


def sanitize_github_response(resp: Mapping[str, Any]) -> dict[str, Any]:
    cleaned: dict[str, Any] = {}
    for k, v in resp.items():
        if k == "download_url":
            continue
        if k == "result" and isinstance(v, dict):
            res_cleaned: dict[str, Any] = {}
            for rk, rv in cast(dict[str, Any], v).items():
                if rk == "download_url":
                    continue
                if rk == "content" and isinstance(rv, list):
                    res_cleaned[rk] = [_sanitize_content_item(item) for item in cast(list[Any], rv)]
                else:
                    res_cleaned[rk] = _sanitize_value(rv, parse_json_strings=False, strip_keys=True)
            cleaned[k] = res_cleaned
        else:
            cleaned[k] = _sanitize_value(v, parse_json_strings=False, strip_keys=True)
    return cleaned
