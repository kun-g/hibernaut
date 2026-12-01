from __future__ import annotations

import re
from collections.abc import Iterable

REDACTED = "[REDACTED]"

_SECRET_NAMES = (
    r"api[_-]?key|access[_-]?token|refresh[_-]?token|auth[_-]?token|session[_-]?token|id[_-]?token"
    r"|webhook[_-]?secret|client[_-]?secret|secret[_-]?key|private[_-]?key|password|passwd|token|secret"
)
# A key is sensitive when it is one of the names, optionally after a prefix such as `github_` or `x-`.
_SENSITIVE_KEY_RE = re.compile(rf"(?i)(?:.*[_-])?(?:{_SECRET_NAMES})")

# The name must start at a non-alphanumeric boundary (`notasecret=` stays) and be followed directly by
# `:` or `=` (`token count: 3` stays). Quoted values are replaced up to the closing quote; bare values
# stop at whitespace, quotes, `,;}` and `&` so neighbouring URL query parameters survive.
_KEY_VALUE_RE = re.compile(
    rf"""(?ix)
    (?<![A-Za-z0-9])
    (?P<key>["']?(?:[A-Za-z0-9]+[_-])*(?:{_SECRET_NAMES})["']?\s*[:=]\s*)
    (?:
        "(?P<dq>(?:[^"\\]|\\.)*)"
      | '(?P<sq>(?:[^'\\]|\\.)*)'
      | (?P<bare>[^\s"',;}}&]+)
    )
    """
)


def _replace_key_value(match: re.Match[str]) -> str:
    key = match.group("key")
    if match.group("dq") is not None:
        return f'{key}"{REDACTED}"' if match.group("dq") else match.group(0)
    if match.group("sq") is not None:
        return f"{key}'{REDACTED}'" if match.group("sq") else match.group(0)
    return f"{key}{REDACTED}"


_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Authorization headers with any scheme (Bearer, Basic, token, Digest) or none.
    (
        re.compile(r"(?i)(authorization[\"']?\s*[:=]\s*[\"']?(?:(?:bearer|basic|token|digest)\s+)?)[^\s\"',;]+"),
        rf"\1{REDACTED}",
    ),
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}"), rf"\1{REDACTED}"),
    # Common API / VCS token prefixes (GitHub, OpenAI/Anthropic, Slack, etc.).
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{16,}\b"), REDACTED),
    (re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"), REDACTED),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{16,}\b"), REDACTED),
    (re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{12,}\b"), REDACTED),
    # Credentials embedded in URLs of any scheme: https://user:pass@host, postgresql://user:pass@db
    (re.compile(r"(?i)(\b[a-z][a-z0-9+.-]*://[^/\s:@]+:)([^/\s@]+)(@)"), rf"\1{REDACTED}\3"),
)


def is_sensitive_key(name: str) -> bool:
    return _SENSITIVE_KEY_RE.fullmatch(name) is not None


def scrub_text(text: str, *, secrets: Iterable[str] = ()) -> str:
    result = text
    for secret in secrets:
        # Shorter explicit secrets would also blank ordinary words that happen to contain them.
        if len(secret) >= 4:
            result = result.replace(secret, REDACTED)
    for pattern, replacement in _PATTERNS:
        result = pattern.sub(replacement, result)
    return _KEY_VALUE_RE.sub(_replace_key_value, result)


def clip_message(text: str, *, limit: int = 500) -> str:
    single = " ".join(part.strip() for part in text.splitlines() if part.strip())
    if limit <= 0 or len(single) <= limit:
        return single
    return single[: max(1, limit - 1)] + "…"
