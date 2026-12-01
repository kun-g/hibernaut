from __future__ import annotations

import re
from collections.abc import Iterable

REDACTED = "[REDACTED]"

_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Authorization / Bearer tokens in headers or error messages.
    (re.compile(r"(?i)(authorization\s*[:=]\s*bearer\s+)[^\s\"',;]+"), rf"\1{REDACTED}"),
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}"), rf"\1{REDACTED}"),
    # Common API / VCS token prefixes (GitHub, OpenAI/Anthropic, Slack, etc.).
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{16,}\b"), REDACTED),
    (re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"), REDACTED),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{16,}\b"), REDACTED),
    (re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{12,}\b"), REDACTED),
    # Key=value / JSON-style secret fields.
    (
        re.compile(
            r"(?i)(\"?(?:api[_-]?key|access[_-]?token|refresh[_-]?token|webhook[_-]?secret|client[_-]?secret|password|passwd|token|secret)\"?\s*[:=]\s*\"?)([^\s\"',;}]{6,})"
        ),
        rf"\1{REDACTED}",
    ),
    # Credentials embedded in URLs: https://user:pass@host
    (re.compile(r"(https?://[^/\s:@]+:)([^/\s@]+)(@)"), rf"\1{REDACTED}\3"),
)


def scrub_text(text: str, *, secrets: Iterable[str] = ()) -> str:
    result = text
    for secret in secrets:
        if len(secret) >= 4:
            result = result.replace(secret, REDACTED)
    for pattern, replacement in _PATTERNS:
        result = pattern.sub(replacement, result)
    return result


def clip_message(text: str, *, limit: int = 500) -> str:
    single = " ".join(part.strip() for part in text.splitlines() if part.strip())
    if limit <= 0 or len(single) <= limit:
        return single
    return single[: max(1, limit - 1)] + "…"
