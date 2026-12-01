from __future__ import annotations

import re
from collections.abc import Callable, Iterable

REDACTED = "[REDACTED]"

_SECRET_NAMES = (
    r"api[_-]?key|access[_-]?token|refresh[_-]?token|auth[_-]?token|session[_-]?token|id[_-]?token"
    r"|webhook[_-]?secret|client[_-]?secret|secret[_-]?key|private[_-]?key|password|passwd|token|secret"
)
# A key is sensitive when it is one of the names, optionally after a prefix such as `github_` or `x-`.
# Authorization is handled in free text by its own header pattern below.
_SENSITIVE_KEY_RE = re.compile(rf"(?i)(?:.*[_-])?(?:{_SECRET_NAMES}|authorization)")

# The name must start at a non-alphanumeric boundary (`notasecret=` stays; `GITHUB_TOKEN=` still matches
# at `TOKEN`) and be followed directly by `:` or `=` (`token count: 3` stays). No prefix is consumed, so
# each position costs constant work and long identifiers stay linear. Quoted values are replaced up to
# the closing quote, or to the end when an upstream cut dropped it. Bare values stop at whitespace,
# quotes and `,;}`, and at `&` only when it starts another `name=` (a neighbouring query parameter).
_KEY_VALUE_RE = re.compile(
    rf"""(?ix)
    (?<![A-Za-z0-9])
    (?P<key>(?:{_SECRET_NAMES})["']?\s*[:=]\s*)
    (?:
        "(?P<dq>(?:[^"\\]|\\.)*)(?P<dq_end>"?)
      | '(?P<sq>(?:[^'\\]|\\.)*)(?P<sq_end>'?)
      | (?P<bare>(?:[^\s"',;}}&]|&(?![A-Za-z0-9_.-]*=))+)
    )
    """
)


def _replace_key_value(match: re.Match[str]) -> str:
    key = match.group("key")
    for quote, value, end in (('"', "dq", "dq_end"), ("'", "sq", "sq_end")):
        if match.group(value) is not None:
            if not match.group(value):
                return match.group(0)
            return f"{key}{quote}{REDACTED}{match.group(end)}"
    return f"{key}{REDACTED}"


_PATTERNS: tuple[tuple[re.Pattern[str], str | Callable[[re.Match[str]], str]], ...] = (
    # Authorization headers. Digest / AWS SigV4 carry comma-separated parameters, so their whole value is
    # replaced up to the line end or closing quote; other schemes (or none) carry a single credential.
    (
        re.compile(
            r"(?i)(?<![A-Za-z0-9])((?:proxy-)?authorization[\"']?\s*[:=]\s*[\"']?)"
            r"(?:(digest|aws4-hmac-sha256)\s+[^\r\n]+"
            r"|((?:bearer|basic|token|apikey|api-key|key|hmac|negotiate|ntlm)\s+)?[^\s\"',;]+)"
        ),
        lambda m: f"{m.group(1)}{m.group(2) or m.group(3) or ''}{' ' if m.group(2) else ''}{REDACTED}",
    ),
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}"), rf"\1{REDACTED}"),
    # Common API / VCS token prefixes (GitHub, OpenAI/Anthropic, Slack, etc.).
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{16,}\b"), REDACTED),
    (re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"), REDACTED),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{16,}\b"), REDACTED),
    (re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{12,}\b"), REDACTED),
    # Credentials embedded in URLs of any scheme: https://user:pass@host, postgresql://u:p@db, redis://:p@h.
    # The scheme starts where no scheme character precedes it, so a long hyphenated run is scanned once.
    (re.compile(r"(?i)(?<![a-z0-9+.-])([a-z][a-z0-9+.-]*://[^/\s:@]*:)([^/\s@]+)(@)"), rf"\1{REDACTED}\3"),
)


def is_sensitive_key(name: str) -> bool:
    return _SENSITIVE_KEY_RE.fullmatch(name) is not None


MIN_SECRET_CHARS = 4


def check_secrets(secrets: Iterable[str]) -> tuple[str, ...]:
    # Refuse rather than skip: a short secret would blank ordinary words, and skipping it would leak it.
    cleaned = tuple(s for s in secrets if s)
    short = [s for s in cleaned if len(s) < MIN_SECRET_CHARS]
    if short:
        raise ValueError(f"explicit secrets must be at least {MIN_SECRET_CHARS} characters; got {len(short)} shorter")
    return cleaned


def scrub_text(text: str, *, secrets: Iterable[str] = ()) -> str:
    result = text
    for secret in check_secrets(secrets):
        result = result.replace(secret, REDACTED)
    for pattern, replacement in _PATTERNS:
        result = pattern.sub(replacement, result)
    return _KEY_VALUE_RE.sub(_replace_key_value, result)


def clip_message(text: str, *, limit: int = 500) -> str:
    single = " ".join(part.strip() for part in text.splitlines() if part.strip())
    if limit <= 0 or len(single) <= limit:
        return single
    return single[: max(1, limit - 1)] + "…"
