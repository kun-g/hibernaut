from __future__ import annotations

import json
import logging
import math
import os
import sys
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar, Token
from datetime import UTC, datetime
from types import MappingProxyType
from typing import IO, Any, TypeGuard, cast

from telemetry.scrub import REDACTED, check_secrets, clip_message, is_sensitive_key, scrub_text

DEFAULT_MAX_MESSAGE_CHARS = 500
CONTEXT_FIELDS: tuple[str, ...] = (
    "inbox_id",
    "session_id",
    "run_id",
    "event_id",
    "project_key",
)

# Read-only default: every writer copies into a fresh dict before set(), so contexts never share state.
_CONTEXT: ContextVar[Mapping[str, str]] = ContextVar(
    "hibernaut_log_context", default=MappingProxyType({})
)


def current_log_context() -> dict[str, str]:
    return dict(_CONTEXT.get())


def clear_log_context() -> None:
    _CONTEXT.set({})


@contextmanager
def log_context(**fields: str | None) -> Generator[None, None, None]:
    unknown = [k for k in fields if k not in CONTEXT_FIELDS]
    if unknown:
        raise ValueError(f"unsupported log context fields: {', '.join(sorted(unknown))}")
    merged = dict(_CONTEXT.get())
    for key, value in fields.items():
        if value is None or value == "":
            merged.pop(key, None)
        else:
            merged[key] = str(value)
    token: Token[Mapping[str, str]] = _CONTEXT.set(merged)
    try:
        yield
    finally:
        _CONTEXT.reset(token)


def _utc_iso_ms(created: float) -> str:
    dt = datetime.fromtimestamp(created, tz=UTC)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _record_event(record: logging.LogRecord) -> str:
    raw = getattr(record, "hb_event", None)
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return f"{record.name}.{record.levelname.lower()}"


# Python refuses int<->str conversion beyond 4300 digits (sys.set_int_max_str_digits); 4096 bits is ~1233.
_MAX_INT_BITS = 4096


def _is_json_number(value: object) -> TypeGuard[int | float]:
    # math.isfinite would overflow on big ints, and json.dumps raises on ints past the digit limit.
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value.bit_length() <= _MAX_INT_BITS
    return isinstance(value, float) and math.isfinite(value)


def _safe_str(value: object) -> str:
    # A formatter that raises makes logging print the raw, unscrubbed record to stderr.
    if isinstance(value, int) and value.bit_length() > _MAX_INT_BITS:
        return f"<int of {value.bit_length()} bits>"
    try:
        return str(value)
    except Exception:
        return f"<unprintable {type(value).__name__}>"


def _clean_fields(
    record: logging.LogRecord,
    *,
    service: str,
    secrets: tuple[str, ...],
    max_message_chars: int,
) -> dict[str, Any]:
    def safe(text: str) -> str:
        return clip_message(scrub_text(text, secrets=secrets), limit=max_message_chars)

    def safe_id(text: str) -> str:
        # Identifiers are queried by exact value: scrubbed and kept on one line, never clipped.
        return clip_message(scrub_text(text, secrets=secrets), limit=0)

    raw_msg = record.getMessage()
    if record.exc_info and record.exc_info[1] is not None:
        exc = record.exc_info[1]
        exc_line = f"{type(exc).__name__}: {exc}"
        raw_msg = f"{raw_msg} | {exc_line}" if raw_msg else exc_line

    entry: dict[str, Any] = {
        "ts": _utc_iso_ms(record.created),
        "level": record.levelname,
        "service": service,
        "event": safe_id(_record_event(record)),
        "msg": safe(raw_msg),
    }

    ctx = _CONTEXT.get()
    for key in CONTEXT_FIELDS:
        val = getattr(record, f"hb_{key}", None)
        if not isinstance(val, str) or not val:
            val = ctx.get(key)
        if isinstance(val, str) and val:
            entry[key] = safe_id(val)

    duration_ms = getattr(record, "hb_duration_ms", None)
    if _is_json_number(duration_ms):
        entry["duration_ms"] = round(duration_ms, 2)

    err_kind = getattr(record, "hb_err_kind", None)
    if isinstance(err_kind, str) and err_kind.strip():
        entry["err_kind"] = safe_id(err_kind.strip())

    extra_fields = getattr(record, "hb_fields", None)
    if isinstance(extra_fields, Mapping):
        typed_extra = cast(Mapping[object, object], extra_fields)
        for raw_k, raw_v in typed_extra.items():
            k = str(raw_k)
            if k in entry or raw_v is None:
                continue
            if is_sensitive_key(k):
                entry[k] = REDACTED
            elif isinstance(raw_v, bool) or _is_json_number(raw_v):
                entry[k] = raw_v
            else:
                # Strings, objects and inf/nan (json.dumps would emit non-standard Infinity/NaN).
                entry[k] = safe(_safe_str(raw_v))
    return entry


class JsonLogFormatter(logging.Formatter):
    def __init__(
        self,
        *,
        service: str,
        secrets: Sequence[str] = (),
        max_message_chars: int = DEFAULT_MAX_MESSAGE_CHARS,
    ) -> None:
        super().__init__()
        self._service = service
        self._secrets = check_secrets(secrets)
        self._max_message_chars = max_message_chars

    def format(self, record: logging.LogRecord) -> str:
        payload = _clean_fields(
            record,
            service=self._service,
            secrets=self._secrets,
            max_message_chars=self._max_message_chars,
        )
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


class TextLogFormatter(logging.Formatter):
    def __init__(
        self,
        *,
        service: str,
        secrets: Sequence[str] = (),
        max_message_chars: int = DEFAULT_MAX_MESSAGE_CHARS,
    ) -> None:
        super().__init__()
        self._service = service
        self._secrets = check_secrets(secrets)
        self._max_message_chars = max_message_chars

    def format(self, record: logging.LogRecord) -> str:
        payload = _clean_fields(
            record,
            service=self._service,
            secrets=self._secrets,
            max_message_chars=self._max_message_chars,
        )
        parts = [
            str(payload["ts"]),
            str(payload["level"]),
            f"[{payload['service']}]",
            str(payload["event"]),
        ]
        for key in (*CONTEXT_FIELDS, "duration_ms", "err_kind"):
            if key in payload:
                parts.append(f"{key}={payload[key]}")
        parts.append(f"- {payload['msg']}")
        return " ".join(parts)


def configure_logging(
    service: str,
    *,
    level: str | int | None = None,
    log_format: str | None = None,
    secrets: Sequence[str] = (),
    stream: IO[str] | None = None,
    max_message_chars: int = DEFAULT_MAX_MESSAGE_CHARS,
) -> logging.Handler:
    fmt_name = (log_format or os.environ.get("HB_LOG_FORMAT", "json")).strip().lower()
    if fmt_name not in ("json", "text"):
        raise ValueError(f"unsupported log format {fmt_name!r}; expected 'json' or 'text'")

    resolved_level: str | int = (
        level if level is not None else os.environ.get("HB_LOG_LEVEL", "INFO")
    )
    # Validate before touching the root logger so a bad level leaves existing handlers in place.
    if isinstance(resolved_level, str):
        known = logging.getLevelNamesMapping()
        name = resolved_level.strip()
        if name not in known and name.upper() in known:
            name = name.upper()
        if name not in known:
            raise ValueError(f"unsupported log level {resolved_level!r}")
        resolved_level = name
    formatter: logging.Formatter = (
        JsonLogFormatter(service=service, secrets=secrets, max_message_chars=max_message_chars)
        if fmt_name == "json"
        else TextLogFormatter(service=service, secrets=secrets, max_message_chars=max_message_chars)
    )
    handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(resolved_level)
    return handler


def emit_event(
    logger: logging.Logger,
    level: int,
    event: str,
    msg: str,
    *,
    duration_ms: float | None = None,
    err_kind: str | None = None,
    fields: Mapping[str, Any] | None = None,
    exc_info: bool = False,
) -> None:
    extra: dict[str, Any] = {"hb_event": event}
    if duration_ms is not None:
        extra["hb_duration_ms"] = duration_ms
    if err_kind is not None:
        extra["hb_err_kind"] = err_kind
    if fields is not None:
        extra["hb_fields"] = dict(fields)
    logger.log(level, msg, extra=extra, exc_info=exc_info)
