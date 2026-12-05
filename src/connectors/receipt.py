from __future__ import annotations

import json
import secrets
import sys
import time
from datetime import UTC, datetime
from typing import Any

# schemas/connectors/v1/receipt.schema.json. Hashes only: arguments and upstream content never enter a receipt.
OUTCOMES = frozenset({"ok", "approved", "denied", "refused", "rate_limited", "upstream_error", "unavailable"})

REASONS = frozenset({
    None, "profile_grant", "whitelist", "arguments", "policy", "no_operator", "busy", "empty", "",
    "call_grant_malformed", "call_grant_signature", "call_grant_expired", "call_grant_ttl",
    "call_grant_service", "call_grant_tool", "call_grant_arguments", "call_grant_replayed",
})


def receipt(*, connector: str, operation: str, outcome: str, started: float, service_id: str | None = None,
            tool_name: str | None = None, args_sha256: str | None = None, reason: str | None = None,
            result_sha256: str | None = None, grant_nonce: str | None = None) -> dict[str, Any]:
    if outcome not in OUTCOMES:
        raise ValueError(f"unknown receipt outcome {outcome}")
    if reason not in REASONS:
        raise ValueError("unknown receipt reason")
    return {
        "schema_version": "1.0", "receipt_id": f"rcp_{secrets.token_hex(8)}",
        "occurred_at": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "connector": connector, "operation": operation, "service_id": service_id, "tool_name": tool_name,
        "args_sha256": args_sha256, "outcome": outcome, "reason": reason, "result_sha256": result_sha256,
        "grant_nonce": grant_nonce, "duration_ms": max(0, round((time.monotonic() - started) * 1000)),
    }


def to_stderr(record: dict[str, Any]) -> None:
    print(f"connector-receipt {json.dumps(record, ensure_ascii=False, sort_keys=True)}", file=sys.stderr, flush=True)
