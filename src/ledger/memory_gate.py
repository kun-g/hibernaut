"""Post-mortem -> Memory anti-pollution gate (Locked Q4 4.2)."""

from __future__ import annotations

from pathlib import Path
import re

from ledger.models import ErrorKind, PostMortemCandidate, new_ledger_id, utc_now_iso

_FORBIDDEN_TRANSIENT_KINDS = frozenset({"rate_limit", "network", "crash"})
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")


class MemoryGateError(ValueError):
    """Raised when a post-mortem rule violates anti-pollution policy."""


def create_postmortem_candidate(
    project_memory_dir: str | Path,
    *,
    inbox_id: str,
    source_run_id: str,
    error_kind: ErrorKind,
    title: str,
    rule_text: str,
    invalidation_condition: str,
    recurrence_count: int = 1,
    candidate_id: str | None = None,
) -> tuple[PostMortemCandidate, Path]:
    """Stage a post-mortem candidate under notes/postmortem/; a rule worth keeping goes into the project's AGENTS.md."""
    if error_kind in _FORBIDDEN_TRANSIENT_KINDS:
        raise MemoryGateError(
            f"transient error_kind '{error_kind}' is forbidden from entering project Memory"
        )
    if not rule_text.strip():
        raise MemoryGateError("rule_text must not be empty")
    if not invalidation_condition.strip():
        raise MemoryGateError("invalidation_condition is required to prevent stale rules")

    cid = candidate_id or new_ledger_id("pm")
    if not _SAFE_ID_RE.match(cid):
        raise MemoryGateError(f"unsafe candidate_id: {cid!r}")

    cand = PostMortemCandidate(
        candidate_id=cid,
        inbox_id=inbox_id,
        source_run_id=source_run_id,
        error_kind=error_kind,
        title=title.strip(),
        rule_text=rule_text.strip(),
        invalidation_condition=invalidation_condition.strip(),
        recurrence_count=max(1, recurrence_count),
        status="pending",
        created_at=utc_now_iso(),
    )

    out_dir = Path(project_memory_dir) / "notes" / "postmortem"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{cid}.md"
    out_path.write_text(_render_candidate_md(cand), encoding="utf-8")
    return cand, out_path


def _render_candidate_md(cand: PostMortemCandidate) -> str:
    return (
        "---\n"
        f"candidate_id: {cand.candidate_id}\n"
        f"inbox_id: {cand.inbox_id}\n"
        f"source_run_id: {cand.source_run_id}\n"
        f"error_kind: {cand.error_kind}\n"
        f"title: {cand.title}\n"
        f"recurrence_count: {cand.recurrence_count}\n"
        f"invalidation_condition: {cand.invalidation_condition}\n"
        f"status: {cand.status}\n"
        f"created_at: {cand.created_at}\n"
        "---\n\n"
        f"{cand.rule_text}\n"
    )
