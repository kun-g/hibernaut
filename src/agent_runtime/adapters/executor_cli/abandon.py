from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from agent_runtime.adapters.delivery import DeliveryRecord
from agent_runtime.adapters.executor_cli.worktree import OrcaWorktreeManager
from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.core.models import utc_now_iso


@dataclass(frozen=True, slots=True)
class AbandonResult:
    abandoned: bool
    reason: str
    head: str = ""
    workdir: str | None = None


def abandon_delivery(
    work_key: str,
    *,
    reason: str,
    actor: str,
    manager: OrcaWorktreeManager,
    deliveries: SQLiteDeliveryStore,
    activity: Callable[[str], list[str]],
) -> AbandonResult:
    # Gives up the delivery of a task that will not be delivered (a duplicate, fixed by another PR), so its worktree
    # can be reclaimed. Only the delivery record changes: nothing is pushed, no PR is opened, the remote is not
    # touched. work_key is the workspaces-table key, as hibernaut_list_workspaces shows it; activity is gate 1
    # without the delivery (SQLiteWorkUsage.activity).
    record = manager.workspace_record(work_key)
    if record is None:
        return AbandonResult(False, f"workspace {work_key!r} not managed in workspaces table")
    if not reason.strip():
        return AbandonResult(False, "a reason is required to abandon a delivery", workdir=record.workdir)
    rec = DeliveryRecord.from_dict(deliveries.get(work_key))
    if rec.state == "abandoned":
        return AbandonResult(True, f"already abandoned by {rec.abandon_by} at {rec.abandon_at}: {rec.abandon_reason}",
                             head=rec.abandon_head, workdir=record.workdir)
    if rec.state == "merged":
        return AbandonResult(False, f"the delivery of {work_key!r} is merged ({rec.pr_url}); nothing to abandon",
                             workdir=record.workdir)
    refusal, head = manager.abandon_refusal(record, activity)
    if refusal is not None:
        return AbandonResult(False, f"cannot abandon the delivery of {work_key!r}: {refusal}", workdir=record.workdir)
    was = f" (was {rec.state}: {rec.problem})" if rec.problem else f" (was {rec.state})"
    rec.history.append(f"abandoned by {actor} at HEAD {head[:12] or 'unknown'}: {reason.strip()}{was}")
    rec.state = "abandoned"
    rec.abandon_reason, rec.abandon_by, rec.abandon_at, rec.abandon_head = reason.strip(), actor, utc_now_iso(), head
    rec.problem, rec.problem_summary, rec.transient, rec.approval, rec.handback = "", "", False, "", {}
    # A PR wait left over from the given-up delivery must not wake a task any more.
    rec.wait_id, rec.wait_repo, rec.wait_inbox, rec.wait_session = "", "", "", ""
    deliveries.save(work_key, rec.to_dict())
    return AbandonResult(True, f"delivery of {work_key!r} abandoned at HEAD {head[:12] or 'unknown'}; the worktree "
                               "is reclaimed by the background sweep or hibernaut_reclaim_workspace",
                         head=head, workdir=record.workdir)
