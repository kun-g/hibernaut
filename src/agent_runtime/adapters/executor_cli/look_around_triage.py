from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from agent_runtime.adapters.delivery import DeliveryRecord
from agent_runtime.adapters.executor_cli.approval_pr import ApprovalPR
from agent_runtime.adapters.executor_cli.look_around_followups import Dispatched, FollowupRound
from agent_runtime.adapters.executor_cli.reclaim_sweep import SweepTarget
from agent_runtime.adapters.executor_cli.sde import escalation, stoppable_approval, unattended
from agent_runtime.adapters.executor_cli.worktree import CommandRunner, _default_runner  # pyright: ignore[reportPrivateUsage]
from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore, WorkspaceRecord
from agent_runtime.core.models import SessionRef
from agent_runtime.core.ports import SessionStorePort

LOOK_AROUND_ACTOR = "look-around"
_DRIVE = re.compile(r"gdrive:([A-Za-z0-9_-]+)")
_ISSUE = re.compile(r"(?<![\w-])github:([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)#(\d+)")
_PR_URL = re.compile(r"^https?://[^/\s]+/([^/\s]+/[^/\s]+)/pull/\d+")
# An approval younger than this is left to its card, as is one whose card has not reached the person yet (held for
# the digest or paced by Switchboard): handing it over then would put it before both.
_HANDOVER_AFTER_SECONDS = 3600
# Shown per worktree when it is left to a person: enough to recognise the work, not a full log.
_SHOWN_COMMITS = 5

_log = logging.getLogger(__name__)


def task_identity(work_key: str) -> str | None:
    # The Drive task or GitHub Issue a task key names, wherever forwarding put it (its origin comes last). A bare
    # number, such as the one in a worktree's name, names nothing.
    drives = _DRIVE.findall(work_key)
    if drives:
        return f"gdrive:{drives[-1]}"
    issues = cast(list[tuple[str, str]], _ISSUE.findall(work_key))
    if issues:
        repo, number = issues[-1]
        return f"github:{repo.lower()}#{number}"
    return None


def pr_repo(url: str) -> str | None:
    found = _PR_URL.match(url)
    return found.group(1).lower() if found else None


@dataclass(frozen=True, slots=True)
class Handled:
    task: str
    reason: str
    # Links of the merged PRs that did the same task; empty when the worktree only stopped without changes.
    evidence: tuple[str, ...]
    # The ref the abandoned HEAD is kept in, or why none was needed.
    backup: str

    def line(self) -> str:
        evidence = "、".join(self.evidence) or "无合并 PR"
        return f"{self.task}：{self.reason}；证据 {evidence}；备份 {self.backup}"


@dataclass(frozen=True, slots=True)
class ForDecision:
    task: str
    question: str
    recommendation: str

    def line(self) -> str:
        return f"{self.task}：{self.question} 推荐：{self.recommendation}"


@dataclass(frozen=True, slots=True)
class TriageResult:
    handled: tuple[Handled, ...] = ()
    decisions: tuple[ForDecision, ...] = ()
    # What could not be checked or done; the report lists it with the other suggestions.
    notes: tuple[str, ...] = ()
    # Follow-ups of Hibernaut's own work it sent out, and those the permission table left to a person.
    dispatched: tuple[Dispatched, ...] = ()
    suggestions: tuple[tuple[str, str], ...] = ()


@dataclass(slots=True)
class _Round:
    handled: list[Handled] = field(default_factory=list[Handled])
    decisions: list[ForDecision] = field(default_factory=list[ForDecision])
    notes: list[str] = field(default_factory=list[str])
    fetch_ok: dict[tuple[str, str, str], bool] = field(default_factory=dict[tuple[str, str, str], bool])


class LookAroundTriage:
    # The part of the look-around that acts: a task worktree nothing uses any more is given up when that is clear,
    # through the operator's own MCP entrances (hibernaut_close_session, hibernaut_abandon_delivery,
    # hibernaut_reclaim_workspace) with all their gates, never by editing the database or the directory.
    # - Clear: no change main lacks (nothing uncommitted, merging HEAD into main changes nothing), and either the same
    #   Drive task or Issue has a merged PR in this repository, or the task just stopped.
    # - A change main lacks is never given up here: it goes to a person with a recommendation.
    # Everything else (a session waiting for a person, a queued event, an open Run or PR, a merged or abandoned
    # delivery the sweep reclaims) is left alone.
    def __init__(
        self,
        *,
        workspaces: SQLiteWorkspaceStore,
        deliveries: SQLiteDeliveryStore,
        sessions: SessionStorePort,
        target_for: Callable[[WorkspaceRecord], SweepTarget | None],
        # Gate 1 without the delivery (SQLiteWorkUsage.activity): reviewers, queued events, open Runs.
        activity: Callable[[str], list[str]],
        # (MCP tool name, arguments) -> its structured result.
        call: Callable[[str, dict[str, Any]], dict[str, Any]],
        runner: CommandRunner = _default_runner,
        # (suspended session, brief, question) -> the dispatcher inbox the approval went to, and "sent" now, "queued"
        # there already, or "answered" before; None when the task has no dispatcher. Without it approvals are only
        # reported once escalated.
        consult: Callable[[SessionRef, str, str], tuple[str, str] | None] | None = None,
        # request id -> the latest approval card for it, and whether it is done travelling (not pending).
        card: Callable[[str], tuple[str, bool] | None] = lambda _request: None,
        approval_pr: Callable[[SessionRef], ApprovalPR | None] = lambda _session: None,
        reject_approval: Callable[[SessionRef, str], None] | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        # The follow-ups of Hibernaut's own work (LookAroundFollowups.run); None looks for none.
        followups: Callable[[], FollowupRound] | None = None,
    ) -> None:
        self._workspaces = workspaces
        self._deliveries = deliveries
        self._sessions = sessions
        self._target_for = target_for
        self._activity = activity
        self._call = call
        self._runner = runner
        self._consult = consult
        self._approval_pr = approval_pr
        self._reject_approval = reject_approval
        self._card = card
        self._clock = clock
        self._followups = followups

    def run(self) -> TriageResult:
        found = _Round()
        for record in [r for r in self._workspaces.list_all() if r.status == "ready"]:
            try:
                self._triage(record, found)
            except Exception as exc:  # noqa: BLE001
                # One worktree that cannot be judged must not keep the others from it.
                _log.exception("Look-around triage failed for %s", record.work_key)
                found.notes.append(f"{Path(record.workdir).name}：检查出错（{exc}），没有处理")
        for session in self._sessions.list_sessions(status="suspended"):
            try:
                self._approval(session, found)
            except Exception as exc:  # noqa: BLE001
                _log.exception("Look-around could not check approval %s", session.pending_request_id)
                found.notes.append(f"审批 {session.pending_request_id}：检查出错（{exc}），下轮再查")
        found.notes += self._waiting_on_nodes()
        sent = FollowupRound()
        if self._followups is not None:
            try:
                sent = self._followups()
            except Exception as exc:  # noqa: BLE001
                _log.exception("Look-around follow-ups failed")
                found.notes.append(f"跟进：检查出错（{exc}），没有派")
        return TriageResult(tuple(found.handled), tuple(found.decisions), (*found.notes, *sent.notes),
                            tuple(sent.dispatched), tuple(sent.suggestions))

    def _waiting_on_nodes(self) -> list[str]:
        # Worktrees of ended tasks a writable node has not reclaimed yet (node_reclaim.py keeps sending it); the
        # look-around only reports them.
        try:
            listed: object = self._call("hibernaut_list_workspaces", {}).get("node_workspaces")
        except Exception as exc:  # noqa: BLE001
            _log.exception("Look-around could not list node workspaces")
            return [f"节点上的工作区：查不到（{exc}）"]
        rows = [cast(dict[str, Any], r) for r in cast(list[object], listed) if isinstance(r, dict)] if isinstance(
            listed, list) else []
        return [f"节点 {r.get('runner_id') or '（未知）'} 上的工作区 {task_identity(str(r.get('work_key'))) or r.get('work_key')}"
                f" 还没回收：{r.get('cause')}；最近一次 {r.get('result') or '还没发出'}（节点在线后自动再发）"
                for r in rows if r.get("status") == "pending"]

    def _approval(self, session: SessionRef, found: _Round) -> None:
        request = session.pending_request_id
        if not request:
            return
        if self._reject_approval is not None and stoppable_approval(session.checkpoint) == "delivery_pending":
            pr = self._approval_pr(session)
            if pr is not None and pr.state in ("MERGED", "CLOSED"):
                self._reject_approval(session, pr.evidence)
                return
        escalated = escalation(session.checkpoint)
        if escalated is not None:
            tried = "；".join(escalated["tried"]) or escalated["why"]
            found.decisions.append(ForDecision(f"{escalated['title'] or session.work_key}（审批 {request}）",
                                               f"{tried[:300]}（在审批卡上批准或拒绝）", escalated["recommendation"] or "见审批卡"))
            return
        waiting = unattended(session.checkpoint)
        if self._consult is None or waiting is None:
            return
        waited = self._waited(session.updated_at)
        if waited is not None and waited < _HANDOVER_AFTER_SECONDS:
            return
        card = self._card(request)
        if card is not None and not card[1]:
            return
        task = f"{waiting['title'] or session.work_key}（审批 {request}，等了 {_age(waited)}）"
        try:
            sent = self._consult(session, waiting["brief"], card[0] if card is not None else waiting["why"])
        except Exception as exc:  # noqa: BLE001
            _log.exception("Look-around could not hand %s to a dispatcher", request)
            sent, failed = None, f"交给派活方时出错（{exc}）"
        else:
            failed = "没有派活方接得住"
        if sent is None or sent[1] == "answered":
            # One consulted when it suspended had no card; the host sends one along with this answer.
            why = f"{sent[0]} 已经处理过，审批仍挂着" if sent is not None else failed
            found.decisions.append(ForDecision(task, f"{why}：{waiting['why'][:300]}（在审批卡上批准或拒绝）",
                                               waiting["recommendation"] or "见审批卡"))
        elif sent[1] == "queued":
            found.notes.append(f"{task}：咨询还在 {sent[0]} 处理中")
        else:
            found.notes.append(f"{task}：没经过派活方，已交给 {sent[0]} 处理")

    def _waited(self, updated_at: str) -> float | None:
        try:
            return (self._clock() - datetime.fromisoformat(updated_at)).total_seconds()
        except (TypeError, ValueError):
            return None

    def _triage(self, record: WorkspaceRecord, found: _Round) -> None:
        target = self._target_for(record)
        workdir = Path(record.workdir)
        if target is None or not workdir.name.startswith("hb-") or not workdir.is_dir():
            return
        rec = DeliveryRecord.from_dict(self._deliveries.get(record.work_key))
        if rec.state != "local":
            return
        key = _sessions_key(record)
        isolated = target.manager.isolates_inboxes
        live = [s for status in ("active", "suspended") for s in self._sessions.list_sessions(status=status)
                if s.work_key == key and (not isolated or record.inbox_id in (None, s.inbox_id))]
        if any(s.status == "suspended" or _awaits(s) for s in live):
            return
        if self._activity(key) or (record.work_key != key and self._activity(record.work_key)):
            return
        label = f"{workdir.name}（{task_identity(key) or key}）"
        open_prs = self._prs(record, "open")
        if open_prs is None:
            found.notes.append(f"{label}：查不到分支 {record.branch} 的 PR，没有处理")
            return
        if open_prs:
            return
        delivery = target.delivery
        remote, branch = (delivery.remote, delivery.base_branch) if delivery is not None else ("origin", "main")
        base = f"{remote}/{branch}"
        fetch_key = (record.repo_checkout, remote, branch)
        if fetch_key not in found.fetch_ok:
            refspec = f"+refs/heads/{branch}:refs/remotes/{base}"
            fetch = self._runner(["git", "fetch", "--quiet", remote, refspec], Path(record.repo_checkout))
            found.fetch_ok[fetch_key] = fetch.returncode == 0
        if not found.fetch_ok[fetch_key]:
            found.notes.append(f"{label}：更新 {base} 失败，保留工作区，下次巡视再检查")
            return
        changes = self._changes(workdir, base)
        if changes is None:
            found.notes.append(f"{label}：没法和 {base} 比较，没有处理")
            return
        evidence = self._evidence(record, key, delivery.repo if delivery is not None else "")
        if evidence is None:
            found.notes.append(f"{label}：查不到分支 {record.branch} 的 PR，没有处理")
            return
        if changes:
            found.decisions.append(_ask(label, changes, evidence))
            return
        reason = "重复执行，同一任务的 PR 已合并" if evidence else f"已停下，相对 {base} 没有改动"
        done, said = self._give_up(record, live, reason)
        if done:
            found.handled.append(Handled(label, reason, evidence, said))
        else:
            found.notes.append(f"{label}：{said}")

    def _give_up(self, record: WorkspaceRecord, live: list[SessionRef], reason: str) -> tuple[bool, str]:
        # (True, where its HEAD is kept) once the worktree is gone, or (False, where it stopped).
        for session in live:
            closed = self._call("hibernaut_close_session", {"session_id": session.session_id})
            if closed.get("status") != "closed":
                return False, f"会话 {session.session_id} 还有 Run 在跑，下次巡视再处理"
        if self._workspaces.get(record.work_key) is None:
            # Closing its last session reclaimed it through the ordinary gates: every commit is on a remote.
            return True, "不需要：提交都在远端，关会话时已回收"
        abandoned = self._call("hibernaut_abandon_delivery",
                               {"work_key": record.work_key, "reason": reason, "actor": LOOK_AROUND_ACTOR})
        if abandoned.get("abandoned") is not True:
            return False, f"没有放弃（{abandoned.get('reason')}）"
        reclaimed = self._call("hibernaut_reclaim_workspace", {"work_key": record.work_key})
        head = str(abandoned.get("head") or "")[:12]
        if reclaimed.get("reclaimed") is not True:
            # The background sweep reclaims an abandoned delivery once its gates pass, and keeps the HEAD then.
            return False, f"已放弃（HEAD {head}），回收没完成（{reclaimed.get('reason')}），后台清扫会再试"
        kept = str(reclaimed.get("kept_ref") or "")
        return True, kept or f"没写成备份 ref，HEAD {head} 留在本地分支（{reclaimed.get('branch')}）"

    def _changes(self, workdir: Path, base: str) -> list[str] | None:
        # What of this worktree main lacks: uncommitted files, and commits whose merge into main would change it.
        status = self._runner(["git", "status", "--porcelain", "--untracked-files=all"], workdir)
        base_tree = self._runner(["git", "rev-parse", "--verify", "--quiet", f"{base}^{{tree}}"], workdir)
        merged = self._runner(["git", "merge-tree", "--write-tree", base, "HEAD"], workdir)
        if status.returncode != 0 or base_tree.returncode != 0 or merged.returncode not in (0, 1):
            return None
        found: list[str] = []
        dirty = [line for line in status.stdout.splitlines() if line.strip()]
        if dirty:
            found.append(f"{len(dirty)} 个文件有未提交改动")
        # Exit 1 is a conflict: main changed the same lines another way, so the branch has something main lacks.
        tree = merged.stdout.split("\n", 1)[0].strip()
        if merged.returncode == 1 or tree != base_tree.stdout.strip():
            log = self._runner(["git", "log", f"-{_SHOWN_COMMITS}", "--format=%h %s", f"{base}..HEAD"], workdir)
            commits = [line for line in log.stdout.splitlines() if line.strip()] if log.returncode == 0 else []
            found.append(f"提交 {'；'.join(commits)}" if commits else "和 main 冲突的改动")
        return found

    def _evidence(self, record: WorkspaceRecord, key: str, repo: str) -> tuple[str, ...] | None:
        # Merged PRs that did this same task: a delivery of the same Drive task or Issue whose PR is in this
        # project's repository, or a PR of this very branch. A PR that merely shares a number is neither.
        links: list[str] = []
        identity = task_identity(key)
        if identity is not None and repo:
            for other, raw in self._deliveries.merged():
                url = str(raw.get("pr_url") or "")
                if other != record.work_key and task_identity(other) == identity and pr_repo(url) == repo.lower():
                    links.append(url)
        own = self._prs(record, "merged")
        if own is None:
            return None
        links += [str(pr.get("url")) for pr in own if pr.get("url")]
        return tuple(dict.fromkeys(links))

    def _prs(self, record: WorkspaceRecord, state: str) -> list[dict[str, object]] | None:
        res = self._runner(["gh", "pr", "list", "--head", record.branch, "--state", state, "--json", "number,url"],
                           Path(record.workdir))
        if res.returncode != 0:
            return None
        try:
            rows: object = json.loads(res.stdout or "[]")
        except json.JSONDecodeError:
            return None
        if not isinstance(rows, list):
            return None
        return [cast(dict[str, object], r) for r in cast(list[object], rows) if isinstance(r, dict)]


def _sessions_key(record: WorkspaceRecord) -> str:
    # The sessions' work_key of a workspace another inbox of an isolated project owns lacks the inbox prefix.
    prefix = f"{record.inbox_id}/" if record.inbox_id else ""
    return record.work_key.removeprefix(prefix) if prefix and record.work_key.startswith(prefix) else record.work_key


def _awaits(session: SessionRef) -> bool:
    # Still owed results from work it sent out: it is not stopped, only waiting.
    return session.forward is not None and bool(session.forward.pending_returns)


def _ask(label: str, changes: list[str], evidence: tuple[str, ...]) -> ForDecision:
    question = f"有 main 上没有的改动（{'；'.join(changes)}），放弃吗？"
    if evidence:
        advice = (f"放弃。同一任务已由 {'、'.join(evidence)} 合并；这些改动还要的话，先另开一单补进 main，"
                  "再放弃这一单（备份 ref 会留下 HEAD）。")
    else:
        advice = "保留并继续交付：这些改动还没进 main，也没有找到同一任务已合并的 PR。"
    return ForDecision(label, question, advice)


def _age(seconds: float | None) -> str:
    if seconds is None:
        return "不知多久"
    return f"{seconds / 86400:.0f} 天" if seconds >= 86400 else f"{seconds / 3600:.0f} 小时"
