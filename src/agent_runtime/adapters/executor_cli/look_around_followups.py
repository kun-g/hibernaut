from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

from agent_runtime.adapters.executor_cli.worktree import CommandRunner, _default_runner  # pyright: ignore[reportPrivateUsage]
from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.core.models import Event, SessionRef, to_utc_iso
from agent_runtime.core.ports import PermissionPort, SessionStorePort

FollowupKind = Literal["review", "ci", "conflict", "retry"]
# The look-around's own follow-ups of its work (Kun, 12-03): nothing a person asked for is in here.
FOLLOWUP_KINDS: dict[FollowupKind, str] = {
    "review": "评审跟进", "ci": "main 上的 CI 挂了", "conflict": "合并冲突", "retry": "失败重试",
}
FOLLOWUP_SOURCE = "look-around"
# Older work is left alone: what was not taken up in three daily rounds is a person's call, and a first round after
# this ships must not send the whole history out.
_WINDOW = timedelta(days=3)
_MAX_PER_PROJECT = 5
_FAILED_CI = frozenset({"failure", "timed_out", "startup_failure"})
_REQUEST_CHARS = 4000
_FOLLOWUPS = re.compile(r"^## 跟进\n(.*?)(?=^## |\Z)", re.M | re.S)

_log = logging.getLogger(__name__)


def followup_tool(kind: FollowupKind) -> str:
    # Its name in the permission table: allow sends it out, block drops it, anything else makes it a suggestion.
    return f"look_around.{kind}"


@dataclass(frozen=True, slots=True)
class FollowupProject:
    name: str
    main_inbox: str
    # owner/repo; "" for a project without a repository.
    repo: str
    checkout: str
    base_branch: str
    gh: str
    # The project's permission table, as its main inbox's Steward has it.
    gate: PermissionPort
    # inbox_id -> it is an inbox of the project; one of its task inboxes (no entrance).
    owns: Callable[[str], bool]
    holds_tasks: Callable[[str], bool]


@dataclass(frozen=True, slots=True)
class Followup:
    kind: FollowupKind
    title: str
    # What the task is asked to do; its first line is what a person reads in a suggestion.
    detail: str
    # What it was found in: a PR, a CI run, an event.
    ref: str
    # The event key that makes it once only.
    instance: str
    # The key of the task it follows up: a delivery's work_key, or the key of the session that failed.
    origin: str
    # That session, where it is known.
    session_id: str = ""


@dataclass(frozen=True, slots=True)
class FailedRun:
    run_id: str
    inbox_id: str
    session_id: str
    # The task's key: the session's correlation key, or its work key.
    key: str
    error_kind: str
    error: str
    # What the task asked for, from the first event of its session.
    title: str
    request: str


@dataclass(frozen=True, slots=True)
class Dispatched:
    kind: FollowupKind
    title: str
    inbox_id: str
    origin: str
    ref: str

    def line(self) -> str:
        return f"{FOLLOWUP_KINDS[self.kind]}：{self.title} → 投到 {self.inbox_id}（原任务 {self.origin}；{self.ref}）"


@dataclass(slots=True)
class FollowupRound:
    dispatched: list[Dispatched] = field(default_factory=list[Dispatched])
    # (title, detail) for a person: what the permission table keeps from being sent.
    suggestions: list[tuple[str, str]] = field(default_factory=list[tuple[str, str]])
    notes: list[str] = field(default_factory=list[str])


class LookAroundFollowups:
    # The look-around's follow-ups of Hibernaut's own work, per project with a Steward at its main inbox: review notes
    # of its merged PRs, a failing CI on the base branch at a commit it merged, its open PRs that conflict, and tasks
    # whose last Run failed in a way the ledger calls transient. Each goes to the project's main inbox where the permission table
    # allows it (the Steward opens a task, or the key sends it straight to the open task it follows up), and is a
    # suggestion for a person where it does not. Nothing is sent twice: not the same finding, and nothing while
    # the task it follows up, or one sent for it before, is still open.
    def __init__(
        self,
        *,
        projects: Callable[[], Sequence[FollowupProject]],
        deliveries: SQLiteDeliveryStore,
        sessions: SessionStorePort,
        # Pending or processing events, all of them or those under one key.
        queued: Callable[[str | None], list[Event]],
        # (source, external_id) -> every inbox an event with that key went to.
        sent: Callable[[str, str], list[str]],
        # Sessions whose last Run, ended at or after the given time, failed in a way a retry can fix.
        failed_runs: Callable[[str], list[FailedRun]],
        # (project, task key) -> a task of the project under that key has not ended.
        open_task: Callable[[str, str], bool],
        # (MCP tool name, arguments) -> its structured result.
        call: Callable[[str, dict[str, Any]], dict[str, Any]],
        runner: CommandRunner = _default_runner,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._projects = projects
        self._deliveries = deliveries
        self._sessions = sessions
        self._queued = queued
        self._sent = sent
        self._failed_runs = failed_runs
        self._open_task = open_task
        self._call = call
        self._runner = runner
        self._clock = clock

    def run(self) -> FollowupRound:
        found = FollowupRound()
        since = to_utc_iso(self._clock() - _WINDOW)
        failed = self._failed_runs(since)
        for project in self._projects():
            try:
                followups = self._find(project, since, failed, found.notes)
            except Exception as exc:  # noqa: BLE001
                # One project that cannot be read must not keep the others from it.
                _log.exception("Look-around follow-ups failed for %s", project.name)
                found.notes.append(f"{project.name} 的跟进：检查出错（{exc}），没有处理")
                continue
            # Sent and suggested count apart: suggestions waiting on the table never crowd out what may go.
            counts = {"sent": 0, "suggested": 0}
            skipped: list[Followup] = []
            for followup in followups:
                try:
                    if self._settle(project, followup, found, counts):
                        skipped.append(followup)
                except Exception as exc:  # noqa: BLE001
                    # What went out before this one is kept and reported; this one is tried again next round.
                    _log.exception("Look-around could not settle %s", followup.instance)
                    found.notes.append(f"{project.name} {FOLLOWUP_KINDS[followup.kind]}「{followup.title}」：出错（{exc}），"
                                       "下次巡视再试")
            if skipped:
                found.notes.append(f"{project.name}：{FOLLOWUP_KINDS[skipped[0].kind]}「{skipped[0].title}」等 "
                                   f"{len(skipped)} 件这轮没处理，一轮最多派出 {_MAX_PER_PROJECT} 件、建议 "
                                   f"{_MAX_PER_PROJECT} 件，下次巡视接着看")
        return found

    def _find(self, project: FollowupProject, since: str, failed: list[FailedRun], notes: list[str]) -> list[Followup]:
        found: list[Followup] = []
        if project.repo:
            found += self._conflicts(project, notes)
            found += self._ci(project, notes)
            found += self._reviews(project, since, notes)
        found += [_retry(run) for run in failed if project.owns(run.inbox_id)]
        return found

    def _settle(self, project: FollowupProject, followup: Followup, found: FollowupRound, counts: dict[str, int]) -> bool:
        # True when it was left for the next round because this round's share of sent or suggested ones is used up.
        if self._sent(FOLLOWUP_SOURCE, followup.instance):
            return False
        key = self._task_key(project, followup)
        if key is None:
            return False
        decision = project.gate.check(followup_tool(followup.kind), {"project": project.name, "ref": followup.ref})
        if decision.action == "block":
            return False
        bucket = "sent" if decision.action == "allow" else "suggested"
        if counts[bucket] >= _MAX_PER_PROJECT:
            return True
        counts[bucket] += 1
        if decision.action != "allow":
            found.suggestions.append((
                f"{project.name} {FOLLOWUP_KINDS[followup.kind]}：{followup.title}",
                f"{followup.detail.splitlines()[0]}\n原任务 {followup.origin}；{followup.ref}。权限表把 "
                f"{followup_tool(followup.kind)} 设为 allow 后，巡视会自己派。",
            ))
            return False
        result = self._call("hibernaut_ingest_event", {
            "inbox_id": project.main_inbox, "source": FOLLOWUP_SOURCE, "external_id": followup.instance,
            "correlation_key": key,
            "payload": {
                "title": f"[巡视] {FOLLOWUP_KINDS[followup.kind]}：{followup.title}",
                "text": f"{followup.detail}\n\n原任务：{followup.origin}\n依据：{followup.ref}\n\n这是巡视在 Hibernaut "
                        "自己的工作里找到的跟进。已经有人做了或不再需要的，答复说明即可，不用开任务。",
                "look_around": {"kind": followup.kind, "origin": followup.origin, "ref": followup.ref},
            },
        })
        if not result.get("duplicate"):
            found.dispatched.append(Dispatched(followup.kind, followup.title, str(result.get("inbox_id") or ""),
                                               followup.origin, followup.ref))
        return False

    def _task_key(self, project: FollowupProject, followup: Followup) -> str | None:
        # The key it goes under; None while the work is in hand. An open task it follows up gets it when it is idle
        # (the key sends it there past the Steward); one that waits, works or has events queued is left to finish.
        # With none open, it is a task of its own, opened once: none while one sent for it before is still open.
        origin = self._origin_sessions(project, followup)
        if origin:
            # Reviews of the task share its work_key as its child sessions; the task is the one none of them started.
            ids = {s.session_id for s in origin}
            task = next((s for s in origin if s.parent_session_id not in ids), origin[0])
            if any(s.status != "active" for s in origin) or not task.correlation_key:
                return None
            return None if self._queued(task.correlation_key) else task.correlation_key
        # Work queued under the task's own key (a person sent it again, and it has not started) is in hand too.
        key = f"{FOLLOWUP_SOURCE}:{followup.kind}:{followup.origin}"
        held = any(self._queued(k) or self._open_task(project.name, k) for k in (key, followup.origin))
        return None if held else key

    def _origin_sessions(self, project: FollowupProject, followup: Followup) -> list[SessionRef]:
        # The open sessions of the task it follows up, in the project's task inboxes: a Steward at an entrance may
        # share the key, but it only passed the task on. A delivery's work_key carries the inbox in front of the
        # session's own for a task outside the primary inbox.
        origin = followup.origin
        return [s for status in ("active", "suspended") for s in self._sessions.list_sessions(status=status)
                if project.holds_tasks(s.inbox_id) and (
                    s.session_id == followup.session_id or origin in (s.correlation_key, s.work_key)
                    or (s.work_key is not None and origin == f"{s.inbox_id}/{s.work_key}"))]

    def _conflicts(self, project: FollowupProject, notes: list[str]) -> list[Followup]:
        found: list[Followup] = []
        for work_key, raw in self._deliveries.in_state("pr_open"):
            url = str(raw.get("pr_url") or "")
            if not _in_repo(url, project.repo):
                continue
            pr = self._gh_json(project, ["pr", "view", url, "--json", "state,mergeable,headRefOid,number,title"])
            if not isinstance(pr, dict):
                notes.append(f"{url}：查不到 PR 的合并状态，没有处理")
                continue
            data = cast(dict[str, Any], pr)
            if data.get("state") != "OPEN" or data.get("mergeable") != "CONFLICTING":
                continue
            head = str(data.get("headRefOid") or "")
            found.append(Followup(
                "conflict", f"PR #{data.get('number')} {data.get('title') or ''}".strip(),
                f"Hibernaut 开的 PR 和 {project.base_branch} 冲突了。把 {project.base_branch} 合进分支、解决冲突、"
                "跑完检查后推回同一分支（不要 force push）。", url, f"conflict:{url}@{head}", work_key))
        return found

    def _ci(self, project: FollowupProject, notes: list[str]) -> list[Followup]:
        runs = self._gh_json(project, [
            "run", "list", "--repo", project.repo, "--branch", project.base_branch, "--event", "push", "--limit", "30",
            "--json", "databaseId,headSha,status,conclusion,workflowName,url"])
        if not isinstance(runs, list):
            notes.append(f"{project.repo}：查不到 {project.base_branch} 上的 CI，没有处理")
            return []
        latest: dict[str, dict[str, Any]] = {}
        for item in cast(list[object], runs):
            if isinstance(item, dict):
                run = cast(dict[str, Any], item)
                if run.get("status") == "completed":
                    latest.setdefault(str(run.get("workflowName") or ""), run)
        failing = [r for r in latest.values() if r.get("conclusion") in _FAILED_CI]
        if not failing:
            return []
        found: list[Followup] = []
        for sha in dict.fromkeys(str(r.get("headSha") or "") for r in failing):
            on_it = [r for r in failing if r.get("headSha") == sha]
            names = "、".join(str(r.get("workflowName") or "") for r in on_it)
            links = "\n".join(str(r.get("url") or "") for r in on_it)
            title = f"{project.base_branch} 上 {names} 失败（{sha[:12]}）"
            # The same commit may be on a fork and its upstream: only a merge into this repository counts.
            merged = next((k for k in self._deliveries.merged_as(sha)
                           if _in_repo(str((self._deliveries.get(k) or {}).get("pr_url") or ""), project.repo)), None)
            if merged is None:
                # Not a commit Hibernaut merged: someone else's, so only a person hears of it.
                notes.append(f"{project.repo} {title}：不是 Hibernaut 合并的提交，不派\n{links}")
                continue
            pr = str((self._deliveries.get(merged) or {}).get("pr_url") or "")
            found.append(Followup(
                "ci", title, f"{project.base_branch} 上最新一次 CI 失败，失败的提交是 Hibernaut 合并的 {pr}。查清原因并修好；"
                f"是偶发失败就重跑一次。\n{links}", links.split("\n", 1)[0], f"ci:{project.repo}@{sha}", merged))
        return found

    def _reviews(self, project: FollowupProject, since: str, notes: list[str]) -> list[Followup]:
        found: list[Followup] = []
        for work_key, raw in self._deliveries.in_state("merged", since):
            url = str(raw.get("pr_url") or "")
            if not _in_repo(url, project.repo):
                continue
            pr = self._gh_json(project, ["pr", "view", url, "--json", "body,number,title"])
            if not isinstance(pr, dict):
                notes.append(f"{url}：读不到 PR 正文，评审跟进没有处理")
                continue
            data = cast(dict[str, Any], pr)
            section = _FOLLOWUPS.search(str(data.get("body") or ""))
            items = [line.strip() for line in section.group(1).splitlines() if line.strip().startswith("- ")] if (
                section) else []
            if not items:
                continue
            found.append(Followup(
                "review", f"PR #{data.get('number')} {data.get('title') or ''}".strip(),
                f"这个 PR 已合并，评审标了 {len(items)} 条跟进还没做。逐条判断现在还要不要做，要做的做掉：\n"
                + "\n".join(items),
                url, f"review:{url}", work_key))
        return found

    def _gh_json(self, project: FollowupProject, args: list[str]) -> object:
        res = self._runner([project.gh, *args], Path(project.checkout))
        if res.returncode != 0:
            return None
        try:
            return cast(object, json.loads(res.stdout or "null"))
        except json.JSONDecodeError:
            return None


def _retry(run: FailedRun) -> Followup:
    return Followup(
        "retry", run.title[:120],
        f"这件活在 {run.inbox_id} 最近一次运行失败（{run.error_kind}：{run.error or '没有记下原因'}），属于重试能好的失败，"
        f"之后也没有再跑过。照原请求再做一次。\n\n原请求：\n{run.request[:_REQUEST_CHARS] or '（没有正文）'}",
        f"Run {run.run_id}", f"retry:{run.run_id}", run.key, run.session_id)


def _in_repo(url: str, repo: str) -> bool:
    found = re.match(r"^https?://[^/\s]+/([^/\s]+/[^/\s]+)/pull/\d+", url)
    return found is not None and found.group(1).lower() == repo.lower()
