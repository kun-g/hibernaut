from __future__ import annotations

import json
import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from agent_runtime.adapters.delivery.pr_delivery import remote_env
from agent_runtime.core.ports import PermissionPort


@dataclass(frozen=True, slots=True)
class ApprovalPR:
    url: str
    state: str
    merged_at: str

    @property
    def evidence(self) -> str:
        label = {"MERGED": "已合并", "CLOSED": "已关闭", "OPEN": "仍开放"}.get(self.state, "状态未核实")
        return f"{self.url} {label} {self.merged_at}".rstrip()


_PR_REFERENCE = re.compile(
    r"https://github\.com/([\w.-]+/[\w.-]+)/pull/(\d+)|([\w.-]+/[\w.-]+)#(\d+)|(?<![a-z])PR\s*#\s*(\d+)", re.I,
)


def question_pr(question: str, repo: str) -> str:
    # Only the question and its approve action name the requested operation. A task brief can cite unrelated PRs.
    refs = {(url_repo or short_repo or repo).casefold() + "/pull/" + (url_num or short_num or bare_num)
            for url_repo, url_num, short_repo, short_num, bare_num in _PR_REFERENCE.findall(question)}
    if len(refs) != 1:
        return ""
    ref = refs.pop()
    return f"https://github.com/{ref}" if ref.startswith(f"{repo.casefold()}/pull/") else ""


def check_approval_pr(repo: str, url: str, gh: str, checkout: Path,
                      permissions: PermissionPort) -> ApprovalPR | None:
    match = re.fullmatch(r"https://github\.com/([\w.-]+/[\w.-]+)/pull/([1-9]\d*)/?", url, re.I)
    if not match or match[1].casefold() != repo.casefold():
        return None
    if permissions.check("delivery.pr_view", {"url": url}).action != "allow":
        return ApprovalPR(url, "", "")
    try:
        result = subprocess.run([gh, "pr", "view", url, "--json", "state,mergedAt"], cwd=checkout,
                                env=remote_env(os.environ), timeout=15, capture_output=True, text=True, check=True)
        raw: object = json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        raw = None
    data = cast(dict[str, object], raw) if isinstance(raw, dict) else {}
    return ApprovalPR(url, str(data.get("state", "")), str(data.get("mergedAt") or ""))
