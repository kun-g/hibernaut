from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, cast

from agent_runtime.adapters.delivery.pr_delivery import remote_env, version_declarations
from agent_runtime.adapters.executor_cli.steward_git import ToolError
from agent_runtime.adapters.executor_cli.steward_tools import PlannedCall, ReleaseApproval
from agent_runtime.core.models import Event
from memory_hub.partition import sanitize_segment

_log = logging.getLogger(__name__)

# What the gate is asked: a staging tag deploys to pre-release and goes ahead; a production tag waits for a person.
STAGING, PRODUCTION = "release.staging", "release.production"

_BODY = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+-[0-9]+")
_PRODUCT_VERSION = re.compile(r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}")
_PREFIX = re.compile(r"[a-z]{1,10}")
_SHA = re.compile(r"[0-9a-f]{40}")
_WORKFLOW = re.compile(r"[A-Za-z0-9._-]{1,100}\.ya?ml")
_BOT = re.compile(r"bot:\S{1,100}")
_OPEN_ID = re.compile(r"ou_[0-9a-z]{1,64}")
_TAGS_REF = "refs/tags/"
_KEYS = frozenset({
    "staging_prefix", "production_prefix", "workflow", "staging_health_url", "production_health_url",
    "deploy_timeout_seconds", "poll_seconds", "pretest_inbox", "production_approvers", "version_file",
    # The Orca bot older configs hand the test to; still honoured when pretest_inbox is not set.
    "pretest_bot",
})

Runner = Callable[[Sequence[str], str], subprocess.CompletedProcess[str]]
# Deploy workflows send v* tags to production whatever hb calls them, so no staging prefix may reach into it.
_PRODUCTION_WORD = "v"


def _overlap(a: str, b: str) -> bool:
    a, b = a.lower(), b.lower()
    return a.startswith(b) or b.startswith(a)


def prefix_problem(staging: str, production: str) -> str | None:
    if not (_PREFIX.fullmatch(staging) and _PREFIX.fullmatch(production)):
        return "staging_prefix and production_prefix must be lower-case words"
    if _overlap(staging, production):
        return "staging_prefix and production_prefix overlap: neither may start the other"
    if _overlap(staging, _PRODUCTION_WORD):
        return f"staging_prefix may not overlap {_PRODUCTION_WORD!r}, which deploy workflows treat as production"
    return None


@dataclass(frozen=True, slots=True)
class ReleaseConfig:
    # A production tag goes only on the commit of its staging twin.
    staging_prefix: str = "c"
    production_prefix: str = "v"
    # The GitHub Actions workflow a pushed tag starts, whose run decides whether the deployment went through.
    workflow: str = "deploy.yml"
    staging_health_url: str = ""
    production_health_url: str = ""
    deploy_timeout_seconds: float = 2400.0
    poll_seconds: float = 30.0
    # The inbox of the tester asked to test pre-release once it is healthy; empty: nobody is asked.
    pretest_inbox: str = ""
    # The Orca bot of older configs, asked as before when pretest_inbox is empty; pretest_inbox wins over it.
    pretest_bot: str = ""
    # Feishu open ids whose own card click lets a production tag out; empty: no production tag goes out at all.
    production_approvers: tuple[str, ...] = ()
    # The repository file holding the product version (`__version__ = "X.Y.Z"`, Go `Version = "X.Y.Z"`). Set: a tag is
    # <prefix>X.Y.Z and goes out only on a commit whose file says X.Y.Z. Empty: a tag is <prefix>X.Y.Z-n, unchecked.
    version_file: str = ""

    def __post_init__(self) -> None:
        problem = prefix_problem(self.staging_prefix, self.production_prefix)
        if problem is not None:
            raise ValueError(problem)


def parse_release(where: str, raw: object) -> ReleaseConfig:
    if not isinstance(raw, dict):
        raise ValueError(f"{where} must be a table")
    item = cast(dict[str, Any], raw)
    unknown = sorted(set(item) - _KEYS)
    if unknown:
        raise ValueError(f"{where}: unknown key(s) {', '.join(unknown)}")
    d = ReleaseConfig()

    def text(key: str, default: str) -> str:
        value = item.get(key, default)
        if not isinstance(value, str):
            raise ValueError(f"{where}: {key} must be a string")
        return value.strip()

    def seconds(key: str, default: float) -> float:
        value = item.get(key, default)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < float("inf"):
            raise ValueError(f"{where}: {key} must be a positive number of seconds")
        return float(value)

    staging, production = text("staging_prefix", d.staging_prefix), text("production_prefix", d.production_prefix)
    # Compared as written, before strip(): " v" is refused, not read as "v".
    problem = prefix_problem(str(item.get("staging_prefix", d.staging_prefix)),
                             str(item.get("production_prefix", d.production_prefix)))
    if problem is not None:
        raise ValueError(f"{where}: {problem}")
    workflow = text("workflow", d.workflow)
    if not _WORKFLOW.fullmatch(workflow):
        raise ValueError(f"{where}: workflow must be a workflow file name such as deploy.yml")
    urls = {key: text(key, "") for key in ("staging_health_url", "production_health_url")}
    for key, url in urls.items():
        if not url.startswith("https://") or any(c.isspace() for c in url):
            raise ValueError(f"{where}: {key} must be an https:// URL")
    bot = text("pretest_bot", "")
    if bot and not _BOT.fullmatch(bot):
        raise ValueError(f"{where}: pretest_bot must be an Orca bot address such as bot:<name>")
    tester = item.get("pretest_inbox", "")
    if not isinstance(tester, str) or (tester and (tester != tester.strip() or any(c.isspace() for c in tester))):
        raise ValueError(f"{where}: pretest_inbox must be an inbox id such as sys:exploratory-testing")
    if tester:
        sanitize_segment(tester, field_name=f"{where}.pretest_inbox")
    if bot and tester:
        _log.warning("%s: pretest_inbox and pretest_bot are both set; the test goes to pretest_inbox %s and %s is "
                     "not asked", where, tester, bot)
    elif bot:
        _log.warning("%s: pretest_bot hands the test to Orca bot %s, which stops when the Mac running it is off; "
                     "set pretest_inbox to a tester bound in this file instead", where, bot)
    approvers: object = item.get("production_approvers", [])
    if not isinstance(approvers, list) or not all(
        isinstance(a, str) and _OPEN_ID.fullmatch(a) for a in cast(list[object], approvers)
    ):
        raise ValueError(f"{where}: production_approvers must be a list of Feishu open ids (ou_...)")
    version_file = text("version_file", "")
    if version_file:
        posix = PurePosixPath(version_file)
        if posix.is_absolute() or ".." in posix.parts or "\\" in version_file:
            raise ValueError(f"{where}: version_file must be a path inside the repository, got {version_file!r}")
        version_file = str(posix)
    return ReleaseConfig(
        production_approvers=tuple(cast(list[str], approvers)), version_file=version_file,
        staging_prefix=staging, production_prefix=production, workflow=workflow,
        staging_health_url=urls["staging_health_url"], production_health_url=urls["production_health_url"],
        deploy_timeout_seconds=seconds("deploy_timeout_seconds", d.deploy_timeout_seconds),
        poll_seconds=seconds("poll_seconds", d.poll_seconds), pretest_inbox=tester,
        pretest_bot=bot,
    )


def fetch_status(url: str) -> int:
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="GET"), timeout=20) as resp:
            return int(resp.status)
    except urllib.error.HTTPError as exc:
        exc.close()
        return exc.code
    except (urllib.error.URLError, OSError):
        return 0


def _thread(work: Callable[[], None]) -> None:
    threading.Thread(target=work, name="release-watch", daemon=True).start()


class ReleaseTagTools:
    # release_tag of a project Steward: pushes a staging or production tag, which the repository's own workflow deploys.
    # The tag is written as an object only and pushed by its ID, so the Steward's read-only checkout gains no ref. What
    # the deployment came to (the workflow run, the health URL, the pre-release test asked for) arrives later as an
    # event in the project's main inbox; a restart while it waits loses that report, not the deployment.
    def __init__(
        self,
        *,
        project: str,
        repo: str,
        checkout: str,
        inbox_id: str,
        config: ReleaseConfig,
        events_url: str,
        report: Callable[[Event], object],
        base_branch: str = "main",
        remote: str = "origin",
        git_command: str = "git",
        gh_command: str = "gh",
        run: Runner | None = None,
        fetch_status: Callable[[str], int] = fetch_status,
        start: Callable[[Callable[[], None]], None] = _thread,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._project, self._repo, self._checkout, self._inbox = project, repo, checkout, inbox_id
        self._config = config
        self._events_url = events_url
        self._report = report
        self._base, self._remote = base_branch, remote
        self._git, self._gh = git_command, gh_command
        env = remote_env(os.environ)
        self._run: Runner = run or (lambda argv, cwd: subprocess.run(
            list(argv), cwd=cwd, env=env, capture_output=True, text=True, timeout=300, check=False))
        self._fetch_status = fetch_status
        self._start = start
        self._sleep, self._clock = sleep, clock

    def _git_out(self, *args: str) -> str:
        done = self._run([self._git, *args], self._checkout)
        if done.returncode != 0:
            raise ToolError(f"git {args[0]} failed: {(done.stderr or done.stdout).strip()[-500:]}")
        return done.stdout.strip()

    def _remote_ref(self, ref: str) -> str | None:
        # The commit a remote ref is on, an annotated tag peeled.
        found: dict[str, str] = {}
        for line in self._git_out("ls-remote", self._remote, ref, f"{ref}^{{}}").splitlines():
            sha, _, name = line.partition("\t")
            found[name] = sha
        sha = found.get(f"{ref}^{{}}") or found.get(ref)
        return sha if sha and _SHA.fullmatch(sha) else None

    def _environment_of(self, tag: str) -> str | None:
        # Read as loosely as git or a person might: any spelling of a production tag counts as production.
        name = tag.strip().lower()
        while name.startswith(_TAGS_REF):
            name = name[len(_TAGS_REF):].strip()
        if name.startswith(self._config.production_prefix):
            return "production"
        return "staging" if name.startswith(self._config.staging_prefix) else None

    def _checked(self, tag: str) -> tuple[str, str]:
        c = self._config
        environment = self._environment_of(tag)
        prefix = c.production_prefix if environment == "production" else c.staging_prefix
        body = tag[len(prefix):] if environment is not None and tag.startswith(prefix) else ""
        if c.version_file:
            if not _PRODUCT_VERSION.fullmatch(body):
                raise ToolError(f"release_tag: {tag!r} is neither {c.staging_prefix}X.Y.Z nor {c.production_prefix}X.Y.Z "
                                f"(the version in {c.version_file}), e.g. {c.staging_prefix}0.9.54 (lower case, no "
                                "refs/tags/)")
        elif not _BODY.fullmatch(body):
            raise ToolError(f"release_tag: {tag!r} is neither {c.staging_prefix}<version>-<n> nor "
                            f"{c.production_prefix}<version>-<n>, e.g. {c.staging_prefix}0.9.47-1 (lower case, no "
                            "refs/tags/)")
        assert environment is not None
        return environment, body

    def plan(self, tag: str) -> PlannedCall:
        c = self._config
        environment, body = self._checked(tag)
        prefix = c.production_prefix if environment == "production" else c.staging_prefix
        if self._remote_ref(f"refs/tags/{tag}") is not None:
            raise ToolError(f"release_tag: {tag} already exists; pick the next number")
        if prefix == c.staging_prefix:
            kind, environment, source = STAGING, "staging", f"{self._remote}/{self._base}"
            commit = self._remote_ref(f"refs/heads/{self._base}")
            if commit is None:
                raise ToolError(f"release_tag: {self._remote} has no branch {self._base}")
        else:
            kind, environment, source = PRODUCTION, "production", f"{c.staging_prefix}{body}"
            commit = self._remote_ref(f"refs/tags/{source}")
            if commit is None:
                raise ToolError(f"release_tag: {tag} goes only on the commit of {source}, which does not exist; "
                                "release it to staging and check it there first")
        args = {"project": self._project, "repo": self._repo, "tag": tag, "commit": commit,
                "environment": environment}
        return PlannedCall(tool=kind, args=args,
                           summary=f"push {tag} on {commit[:12]} ({source}) of {self._repo}: deploys {environment}")

    def run(self, call: PlannedCall, approval: ReleaseApproval | None = None) -> str:
        tag, commit, environment = str(call.args["tag"]), str(call.args["commit"]), str(call.args["environment"])
        # Judged from the tag itself, not from what the call says: a production tag never goes out as staging.
        tag_environment, tag_body = self._checked(tag)
        if tag_environment != environment:
            raise ToolError(f"release_tag: {tag} is not a {environment} tag")
        if not _SHA.fullmatch(commit):
            raise ToolError(f"release_tag: {commit!r} is not a commit")
        if environment == "production":
            self._approved(tag, commit, approval)
        if self._run([self._git, "cat-file", "-e", f"{commit}^{{commit}}"], self._checkout).returncode != 0:
            self._git_out("fetch", "-q", self._remote, commit)
        if self._config.version_file:
            # Before the push: a tag on the remote cannot be taken back, and its number cannot be used again.
            vf = self._config.version_file
            shown = self._run([self._git, "show", f"{commit}:{vf}"], self._checkout)
            found: set[str] = ({m.group("quoted") for m in version_declarations(shown.stdout, vf)}
                               if shown.returncode == 0 else set())
            if len(found) != 1:
                raise ToolError(f"release_tag: {vf} at {commit[:12]} has "
                                f"{'no version declaration' if not found else 'more than one version: ' + ', '.join(sorted(found))}"
                                f", so {tag} cannot be checked")
            [version] = found
            if version != tag_body:
                raise ToolError(f"release_tag: {tag} does not match the product version {version!r} in {vf} at "
                                f"{commit[:12]}")
        tagger = self._git_out("var", "GIT_COMMITTER_IDENT")
        body = f"object {commit}\ntype commit\ntag {tag}\ntagger {tagger}\n\n{environment} {tag} (Hibernaut)\n"
        tag_object = self._write_tag(body)
        self._git_out("push", "-q", self._remote, f"{tag_object}:refs/tags/{tag}")
        self._start(lambda: self.watch(tag, commit, environment))
        return (f"pushed {tag} on {commit[:12]}; {self._config.workflow} deploys it to {environment}. What it came to "
                f"(the run, {self._health_url(environment)}) arrives in {self._inbox} as a new event: end this turn.")

    def _approved(self, tag: str, commit: str, approval: ReleaseApproval | None) -> None:
        approvers = self._config.production_approvers
        if not approvers:
            raise ToolError(f"release_tag: {self._project} has no production_approvers, so {tag} cannot go out")
        if approval is None or not approval.decided_by:
            raise ToolError(f"release_tag: {tag} goes out only on an approval clicked by one of "
                            f"{', '.join(approvers)}; there is none")
        if approval.decided_by not in approvers:
            raise ToolError(f"release_tag: {approval.decided_by} may not approve {tag}; only "
                            f"{', '.join(approvers)} may")
        if (approval.tag, approval.commit) != (tag, commit):
            raise ToolError(f"release_tag: the approval was for {approval.tag} on {approval.commit[:12]}, not {tag} "
                            f"on {commit[:12]}")

    def _write_tag(self, body: str) -> str:
        # An annotated tag object in the object store, checked like any tag git writes; no ref points at it here.
        with tempfile.TemporaryDirectory(prefix="hb-release-") as tmp:
            path = os.path.join(tmp, "tag")
            with open(path, "w", encoding="utf-8") as f:
                f.write(body)
            return self._git_out("hash-object", "-t", "tag", "-w", path)

    def _health_url(self, environment: str) -> str:
        c = self._config
        return c.staging_health_url if environment == "staging" else c.production_health_url

    def _deploy_run(self, tag: str, commit: str) -> Mapping[str, Any] | None:
        done = self._run([self._gh, "run", "list", "-R", self._repo, "--workflow", self._config.workflow,
                          "--branch", tag, "--event", "push", "--limit", "5",
                          "--json", "databaseId,status,conclusion,url,headSha"], self._checkout)
        if done.returncode != 0:
            return None
        try:
            runs: object = json.loads(done.stdout or "[]")
        except json.JSONDecodeError:
            return None
        rows = [cast(dict[str, Any], r) for r in cast(list[object], runs) if isinstance(r, dict)] \
            if isinstance(runs, list) else []
        return next((r for r in rows if r.get("headSha") in (commit, None, "")), None)

    def watch(self, tag: str, commit: str, environment: str) -> None:
        deadline = self._clock() + self._config.deploy_timeout_seconds
        deploy, url = "timed_out", ""
        while True:
            found = self._deploy_run(tag, commit)
            if found is not None and found.get("status") == "completed":
                deploy, url = str(found.get("conclusion") or "unknown"), str(found.get("url") or "")
                break
            if found is not None:
                url = str(found.get("url") or "")
            if self._clock() >= deadline:
                break
            self._sleep(self._config.poll_seconds)
        health_url = self._health_url(environment)
        health = self._fetch_status(health_url) if deploy == "success" else 0
        pretest = ""
        if environment == "staging" and deploy == "success" and health == 200:
            if self._config.pretest_inbox:
                pretest = self._ask_for_test(tag, commit, health_url)
            elif self._config.pretest_bot:
                pretest = self._ask_bot(tag, health_url)
        ok = deploy == "success" and health == 200
        lines = [f"{tag} → {environment}: {'healthy' if ok else 'NOT healthy'}",
                 f"- deploy run ({self._config.workflow}): {deploy} {url}".rstrip(),
                 f"- {health_url}: {health or 'not checked'}"]
        if pretest and self._config.pretest_inbox:
            lines.append(f"- pre-release test asked of {self._config.pretest_inbox}: {pretest}; its report comes to "
                         f"{self._pretest_inbox(tag)}")
        elif pretest:
            lines.append(f"- pre-release test by {self._config.pretest_bot}: {pretest}; its report comes to "
                         f"{self._pretest_inbox(tag)}")
        self._report(Event(
            inbox_id=self._inbox, source="release", external_id=f"{tag}@{commit}", correlation_key=f"release:{tag}",
            payload={"title": f"{tag} {environment} {'healthy' if ok else 'failed'}", "text": "\n".join(lines),
                     "release": {"tag": tag, "commit": commit, "environment": environment, "deploy": deploy,
                                 "run_url": url, "health": health, "pretest": pretest}},
        ))

    def _pretest_inbox(self, tag: str) -> str:
        return f"{self._inbox}:pretest-{tag}"

    def _ask_for_test(self, tag: str, commit: str, health_url: str) -> str:
        # The tester is told the environment each time (it is not part of the role) and where its report goes.
        site = health_url.rsplit("/health", 1)[0] if health_url.endswith("/health") else health_url
        report_inbox = self._pretest_inbox(tag)
        text = (
            f"{self._repo} 的 {tag}（{commit[:12]}）刚部署到预发布 {site}，/health 正常。像真实用户一样测这个环境：先测"
            "这次改动涉及的功能，再走一遍主要流程，记录问题（复现步骤、截图、期望和实际）。只在预发布上测，不碰生产，"
            f"不改代码和配置。报告提交进 workspace，再投回 {report_inbox}，由项目 Steward 分拣。"
        )
        try:
            self._report(Event(
                inbox_id=self._config.pretest_inbox, source="release", external_id=f"pretest-{tag}@{commit}",
                correlation_key=f"pretest:{self._project}:{tag}",
                payload={"title": f"测试 {self._project} 预发布 {tag}", "text": text,
                         "test": {"project": self._project, "repo": self._repo, "tag": tag, "commit": commit,
                                  "environment": "staging", "site": site, "health_url": health_url,
                                  "report_inbox": report_inbox, "events_url": self._events_url}},
            ))
        except Exception as exc:  # noqa: BLE001 - the release report still goes out, saying why nobody tests.
            return f"not sent ({type(exc).__name__}: {str(exc)[-200:]})"
        return "sent"

    def _ask_bot(self, tag: str, health_url: str) -> str:
        # Unchanged from before pretest_inbox, for configs that still name an Orca bot.
        site = health_url.rsplit("/health", 1)[0] if health_url.endswith("/health") else health_url
        inbox = self._pretest_inbox(tag)
        body = (
            f"{self._repo} 的 {tag} 刚部署到预发布 {site}，/health 正常。请像真实用户一样测这个环境：先测这次改动涉及的"
            "功能，再走一遍主要流程，记录问题（复现步骤、截图、期望和实际）。只在预发布上测，不碰生产，不改代码和配置。\n\n"
            f"测完把报告投回 Hibernaut：在本机 POST {self._events_url}，JSON 为 "
            + json.dumps({"inbox_id": inbox, "source": "pretest", "external_id": f"pretest-{tag}",
                          "payload": {"title": f"{tag} 预发布测试报告", "text": "<结论、问题列表、报告文件路径>"}},
                         ensure_ascii=False)
            + "。项目 Steward 收到后分拣：稳定轨能修的派开发，上游的问题写成补丁和请求。"
        )
        done = self._run(["orca", "orchestration", "send", "--to", self._config.pretest_bot, "--chat", "new",
                          "--type", "handoff", "--subject", f"测试 {self._project} 预发布 {tag}", "--body", body],
                         self._checkout)
        if done.returncode != 0:
            return f"not sent ({(done.stderr or done.stdout).strip()[-200:]})"
        return "sent"
