"""方案 B 阶段 1 验收：one whole ticket through the real hb daemon on Linux, in the acceptance container only.

hb (python -m agent_runtime.app.main) takes a task from /events, opens the SDE worktree through headless Orca, runs a
fake Claude as SDE and as reviewer in Orca terminals, commits, then delivers as the GitHub App: git pushes to
https://github.com/kun-g/demo.git (git_https_server.py, which accepts only App installation tokens) through
deploy/linux/bin/git-credential-hibernaut, and gh (deploy/linux/bin/gh in front of tests/support/fake_gh.py) opens
and merges the PR. The App's tokens come from the GitHub App broker, which acceptance.sh installed with
install-github-app-broker.sh and runs as its own user: this process (the hb user) never sees the key and only holds
its public half, to serve the fake GitHub API that checks the broker's JWTs.
Prints one JSON line per check and exits non-zero when any fails.
"""
from __future__ import annotations

import hashlib
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

HB = Path(os.environ.get("HB_CHECKOUT", Path.home() / "workspace/runtime/repos/hibernaut"))
sys.path[:0] = [str(HB / "src"), str(HB)]
from tests.support.github_app_fake import FakeGitHubAPI, TestKey  # noqa: E402

BIN = HB / "deploy/linux/bin"
ROOT = Path.home() / "ticket"
REMOTES = Path(os.environ.get("HB_GIT_REMOTES", Path.home() / "git-remote"))
TOKENS = Path(os.environ.get("HB_GIT_TOKENS", Path.home() / "issued-tokens"))
SERVER_LOG = Path(os.environ.get("HB_GIT_LOG", Path.home() / "git-server.jsonl"))
CONF = Path.home() / ".config/hibernaut"
APP_PUBLIC = Path(os.environ.get("HB_APP_PUBLIC", Path.home() / "app-public.json"))
APP_KEY = Path(os.environ.get("HB_APP_KEY", "/etc/hibernaut-github-app/app.pem"))
BROKER = os.environ.get("HB_APP_BROKER", "/run/hibernaut-github-app/broker.sock")
API_PORT = int(os.environ.get("HB_FAKE_API_PORT", "18080"))
REPO = "kun-g/demo"
FIXED = "def divide(a, b):\n    if b == 0:\n        raise ZeroDivisionError('b must not be zero')\n    return a / b\n"
RESULTS: list[dict[str, object]] = []


def check(name: str, ok: bool, detail: object = "") -> None:
    RESULTS.append({"check": name, "ok": bool(ok), "detail": detail})
    print(json.dumps(RESULTS[-1], ensure_ascii=False), flush=True)


def sh(*args: str, cwd: Path | None = None, env: dict[str, str] | None = None) -> str:
    return subprocess.run(args, cwd=cwd, env=env, check=True, capture_output=True, text=True).stdout.strip()


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def post_event(port: int, body: dict[str, object]) -> int:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("POST", "/events", json.dumps(body), {"Content-Type": "application/json"})
        return conn.getresponse().status
    finally:
        conn.close()


def wait(predicate, seconds: float, what: str) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(1)
    print(f"timed out waiting for {what}", file=sys.stderr)
    return False


def main() -> int:
    shutil.rmtree(ROOT, ignore_errors=True)
    ROOT.mkdir(parents=True)
    TOKENS.write_text("")
    public = json.loads(APP_PUBLIC.read_text())
    try:
        APP_KEY.read_bytes()
        key_hidden = "readable"
    except PermissionError:
        key_hidden = "permission denied"
    check("hb's user cannot read the App key", key_hidden == "permission denied", f"{APP_KEY}: {key_hidden}")
    CONF.mkdir(mode=0o700, parents=True, exist_ok=True)
    gh_log = ROOT / "gh-calls.jsonl"
    fake_gh = ROOT / "fake-gh"
    fake_gh.write_text(
        "#!/bin/sh\n"
        f"{sys.executable} -c 'import hashlib,json,os,sys; t=os.environ.get(\"GH_TOKEN\"); "
        f"open(\"{gh_log}\",\"a\").write(json.dumps({{\"args\":sys.argv[1:],"
        "\"token_sha\":hashlib.sha256(t.encode()).hexdigest() if t else None})+chr(10))' \"$@\"\n"
        f"exec {sys.executable} {HB / 'tests/support/fake_gh.py'} \"$@\"\n")
    fake_gh.chmod(0o700)

    key = TestKey(n=int(public["n"]), e=int(public["e"]), pem="")
    with FakeGitHubAPI(key, app_id=str(public["app_id"]), installed={REPO: 4242}, tokens_file=TOKENS,
                       port=API_PORT) as api:
        (CONF / "github-app.env").write_text(f"HIBERNAUT_GITHUB_APP_BROKER={BROKER}\nHIBERNAUT_GITHUB_APP_GH={fake_gh}\n")

        # The remote, seeded directly on disk the way GitHub would already hold it.
        bare = REMOTES / f"{REPO}.git"
        shutil.rmtree(bare, ignore_errors=True)
        bare.parent.mkdir(parents=True, exist_ok=True)
        sh("git", "init", "-q", "--bare", "-b", "main", str(bare))
        seed = ROOT / "seed"
        sh("git", "init", "-q", "-b", "main", str(seed))
        (seed / "calc.py").write_text("def divide(a, b):\n    return a / b\n")
        sh("git", "add", ".", cwd=seed)
        sh("git", "commit", "-qm", "init", cwd=seed)
        sh("git", "push", "-q", str(bare), "main", cwd=seed)

        primary = ROOT / "demo"
        env = {**os.environ, "PATH": f"{BIN}:{os.environ['PATH']}", "GIT_TERMINAL_PROMPT": "0"}
        sh("git", "clone", "-q", f"https://github.com/{REPO}.git", str(primary), env=env)
        check("clone over https as the App", (primary / "calc.py").exists(), str(primary))
        sh("orca", "repo", "add", "--path", str(primary), "--json")

        (ROOT / "plan.json").write_text(json.dumps({
            "sde": [{"write": {"calc.py": FIXED}, "commit": "divide rejects zero", "output": {
                "status": "done", "summary": "divide rejects zero", "test_evidence": "red: 1 failed; green: 1 passed",
                "change_kind": "fix", "change_rationale": "a zero divisor raised the wrong error"}}],
            "reviewer": [{"verdict": "pass", "summary": "ok", "blocking": []}]}))
        claude = ROOT / "claude"
        exports = "".join(f"export {k}='{v}'\n" for k, v in {
            "FAKE_CLAUDE_LOG": ROOT / "claude-calls.jsonl", "FAKE_PLAN": ROOT / "plan.json",
            "FAKE_SESSIONS": ROOT / "sessions"}.items())
        claude.write_text(f"#!/bin/sh\n{exports}exec {sys.executable} -S {HB / 'tests/support/fake_claude.py'} \"$@\"\n")
        claude.chmod(0o700)

        port = free_port()
        config = ROOT / "hibernaut.toml"
        config.write_text(f"""
[runtime]
db_path = "{ROOT / 'hb.db'}"
memory_root = "{ROOT / 'memory'}"
max_concurrency = 2
default_executor = "sde"

[channels]
host = "127.0.0.1"
port = {port}

[launchers.fake]
command = "{claude}"

[executors.sde]
role = "sde"
launcher = "fake"
review = true
reviewer = "code-reviewer"
timeout_seconds = 600

[executors.code-reviewer]
role = "code-reviewer"
launcher = "fake"

[projects.demo]
repo = "{REPO}"
checkout = "{primary}"
inbox_id = ["proj:demo", "proj:demo:.+"]
worktree_backend = "orca"
default_agent = "sde"
handoff = "mcp"

# Shadow, as make_config.py writes it: production tokens may sit in hb's environment (hb.env), and nothing hb starts
# may see them. The second check records what the delivery checks inherit.
[switchboard]
enabled = false
mode = "relay"

[projects.demo.delivery]
open_pr = true
auto_merge = true
checks = [["/bin/sh", "-c", "grep -q ZeroDivisionError calc.py"],
          ["/bin/sh", "-c", "env | grep -c '^SWITCHBOARD_' > {ROOT / 'check-env.txt'}; true"]]
ci_poll_seconds = 2
ci_timeout_seconds = 120
""")
        state = ROOT / "gh-state.json"
        state.write_text(json.dumps({"bare": str(bare)}))
        check_cfg = subprocess.run([sys.executable, "-m", "agent_runtime.app.main", "--config", str(config), "--check"],
                                   cwd=HB, env={**env, "PYTHONPATH": str(HB / "src")}, capture_output=True, text=True,
                                   check=False)
        check("--check on the ticket config", check_cfg.returncode == 0, check_cfg.stdout.strip() or check_cfg.stderr)
        daemon_log = (ROOT / "hb.log").open("w")
        daemon = subprocess.Popen([sys.executable, "-m", "agent_runtime.app.main", "--config", str(config)], cwd=HB,
                                  env={**env, "PYTHONPATH": str(HB / "src"), "FAKE_GH_STATE": str(state),
                                       "SWITCHBOARD_RELAY_TOKEN": "prod-relay-token",
                                       "SWITCHBOARD_MCP_TOKEN": "prod-mcp-token"},
                                  stdout=daemon_log, stderr=subprocess.STDOUT)
        try:
            up = wait(lambda: _listening(port), 60, "hb to listen")
            check("hb daemon starts", up)
            status = post_event(port, {"inbox_id": "proj:demo:div-zero", "source": "events:task",
                                       "external_id": "ticket-1", "correlation_key": "task:div-zero",
                                       "payload": {"executor_id": "sde", "title": "divide rejects zero",
                                                   "text": "divide(a, 0) must raise ZeroDivisionError"}})
            check("task accepted on /events", status == 202, status)

            def merged() -> bool:
                prs = json.loads(state.read_text()).get("prs", [])
                return bool(prs) and prs[-1].get("state") == "MERGED"

            done = wait(merged, 420, "the PR to merge")
            prs = json.loads(state.read_text()).get("prs", [])
            check("PR opened and merged by hb", done, [{k: p.get(k) for k in ("number", "head", "state", "method")}
                                                       for p in prs])
            calls = [json.loads(line) for line in (ROOT / "claude-calls.jsonl").read_text().splitlines()] \
                if (ROOT / "claude-calls.jsonl").exists() else []
            roles = sorted({c.get("role") for c in calls})
            check("SDE and reviewer ran (fake Claude)", {"sde", "reviewer"} <= set(roles), roles)
            in_orca = sorted({c["role"] for c in calls if c.get("orca_env")})
            check("the SDE session ran in an Orca terminal", "sde" in in_orca, in_orca)
            main_calc = sh("git", "--git-dir", str(bare), "show", "main:calc.py")
            check("fix is on the remote main", "ZeroDivisionError" in main_calc)
            moved = sh("git", "--git-dir", str(bare), "rev-list", "--count", "main") != "1"
            check("remote main moved past the seed", moved, sh("git", "--git-dir", str(bare), "log", "--oneline", "-3"))
            issued = {hashlib.sha256(t.encode()).hexdigest() for t in api.issued}
            gh_calls = [json.loads(line) for line in gh_log.read_text().splitlines()] if gh_log.exists() else []
            with_repo = [c for c in gh_calls if c["args"][:1] == ["pr"]]
            check("every gh pr call carried an App installation token",
                  bool(with_repo) and all(c["token_sha"] in issued for c in with_repo),
                  [(" ".join(c["args"][:2]), c["token_sha"] in issued) for c in with_repo])
            server = [json.loads(line) for line in SERVER_LOG.read_text().splitlines()] if SERVER_LOG.exists() else []
            mine = [r for r in server if r["path"].startswith(f"/{REPO}.git/")]
            pushes = [r for r in mine if "receive-pack" in str(r.get("service", "")) or "receive-pack" in r["path"]]
            check("git push went through the App credential helper",
                  any(r["status"] == 200 and r["method"] == "POST" for r in pushes)
                  and any(r["status"] == 401 for r in mine),
                  [(r["method"], r["status"], r.get("service")) for r in pushes][-4:])
            posts = [r for r in api.requests if r["method"] == "POST"]
            check("App tokens were minted for the one repository only",
                  bool(posts) and all(r["json"].get("repositories") == ["demo"] for r in posts), len(api.issued))
            leaked = (ROOT / "check-env.txt").read_text().strip() if (ROOT / "check-env.txt").exists() else "not run"
            check("the shadow hb's delivery checks see no Switchboard token", leaked == "0",
                  f"SWITCHBOARD_* variables in the check's environment: {leaked}")
            secrets_seen = [t for t in api.issued if t in (ROOT / "hb.log").read_text()]
            check("no installation token in hb's log", not secrets_seen)
        finally:
            daemon.terminate()
            try:
                daemon.wait(timeout=60)
            except subprocess.TimeoutExpired:
                daemon.kill()
            daemon_log.close()
    failed = [r for r in RESULTS if not r["ok"]]
    if failed:
        print((ROOT / "hb.log").read_text()[-6000:], file=sys.stderr)
    print(json.dumps({"summary": f"{len(RESULTS) - len(failed)}/{len(RESULTS)} passed"}))
    return 1 if failed else 0


def _listening(port: int) -> bool:
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


if __name__ == "__main__":
    sys.exit(main())
