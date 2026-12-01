"""The first clone on a new server, before hb has a checkout of its own (deploy/linux/README.md, 第 2 阶段 step 3).

install-github-app-broker.sh has pointed this user's git at /opt/hibernaut-github-app/bin/git-credential-hibernaut by
absolute path. With nothing of hb's on PATH and no ~/.config/hibernaut/github-app.env, a private repository on
https://github.com (git_https_server.py, which accepts only App installation tokens) must still clone. Runs as the hb
user in the acceptance container; prints one line per check and exits non-zero when any fails.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path[:0] = ["/src"]
from tests.support.github_app_fake import FakeGitHubAPI, TestKey  # noqa: E402

HELPER = "/opt/hibernaut-github-app/bin/git-credential-hibernaut"
REMOTES = Path(os.environ.get("HB_GIT_REMOTES", Path.home() / "git-remote"))
TOKENS = Path(os.environ.get("HB_GIT_TOKENS", Path.home() / "issued-tokens"))
APP_PUBLIC = Path(os.environ.get("HB_APP_PUBLIC", Path.home() / "app-public.json"))
API_PORT = int(os.environ.get("HB_FAKE_API_PORT", "18080"))
REPO = "kun-g/first-clone"
failed = 0


def check(name: str, ok: bool, detail: object = "") -> None:
    global failed
    failed += not ok
    print(f"{'ok' if ok else 'FAIL'}: {name}" + (f" ({detail})" if detail and not ok else ""))


def git(*args: str, env: dict[str, str] | None = None, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], check=check, capture_output=True, text=True, env=env)


def main() -> int:
    helpers = git("config", "--file", str(Path.home() / ".gitconfig"), "--get-all",
                  "credential.https://github.com.helper", check=False).stdout.split()
    check("git names the /opt helper by absolute path", helpers[-1:] == [HELPER], helpers)
    check("no hb checkout or github-app.env yet",
          not (Path.home() / ".config/hibernaut/github-app.env").exists()
          and not (Path.home() / ".local/lib/hibernaut-bin").exists())
    public = json.loads(APP_PUBLIC.read_text())
    bare = REMOTES / f"{REPO}.git"
    shutil.rmtree(bare, ignore_errors=True)
    bare.parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="first-clone-"))
    try:
        git("init", "-q", "--bare", "-b", "main", str(bare))
        git("-C", str(work), "init", "-q", "-b", "main", "seed")
        (work / "seed/README.md").write_text("private\n")
        git("-C", str(work / "seed"), "add", ".")
        git("-C", str(work / "seed"), "commit", "-qm", "init")
        git("-C", str(work / "seed"), "push", "-q", str(bare), "main")
        key = TestKey(n=int(public["n"]), e=int(public["e"]), pem="")
        with FakeGitHubAPI(key, app_id=str(public["app_id"]), installed={REPO: 4343}, tokens_file=TOKENS,
                           port=API_PORT) as api:
            env = {"HOME": str(Path.home()), "PATH": "/usr/bin:/bin", "GIT_TERMINAL_PROMPT": "0", "LANG": "C.UTF-8"}
            done = git("clone", "-q", f"https://github.com/{REPO}.git", str(work / "clone"), env=env, check=False)
            check("a private repository clones as the App before install.sh",
                  done.returncode == 0 and (work / "clone/README.md").exists(), done.stderr.strip())
            check("the token came from the broker", len(api.issued) == 1, len(api.issued))
    finally:
        shutil.rmtree(work, ignore_errors=True)
        shutil.rmtree(bare, ignore_errors=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
