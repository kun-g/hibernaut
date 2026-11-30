"""deploy/linux/bin/gh and git-credential-hibernaut as separate processes, the way hb, Orca terminals and git run them."""
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.support.github_app_fake import FakeGitHubAPI, make_key, write_key

BIN = Path(__file__).resolve().parents[3] / "deploy" / "linux" / "bin"
KEY = make_key()


@pytest.fixture
def host(tmp_path: Path):
    with FakeGitHubAPI(KEY, installed={"kun-g/hibernaut": 77}) as api:
        log = tmp_path / "gh.jsonl"
        real_gh = tmp_path / "real-gh"
        real_gh.write_text(
            f"#!{sys.executable}\nimport hashlib,json,os,sys\n"
            "t = os.environ.get('GH_TOKEN')\n"
            f"open({str(log)!r}, 'a').write(json.dumps({{'args': sys.argv[1:], 'config': os.environ.get('GH_CONFIG_DIR'),"
            " 'token': hashlib.sha256(t.encode()).hexdigest() if t else None,"
            " 'github_token': 'GITHUB_TOKEN' in os.environ}) + '\\n')\n")
        real_gh.chmod(0o700)
        conf = tmp_path / "github-app.env"
        conf.write_text(f"HIBERNAUT_GITHUB_APP_ID={api.app_id}\n"
                        f"HIBERNAUT_GITHUB_APP_KEY_FILE={write_key(tmp_path / 'app.pem', KEY)}\n"
                        f"HIBERNAUT_GITHUB_APP_OWNERS=kun-g\nHIBERNAUT_GITHUB_APP_GH={real_gh}\n"
                        f"HIBERNAUT_GITHUB_APP_API_URL={api.url}\nHIBERNAUT_GITHUB_APP_CACHE={tmp_path / 'cache'}\n")
        env = {"PATH": f"{BIN}:{os.environ['PATH']}", "HOME": str(tmp_path), "HIBERNAUT_PYTHON": sys.executable,
               "HIBERNAUT_GITHUB_APP_CONFIG": str(conf), "GH_TOKEN": "inherited", "GITHUB_TOKEN": "inherited"}
        yield api, env, log


def sha(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def test_gh_runs_the_real_gh_with_an_installation_token(host, tmp_path) -> None:
    api, env, log = host
    done = subprocess.run(["gh", "pr", "list", "-R", "kun-g/hibernaut"], env=env, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    [call] = [json.loads(line) for line in log.read_text().splitlines()]
    assert call == {"args": ["pr", "list", "-R", "kun-g/hibernaut"], "config": str(tmp_path / "cache" / "gh-config"),
                    "token": sha(api.issued[0]), "github_token": False}


def test_gh_in_a_checkout_uses_its_origin(host, tmp_path) -> None:
    api, env, log = host
    repo = tmp_path / "wt"
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "remote", "add", "origin", "https://github.com/kun-g/hibernaut.git"], cwd=repo, check=True)
    done = subprocess.run(["gh", "pr", "checks", "7"], cwd=repo, env=env, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert json.loads(log.read_text().splitlines()[-1])["token"] == sha(api.issued[0])


def test_gh_for_a_repository_outside_the_owners_stops_before_gh(host) -> None:
    _api, env, log = host
    done = subprocess.run(["gh", "pr", "list", "-R", "someone/else"], env=env, capture_output=True, text=True)
    assert done.returncode == 1
    assert "outside HIBERNAUT_GITHUB_APP_OWNERS" in done.stderr
    assert not log.exists()


def test_git_asks_the_helper_and_gets_the_token(host, tmp_path) -> None:
    api, env, _log = host
    git_env = {**env, "GIT_CONFIG_GLOBAL": str(tmp_path / "gitconfig"), "GIT_CONFIG_NOSYSTEM": "1",
               "GIT_TERMINAL_PROMPT": "0"}
    for args in (["credential.https://github.com.helper", ""], ["--add", "credential.https://github.com.helper",
                                                                 "hibernaut"],
                 ["credential.https://github.com.useHttpPath", "true"]):
        subprocess.run(["git", "config", "--global", *args], env=git_env, check=True)
    fill = subprocess.run(["git", "credential", "fill"], env=git_env, capture_output=True, text=True,
                          input="url=https://github.com/kun-g/hibernaut.git\n\n")
    assert fill.returncode == 0, fill.stderr
    fields = dict(line.split("=", 1) for line in fill.stdout.splitlines())
    assert fields["username"] == "x-access-token"
    assert fields["password"] == api.issued[0]
