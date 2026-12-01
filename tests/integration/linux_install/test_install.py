"""deploy/linux/install.sh --dry-run: it installs only for the hb account, from a checkout in that account's home,
and only with a gh new enough for `gh pr checks --json`. Linux only (the script refuses anything else)."""
import getpass
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "deploy" / "linux" / "install.sh"
HOME = Path(os.path.expanduser("~")).resolve()


def cut_over_without_live_config() -> bool:
    # install.sh reads hb.env from the account's own home (no override, by design) and stops when it sets
    # SWITCHBOARD_* while this checkout's hibernaut.toml is not live: true on a cut-over host's task worktrees.
    try:
        env = (HOME / ".config" / "hibernaut" / "hb.env").read_text(encoding="utf-8")
    except OSError:
        return False
    if not re.search(r"^[ \t]*(?:export[ \t]+)?SWITCHBOARD_\w*[ \t]*=[ \t]*[^\s#]", env, flags=re.M):
        return False
    try:
        config = tomllib.loads((ROOT / "hibernaut.toml").read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError):
        return True
    return config.get("switchboard", {}).get("enabled") is not True


past_token_check = pytest.mark.skipif(
    cut_over_without_live_config(),
    reason="this account's hb.env holds the Switchboard tokens and this checkout has no live hibernaut.toml",
)

pytestmark = [
    pytest.mark.skipif(not sys.platform.startswith("linux"), reason="install.sh runs on Linux only"),
    pytest.mark.skipif(os.geteuid() == 0, reason="install.sh refuses root"),
    pytest.mark.skipif(not ROOT.is_relative_to(HOME), reason="this checkout is outside the home directory"),
]


def fake_gh(tmp_path: Path, version: str) -> str:
    gh = tmp_path / f"gh-{version}"
    gh.write_text(f'#!/bin/sh\necho "gh version {version} (2024-01-01)"\n')
    gh.chmod(0o755)
    return str(gh)


def install(tmp_path: Path, *args: str, gh_version: str = "2.62.0", **env: str) -> subprocess.CompletedProcess[str]:
    full = {**os.environ, "HOME": str(HOME), "HIBERNAUT_GITHUB_APP_GH": fake_gh(tmp_path, gh_version), **env}
    return subprocess.run([str(SCRIPT), "--dry-run", "--no-enable", *args], env=full, capture_output=True, text=True)


@past_token_check
def test_dry_run_for_this_account_writes_only_its_own_git_config(tmp_path) -> None:
    done = install(tmp_path, "--user", getpass.getuser())
    assert done.returncode == 0, done.stderr
    assert f"git config --file {HOME}/.gitconfig" in done.stdout
    assert "--global" not in done.stdout
    # git finds the helper by absolute path, with no PATH set up yet.
    assert f"credential.https://github.com.helper {HOME}/.local/lib/hibernaut-bin/git-credential-hibernaut" in done.stdout


@pytest.mark.parametrize("user", ["ledger", "root"])
def test_other_services_accounts_are_refused(tmp_path, user) -> None:
    done = install(tmp_path, "--user", user)
    assert done.returncode == 1 and f"--user {user} is reserved" in done.stderr


def test_another_account_is_refused(tmp_path) -> None:
    done = install(tmp_path, "--user", "hibernaut-not-me")
    assert done.returncode == 1
    assert f"this installs for hibernaut-not-me but runs as {getpass.getuser()}" in done.stderr


def test_a_borrowed_home_is_refused(tmp_path) -> None:
    done = install(tmp_path, "--user", getpass.getuser(), HOME=str(tmp_path))
    assert done.returncode == 1 and "run it in a login shell" in done.stderr


@past_token_check
@pytest.mark.parametrize(("version", "ok"), [("2.45.0", False), ("2.49.9", False), ("2.50.0", True), ("2.83.1", True)])
def test_gh_must_have_pr_checks_json(tmp_path, version, ok) -> None:
    done = install(tmp_path, "--user", getpass.getuser(), gh_version=version)
    assert (done.returncode == 0) == ok, done.stderr
    if not ok:
        assert f"gh {version}" in done.stderr and "older than 2.50.0" in done.stderr
