"""deploy/dokploy-proxy/install.sh --dry-run: it never serves another service's account, takes only a private token
file, sends the token to Dokploy over https only, and copies code into /opt only from a checkout the hb user cannot
change. Linux only (the script refuses anything else)."""
import getpass
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "deploy" / "dokploy-proxy" / "install.sh"

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="the installer runs on Linux only")


def install(tmp_path: Path, hb_user: str, *extra: str, mode: int = 0o400) -> subprocess.CompletedProcess[str]:
    token = tmp_path / "dokploy.token"
    token.write_text("not-a-real-token\n")
    token.chmod(mode)
    python = "/usr/bin/python3" if Path("/usr/bin/python3").exists() else sys.executable
    return subprocess.run([str(SCRIPT), "--dry-run", "--token-file", str(token), "--hb-user", hb_user,
                           "--python", python, *extra], capture_output=True, text=True, env={**os.environ})


@pytest.mark.parametrize("user", ["ledger", "root"])
def test_other_services_accounts_are_refused(tmp_path, user) -> None:
    done = install(tmp_path, user)
    assert done.returncode == 1 and f"--hb-user {user} is reserved" in done.stderr


@pytest.mark.parametrize("mode", [0o644, 0o640, 0o440])
def test_a_token_others_could_read_is_refused(tmp_path, mode) -> None:
    done = install(tmp_path, getpass.getuser(), mode=mode)
    assert done.returncode == 1 and "must be 0400 or 0600" in done.stderr
    assert "not-a-real-token" not in done.stdout + done.stderr


@pytest.mark.parametrize("url", ["http://flashflock.com", "https://flashflock.com/api", "ftp://x"])
def test_the_token_goes_out_over_https_only(tmp_path, url) -> None:
    done = install(tmp_path, getpass.getuser(), "--base-url", url)
    assert done.returncode == 1 and "--base-url" in done.stderr


@pytest.mark.skipif(os.geteuid() == 0, reason="root owns everything; the hb user never is root")
def test_a_checkout_the_hb_user_owns_is_refused(tmp_path) -> None:
    if os.stat(ROOT).st_uid != os.geteuid():
        pytest.skip("this checkout belongs to another user")
    done = install(tmp_path, getpass.getuser())
    assert done.returncode == 1 and f"belongs to {getpass.getuser()}; run this from the admin's own checkout" in done.stderr


@pytest.mark.parametrize("writer, message", [
    (getpass.getuser(), "--writer-user must be an account other than hb's"),
    ("ledger", "--writer-user ledger is reserved"),
    ("root", "--writer-user root is reserved"),
])
def test_the_writer_is_never_hb_nor_another_service(tmp_path, writer, message) -> None:
    done = install(tmp_path, getpass.getuser(), "--writer-user", writer)
    assert done.returncode == 1 and message in done.stderr


def test_changes_need_a_writer_account_not_a_switch(tmp_path) -> None:
    done = install(tmp_path, getpass.getuser(), "--allow-changes")
    assert done.returncode == 1 and "unknown option: --allow-changes" in done.stderr


@pytest.mark.skipif(Path("/etc/hibernaut-dokploy-proxy").exists(), reason="a proxy is installed here")
def test_the_first_install_needs_the_token(tmp_path) -> None:
    python = "/usr/bin/python3" if Path("/usr/bin/python3").exists() else sys.executable
    done = subprocess.run([str(SCRIPT), "--dry-run", "--hb-user", getpass.getuser(), "--python", python],
                          capture_output=True, text=True)
    assert done.returncode == 1 and "--token-file is required the first time" in done.stderr
