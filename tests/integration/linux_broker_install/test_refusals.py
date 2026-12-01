"""deploy/linux/install-github-app-broker.sh --dry-run: it never serves another service's account, and it copies code
into /opt only from a checkout the hb user cannot change. Linux only (the script refuses anything else)."""
import getpass
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "deploy" / "linux" / "install-github-app-broker.sh"

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="the installer runs on Linux only")


def install(tmp_path: Path, hb_user: str) -> subprocess.CompletedProcess[str]:
    key = tmp_path / "app.pem"
    key.write_text("-----BEGIN RSA PRIVATE KEY-----\nnot a real key\n-----END RSA PRIVATE KEY-----\n")
    key.chmod(0o600)
    python = "/usr/bin/python3" if Path("/usr/bin/python3").exists() else sys.executable
    return subprocess.run([str(SCRIPT), "--dry-run", "--key", str(key), "--app-id", "1", "--hb-user", hb_user,
                           "--python", python], capture_output=True, text=True, env={**os.environ})


@pytest.mark.parametrize("user", ["ledger", "root"])
def test_other_services_accounts_are_refused(tmp_path, user) -> None:
    done = install(tmp_path, user)
    assert done.returncode == 1 and f"--hb-user {user} is reserved" in done.stderr


@pytest.mark.skipif(os.geteuid() == 0, reason="root owns everything; the hb user never is root")
def test_a_checkout_the_hb_user_owns_is_refused(tmp_path) -> None:
    if os.stat(ROOT).st_uid != os.geteuid():
        pytest.skip("this checkout belongs to another user")
    done = install(tmp_path, getpass.getuser())
    assert done.returncode == 1 and f"belongs to {getpass.getuser()}; run this from the admin's own checkout" in done.stderr
