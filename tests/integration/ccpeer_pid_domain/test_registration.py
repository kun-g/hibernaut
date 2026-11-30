import json
import os
import shutil
import sys
from pathlib import Path

import pytest

from ccpeer import Receiver, ReceiverConfig
from tests.support.ccpeer_support import short_socket_dir


def claude_code_pid_domain() -> str:
    # Written apart from ccpeer: Claude Code's own rule, so the two are compared, not the code with itself.
    if not sys.platform.startswith("linux"):
        return sys.platform
    try:
        machine = Path("/etc/machine-id").read_text().strip()
    except OSError:
        machine = ""
    try:
        namespace = os.readlink("/proc/self/ns/pid")
    except OSError:
        namespace = ""
    return f"linux:{machine}:{namespace}"


@pytest.fixture
def receiver(tmp_path: Path):
    socks = short_socket_dir()
    rx = Receiver(ReceiverConfig(name="hibernaut", config_dirs=(tmp_path / "claude",), state_root=tmp_path / "state",
                                 socket_dir=socks), log=lambda _m: None)
    rx.start()
    yield rx, tmp_path / "claude" / "sessions"
    rx.close()
    shutil.rmtree(socks, ignore_errors=True)


def test_registration_and_key_carry_the_pid_domain_claude_code_expects(receiver) -> None:
    rx, sessions = receiver
    reg = json.loads((sessions / f"{rx.pid}.json").read_text())
    keys = list(sessions.glob(f"{rx.pid}.*.key"))
    assert len(keys) == 1
    key = json.loads(keys[0].read_text())
    assert reg["pidDomain"] == key["pidDomain"] == claude_code_pid_domain()
    if sys.platform == "darwin":
        assert reg["pidDomain"] == "darwin"
