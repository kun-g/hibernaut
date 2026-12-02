"""A receiver keeps running the ccpeer it was started with. When its own package changes on disk (an update merged
into the checkout it runs from) it exits with EXIT_CODE_CHANGED, and its supervisor (systemd Restart=always, launchd
KeepAlive) starts the new code: no stale receiver serves for hours after a fix lands."""
import shutil
import signal
import socket
import threading
import time
from pathlib import Path

import pytest

import ccpeer
from ccpeer import Receiver, ReceiverConfig
from ccpeer.__main__ import build_parser
from ccpeer.receiver import EXIT_CODE_CHANGED, code_fingerprint, config_from, run
from tests.support.ccpeer_support import short_socket_dir

PACKAGE = Path(ccpeer.__file__).parent


@pytest.fixture(autouse=True)
def no_ps(monkeypatch: pytest.MonkeyPatch) -> None:
    # On macOS the receiver reads its start time with `ps`, a subprocess a unit test may not start; it is optional.
    monkeypatch.setattr("ccpeer.receiver._proc_start", lambda pid: None)


def package_copy(root: Path) -> Path:
    pkg = root / "ccpeer"
    pkg.mkdir()
    for src in PACKAGE.glob("*.py"):
        shutil.copy(src, pkg / src.name)
    return pkg


def touch_code(pkg: Path) -> None:
    path = pkg / "receiver.py"
    path.write_text(path.read_text() + "\n# a merged change\n")


def config(root: Path, socks: Path, pkg: Path, check: float = 0.05) -> ReceiverConfig:
    return ReceiverConfig(name="hb-reload", config_dirs=(root / "claude",), state_root=root / "state",
                          socket_dir=socks, code_dir=pkg, code_check_sec=check)


def test_the_fingerprint_follows_the_source_files(tmp_path: Path) -> None:
    pkg = package_copy(tmp_path)
    assert code_fingerprint(pkg) == code_fingerprint(PACKAGE)
    before = code_fingerprint(pkg)
    touch_code(pkg)
    assert code_fingerprint(pkg) != before
    (pkg / "receiver.py").write_text((PACKAGE / "receiver.py").read_text())
    assert code_fingerprint(pkg) == before
    (pkg / "new_module.py").write_text("X = 1\n")
    assert code_fingerprint(pkg) != before


@pytest.fixture
def process_start(monkeypatch):
    # Process identity is stable throughout these reload tests. On macOS its real lookup spawns ps.
    monkeypatch.setattr("ccpeer.receiver._proc_start", lambda _pid: "fixed-start")


@pytest.mark.usefixtures("process_start")
def test_a_code_change_ends_run_with_the_restart_code(tmp_path: Path) -> None:
    socks = short_socket_dir()
    try:
        pkg = package_copy(tmp_path)
        logs: list[str] = []
        timer = threading.Timer(0.3, touch_code, args=(pkg,))
        saved = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)}
        started = time.monotonic()
        try:
            timer.start()
            code = run(config(tmp_path, socks, pkg), log=logs.append)
        finally:
            timer.cancel()
            for sig, handler in saved.items():
                signal.signal(sig, handler)
        assert code == EXIT_CODE_CHANGED
        assert time.monotonic() - started < 5
        assert any("code changed" in line for line in logs), logs
        # It unregistered on the way out, so the restarted receiver takes over at once.
        assert not (tmp_path / "state" / "hb-reload" / "receiver.json").exists()
        assert list(socks.iterdir()) == []
    finally:
        shutil.rmtree(socks, ignore_errors=True)


@pytest.mark.usefixtures("process_start")
def test_unchanged_code_keeps_the_receiver_serving(tmp_path: Path) -> None:
    socks = short_socket_dir()
    try:
        receiver = Receiver(config(tmp_path, socks, package_copy(tmp_path)), log=lambda _m: None)
        receiver.start()
        thread = threading.Thread(target=receiver.serve_forever, daemon=True)
        thread.start()
        time.sleep(0.4)
        assert thread.is_alive()
        assert not receiver.code_changed
        receiver.stop()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as wake:
            wake.connect(receiver.socket_path)
        thread.join(timeout=5)
        receiver.close()
        assert not thread.is_alive()
    finally:
        shutil.rmtree(socks, ignore_errors=True)


def test_serve_checks_its_own_package_by_default_and_can_turn_it_off() -> None:
    args = build_parser().parse_args(["serve", "--as", "hibernaut"])
    assert args.code_check == 30.0
    default = config_from("hibernaut", None, code_check_sec=args.code_check)
    assert (default.code_dir, default.code_check_sec) == (PACKAGE.resolve(), 30.0)
    off = build_parser().parse_args(["serve", "--as", "hibernaut", "--code-check", "0"])
    assert config_from("hibernaut", None, code_check_sec=off.code_check).code_check_sec == 0
