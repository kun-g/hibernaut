import os
from pathlib import Path

from ccpeer.sessions import pid_domain

# What Claude Code 2.1.332 wrote on Ubuntu 24.04 in a container without /etc/machine-id (方案 B 阶段 0).
OBSERVED_CONTAINER_SAMPLE = "linux::pid:[4026533179]"


def _pid_ns(tmp_path: Path, target: str) -> Path:
    link = tmp_path / "pid"
    os.symlink(target, link)
    return link


def test_macos_keeps_the_platform_name(tmp_path: Path) -> None:
    assert pid_domain("darwin", machine_id_file=tmp_path / "absent", pid_ns=tmp_path / "absent") == "darwin"


def test_linux_joins_machine_id_and_pid_namespace_like_claude_code(tmp_path: Path) -> None:
    machine = tmp_path / "machine-id"
    machine.write_text("0123456789abcdef0123456789abcdef\n")
    got = pid_domain("linux", machine_id_file=machine, pid_ns=_pid_ns(tmp_path, "pid:[4026531836]"))
    assert got == "linux:0123456789abcdef0123456789abcdef:pid:[4026531836]"


def test_linux_without_machine_id_matches_the_container_sample(tmp_path: Path) -> None:
    got = pid_domain("linux", machine_id_file=tmp_path / "absent", pid_ns=_pid_ns(tmp_path, "pid:[4026533179]"))
    assert got == OBSERVED_CONTAINER_SAMPLE


def test_linux_with_nothing_readable_still_has_the_shape(tmp_path: Path) -> None:
    assert pid_domain("linux", machine_id_file=tmp_path / "absent", pid_ns=tmp_path / "absent") == "linux::"
