"""ccpeer's registration carries the start time in the form Claude Code compares, or Claude Code treats the receiver
as a stale registration and reports the peer unreachable."""
import os
import sys
from pathlib import Path

import pytest

from ccpeer.receiver import _proc_start  # pyright: ignore[reportPrivateUsage]

# /proc/<pid>/stat of a process whose comm holds a space and a parenthesis; field 22 (starttime) is 829861.
STAT = "16113 (claude (x) y) S 16053 16113 16053 34816 16113 4194560 1 0 0 0 9 3 0 0 20 0 11 0 829861 1 1\n"


def test_linux_reads_starttime_from_proc_like_claude_code(tmp_path: Path) -> None:
    (tmp_path / "16113").mkdir()
    (tmp_path / "16113" / "stat").write_text(STAT)
    assert _proc_start(16113, "linux", proc=str(tmp_path)) == "829861"


def test_linux_without_the_process_has_no_value(tmp_path: Path) -> None:
    assert _proc_start(16113, "linux", proc=str(tmp_path)) is None


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads this host's /proc")
def test_linux_value_for_this_process_is_its_proc_starttime() -> None:
    fields = Path(f"/proc/{os.getpid()}/stat").read_text().rsplit(")", 1)[1].split()
    assert _proc_start(os.getpid()) == fields[19]

