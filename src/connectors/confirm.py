from __future__ import annotations

import asyncio
import os
import secrets
import select
import termios
from typing import TextIO


def open_tty(path: str, _flags: int) -> int:
    return os.open(path, os.O_RDWR | os.O_NOCTTY)


async def confirm_once(tty: TextIO, request: str, subject: str) -> bool:
    fd = tty.fileno()
    if not os.isatty(fd) or os.tcgetpgrp(fd) != os.getpgrp():
        return False
    challenge = secrets.token_hex(3)
    # A late answer to an earlier request must never authorize a subsequent search.
    termios.tcflush(fd, termios.TCIFLUSH)
    tty.write(f"Claude requests one {request} for {subject!r} (one compact result). "
              f"Type {challenge} to allow once, or Enter to deny: ")
    tty.flush()

    # macOS kqueue cannot register every controlling-terminal device with add_reader.
    try:
        async with asyncio.timeout(40):
            while not select.select([fd], [], [], 0)[0]:
                await asyncio.sleep(0.1)
            return os.read(fd, 256).strip() == challenge.encode()
    except TimeoutError:
        return False
