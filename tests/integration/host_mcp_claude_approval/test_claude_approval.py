import asyncio
import contextlib
import json
import os
import pty
import re
import select
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import pytest

from tests.integration.host_mcp.test_native_clients import CLI, KEYWORD, environment, native_call, process, wait_socket
from tests.support.host_mcp_upstream import fixture_upstream


@contextlib.contextmanager
def foreground_broker(profile, env, cwd):
    master, slave = pty.openpty()
    # Acquire a separate controlling terminal without touching the test runner's terminal.
    launcher = ("import fcntl, os, sys, termios\n"
                "os.setsid()\nfcntl.ioctl(0, termios.TIOCSCTTY, 0)\nos.execv(sys.argv[1],sys.argv[1:])")
    proc = subprocess.Popen([sys.executable, "-c", launcher, *CLI, "serve", str(profile), "--claude-approvals"],
                            cwd=cwd, env=env, stdin=slave, stdout=slave, stderr=slave)
    os.close(slave)
    try:
        wait_socket(proc, profile / "host.sock")
        yield master
    finally:
        proc.terminate()
        os.close(master)
        proc.wait(timeout=10)


def answer(master, allow):
    data = b""
    while b"or Enter to deny: " not in data:
        assert select.select([master], [], [], 12)[0], data
        data += os.read(master, 2048)
    assert KEYWORD.encode() in data
    token = re.search(rb"Type ([a-f0-9]{6}) to allow once", data)[1]
    os.write(master, (token if allow else b"") + b"\n")


@pytest.mark.skipif(not all(shutil.which(x) for x in ("claude", "codex")), reason="requires native clients")
def test_operator_controls_a_single_search():
    with tempfile.TemporaryDirectory(prefix="hb-ap-", dir="/tmp") as tmp, contextlib.ExitStack() as stack:
        root = Path(tmp)
        owner = environment(root / "owner")
        stack.enter_context(patch.dict(os.environ, owner, clear=True))
        calls = []
        origin = stack.enter_context(fixture_upstream(calls))
        socket = Path(owner["CODEX_HOME"]) / "app-server-control/app-server-control.sock"
        (Path(owner["CODEX_HOME"]) / "config.toml").write_text(f'[mcp_servers.scys-mcp]\nurl="{origin}/mcp"\n')
        daemon = stack.enter_context(process(["codex", "app-server", "--listen", f"unix://{socket}"], owner, root))
        wait_socket(daemon, socket)
        profile = root / "p"
        subprocess.run([*CLI, "register", str(profile), "--origin", origin], cwd=root, env=owner, check=True)
        tty = stack.enter_context(foreground_broker(profile, owner, root))
        loop = stack.enter_context(asyncio.Runner())
        for mode, allow in (("manual", False), ("managed", True)):
            env = environment(root / mode)
            (Path(env["CLAUDE_CONFIG_DIR"]) / "settings.json").write_text(
                json.dumps({"permissions": {"ask": ["mcp__hb_scys__contentSearch"]}}))
            install = [*CLI, "install", str(profile), "claude"]
            subprocess.run([*install, "--approval-prompt"], cwd=root, env=env, check=True)
            if mode == "manual":
                subprocess.run(install, cwd=root, env=env, check=True)
            args = ["--permission-prompt-tool", "mcp__hb_scys_approval__confirm"]
            async def trial():
                return await asyncio.gather(asyncio.to_thread(answer, tty, allow),
                                            native_call("claude", mode, env, root, profile, extra_args=args),
                                            return_exceptions=True)
            operator, result = loop.run(trial())
            assert operator is None, (operator, result)
            if allow:
                assert not isinstance(result, Exception), result
                assert "fixture result:" in json.dumps(result)
                assert calls == [{"keyword": KEYWORD, "pageSize": 1, "displayMode": 1}]
            else:
                assert isinstance(result, AssertionError) and "not approved" in str(result)
                assert not calls
            with pytest.raises(AssertionError, match="The tool did not run"):
                loop.run(native_call("claude", mode, env, root, profile,
                                     extra_args=[*args, "--permission-mode", "dontAsk"]))
            assert len(calls) == int(allow)
            (Path(env["CLAUDE_CONFIG_DIR"]) / "settings.json").write_text(
                json.dumps({"permissions": {"deny": ["mcp__hb_scys__contentSearch"]}}))
            with pytest.raises(AssertionError, match="The tool did not run"):
                loop.run(native_call("claude", mode, env, root, profile, extra_args=args))
            assert len(calls) == int(allow)
