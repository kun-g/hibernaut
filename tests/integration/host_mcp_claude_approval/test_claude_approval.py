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

from tests.integration.host_mcp.test_native_clients import (
    CLI, KEYWORD, claude_control, environment, native_call, process, wait_socket,
)
from tests.support.host_mcp_upstream import fixture_upstream


@contextlib.contextmanager
def foreground_broker(profile, env, cwd):
    master, slave = pty.openpty()
    # Acquire a separate controlling terminal without touching the test runner's terminal.
    launcher = ("import fcntl, os, sys, termios\n"
                "os.setsid()\nfcntl.ioctl(0, termios.TIOCSCTTY, 0)\nos.execv(sys.argv[1],sys.argv[1:])\n")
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


async def approval_query(client, proc, cwd, *, approval):
    # Claude 2.1.177's control mcp_call skips permission checks, so invoke the approval tool directly and let the
    # operator decision, broker receipts and upstream calls prove Hibernaut's own behavior.
    await claude_control(proc, "1", "initialize")
    required = {"hb_scys", "hb_scys_approval"} if approval else {"hb_scys"}
    for i in range(60):
        status = await claude_control(proc, f"s{i}", "mcp_status")
        connected = {s["name"] for s in status["mcpServers"] if s.get("status") == "connected"}
        if required <= connected:
            break
        await asyncio.sleep(0.1)
    else:
        raise TimeoutError(f"MCP servers not connected: {sorted(required - connected)}")
    requested = {"keyword": KEYWORD}
    reply = await claude_control(proc, "2", "mcp_call", tool="mcp__hb_scys_approval__confirm",
                                 arguments={"tool_name": "mcp__hb_scys__contentSearch", "input": requested},
                                 result_not_for_model=True)
    decision = json.loads(reply["content"][0]["text"])
    if decision.get("behavior") != "allow":
        return {"decision": decision}
    search = await claude_control(proc, "3", "mcp_call", tool="mcp__hb_scys__contentSearch",
                                  arguments=decision["updatedInput"], result_not_for_model=True)
    return {"decision": decision, "search": search}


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
            install = [*CLI, "install", str(profile), "claude"]
            subprocess.run([*install, "--approval-prompt"], cwd=root, env=env, check=True)
            if mode == "manual":
                subprocess.run(install, cwd=root, env=env, check=True)
            args = ["--permission-prompt-tool", "mcp__hb_scys_approval__confirm"]

            async def trial():
                return await asyncio.gather(asyncio.to_thread(answer, tty, allow),
                                            native_call("claude", mode, env, root, profile, extra_args=args,
                                                        query_fn=approval_query),
                                            return_exceptions=True)

            operator, result = loop.run(trial())
            assert operator is None, (operator, result)
            assert not isinstance(result, Exception), result
            if isinstance(result, tuple):
                result = json.loads(result[0])
            decision = result["decision"]
            if allow:
                assert decision == {"behavior": "allow", "updatedInput": {"keyword": KEYWORD}}
                assert "fixture result:" in json.dumps(result["search"])
                assert calls == [{"keyword": KEYWORD, "pageSize": 1, "displayMode": 1}]
            else:
                assert decision["behavior"] == "deny" and "not approved" in decision["message"]
                assert not calls
