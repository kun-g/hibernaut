import asyncio
import contextlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from agent_runtime.adapters.credential_proxy.codex_mcp import control_connection
from agent_runtime.adapters.executor_cli.executor import LocalCLIExecutor
from agent_runtime.app.config import parse_config
from agent_runtime.core.models import Event
from tests.support.host_mcp_upstream import fixture_upstream

CLI = [sys.executable, "-I", "-m", "agent_runtime.app.main", "host-mcp"]
KEYWORD = "pilot-fixture"


@contextlib.contextmanager
def process(argv, env, cwd):
    with subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, bufsize=0) as proc:
        try:
            yield proc
        finally:
            proc.kill()


async def send(proc, body):
    proc.stdin.write(json.dumps(body).encode() + b"\n")
    await proc.stdin.drain()


async def response(proc, matches):
    async with asyncio.timeout(30):
        while line := await proc.stdout.readline():
            msg = json.loads(line)
            if matches(msg):
                return msg
    raise RuntimeError("client exited")


async def rpc(proc, rid, method, params):
    await send(proc, {"id": rid, "method": method, "params": params})
    reply = await response(proc, lambda msg: msg.get("id") == rid)
    assert "result" in reply, reply.get("error")
    return reply["result"]


async def claude_control(proc, rid, subtype, **params):
    await send(proc, {"type": "control_request", "request_id": rid, "request": {"subtype": subtype, **params}})
    reply = (await response(proc, lambda msg: msg.get("response", {}).get("request_id") == rid))["response"]
    assert reply["subtype"] == "success", reply
    return reply["response"]


async def query(client, proc, cwd, *, approval):
    if client == "codex":
        await rpc(proc, 1, "initialize", {"clientInfo": {"name": "hb_fixture", "version": "1"},
                                         "capabilities": {"experimentalApi": True}})
        await send(proc, {"method": "initialized"})
        started = await rpc(proc, 2, "thread/start", {"cwd": str(cwd), "ephemeral": True, "sandbox": "read-only"})
        result = await rpc(proc, 3, "mcpServer/tool/call", {"threadId": started["thread"]["id"],
                           "server": "hb_scys", "tool": "contentSearch", "arguments": {"keyword": KEYWORD}})
        return result["content"]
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
    return await claude_control(proc, "2", "mcp_call", tool="mcp__hb_scys__contentSearch",
                                arguments={"keyword": KEYWORD}, check_permissions=True, result_not_for_model=True)


async def native_call(client, mode, env, cwd, profile, *, extra_args=(), query_fn=query):
    args = (["app-server", "--stdio"] if client == "codex" else
            ["-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose"])
    args.extend(extra_args)
    if mode == "manual":
        proc = await asyncio.create_subprocess_exec(client, *args, cwd=cwd, env=env, stdin=asyncio.subprocess.PIPE,
                                                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        try:
            return await query_fn(client, proc, cwd, approval="--permission-prompt-tool" in extra_args)
        finally:
            proc.kill()
            await proc.communicate()

    # The real LocalCLIExecutor parses the configured template and spawns the real native CLI.
    # Supply the operator's control input over a pipe, in place of a keyboard or a paid model turn.
    args += ["-c", "developer_instructions={prompt}"] if client == "codex" else ["--append-system-prompt", "{prompt}"]
    cfg = parse_config({"runtime": {"host_mcp_profile": str(profile)},
                        "executors": {client: {"command": client, "args": args, "env": env, "prompt_via": "argv"}}})
    executor = LocalCLIExecutor(worktree_manager=Mock(), inbox_checkout_map={}, templates=cfg.executors,
                                default_executor=client, bound_workdir=cwd, host_mcp_profile=cfg.runtime.host_mcp_profile)
    spawn = asyncio.create_subprocess_exec

    async def with_input(*argv, **kwargs):
        # Inherit only the isolated test environment, including for HB-managed children.
        kwargs.update(env=env, stdin=asyncio.subprocess.PIPE)
        return await spawn(*argv, **kwargs)

    async def control(proc, **kwargs):
        try:
            result = await query_fn(client, proc, cwd, approval="--permission-prompt-tool" in extra_args)
            return json.dumps(result).encode(), b"", 0
        finally:
            proc.kill()
            await proc.communicate()

    caps = Mock()
    caps.memory.load_baseline.return_value = {}
    event = Event(inbox_id="user:fixture", source="test", external_id="fixture", payload={})
    with patch.object(asyncio, "create_subprocess_exec", with_input), patch.object(executor, "_wait_with_interrupt", control):
        result = await executor.execute([event], None, caps)
        return result.messages


def wait_socket(proc, path):
    for _ in range(200):
        if path.is_socket():
            return
        assert proc.poll() is None, "server exited before binding"
        time.sleep(0.05)
    raise TimeoutError("socket was not bound")


def environment(root):
    root.mkdir()
    for child in ("codex", "claude"):
        (root / child).mkdir()
    # The Linux wrapper normally resolves both its client and proxy file under HOME.
    # Keep the binary across nested fixture homes, but never load the operator's proxy file.
    client = os.environ.get("HIBERNAUT_CLAUDE", str(Path.home() / ".local/bin/claude"))
    proxy = {"HTTP_PROXY": "http://127.0.0.1:1", "HTTPS_PROXY": "http://127.0.0.1:1",
             "NO_PROXY": "localhost,127.0.0.1"}
    proxy_file = root / "claude-proxy.env"
    proxy_file.write_text("".join(f"{key}={value}\n" for key, value in proxy.items()))
    return {"PATH": os.environ["PATH"], "HOME": str(root), "CODEX_HOME": str(root / "codex"),
            "CLAUDE_CONFIG_DIR": str(root / "claude"), "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            "HIBERNAUT_CLAUDE": client, "HIBERNAUT_CLAUDE_PROXY_ENV": str(proxy_file),
            **proxy, "LANG": "en_US.UTF-8"}


def existing_entry(client, name, cwd, env, action):
    if action == "add":
        args = (["mcp", "add-json", "--scope", "local", name, json.dumps({"command": "/usr/bin/true", "args": []})]
                if client == "claude" else ["mcp", "add", name, "--", "/usr/bin/true"])
    elif action == "remove":
        args = ["mcp", "remove", name, *(["--scope", "local"] if client == "claude" else [])]
    else:
        raise ValueError(action)
    subprocess.run([client, *args], cwd=cwd, env=env, capture_output=True, check=True)


def configured_entry(client, name, cwd, env):
    if client == "claude":
        config = json.loads((Path(env["CLAUDE_CONFIG_DIR"]) / ".claude.json").read_text())
        return config.get("projects", {}).get(os.path.realpath(cwd), {}).get("mcpServers", {}).get(name)
    servers = tomllib.loads((Path(env["CODEX_HOME"]) / "config.toml").read_text()).get("mcp_servers", {})
    return servers.get(name)


@pytest.mark.skipif(not all(shutil.which(c) for c in ("claude", "codex")), reason="requires both native clients")
def test_four_native_paths():
    with tempfile.TemporaryDirectory(prefix="hb-", dir="/tmp") as tmp, contextlib.ExitStack() as stack:
        root = Path(tmp)
        calls, profile = [], root / "profile"
        origin = stack.enter_context(fixture_upstream(calls))
        unrelated_starts = []
        other = stack.enter_context(fixture_upstream([], unrelated_starts))
        owner = environment(root / "owner")
        socket = Path(owner["CODEX_HOME"]) / "app-server-control/app-server-control.sock"
        stack.enter_context(patch.dict(os.environ, owner, clear=True))
        settings = Path(owner["CODEX_HOME"]) / "config.toml"
        baseline = f'[mcp_servers.scys-mcp]\nurl = "{origin}/mcp"\n'
        baseline += f'[mcp_servers.other]\nurl = "{other}/mcp"\n'
        settings.write_text(baseline)
        server = stack.enter_context(process(["codex", "app-server", "--listen", f"unix://{socket}"], owner, root))
        wait_socket(server, socket)
        loop = stack.enter_context(asyncio.Runner())
        manager = control_connection(socket)
        original = loop.run(manager.__aenter__())
        stack.callback(lambda: loop.run(manager.__aexit__(None, None, None)))
        started = loop.run(original.request("thread/start", {"cwd": str(root), "ephemeral": True, "sandbox": "read-only"}))
        assert "thread" in started, started
        thread = started["thread"]["id"]
        inventory = loop.run(original.request("mcpServerStatus/list", {"threadId": thread, "serverName": "other"}))
        assert inventory["data"][0]["name"] == "other" and unrelated_starts
        original_starts = len(unrelated_starts)
        arguments = {"keyword": KEYWORD, "pageSize": 1, "displayMode": 1}
        call = {"threadId": thread, "server": "scys-mcp", "tool": "contentSearch", "arguments": arguments}
        assert loop.run(original.request("mcpServer/tool/call", call))["content"][0]["text"].endswith(KEYWORD)
        subprocess.run([*CLI, "register", str(profile), "--codex-home", owner["CODEX_HOME"], "--origin", origin],
                       check=True, env=owner, cwd=root)
        broker = stack.enter_context(process([*CLI, "serve", str(profile)], owner, root))
        wait_socket(broker, profile / "host.sock")
        for client in ("codex", "claude"):
            for mode in ("manual", "managed"):
                env = environment(root / f"{client}-{mode}")
                # The fixture operator permits just this action; the real Claude checks its policy on the call.
                (Path(env["CLAUDE_CONFIG_DIR"]) / "settings.json").write_text(json.dumps({
                    "permissions": {"allow": ["mcp__hb_scys__contentSearch"]}}))
                existing_entry(client, "user_existing", root, env, "add")
                if mode == "manual":
                    existing_entry(client, "hb_scys", root, env, "add")
                    collision = subprocess.run([*CLI, "install", str(profile), client], env=env, cwd=root, capture_output=True)
                    assert collision.returncode and b"already registered" in collision.stderr
                    assert configured_entry(client, "hb_scys", root, env)["command"] == "/usr/bin/true"
                    existing_entry(client, "hb_scys", root, env, "remove")
                    subprocess.run([*CLI, "install", str(profile), client], check=True, env=env, cwd=root)
                result = loop.run(native_call(client, mode, env, root, profile))
                assert "fixture result: " + KEYWORD in json.dumps(result), (client, mode, result)
                if mode == "manual":
                    existing_entry(client, "hb_scys", root, env, "remove")
                assert configured_entry(client, "user_existing", root, env)["command"] == "/usr/bin/true"
        assert calls == [arguments] * 5
        loaded = set(loop.run(original.request("thread/loaded/list", {}))["data"])
        assert len(loaded - {thread}) == 1, loaded
        broker.terminate()
        assert broker.wait(timeout=8) == 0
        assert not (profile / "host.sock").exists()
        restarted = stack.enter_context(process([*CLI, "serve", str(profile)], owner, root))
        wait_socket(restarted, profile / "host.sock")
        env = environment(root / "restart")
        assert "fixture result:" in json.dumps(loop.run(native_call("codex", "managed", env, root, profile)))
        after = set(loop.run(original.request("thread/loaded/list", {}))["data"])
        assert after - loaded, "restart must create its own new thread"
        subprocess.run([*CLI, "revoke", str(profile)], cwd=root, env=owner, check=True)
        assert "Host MCP unavailable" in json.dumps(loop.run(native_call("codex", "managed", env, root, profile)))
        restarted.terminate()
        assert restarted.wait(timeout=8) == 0
        assert loop.run(original.request("mcpServer/tool/call", call))["content"][0]["text"].endswith(KEYWORD)
        assert calls == [arguments] * 7  # original before/after, four paths, one restart, zero after revocation
        assert settings.read_text() == baseline
        assert len(unrelated_starts) == original_starts
