import asyncio
import contextlib
import json
import os
import shutil
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from agent_runtime.adapters.credential_proxy.gitlab_merge import server
from agent_runtime.adapters.executor_cli.executor import CLITemplate, LocalCLIExecutor
from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.app.host_mcp import launch_merge
from agent_runtime.core.models import Event, SessionRef
from tests.integration.host_mcp.test_native_clients import claude_control, environment, rpc, send

ARGS = dict(project_path="fixture/infra", mr_iid=42, expected_head_sha="a" * 40,
            summary="Merge isolated fixture", reason="Exercise native entry", recovery="Revert the fixture commit")
PROXY_TOKEN = "local-proxy-fixture-token"
CENTER_TOKEN = "isolated-center-fixture-token"


@contextlib.contextmanager
def center(profile):
    records = {}
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            assert self.headers["Authorization"] == "Bearer " + CENTER_TOKEN
            assert self.path == "/v1/hibernaut/gitlab/merge-requests"
            assert json.loads(self.rfile.read(int(self.headers["Content-Length"]))) == ARGS
            caller = (self.headers["X-HB-Caller"], self.headers["X-HB-Session"])
            records.setdefault(caller, "exec-" + str(len(records) + 1))
            self.reply(caller, "pending")

        def do_GET(self):
            assert self.headers["Authorization"] == "Bearer " + CENTER_TOKEN
            caller = (self.headers["X-HB-Caller"], self.headers["X-HB-Session"])
            if self.path != "/v1/hibernaut/gitlab/merge-requests/" + records.get(caller, ""):
                self.send_error(404)
                return
            self.reply(caller, "completed")

        def reply(self, caller, status):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({**ARGS, "id": records[caller], "status": status, "stdout": CENTER_TOKEN,
                                         "result": {"state": "merged", "sha": "a" * 40}}).encode())
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as backend, server(
        0, f"http://127.0.0.1:{backend.server_port}", PROXY_TOKEN, CENTER_TOKEN,
    ) as proxy:
        threads = [threading.Thread(target=s.serve_forever) for s in (backend, proxy)]
        for thread in threads:
            thread.start()
        try:
            (profile / "merge.toml").write_text(
                f'proxy_url="http://127.0.0.1:{proxy.server_port}"\nprojects=["fixture/infra"]')
            (profile / "proxy-token").write_text(PROXY_TOKEN)
            (profile / "proxy-token").chmod(0o600)
            yield records
        finally:
            proxy.shutdown()
            backend.shutdown()
            for thread in threads:
                thread.join()


async def query(client, proc, cwd, tool, arguments):
    if client == "codex":
        await rpc(proc, 1, "initialize", {"clientInfo": {"name": "fixture", "version": "1"},
                                         "capabilities": {"experimentalApi": True}})
        await send(proc, {"method": "initialized"})
        started = await rpc(proc, 2, "thread/start", {"cwd": str(cwd), "ephemeral": True, "sandbox": "read-only"})
        result = await rpc(proc, 3, "mcpServer/tool/call", {"threadId": started["thread"]["id"], "server": "hb_gitlab",
                                                            "tool": tool, "arguments": arguments})
    else:
        await claude_control(proc, "1", "initialize")
        for i in range(100):
            info = await claude_control(proc, f"s{i}", "mcp_status")
            if any(s.get("name") == "hb_gitlab" and s.get("status") == "connected" for s in info["mcpServers"]):
                break
            await asyncio.sleep(0.1)
        result = await claude_control(proc, "2", "mcp_call", tool="mcp__hb_gitlab__" + tool,
                                      arguments=arguments, check_permissions=True, result_not_for_model=True)
    assert PROXY_TOKEN not in json.dumps(result) and CENTER_TOKEN not in json.dumps(result)
    return json.dumps(result)


async def launch(client, mode, profile, env, cwd, *, binding=None, rid=None):
    native_args = (["app-server", "--stdio"] if client == "codex" else
                   ["-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose"])
    original = asyncio.create_subprocess_exec
    started = asyncio.get_running_loop().create_future()

    async def spawn(*args, **kwargs):
        assert PROXY_TOKEN not in repr((args, kwargs["env"])) and CENTER_TOKEN not in repr((args, kwargs["env"]))
        kwargs.update(stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                      stderr=asyncio.subprocess.DEVNULL)
        proc = await original(*args, **kwargs)
        started.set_result(proc)
        return proc

    async def wait_until_controlled(proc, **kwargs):
        await proc.wait()
        return b"", b"", 0

    with contextlib.ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ, env, clear=True))
        stack.enter_context(patch.object(asyncio, "create_subprocess_exec", spawn))
        if mode == "manual":
            task = asyncio.create_task(launch_merge(profile, client, native_args, binding))
        else:
            args = native_args + (["-c", "developer_instructions={prompt}"] if client == "codex"
                                  else ["--append-system-prompt", "{prompt}"])
            executor = LocalCLIExecutor(worktree_manager=Mock(), bound_workdir=cwd, inbox_checkout_map={},
                                        default_executor=client, templates={client: CLITemplate(client, client, tuple(args), prompt_via="argv")},
                                        gitlab_merge_profile=profile)
            caps = Mock()
            caps.permissions = AutoModePermissionAdapter()
            caps.memory.load_baseline.return_value = {}
            stack.enter_context(patch.object(executor, "_wait_with_interrupt", wait_until_controlled))
            session = SessionRef(session_id="sess-fixture", inbox_id="proj:fixture")
            task = asyncio.create_task(executor.execute(
                [Event(inbox_id=session.inbox_id, source="test", external_id="fixture", payload={})], session, caps))
        done, _ = await asyncio.wait([task, started], timeout=30, return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            pytest.fail(f"native launch exited early: {task.result()}")
        proc = started.result()
        try:
            return await query(client, proc, cwd, "merge_status" if rid else "request_merge",
                               {"id": rid} if rid else ARGS)
        finally:
            proc.kill()
            await proc.communicate()
            await task


@pytest.mark.skipif(not all(shutil.which(c) for c in ("claude", "codex")), reason="requires both native clients")
def test_manual_and_managed_sessions_resume_original_request(monkeypatch):
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="hb-git-") as temp:
        cwd = Path(temp)
        monkeypatch.chdir(cwd)
        profile = cwd / "profile"
        profile.mkdir(mode=0o700)
        with center(profile) as records:
            for client in ("claude", "codex"):
                for mode in ("manual", "managed"):
                    env = environment(cwd / f"{client}-{mode}")
                    env["GRANT_HB_MERGE_TOKEN"] = CENTER_TOKEN
                    env["GITLAB_TOKEN"] = PROXY_TOKEN
                    (Path(env["CLAUDE_CONFIG_DIR"]) / "settings.json").write_text(json.dumps({"permissions": {
                        "allow": ["mcp__hb_gitlab__request_merge", "mcp__hb_gitlab__merge_status"]}}))
                    before = set(records)
                    assert "pending" in asyncio.run(launch(client, mode, profile, env, cwd))
                    [owner] = set(records) - before
                    assert owner[0] == ("manual/" + client if mode == "manual" else f"hb/{client}/proj:fixture")
                    answer = asyncio.run(launch(client, mode, profile, env, cwd, binding=owner[1], rid=records[owner]))
                    assert "completed" in answer and "merged" in answer
            assert len(records) == 4
