import http.client
import json
import os
import subprocess
import sys
import threading
import time
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer

from tests.support.graceful_stop import free_port


def test_daemon_timer_proposes_through_mcp_and_replays_decisions(tmp_path):
    requests = []

    class Model(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, self.headers["anthropic-version"], payload))
            source = payload["messages"][0]["content"]
            note = "Preserve lunar calibration." if "Lunar" in source else "Record solar calibration."
            if "Routine" in source:
                note = "NO_CHANGE"
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"stop_reason": "end_turn", "content": [{"type": "text", "text": note}]}).encode())

    port = free_port()
    memory_port = free_port()
    config = tmp_path / "hibernaut.toml"
    calls = {"Authorization": "Bearer fixture", "Content-Type": "application/json"}

    def tool(name, **args):
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=2)) as client:
            client.request("POST", "/mcp", json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                           "params": {"name": name, "arguments": args}}), calls)
            result = json.load(client.getresponse())
        return result["result"]["structuredContent"]

    def until(check):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            assert proc.poll() is None, log.read_text()
            try:
                if value := check():
                    return value
            except ConnectionRefusedError:
                pass
            time.sleep(.02)
        raise AssertionError(log.read_text())

    with HTTPServer(("127.0.0.1", 0), Model) as proxy:
        thread = threading.Thread(target=proxy.serve_forever, kwargs={"poll_interval": .01})
        thread.start()
        try:
            config.write_text(f'[runtime]\ndb_path = "test.db"\nmemory_root = "memory"\n'
                              f'[channels]\nport = {port}\nmcp_enabled = true\n'
                              f'[credential_proxy]\nurl = "http://127.0.0.1:{proxy.server_port}"\n'
                              '[memory_hub]\ngc_interval_seconds = 0.05\ntidy_model = "fixture"\n'
                              '[memory_hub.budget]\nproject_index = 3\n'
                              f'[memory_hub.http]\nenabled = true\nlisten_port = {memory_port}\n'
                              '[memory_hub.http.tokens.reader]\ntoken_env = "TIDY_READER_TOKEN"\n')
            for generation in range(2):
                log = tmp_path / f"daemon-{generation}.log"
                with log.open("w") as out:
                    proc = subprocess.Popen([sys.executable, "-m", "agent_runtime.app.main", "--config", str(config)],
                                            cwd=tmp_path, env={**os.environ, "HIBERNAUT_MCP_TOKEN": "fixture",
                                                               "TIDY_READER_TOKEN": "fixture-reader"},
                                            stdout=out, stderr=subprocess.STDOUT)
                try:
                    until(lambda: "items" in tool("memory_list_proposals"))
                    if generation == 0:
                        assert not requests
                        for source, decision in (("Lunar", "approve"), ("Solar", "reject")):
                            uri = f"proj://lab/notes/{source}.md"
                            written = tool("memory_propose_write", target_uri=uri, op="append", rationale="observation",
                                           content=f"{source} drift was measured twice.", force_new=True)
                            assert written["status"] == "applied"
                            (record,) = until(lambda: tool("memory_list_proposals")["items"])
                            assert record["proposal"]["evidence_ref"] == uri
                            target = record["proposal"]["target_uri"]
                            assert not (tmp_path / "memory/projects/lab" / target.removeprefix("proj://lab/")).exists()
                            tool(f"memory_{decision}_proposal", proposal_id=record["proposal_id"])
                            assert tool("memory_read", uri=uri)["content"].startswith(source)
                        tool("memory_propose_write", target_uri="proj://lab/notes/routine.md", op="append",
                             content="Routine", rationale="fixture", force_new=True)
                        until(lambda: len(requests) == 3)
                    # A fresh source in a different project proves the restarted timer actually ran.
                    else:
                        tool("memory_propose_write", target_uri="proj://other/notes/routine.md", op="append",
                             content="Routine", rationale="fixture")
                        until(lambda: len(requests) >= 4)
                        assert len(requests) == 4
                        assert not tool("memory_list_proposals")["items"]
                        hits = tool("memory_search", scope="lab", query="calibration")["items"]
                        assert [h["snippet"] for h in hits if "/notes/memory-tidy/" in h["uri"]] == ["Preserve lunar calibration."]
                        with closing(http.client.HTTPConnection("127.0.0.1", memory_port, timeout=2)) as client:
                            client.request("GET", "/v1/memory/baseline?project_key=lab",
                                           headers={"Authorization": "Bearer fixture-reader"})
                            blocks = json.load(client.getresponse())["stable_prefix"]
                        index = next(b for b in blocks if b["uri"] == "proj://lab/index.md")
                        assert index["content"] == "" and index["unlisted_notes"] == 4
                finally:
                    proc.terminate()
                    try:
                        proc.wait(timeout=10)
                    finally:
                        if proc.poll() is None:
                            proc.kill()
                            proc.wait()
        finally:
            proxy.shutdown()
            thread.join()
    for path, version, payload in requests:
        assert path == "/proxy/anthropic/v1/messages" and version == "2023-06-01"
        assert set(payload) == {"model", "system", "max_tokens", "messages"}
        assert payload["model"] == "fixture" and payload["max_tokens"] == 512
