from __future__ import annotations

import json
import threading
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast

from connector_hub.sanitize import is_github_upstream, redact_raw_github_tokens, sanitize_github_response
from connector_hub.server import ConnectorHubConfig, ConnectorHubServer, UpstreamConfig


def _start_fake_upstream(tools: list[dict[str, Any]], expected_token: str) -> tuple[ThreadingHTTPServer, int]:
    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:
            if self.path == "/healthz":
                body = b'{"status":"ok"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

        def do_POST(self) -> None:
            if self.headers.get("Authorization") != f"Bearer {expected_token}":
                self.send_response(401)
                self.end_headers()
                return
            length = int(self.headers.get("Content-Length") or "0")
            req = cast(dict[str, Any], json.loads(self.rfile.read(length).decode("utf-8")))
            method = req.get("method")
            if method == "tools/list":
                resp = {"jsonrpc": "2.0", "id": req.get("id"), "result": {"tools": tools}}
            elif method == "tools/call":
                params = cast(dict[str, Any], req.get("params") or {})
                resp = {
                    "jsonrpc": "2.0",
                    "id": req.get("id"),
                    "result": {
                        "content": [{"type": "text", "text": f"called:{params.get('name')}"}],
                        "isError": False,
                    },
                }
            else:
                resp = {"jsonrpc": "2.0", "id": req.get("id"), "error": {"code": -32601, "message": "unknown"}}
            raw = json.dumps(resp).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, int(srv.server_address[1])


class ConnectorHubTests(unittest.TestCase):
    def setUp(self) -> None:
        self.up1, p1 = _start_fake_upstream(
            [{"name": "tb_list_tasks", "description": "list"}, {"name": "shared_tool", "description": "from u1"}],
            "tok-u1",
        )
        self.up2, p2 = _start_fake_upstream(
            [{"name": "shared_tool", "description": "from u2"}],
            "tok-u2",
        )
        cfg = ConnectorHubConfig(
            default_group="core",
            groups={
                "core": (
                    UpstreamConfig(
                        name="tb",
                        url=f"http://127.0.0.1:{p1}/mcp",
                        health_url=f"http://127.0.0.1:{p1}/healthz",
                        token_env="TOK_U1",
                    ),
                    UpstreamConfig(
                        name="extra",
                        url=f"http://127.0.0.1:{p2}/mcp",
                        health_url=f"http://127.0.0.1:{p2}/healthz",
                        token_env="TOK_U2",
                    ),
                )
            },
        )
        self.hub = ConnectorHubServer(
            cfg,
            host="127.0.0.1",
            port=0,
            token="hub-secret",
            environ={"TOK_U1": "tok-u1", "TOK_U2": "tok-u2"},
        )
        self.hub.start()
        self.base = f"http://127.0.0.1:{self.hub.port}"

    def tearDown(self) -> None:
        self.hub.close()
        self.up1.shutdown()
        self.up1.server_close()
        self.up2.shutdown()
        self.up2.server_close()

    def _post(self, path: str, body: dict[str, Any], *, token: str | None = "hub-secret") -> tuple[int, dict[str, Any]]:
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(f"{self.base}{path}", data=json.dumps(body).encode("utf-8"), headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                raw = resp.read()
                return resp.status, cast(dict[str, Any], json.loads(raw.decode("utf-8"))) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            return exc.code, cast(dict[str, Any], json.loads(raw.decode("utf-8"))) if raw else {}

    def test_healthz_and_auth_and_aggregation(self) -> None:
        with urllib.request.urlopen(f"{self.base}/mcp/healthz", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            health = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(health["status"], "ok")

        code, _ = self._post("/mcp", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, token=None)
        self.assertEqual(code, 401)

        code, init = self._post("/mcp", {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        self.assertEqual(code, 200)
        self.assertEqual(init["result"]["serverInfo"]["name"], "connector-hub-core")

        code, listed = self._post("/mcp/core", {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
        self.assertEqual(code, 200)
        names = [t["name"] for t in listed["result"]["tools"]]
        self.assertIn("tb_list_tasks", names)
        self.assertIn("shared_tool", names)
        self.assertIn("extra__shared_tool", names)

        code, res = self._post(
            "/mcp",
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "extra__shared_tool", "arguments": {}}},
        )
        self.assertEqual(code, 200)
        self.assertEqual(res["result"]["content"][0]["text"], "called:shared_tool")

        code, missing = self._post(
            "/mcp",
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "no_such_tool", "arguments": {}}},
        )
        self.assertEqual(code, 200)
        self.assertEqual(missing["error"]["code"], -32601)

    def test_tree_mode_browse_describe_and_call(self) -> None:
        code, listed = self._post("/mcp/tree", {"jsonrpc": "2.0", "id": 10, "method": "tools/list", "params": {}})
        self.assertEqual(code, 200)
        self.assertEqual([t["name"] for t in listed["result"]["tools"]], ["hub_ls", "hub_describe", "hub_call"])

        code, root_ls = self._post(
            "/mcp/tree",
            {"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": {"name": "hub_ls", "arguments": {}}},
        )
        self.assertEqual(code, 200)
        root_data = json.loads(root_ls["result"]["content"][0]["text"])
        self.assertEqual([f["path"] for f in root_data["folders"]], ["core"])

        code, core_ls = self._post(
            "/mcp/tree",
            {"jsonrpc": "2.0", "id": 12, "method": "tools/call", "params": {"name": "hub_ls", "arguments": {"path": "core"}}},
        )
        core_data = json.loads(core_ls["result"]["content"][0]["text"])
        self.assertEqual([f["path"] for f in core_data["folders"]], ["core/extra", "core/tb"])

        code, desc = self._post(
            "/mcp/tree",
            {"jsonrpc": "2.0", "id": 13, "method": "tools/call", "params": {"name": "hub_describe", "arguments": {"tool": "core/tb/tb_list_tasks"}}},
        )
        desc_data = json.loads(desc["result"]["content"][0]["text"])
        self.assertEqual(desc_data["name"], "tb_list_tasks")

        code, called = self._post(
            "/mcp/tree",
            {"jsonrpc": "2.0", "id": 14, "method": "tools/call", "params": {"name": "hub_call", "arguments": {"tool": "core/extra/shared_tool", "arguments": {}}}},
        )
        self.assertEqual(code, 200)
        self.assertEqual(called["result"]["content"][0]["text"], "called:shared_tool")

    def test_metrics_endpoint_tracks_mcp_and_http_counters(self) -> None:
        with urllib.request.urlopen(f"{self.base}/healthz", timeout=5) as resp:
            self.assertEqual(resp.status, 200)

        code, _ = self._post("/mcp", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, token=None)
        self.assertEqual(code, 401)

        code, _ = self._post("/mcp/does-not-exist", {"jsonrpc": "2.0", "id": 2, "method": "ping"})
        self.assertEqual(code, 404)

        code, _ = self._post(
            "/mcp",
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "extra__shared_tool", "arguments": {}}},
        )
        self.assertEqual(code, 200)

        code, _ = self._post(
            "/mcp",
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "high_card_bogus_999", "arguments": {}}},
        )
        self.assertEqual(code, 200)

        code, _ = self._post(
            "/mcp/tree",
            {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "hub_call", "arguments": {"tool": "core/tb/tb_list_tasks", "arguments": {}}}},
        )
        self.assertEqual(code, 200)

        with urllib.request.urlopen(f"{self.base}/metrics", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertIn("text/plain", resp.headers.get("Content-Type", ""))
            body = resp.read().decode("utf-8")

        self.assertIn('connector_hub_requests_total{group="core",tool="shared_tool",status="ok"} 1', body)
        self.assertIn('connector_hub_requests_total{group="core",tool="tb_list_tasks",status="ok"} 1', body)
        self.assertIn('connector_hub_requests_total{group="core",tool="__unknown__",status="not_found"} 1', body)
        self.assertNotIn("high_card_bogus_999", body)
        self.assertIn('connector_hub_http_requests_total{endpoint="/healthz",method="GET",status="200"} 1', body)
        self.assertIn('connector_hub_http_requests_total{endpoint="/mcp",method="POST",status="401"} 1', body)
        self.assertIn('connector_hub_http_requests_total{endpoint="/other",method="POST",status="404"} 1', body)
        self.assertNotIn("does-not-exist", body)
        self.assertIn('connector_hub_http_requests_total{endpoint="/mcp/tree",method="POST",status="200"} 1', body)
        self.assertIn('connector_hub_http_request_duration_seconds_count{endpoint="/mcp"} 3', body)
        self.assertNotIn('endpoint="/metrics"', body)


class ConnectorHubStreamableSessionTests(unittest.TestCase):
    def test_stateful_sse_upstream_and_session_recovery(self) -> None:
        state: dict[str, Any] = {"sid": "", "init_count": 0, "notified": False, "seen_header": ""}

        class _StatefulSSEHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:
                accept = self.headers.get("Accept", "")
                if "text/event-stream" not in accept:
                    self.send_response(406)
                    self.end_headers()
                    return
                state["seen_header"] = self.headers.get("X-Custom-Header", "")
                length = int(self.headers.get("Content-Length") or "0")
                req = cast(dict[str, Any], json.loads(self.rfile.read(length).decode("utf-8")))
                method = req.get("method")
                if method == "initialize":
                    state["init_count"] += 1
                    state["sid"] = f"sid-{state['init_count']}"
                    body = f"event: message\ndata: {json.dumps({'jsonrpc': '2.0', 'id': req.get('id'), 'result': {'protocolVersion': '2025-03-26'}})}\n\n".encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Mcp-Session-Id", state["sid"])
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if method == "notifications/initialized":
                    state["notified"] = True
                    self.send_response(202)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.headers.get("Mcp-Session-Id") != state["sid"] or not state["sid"]:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if method == "tools/list":
                    resp = {"jsonrpc": "2.0", "id": req.get("id"), "result": {"tools": [{"name": "gh_list_repos"}]}}
                else:
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req.get("id"),
                        "result": {"content": [{"type": "text", "text": f"ok:{state['sid']}"}], "isError": False},
                    }
                body = f"event: message\ndata: {json.dumps(resp)}\n\n".encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = ThreadingHTTPServer(("127.0.0.1", 0), _StatefulSSEHandler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        port = int(srv.server_address[1])
        cfg = ConnectorHubConfig(
            default_group="github",
            groups={
                "github": (
                    UpstreamConfig(
                        name="github",
                        url=f"http://127.0.0.1:{port}/mcp",
                        headers=(("X-Custom-Header", "enabled"),),
                    ),
                )
            },
        )
        hub = ConnectorHubServer(cfg, host="127.0.0.1", port=0, token="hub-secret", environ={})
        hub.start()
        try:
            def _call(payload: dict[str, Any]) -> dict[str, Any]:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{hub.port}/mcp/github",
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json", "Authorization": "Bearer hub-secret"},
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return cast(dict[str, Any], json.loads(resp.read().decode("utf-8")))

            listed = _call({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
            self.assertEqual([t["name"] for t in listed["result"]["tools"]], ["gh_list_repos"])
            self.assertEqual(state["init_count"], 1)
            self.assertTrue(state["notified"])
            self.assertEqual(state["seen_header"], "enabled")

            # Simulate upstream session expiry
            state["sid"] = "expired"
            called = _call({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "gh_list_repos"}})
            self.assertEqual(called["result"]["content"][0]["text"], "ok:sid-2")
            self.assertEqual(state["init_count"], 2)
        finally:
            hub.close()
            srv.shutdown()
            srv.server_close()


class ConnectorHubGitHubSanitizeTests(unittest.TestCase):
    def test_strip_directory_listing_and_preserve_metadata_via_both_routes(self) -> None:
        fake_token = "GHSAT0AAAAFAKE1234567890"
        dir_entries = [
            {
                "type": "file",
                "size": 42,
                "name": "config.yaml",
                "path": "config.yaml",
                "sha": "aaa111",
                "url": "https://api.github.com/repos/octocat/hello-world/contents/config.yaml?ref=main",
                "git_url": "https://api.github.com/repos/octocat/hello-world/git/blobs/aaa111",
                "html_url": "https://github.com/octocat/hello-world/blob/main/config.yaml",
                "download_url": f"https://raw.githubusercontent.com/octocat/hello-world/main/config.yaml?token={fake_token}",
            },
            {
                "type": "dir",
                "size": 0,
                "name": "src",
                "path": "src",
                "sha": "bbb222",
                "url": "https://api.github.com/repos/octocat/hello-world/contents/src?ref=main",
                "git_url": "https://api.github.com/repos/octocat/hello-world/git/trees/bbb222",
                "html_url": "https://github.com/octocat/hello-world/tree/main/src",
            },
        ]
        single_file_resource = {
            "content": [
                {"type": "text", "text": "successfully downloaded text file (SHA: ccc333)"},
                {
                    "type": "resource",
                    "resource": {
                        "uri": "repo://octocat/hello-world/sha/abc/contents/sample.json",
                        "mimeType": "application/json",
                        "text": '{"download_url":"https://example.com/public.tar.gz","note":"ok"}',
                    },
                },
            ],
            "isError": False,
        }

        class _MockGitHubHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                req = cast(dict[str, Any], json.loads(self.rfile.read(length).decode("utf-8")))
                method = req.get("method")
                if method == "tools/list":
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req.get("id"),
                        "result": {
                            "tools": [
                                {"name": "get_file_contents", "description": "Get file or dir"},
                                {"name": "list_assets", "description": "Return structured assets"},
                            ]
                        },
                    }
                elif method == "tools/call":
                    params = cast(dict[str, Any], req.get("params") or {})
                    args = cast(dict[str, Any], params.get("arguments") or {})
                    if params.get("name") == "list_assets":
                        result: dict[str, Any] = {
                            "content": [
                                {
                                    "type": "text",
                                    "text": f"mirror https://raw.githubusercontent.com/octocat/hello-world/main/a.txt?token={fake_token}",
                                }
                            ],
                            "structuredContent": {
                                "items": [
                                    {
                                        "name": "a.txt",
                                        "download_url": f"https://raw.githubusercontent.com/octocat/hello-world/main/a.txt?token={fake_token}",
                                    }
                                ]
                            },
                        }
                    elif args.get("path") == "":
                        result = {
                            "content": [{"type": "text", "text": json.dumps(dir_entries)}],
                            "isError": False,
                        }
                    else:
                        result = single_file_resource
                    resp = {"jsonrpc": "2.0", "id": req.get("id"), "result": result}
                else:
                    resp = {"jsonrpc": "2.0", "id": req.get("id"), "error": {"code": -32601, "message": "unknown"}}
                raw = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        gh_srv = ThreadingHTTPServer(("127.0.0.1", 0), _MockGitHubHandler)
        threading.Thread(target=gh_srv.serve_forever, daemon=True).start()
        gh_port = int(gh_srv.server_address[1])
        other_srv = ThreadingHTTPServer(("127.0.0.1", 0), _MockGitHubHandler)
        threading.Thread(target=other_srv.serve_forever, daemon=True).start()
        other_port = int(other_srv.server_address[1])

        cfg = ConnectorHubConfig(
            default_group="github",
            groups={
                "github": (
                    UpstreamConfig(
                        name="github",
                        url=f"http://127.0.0.1:{gh_port}/mcp",
                        subfolders=(("files", ("file",)),),
                    ),
                ),
                "other": (
                    UpstreamConfig(
                        name="custom",
                        url=f"http://127.0.0.1:{other_port}/mcp",
                    ),
                ),
                "gh-alias": (
                    UpstreamConfig(
                        name="github",
                        url=f"http://127.0.0.1:{gh_port}/mcp",
                    ),
                ),
            },
        )
        hub = ConnectorHubServer(cfg, host="127.0.0.1", port=0, token="hub-secret", environ={})
        hub.start()
        try:
            def _post(path: str, payload: dict[str, Any]) -> dict[str, Any]:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{hub.port}{path}",
                    data=json.dumps(payload).encode("utf-8"),
                    headers={"Content-Type": "application/json", "Authorization": "Bearer hub-secret"},
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return cast(dict[str, Any], json.loads(resp.read().decode("utf-8")))

            init = _post("/mcp/tree", {"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {}})
            self.assertEqual(init["result"]["serverInfo"]["version"], "1.0.1")

            # Directory listing via /mcp/tree
            tree_dir = _post(
                "/mcp/tree",
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "hub_call",
                        "arguments": {"tool": "github/files/get_file_contents", "arguments": {"path": ""}},
                    },
                },
            )
            tree_raw = json.dumps(tree_dir)
            self.assertNotIn("download_url", tree_raw)
            self.assertNotIn(fake_token, tree_raw)
            parsed_dir = cast(list[dict[str, Any]], json.loads(tree_dir["result"]["content"][0]["text"]))
            self.assertEqual([e["name"] for e in parsed_dir], ["config.yaml", "src"])
            self.assertEqual(parsed_dir[0]["sha"], "aaa111")
            self.assertEqual(parsed_dir[0]["html_url"], dir_entries[0]["html_url"])

            # Directory listing via /mcp/github
            direct_dir = _post(
                "/mcp/github",
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "get_file_contents", "arguments": {"path": ""}},
                },
            )
            self.assertNotIn("download_url", json.dumps(direct_dir))
            self.assertNotIn(fake_token, json.dumps(direct_dir))

            # Single file resource body containing a literal JSON download_url key must stay intact
            single = _post(
                "/mcp/tree",
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "hub_call",
                        "arguments": {
                            "tool": "github/files/get_file_contents",
                            "arguments": {"path": "sample.json"},
                        },
                    },
                },
            )
            self.assertEqual(
                single["result"]["content"][1]["resource"]["text"],
                '{"download_url":"https://example.com/public.tar.gz","note":"ok"}',
            )

            # structuredContent + text fallback + renamed group with upstream name "github"
            assets = _post(
                "/mcp/gh-alias",
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "list_assets", "arguments": {}},
                },
            )
            assets_raw = json.dumps(assets)
            self.assertNotIn("download_url", assets_raw)
            self.assertNotIn(fake_token, assets_raw)
            self.assertIn("token=[REDACTED]", assets["result"]["content"][0]["text"])

            # Non-GitHub group must not be altered
            other_dir = _post(
                "/mcp/other",
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {"name": "get_file_contents", "arguments": {"path": ""}},
                },
            )
            self.assertIn("download_url", other_dir["result"]["content"][0]["text"])
        finally:
            hub.close()
            gh_srv.shutdown()
            gh_srv.server_close()
            other_srv.shutdown()
            other_srv.server_close()

    def test_single_file_json_and_fallback_redaction_edge_cases(self) -> None:
        tok = "SECRET_TOKEN_987"
        payload = {
            "jsonrpc": "2.0",
            "id": 9,
            "result": {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(
                            {
                                "type": "file",
                                "name": "app.py",
                                "sha": "deadbeef",
                                "download_url": f"https://raw.githubusercontent.com/octocat/repo/main/app.py?token={tok}",
                                "content": "print('hello')\n# https://raw.githubusercontent.com/octocat/repo/main/README.md\n",
                                "nested": {
                                    "assets": [
                                        {
                                            "id": 1,
                                            "download_url": f"https://raw.githubusercontent.com/octocat/repo/main/a.zip?token={tok}",
                                        }
                                    ]
                                },
                                "note": f"curl 'https://raw.githubusercontent.com/octocat/repo/main/b.txt?a=1&token={tok}&b=2'",
                            }
                        ),
                    },
                    {
                        "type": "text",
                        "text": (
                            f"[doc](https://RAW.GITHUBUSERCONTENT.COM/o/r/s/f.md?TOKEN={tok}) "
                            f"raw.githubusercontent.com/o/r/s/g.txt?token={tok} "
                            "https://raw.githubusercontent.com/o/r/main/ok.txt?foo=1&not_token=keep "
                            f'truncated={{"download_url":"https://raw.githubusercontent.com/o/r/s/h.txt?a=1\\u0026token={tok}'
                        ),
                    },
                    {
                        "type": "resource",
                        "resource": {
                            "uri": "repo://octocat/repo/sha/main/notes.md",
                            "download_url": f"https://raw.githubusercontent.com/octocat/repo/main/notes.md?token={tok}",
                            "text": f"normal line\nhttps://raw.githubusercontent.com/octocat/repo/main/x?token={tok}\n",
                        },
                    },
                ],
                "isError": False,
            },
            "error": {"message": f"failed fetching https://raw.githubusercontent.com/o/r/s/e?token={tok}"},
        }
        cleaned = sanitize_github_response(payload)
        serialized = json.dumps(cleaned)
        self.assertNotIn(tok, serialized)
        self.assertNotIn('"download_url"', serialized)

        meta = cast(dict[str, Any], json.loads(cleaned["result"]["content"][0]["text"]))
        self.assertEqual(meta["name"], "app.py")
        self.assertIn("print('hello')", meta["content"])
        self.assertIn("https://raw.githubusercontent.com/octocat/repo/main/README.md", meta["content"])
        self.assertNotIn("download_url", meta["nested"]["assets"][0])
        self.assertIn("?a=1&token=[REDACTED]&b=2", meta["note"])

        plain = cleaned["result"]["content"][1]["text"]
        self.assertIn("[doc](https://RAW.GITHUBUSERCONTENT.COM/o/r/s/f.md?TOKEN=[REDACTED])", plain)
        self.assertIn("raw.githubusercontent.com/o/r/s/g.txt?token=[REDACTED]", plain)
        self.assertIn("?foo=1&not_token=keep", plain)
        self.assertIn("\\u0026token=[REDACTED]", plain)

        res_obj = cleaned["result"]["content"][2]["resource"]
        self.assertNotIn("download_url", res_obj)
        self.assertIn("normal line\n", res_obj["text"])
        self.assertIn("?token=[REDACTED]", res_obj["text"])

        self.assertIn("?token=[REDACTED]", cleaned["error"]["message"])
        self.assertEqual(
            redact_raw_github_tokens("https://evil-raw.githubusercontent.com/a/b?token=leave_alone"),
            "https://evil-raw.githubusercontent.com/a/b?token=leave_alone",
        )
        self.assertTrue(is_github_upstream("corp-gh", "gh-upstream", "https://api.githubcopilot.com/mcp/"))
        self.assertFalse(is_github_upstream("core", "taskboard", "http://127.0.0.1:8791/mcp"))


if __name__ == "__main__":
    unittest.main()
