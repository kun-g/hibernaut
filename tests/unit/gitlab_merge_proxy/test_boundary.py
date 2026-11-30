import contextlib
import http.client
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from agent_runtime.adapters.credential_proxy.gitlab_merge import server
from agent_runtime.adapters.gitlab_merge_mcp import ROUTE

@contextlib.contextmanager
def running(http):
    with http:
        thread = threading.Thread(target=http.serve_forever)
        thread.start()
        try:
            yield http.server_port
        finally:
            http.shutdown()
            thread.join()


def test_only_scoped_requests_reach_fixed_center_and_redirects_do_not_escape():
    forwarded = []
    class Redirect(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            forwarded.append((self.path, self.headers["Authorization"]))
            self.send_response(302)
            self.send_header("Location", "/outside")
            self.end_headers()

    with running(ThreadingHTTPServer(("127.0.0.1", 0), Redirect)) as upstream, running(
        server(0, f"http://127.0.0.1:{upstream}", "proxy-only", "center-only")
    ) as port:
        path = "/proxy/grant-console" + ROUTE + "/exec-fixture"
        headers = {"Authorization": "Bearer proxy-only", "X-HB-Caller": "manual/claude", "X-HB-Session": "fixture"}
        for method, target, extra, code in [
            ("GET", path, {"Authorization": "Bearer center-only"}, 403),
            ("GET", path, {"Origin": "https://example.test"}, 403),
            ("GET", path, {"X-HB-Session": ""}, 400),
            ("GET", "/proxy/grant-console/admin/actions", {}, 404),
            ("GET", path + "/other", {}, 404),
            ("POST", path, {}, 404),
            ("GET", path, {}, 502),
        ]:
            with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port)) as connection:
                connection.request(method, target, headers=headers | extra)
                with connection.getresponse() as response:
                    assert response.status == code
                    assert response.read() == b"{}"
        assert forwarded == [(ROUTE + "/exec-fixture", "Bearer center-only")]
