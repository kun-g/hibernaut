"""Dokploy on Linux through the credential proxy (deploy/linux/README.md, 第 7 步), as hibernaut in the acceptance
container: the operations tools are built from the Linux config exactly as main.py builds them for the inbox that has
ops_tools (sys:infra), and run the workspace's own dokploy-api.sh. acceptance.sh has installed the proxy as hb-dokploy
in front of fake_dokploy.py. Prints one line per check and exits non-zero when any fails.

    python3 deploy/linux/container/dokploy_check.py LINUX.toml
"""
from __future__ import annotations

import sys
import urllib.error
import urllib.request
from pathlib import Path

sys.path[:0] = [str(Path(__file__).resolve().parents[3] / "src")]
from agent_runtime.adapters.executor_cli.steward_git import ToolError  # noqa: E402
from agent_runtime.app.config import load_config  # noqa: E402
from agent_runtime.app.ops_tools import DokployProxyClient, DokployTools  # noqa: E402

REAL_TOKEN = Path("/etc/hibernaut-dokploy-proxy/token")
failed = 0


def check(name: str, ok: bool, detail: object = "") -> None:
    global failed
    failed += not ok
    print(f"{'ok' if ok else 'FAIL'}: {name}" + (f" ({detail})" if detail and not ok else ""))


def refused(call: object) -> str:
    try:
        call()  # type: ignore[operator]
    except (OSError, ToolError) as exc:
        return f"{type(exc).__name__}: {exc}"
    return ""


def main(path: str) -> int:
    config = load_config(path)
    ops = config.ops_tools
    bound = next((b for b in config.runtime.inbox_bindings if b.ops_tools), None)
    check("the Linux config has an inbox with ops_tools", bound is not None)
    check("the Linux config reaches Dokploy through the proxy", ops.dokploy_proxy_url == "http://127.0.0.1:9200"
          and ops.dokploy_proxy_token_file == str(Path.home() / ".config/hibernaut/dokploy-proxy.token"),
          (ops.dokploy_proxy_url, ops.dokploy_proxy_token_file))
    if bound is None:
        return 1
    print(f"-- inbox {bound.rule.text}, script {ops.dokploy_script}")
    # A shadow task runs as this same user: whatever it could read, so could this.
    denied = refused(REAL_TOKEN.read_text)
    check("hibernaut cannot read the Dokploy token", "Permission denied" in denied, denied or "it could")
    denied = refused(lambda: list(REAL_TOKEN.parent.iterdir()))
    check("hibernaut cannot list the proxy's directory", "Permission denied" in denied, denied or "it could")

    def tools(proxy: DokployProxyClient | None) -> DokployTools:
        return DokployTools(script=ops.dokploy_script, workdir=bound.workdir, staging=ops.staging_environments,
                            timeout=ops.timeout_seconds, allowed=lambda: True, proxy=proxy)

    infra = tools(DokployProxyClient(url=ops.dokploy_proxy_url, token_file=ops.dokploy_proxy_token_file))
    try:
        out = infra.run(infra.plan("deployments", ["app-1"]))
    except ToolError as exc:
        out = f"ToolError: {exc}"
    check("sys:infra reads the deployment status once", "done" in out and "id=dep-1" in out, out)
    print(f"   {out}")
    try:
        detail = infra.run(infra.plan("app", ["app-1"]))
    except ToolError as exc:
        detail = f"ToolError: {exc}"
    check("the application's passwords and environment variables stay in the proxy",
          "app-1" in detail and "production" in detail and "s3cret" not in detail, detail)
    plan = infra.plan("app-deploy", ["app-1"])
    check("a deploy is planned as production (environment read through the proxy)",
          plan.tool == "deploy_production" and plan.args["environment"] == "production", plan)
    denied = refused(lambda: infra.run(plan))
    check("the deploy is refused: hb reads only", "exit 22" in denied, denied or "it went through")
    denied = refused(lambda: tools(None).run(tools(None).plan("deployments", ["app-1"])))
    check("without the proxy the tools refuse on Linux", "deploy/dokploy-proxy" in denied, denied or "they ran")
    request = urllib.request.Request(ops.dokploy_proxy_url + "/api/deployment.all?applicationId=app-1",
                                     headers={"x-api-key": "not-the-client-token"})
    try:
        urllib.request.urlopen(request, timeout=10)
        status = 200
    except urllib.error.HTTPError as exc:
        status = exc.code
    check("a wrong client token gets 401", status == 401, status)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
