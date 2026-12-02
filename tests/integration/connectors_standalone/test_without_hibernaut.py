# The connectors package runs with the standard library alone: no site-packages, no Hibernaut package on the path.
import json
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
BUSINESS = {"agent_runtime", "switchboard", "taskboard", "runner", "ledger", "ccpeer", "dashboard", "memory_hub",
            "collaboration"}
PRELUDE = "import sys; sys.path.insert(0, {path!r})\n"


def python(path, code, *, stdin=None):
    # -I -S: isolated, and no site-packages, so only the stdlib and the one linked package can be imported.
    return subprocess.run([sys.executable, "-I", "-S", "-c", PRELUDE.format(path=str(path)) + code],
                          input=stdin, capture_output=True, text=True, timeout=60, check=False)


def cli(path, *args, stdin=None):
    code = f"import runpy; sys.argv = ['connectors', *{list(args)!r}]; runpy.run_module('connectors', run_name='__main__')"
    return python(path, code, stdin=stdin)


BROKER = textwrap.dedent("""
    import asyncio, json, threading
    from pathlib import Path
    from connectors.guard import Allowlist
    from connectors.host import HostBroker
    from connectors.transport import line_server

    class Upstream:
        async def call(self, server, tool, arguments):
            return {"content": [{"type": "text", "text": "fixture:" + arguments["keyword"]}]}
        async def close(self):
            pass

    profile = Path(sys.argv[1])
    broker = HostBroker(profile, {"scys": Upstream()}, Allowlist(frozenset({"scys.contentSearch"})))

    async def main():
        async with line_server(str(profile / "host.sock"), broker.answer):
            print("ready", flush=True)
            await asyncio.to_thread(sys.stdin.readline)
    asyncio.run(main())
    print(json.dumps(sorted(m for m in sys.modules if m.split(".")[0] in BUSINESS)), flush=True)
""")


def test_connector_runs_without_hibernaut():
    with tempfile.TemporaryDirectory(prefix="cx-", dir="/tmp") as tmp:
        root = Path(tmp)
        packages = root / "pkgs"
        packages.mkdir()
        (packages / "connectors").symlink_to(REPO / "src/connectors")
        profile = root / "p"

        assert python(packages, "import agent_runtime").returncode != 0
        registered = cli(packages, "register", str(profile), "--codex-home", str(root),
                         "--origin", "http://127.0.0.1:9")
        assert registered.returncode == 0, registered.stderr
        assert json.loads((profile / "registry.json").read_text())["scys"]["name"] == "host_scys"
        assert (profile / "grant").stat().st_mode & 0o777 == 0o600
        entry = json.loads(cli(packages, "entry", str(profile)).stdout)
        assert entry["args"] == ["-I", "-m", "connectors", "connect", str(profile.resolve()), "scys"]

        code = f"BUSINESS = {sorted(BUSINESS)!r}\nsys.argv = ['broker', {str(profile)!r}]\n" + BROKER
        with subprocess.Popen([sys.executable, "-I", "-S", "-c", PRELUDE.format(path=str(packages)) + code],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as broker:
            try:
                assert broker.stdout.readline().strip() == "ready"
                session = "\n".join(json.dumps(m) for m in [
                    {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}},
                    {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
                    {"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                     "params": {"name": "contentSearch", "arguments": {"keyword": "复盘"}}},
                ]) + "\n"
                client = cli(packages, "connect", str(profile), "scys", stdin=session)
                replies = [json.loads(line) for line in client.stdout.splitlines()]
                assert replies[0]["result"]["serverInfo"]["name"] == "scys"
                tools = [t["name"] for t in replies[1]["result"]["tools"]]
                assert "contentSearch" in tools and "activityManualToc" in tools and "topicLike" not in tools
                assert replies[2]["result"] == {"content": [{"type": "text", "text": "fixture:复盘"}]}

                assert cli(packages, "revoke", str(profile)).returncode == 0
                refused = cli(packages, "connect", str(profile), "scys", stdin=session)
                assert json.loads(refused.stdout.splitlines()[2])["result"]["isError"]
                broker.stdin.write("\n")
                broker.stdin.flush()
                assert json.loads(broker.stdout.readline()) == []
            finally:
                broker.kill()
