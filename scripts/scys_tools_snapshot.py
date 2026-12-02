"""Re-pin src/connectors/scys_tools.json from the owner's live scys-mcp tools/list.

Reads only tool metadata through the Codex daemon's control socket (an ephemeral read-only thread); never calls a
SCYS tool. Every upstream tool not listed in connectors.scys.WRITES is pinned as read-only, so classify new
upstream tools in WRITES first, then review the diff before committing.
"""

import argparse
import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from connectors.scys import SEARCH, WRITES, control_connection  # noqa: E402


async def upstream_tools(codex_home: Path) -> dict[str, dict[str, object]]:
    socket = codex_home / "app-server-control/app-server-control.sock"
    with tempfile.TemporaryDirectory() as workdir:
        async with control_connection(socket) as connection:
            started = await connection.request("thread/start", {
                "cwd": workdir, "ephemeral": True, "sandbox": "read-only",
                "config": {"features.apps": False}, "selectedCapabilityRoots": [],
            })
            thread = started["thread"]["id"]
            try:
                inventory = await connection.request("mcpServerStatus/list", {
                    "threadId": thread, "serverName": "scys-mcp", "detail": "toolsAndAuthOnly",
                })
            finally:
                await connection.request("thread/unsubscribe", {"threadId": thread})
    [server] = inventory["data"]
    return server["tools"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--codex-home", type=Path, default=Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex"))
    parser.add_argument("--date", required=True, help="snapshot date, e.g. 2026-12-02")
    args = parser.parse_args()
    tools = asyncio.run(upstream_tools(args.codex_home))
    pinned = {
        name: {"title": spec.get("title") or "", "description": spec["description"], "inputSchema": spec["inputSchema"]}
        for name, spec in sorted(tools.items()) if name not in WRITES and name != SEARCH.name
    }
    target = REPO / "src/connectors/scys_tools.json"
    snapshot = {"snapshot": f"scys-mcp tools/list, {args.date}", "upstream_tools": sorted(tools), "tools": pinned}
    target.write_text(json.dumps(snapshot, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")
    stale = sorted(set(WRITES) - set(tools))
    print(f"pinned {len(pinned)} read tools; {len(WRITES)} writes listed" + (f"; gone upstream: {stale}" if stale else ""))


if __name__ == "__main__":
    main()
