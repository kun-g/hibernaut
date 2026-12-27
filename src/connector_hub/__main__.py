from __future__ import annotations

import argparse
import os
import signal
import sys
from pathlib import Path

from connector_hub.server import ConnectorHubServer, load_config


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m connector_hub",
        description="ConnectorHub: unified grouped Streamable HTTP MCP aggregator",
    )
    parser.add_argument("--config", required=True, type=Path, help="Path to connector-hub.json")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8795, help="Listen port (default: 8795)")
    args = parser.parse_args(argv)

    config = load_config(args.config)
    token = os.environ.get("CONNECTOR_HUB_TOKEN", "").strip()
    if not token:
        print(
            "[connector-hub] CONNECTOR_HUB_TOKEN is not set; all MCP requests will return 401",
            file=sys.stderr,
            flush=True,
        )

    server = ConnectorHubServer(config, host=args.host, port=args.port, token=token)

    def _handle_signal(_signum: int, _frame: object) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    groups_str = ", ".join(config.groups.keys())
    print(f"[connector-hub] listening on http://{args.host}:{server.port} (groups: {groups_str})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
