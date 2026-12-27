from __future__ import annotations

import concurrent.futures
import json
import shlex
import subprocess
import sys
import threading
import time
import tomllib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast


from dashboard.observations import read_node


def _probe(kind: str, target: dict[str, Any], source: str) -> dict[str, Any]:
    args = [target.get("python", sys.executable), "-B", "-", kind, target["config"]]
    if user := target.get("as_user"):
        args = ["sudo", "-n", "-H", "-u", user, "--", *args]
    if host := target.get("ssh"):
        args = ["ssh", "-T", "-oBatchMode=yes", "-oConnectTimeout=5", "--", host, shlex.join(args)]
    try:
        proc = subprocess.run(args, input=source, capture_output=True, text=True, timeout=18, check=True)
        return {"name": target["name"], **json.loads(proc.stdout)}
    except (OSError, subprocess.SubprocessError, ValueError):
        return {"name": target["name"], "error": "数据源不可达"}


def correlate(hub: dict[str, Any], nodes: list[dict[str, Any]]) -> None:
    hub_links = hub.pop("links", None)
    registered = hub.pop("registered", None)
    ids = [node.get("id") for node in nodes]
    for node in nodes:
        links = node.pop("links", None)
        online = None
        if node.get("id") and ids.count(node["id"]) > 1:
            node["error"] = "节点身份重复"
        elif links is not None and registered is not None:
            if not links or node.get("id") not in registered:
                online = False
            elif hub_links is not None:
                # Check both ends of the same TCP connection. Several identities can share an address.
                if any("->".join(reversed(link.split("->"))) in hub_links for link in links):
                    online = True
                # An unmatched live socket can be a reconnect between samples or a NAT translation.
        node["online"] = online


class FleetMonitor:
    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = threading.Lock()
        self._cache: dict[str, Any] = {}
        self._collected = 0.0

    def snapshot(self, force: bool = False) -> dict[str, Any]:
        with self._lock:
            try:
                if not self._cache or time.monotonic() - self._collected >= (1 if force else 20):
                    inventory = tomllib.loads(self._path.read_text())
                    source = Path(__file__).with_name("fleet_probe.py").read_text()
                    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                        control = pool.submit(_probe, "controller", inventory["controller"], source)
                        futures = {i: pool.submit(_probe, "node", target, source)
                                   for i, target in enumerate(inventory["nodes"]) if "observation_file" not in target}
                        self._cache = {"hub": control.result(), "targets": inventory["nodes"],
                                       "local": {i: future.result() for i, future in futures.items()}}
                    self._collected = time.monotonic()
                hub = dict(self._cache["hub"])
                live_nodes = hub.pop("live_nodes", None)
                nodes = [read_node(Path(t["observation_file"]), t["id"], t["name"]) if "observation_file" in t
                         else dict(self._cache["local"][i]) for i, t in enumerate(self._cache["targets"])]
                correlate(hub, nodes)
                if isinstance(live_nodes, list):
                    seen_ids = {n.get("id") for n in nodes if n.get("id")}
                    now_iso = datetime.now(UTC).isoformat(timespec="seconds")
                    for raw_node in cast(list[object], live_nodes):
                        if isinstance(raw_node, dict):
                            ln = cast(dict[str, Any], raw_node)
                            if ln.get("id") and ln["id"] not in seen_ids:
                                nodes.append({**ln, "observed_at": hub.get("observed_at") or now_iso})
                return {"hub": hub, "nodes": nodes, "served_at": datetime.now(UTC).isoformat()}
            except (OSError, KeyError, ValueError, TypeError):
                return {"error": "观测配置不可读", "nodes": [], "hub": {}}
