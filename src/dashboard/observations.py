import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast


def read_node(path: Path, node_id: str, name: str) -> dict[str, Any]:
    unknown = {"name": name, "error": "观测未知（数据源不可达）"}
    try:
        with path.open("rb") as source:
            data = json.loads(source.read(16385))
        node = data[node_id]
        if node["id"] != node_id:
            return unknown
        observed = datetime.fromisoformat(node["observed_at"])
        age = (datetime.now(UTC) - observed).total_seconds()
        if not -5 <= age < 90:
            return {"name": name, "error": "观测未知（数据过期）"}
        links = node["links"]
        if links is not None and not (isinstance(links, list) and all(isinstance(s, str) for s in cast(list[object], links))):
            return unknown
        for key in ("used", "capacity"):
            if node[key] is not None and not (type(node[key]) is int and node[key] >= 0):
                return unknown
        return {"name": name, **{k: node[k] for k in ("id", "observed_at", "links", "used", "capacity")}}
    except (KeyError, ValueError, TypeError, OSError, OverflowError):
        return unknown
