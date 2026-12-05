import json
import os
import re
from datetime import datetime
from pathlib import Path
from typing import Any, cast
from uuid import UUID


def login_blocked(binding: dict[str, Any], executor_id: str, workdir: str, started_at: str) -> bool:
    if (binding.get("agent") != "claude" or not binding.get("handle")
            or binding.get("executor_id") != executor_id or binding.get("workdir") != workdir):
        return False
    native = str(binding.get("native_session_id"))
    try:
        if str(UUID(native)) != native or not Path(workdir).is_absolute():
            return False
        start = datetime.fromisoformat(started_at)
    except ValueError:
        return False

    project = re.sub(r"[^A-Za-z0-9]", "-", workdir)
    roots = (os.environ.get("CLAUDE_CONFIG_DIR"), os.environ.get("ORCA_CLAUDE_CONFIG_DIR"), "~/.claude")
    for root in dict.fromkeys(roots):
        if not root:
            continue
        path = Path(root).expanduser() / "projects" / project / f"{native}.jsonl"
        try:
            with path.open("rb") as stream:
                # Only the most recent response matters. Bound the work of each dashboard refresh.
                offset = max(0, stream.seek(0, os.SEEK_END) - 256 * 1024)
                stream.seek(offset)
                lines = stream.read(256 * 1024).splitlines()
            for line in reversed(lines[1:] if offset else lines):
                record = cast(dict[str, Any], json.loads(line))
                if record.get("sessionId") != native or record.get("isSidechain"):
                    continue
                if record.get("type") != "assistant":
                    continue
                return (record.get("isApiErrorMessage") is True and record.get("error") == "authentication_failed"
                        and record.get("cwd") == workdir and datetime.fromisoformat(record["timestamp"]) >= start)
            return False
        except FileNotFoundError:
            continue
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return False
    return False
