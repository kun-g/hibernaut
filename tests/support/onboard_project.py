from __future__ import annotations

import subprocess
from collections.abc import Sequence
from pathlib import Path

BASE = """[runtime]
db_path = "./hb.db"

[projects.hibernaut]
inbox_id = ["proj:hibernaut", "proj:hibernaut:.+"]
repo = "kun-g/hibernaut"
checkout = "/tmp/hibernaut"
"""


class FakeGh:
    def __init__(self, *, labels: set[str] | None = None, origin: str = "") -> None:
        self.labels = labels or set()
        self.origin = origin
        self.calls: list[list[str]] = []

    def __call__(self, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        args = list(args)
        self.calls.append(args)
        ok, out = True, ""
        if args[:2] == ["gh", "api"] and "/labels/" in args[2]:
            ok = args[2].rsplit("/", 1)[1] in self.labels
        elif args[:3] == ["gh", "repo", "clone"]:
            Path(args[4], ".git").mkdir(parents=True)
        elif args[:3] == ["gh", "label", "create"]:
            self.labels.add(args[3])
        elif args[:2] == ["git", "-C"]:
            out = self.origin
        return subprocess.CompletedProcess(args, 0 if ok else 1, out, "")
