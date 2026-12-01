#!/usr/bin/env python3
"""Move this host's slots from [runtime] max_concurrency (the old name) to [runner.local] max_concurrent.

    python3 deploy/linux/migrate_local_slots.py check|apply|rollback [CONFIG]

CONFIG defaults to ./hibernaut.toml. check says what apply would do and changes nothing. apply keeps a copy as
CONFIG.before-local-slots, drops the old line, appends a [runner.local] table with the same number and replaces the file
in one rename; it refuses when the copy already exists or the result does not read back the same. rollback puts the copy
back. Every comment and every other setting stays. The running hb reloads the file on its own: the number does not change,
so nothing restarts. Hibernaut releases before [runner.local] refuse the new table: roll the config back before the code.
"""
from __future__ import annotations

import os
import re
import sys
import tempfile
import tomllib
from pathlib import Path

_SECTION = re.compile(r"^\s*\[\[?\s*([^\]]+?)\s*\]\]?\s*(#.*)?$")
_OLD = re.compile(r"^\s*max_concurrency\s*=")
BACKUP_SUFFIX = ".before-local-slots"


def _table(raw: str) -> str:
    return ".".join(part.strip().strip("\"'") for part in raw.split("."))


def plan(text: str) -> tuple[str, int] | str:
    # The migrated text and the number, or why there is nothing to do.
    data = tomllib.loads(text)
    runtime = data.get("runtime", {})
    local = data.get("runner", {}).get("local") if isinstance(data.get("runner"), dict) else None
    if "max_concurrency" not in runtime:
        return "already migrated" if local is not None else "no [runtime] max_concurrency to move"
    if local is not None:
        return "both [runtime] max_concurrency and [runner.local] are set; fix it by hand"
    slots = runtime["max_concurrency"]
    out: list[str] = []
    section = ""
    for line in text.splitlines(keepends=True):
        if m := _SECTION.match(line):
            section = _table(m.group(1))
        if section == "runtime" and _OLD.match(line):
            continue
        out.append(line)
    body = "".join(out)
    if not body.endswith("\n"):
        body += "\n"
    body += (f"\n# This host's slots as a Runner (was [runtime] max_concurrency); relay nodes set their own.\n"
             f"[runner.local]\nmax_concurrent = {slots}\n")
    expected = tomllib.loads(text)
    del expected["runtime"]["max_concurrency"]
    expected.setdefault("runner", {})["local"] = {"max_concurrent": slots}
    if tomllib.loads(body) != expected:
        return "the migrated file does not read back as expected; nothing written"
    return body, slots


def _replace(path: Path, text: str) -> None:
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(text)
        os.chmod(tmp, path.stat().st_mode & 0o7777)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if not args or args[0] not in ("check", "apply", "rollback") or len(args) > 2:
        print(__doc__, file=sys.stderr)
        return 2
    mode = args[0]
    path = Path(args[1] if len(args) == 2 else "hibernaut.toml")
    backup = path.with_name(path.name + BACKUP_SUFFIX)
    if mode == "rollback":
        if not backup.exists():
            print(f"no {backup.name}: nothing to roll back", file=sys.stderr)
            return 1
        _replace(path, backup.read_text(encoding="utf-8"))
        backup.unlink()
        print(f"restored {path} from {backup.name}")
        return 0
    result = plan(path.read_text(encoding="utf-8"))
    if isinstance(result, str):
        print(f"{path}: {result}")
        return 0 if result == "already migrated" else 1
    text, slots = result
    if mode == "check":
        print(f"{path}: would move max_concurrency = {slots} from [runtime] to [runner.local] max_concurrent")
        return 0
    if backup.exists():
        print(f"{backup.name} exists: an earlier apply was not rolled back; nothing written", file=sys.stderr)
        return 1
    backup.write_text(path.read_text(encoding="utf-8"), encoding="utf-8")
    os.chmod(backup, path.stat().st_mode & 0o7777)
    _replace(path, text)
    print(f"{path}: [runner.local] max_concurrent = {slots}; copy in {backup.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
