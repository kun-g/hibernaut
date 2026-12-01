#!/usr/bin/env python3
"""Check that Orca on this host knows every directory hb's Steward and SDE open a terminal or worktree in.

    python3 deploy/linux/check_orca_repos.py [--config ~/workspace/runtime/repos/hibernaut/hibernaut.toml] [--open-terminal]

Run it as the hb user, with `hibernaut-orca` up. The directories are each project's `checkout` and the `workdir` of
every inbox binding or agent whose agent is a Steward or an SDE. For each one it checks that the directory exists and,
for a project checkout, that it is a git checkout on the project's `branch` (default main), then that `orca repo list`
has exactly that path: Orca answers `selector_not_found` for a directory it has not registered, even inside a registered
one, and hb's Steward fails with "Orca could not open a terminal". With --open-terminal it also opens a terminal in each
directory and closes it again. It changes nothing; it prints the `orca repo add` line for what is missing.

Exit status: 0 all present, 1 something missing, 2 Orca did not answer.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ORCA_ROLES = ("steward", "sde")
DEFAULT_CONFIG = "~/workspace/runtime/repos/hibernaut/hibernaut.toml"


@dataclass(frozen=True)
class Place:
    path: Path
    why: str
    branch: str | None = None


def _table(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}  # pyright: ignore[reportUnknownVariableType]


def _role(config: dict[str, Any], name: str) -> str | None:
    agents, executors = _table(config.get("agents")), _table(config.get("executors"))
    agent = _table(agents.get(name))
    if isinstance(agent.get("role"), str):
        return agent["role"]
    executor = _table(executors.get(agent.get("executor", name)))
    role = executor.get("role")
    return role if isinstance(role, str) else None


def _binding_agents(binding: dict[str, Any]) -> list[str]:
    names = [binding.get("default_agent"), *(binding.get("agents") or [])]
    return [n for n in names if isinstance(n, str)]


def places(config: dict[str, Any], base_dir: Path) -> list[Place]:
    def resolve(raw: str) -> Path:
        path = Path(os.path.expanduser(raw))
        return path if path.is_absolute() else base_dir / path

    found: dict[Path, Place] = {}
    for name, project in _table(config.get("projects")).items():
        checkout = _table(project).get("checkout")
        if isinstance(checkout, str):
            path = resolve(checkout)
            found[path] = Place(path, f"projects.{name}.checkout", str(project.get("branch") or "main"))
    bindings = [_table(b) for b in _table(config.get("runtime")).get("inbox_bindings") or []]
    for binding in bindings:
        workdir = binding.get("workdir")
        if isinstance(workdir, str) and any(_role(config, a) in ORCA_ROLES for a in _binding_agents(binding)):
            path = resolve(workdir)
            found.setdefault(path, Place(path, f"inbox binding {binding.get('pattern')}"))
    for name, agent in _table(config.get("agents")).items():
        workdir = _table(agent).get("workdir")
        if isinstance(workdir, str) and _role(config, name) in ORCA_ROLES:
            path = resolve(workdir)
            found.setdefault(path, Place(path, f"agents.{name}.workdir"))
    return list(found.values())


def _orca(*args: str, cwd: Path | None = None) -> dict[str, Any]:
    done = subprocess.run(["orca", *args, "--json"], cwd=cwd, stdin=subprocess.DEVNULL, capture_output=True,
                          text=True, timeout=60, check=False)
    try:
        reply = _table(json.loads(done.stdout))
    except json.JSONDecodeError:
        reply = {}
    if done.returncode != 0 or not reply.get("ok"):
        error = _table(reply.get("error")).get("code") or (done.stderr or done.stdout).strip()[:200]
        raise RuntimeError(f"orca {' '.join(args)}: {error}")
    return _table(reply.get("result"))


def _branch(path: Path) -> str | None:
    done = subprocess.run(["git", "-C", str(path), "symbolic-ref", "--quiet", "--short", "HEAD"],
                          stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30, check=False)
    return done.stdout.strip() if done.returncode == 0 else None


def problems(place: Place, registered: set[Path]) -> list[str]:
    if not place.path.is_dir():
        return [f"{place.path} ({place.why}): no such directory; clone it first"]
    found: list[str] = []
    if place.branch is not None and (branch := _branch(place.path)) != place.branch:
        found.append(f"{place.path} ({place.why}): on {branch or 'no branch'}, expected {place.branch}")
    if place.path not in registered:
        found.append(f"{place.path} ({place.why}): not registered in Orca; run: orca repo add --path {place.path}")
    return found


def open_terminal(path: Path) -> str | None:
    try:
        created = _table(_orca("terminal", "create", "--worktree", f"path:{path}", "--title", "check_orca_repos",
                               "--command", "true", cwd=path).get("terminal"))
        handle = created.get("handle")
        if not isinstance(handle, str):
            return f"{path}: Orca opened no terminal"
        _orca("terminal", "close", "--terminal", handle, cwd=path)
    except (RuntimeError, subprocess.TimeoutExpired) as exc:
        return f"{path}: {exc}"
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--open-terminal", action="store_true", help="also open and close a terminal in each one")
    args = parser.parse_args(argv)
    config_path = Path(os.path.expanduser(args.config))
    config = tomllib.loads(config_path.read_text(encoding="utf-8"))
    try:
        repos = _orca("repo", "list").get("repos") or []
    except (RuntimeError, subprocess.TimeoutExpired, FileNotFoundError) as exc:
        print(f"check_orca_repos: Orca did not answer: {exc}", file=sys.stderr)
        return 2
    registered = {Path(str(r["path"])) for r in repos if isinstance(r, dict) and r.get("path")}
    found: list[str] = []
    for place in places(config, config_path.parent):
        mine = problems(place, registered)
        if not mine and args.open_terminal and (failed := open_terminal(place.path)):
            mine.append(failed)
        print(("MISSING " if mine else "ok      ") + f"{place.path} ({place.why})")
        found.extend(mine)
    if found:
        print("\n" + "\n".join(found), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
