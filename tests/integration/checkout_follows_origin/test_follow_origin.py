# follow_origin brings a project's main checkout to origin's default branch when nothing local is in the way, and
# otherwise leaves it and says why; a role written as data gets the same before its turn.
from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.checkout_follow import follow_origin
from agent_runtime.adapters.executor_cli.role_executor import RoleExecutor
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import permission_scope
from agent_runtime.core.models import Emit, Event
from tests.support.role_as_data import ALLOW, GOOD, executor, raw

OLD, NEW = "old rules\n", "new rules\n"


def git(cwd: Path, *args: str) -> str:
    done = subprocess.run(["git", "-c", "user.email=t@example.invalid", "-c", "user.name=t", "-c",
                           "maintenance.auto=false", *args], cwd=cwd, check=True, capture_output=True, text=True)
    return done.stdout.strip()


def commit(repo: Path, rules: str) -> None:
    (repo / "AGENTS.md").write_text(rules)
    git(repo, "add", "AGENTS.md")
    git(repo, "commit", "-qm", rules.strip())


@pytest.fixture
def behind(tmp_path: Path) -> tuple[Path, Path]:
    # (origin, a clone of it one commit behind)
    origin = tmp_path / "origin"
    origin.mkdir()
    git(origin, "init", "-q", "-b", "main")
    commit(origin, OLD)
    git(tmp_path, "clone", "-q", str(origin), "checkout")
    commit(origin, NEW)
    return origin, tmp_path / "checkout"


def test_a_clean_checkout_behind_origin_is_fast_forwarded(behind: tuple[Path, Path]) -> None:
    origin, checkout = behind
    assert follow_origin(checkout) == ""
    assert git(checkout, "rev-parse", "HEAD") == git(origin, "rev-parse", "HEAD")
    assert (checkout / "AGENTS.md").read_text() == NEW
    assert follow_origin(checkout) == ""


@pytest.mark.parametrize(("local", "reason"), [
    ("edit", "it has local changes (1 paths)"),
    ("untracked", "it has local changes (1 paths)"),
    ("commit", "it has 1 commits that are not on origin/main"),
    ("branch", "it is on branch side, not main"),
])
def test_local_work_is_left_where_it_is_and_named(behind: tuple[Path, Path], local: str, reason: str) -> None:
    _, checkout = behind
    if local == "edit":
        (checkout / "AGENTS.md").write_text("a person's edit\n")
    elif local == "untracked":
        (checkout / "notes.txt").write_text("draft\n")
    elif local == "commit":
        commit(checkout, "a local commit\n")
    else:
        git(checkout, "switch", "-q", "-c", "side")
    before = git(checkout, "rev-parse", "HEAD")
    files = {p.name: p.read_text() for p in checkout.iterdir() if p.is_file()}
    note = follow_origin(checkout)
    assert reason in note and "git show origin/main:AGENTS.md" in note
    assert git(checkout, "rev-parse", "HEAD") == before
    assert {p.name: p.read_text() for p in checkout.iterdir() if p.is_file()} == files
    # The fetch still ran, so origin's rules are there to read.
    assert git(checkout, "show", "origin/main:AGENTS.md") + "\n" == NEW


def test_an_unreachable_origin_still_moves_to_what_was_fetched_and_is_named(behind: tuple[Path, Path]) -> None:
    origin, checkout = behind
    git(checkout, "fetch", "-q", "origin")
    git(checkout, "remote", "set-url", "origin", str(origin.parent / "gone"))
    note = follow_origin(checkout)
    assert "origin could not be reached" in note and "at the commit of origin/main" in note
    assert (checkout / "AGENTS.md").read_text() == NEW


def test_without_origin_there_is_nothing_to_follow(tmp_path: Path) -> None:
    git(tmp_path, "init", "-q", "-b", "main")
    commit(tmp_path, OLD)
    assert follow_origin(tmp_path) == ""


def test_the_checkout_hibernaut_runs_from_is_left_to_its_updater(
    behind: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, checkout = behind
    before = git(checkout, "rev-parse", "HEAD")
    monkeypatch.chdir(checkout)
    assert follow_origin(checkout) == ""
    assert git(checkout, "rev-parse", "HEAD") == before


class _Caps:
    def __init__(self, permissions: object) -> None:
        self.permissions = permissions

    def is_interrupted(self) -> bool:
        return False


def test_a_role_written_as_data_starts_on_origins_rules(
    behind: tuple[Path, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, checkout = behind
    log = tmp_path / "role.jsonl"
    monkeypatch.setenv("FAKE_ROLE_LOG", str(log))
    monkeypatch.setenv("FAKE_ROLE_OUTPUT", json.dumps(GOOD))
    cfg = parse_config(raw(tmp_path, checkout, permissions=ALLOW), base_dir=tmp_path)
    ex = executor(cfg, "tester-1")
    assert isinstance(ex, RoleExecutor)
    event = Event(inbox_id="proj:demo", source="test", external_id="e", payload={"text": "check the rules"})
    out = asyncio.run(ex.execute([event], None, _Caps(permission_scope(cfg)("proj:demo", "tester-1"))))  # pyright: ignore[reportArgumentType]
    assert isinstance(out, Emit) and out.status == "done"
    (call,) = [json.loads(line) for line in log.read_text().splitlines()]
    assert call["agents_md"] == NEW and "## Main checkout" not in call["prompt"]
