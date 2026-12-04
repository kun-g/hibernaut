# A read-only run in a project's main checkout first brings it to origin's default branch when nothing local is in the
# way and no other run is reading it, and otherwise leaves it and says why; a role written as data gets the same.
from __future__ import annotations

import asyncio
import json
import subprocess
import threading
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.executor_cli import checkout_follow
from agent_runtime.adapters.executor_cli.checkout_follow import reading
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


def follow_origin(checkout: Path) -> str:
    async def turn() -> str:
        async with reading(checkout) as stale:
            return stale.note

    return asyncio.run(turn())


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
    assert reason in note and "1 commits behind origin/main" in note
    assert git(checkout, "rev-parse", "HEAD") == before
    assert {p.name: p.read_text() for p in checkout.iterdir() if p.is_file()} == files
    # The fetch still ran, so origin's rules are there to read.
    assert git(checkout, "show", "origin/main:AGENTS.md") + "\n" == NEW


def test_an_unreachable_origin_still_moves_to_what_was_fetched_and_is_named(behind: tuple[Path, Path]) -> None:
    origin, checkout = behind
    git(checkout, "fetch", "-q", "origin")
    git(checkout, "remote", "set-url", "origin", str(origin.parent / "gone"))
    note = follow_origin(checkout)
    assert "origin could not be reached (git ls-remote exited 128), so origin/main is as last fetched" in note
    assert "at the commit of origin/main" in note
    # What git said (a remote or credential helper writes it) stays out of the prompt.
    assert "gone" not in note and "fatal" not in note
    assert (checkout / "AGENTS.md").read_text() == NEW


def test_a_run_started_while_another_reads_the_checkout_does_not_move_it(behind: tuple[Path, Path]) -> None:
    origin, checkout = behind
    first = git(checkout, "rev-parse", "HEAD")

    async def two_runs() -> tuple[str, str]:
        async with reading(checkout) as first_run:
            assert git(checkout, "rev-parse", "HEAD") == git(origin, "rev-parse", "HEAD")
            commit(origin, "newer rules\n")
            async with reading(checkout) as second_run:
                assert (checkout / "AGENTS.md").read_text() == NEW
                return first_run.note, second_run.note

    earlier, later = asyncio.run(two_runs())
    assert first != git(checkout, "rev-parse", "HEAD")
    assert earlier == "" and "another run is reading it" in later and "1 commits behind origin/main" in later
    # Once both ended, the next run moves it.
    assert follow_origin(checkout) == "" and (checkout / "AGENTS.md").read_text() == "newer rules\n"


def test_runs_starting_together_move_it_once_before_either_reads(behind: tuple[Path, Path]) -> None:
    origin, checkout = behind

    async def one() -> tuple[str, str]:
        async with reading(checkout) as stale:
            await asyncio.sleep(0.05)
            return stale.note, (checkout / "AGENTS.md").read_text()

    async def both() -> list[tuple[str, str]]:
        return list(await asyncio.gather(one(), one()))

    assert asyncio.run(both()) == [("", NEW), ("", NEW)]
    assert git(checkout, "rev-parse", "HEAD") == git(origin, "rev-parse", "HEAD")


@pytest.mark.parametrize("where", ["on the way", "as the loop closes"])
def test_a_start_cancelled_on_the_way_leaves_no_reader_behind(
    behind: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    origin, checkout = behind
    comparing, release = threading.Event(), threading.Event()
    compare = checkout_follow._compare  # pyright: ignore[reportPrivateUsage]

    def slow_compare(*args: Any, **kwargs: Any) -> Any:
        comparing.set()
        release.wait(30)
        return compare(*args, **kwargs)

    monkeypatch.setattr(checkout_follow, "_compare", slow_compare)

    async def enter() -> None:
        async with reading(checkout):
            await asyncio.sleep(10)

    async def cancelled() -> None:
        task = asyncio.create_task(enter())
        await asyncio.to_thread(comparing.wait, 30)
        if where == "on the way":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        # Otherwise asyncio.run cancels the task as it closes the loop. The thread may go on before or after the
        # run is abandoned; either way it must not stay counted.
        threading.Timer(0.1, release.set).start()

    asyncio.run(cancelled())
    monkeypatch.setattr(checkout_follow, "_compare", compare)
    commit(origin, "newer rules\n")
    # This run waits for the abandoned one's move, then finds nobody reading.
    assert follow_origin(checkout) == "" and (checkout / "AGENTS.md").read_text() == "newer rules\n"


def test_a_run_in_a_directory_inside_the_checkout_keeps_it_still(behind: tuple[Path, Path]) -> None:
    _, checkout = behind
    (checkout / "sub").mkdir()

    async def inside() -> str:
        async with reading(checkout / "sub", follow=False):
            async with reading(checkout) as stale:
                return stale.note

    assert "another run is reading it" in asyncio.run(inside())
    assert (checkout / "AGENTS.md").read_text() == OLD


def test_a_changed_default_branch_on_origin_is_followed(behind: tuple[Path, Path]) -> None:
    origin, checkout = behind
    git(origin, "switch", "-q", "-c", "trunk")
    commit(origin, "trunk rules\n")
    note = follow_origin(checkout)
    assert "it is on branch main, not trunk" in note and "origin/trunk" in note
    assert (checkout / "AGENTS.md").read_text() == OLD
    git(checkout, "switch", "-q", "-c", "trunk", "origin/trunk")
    assert follow_origin(checkout) == ""


def test_a_checkout_inside_a_bigger_repository_is_not_moved(behind: tuple[Path, Path]) -> None:
    _, checkout = behind
    (checkout / "sub").mkdir()
    (checkout / "sub" / "keep").write_text("x\n")
    git(checkout, "add", "sub")
    git(checkout, "commit", "-qm", "sub")
    before = git(checkout, "rev-parse", "HEAD")
    note = follow_origin(checkout / "sub")
    assert "is a directory inside the repository" in note
    assert git(checkout, "rev-parse", "HEAD") == before


def test_local_commits_alone_are_named_as_ahead(behind: tuple[Path, Path]) -> None:
    origin, checkout = behind
    git(checkout, "pull", "-q", "--ff-only")
    commit(checkout, "a local commit\n")
    note = follow_origin(checkout)
    assert "it has 1 commits that are not on origin/main" in note and "with everything origin/main has" in note
    assert git(checkout, "rev-parse", "HEAD~1") == git(origin, "rev-parse", "HEAD")


def test_without_origin_there_is_nothing_to_follow(tmp_path: Path) -> None:
    git(tmp_path, "init", "-q", "-b", "main")
    commit(tmp_path, OLD)
    (tmp_path / "sub").mkdir()
    assert follow_origin(tmp_path) == "" and follow_origin(tmp_path / "sub") == ""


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
