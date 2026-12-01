from __future__ import annotations

import importlib.util
import sys
import tomllib
from pathlib import Path
from types import ModuleType

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "deploy" / "linux" / "check_orca_repos.py"

# The shape of the 2026-12-01 cutover config: a team project's checkout was missing from Orca and Steward failed on it.
CONFIG = """\
[executors.sde]
role = "sde"

[executors.idle-work]
command = "/usr/bin/python3"

[agents.steward]
executor = "model-gateway"
role = "steward"

[agents.reviewer]
executor = "model-gateway"
workdir = "/srv/review"

[projects.hibernaut]
checkout = "/srv/repos/hibernaut"

[projects.team]
checkout = "/srv/repos/team"
branch = "stable"

[[runtime.inbox_bindings]]
pattern = "sys:ops"
default_agent = "steward"
workdir = "/srv/repos/hibernaut"

[[runtime.inbox_bindings]]
pattern = "user:main"
agents = ["steward"]
workdir = "~/workspace"

[[runtime.inbox_bindings]]
pattern = "sys:idle-work"
default_agent = "idle-work"
workdir = "/srv/tools/idle_work"

[[runtime.inbox_bindings]]
pattern = "sys:build"
default_agent = "sde"
workdir = "tools/build"
"""


@pytest.fixture(scope="module")
def check() -> ModuleType:
    spec = importlib.util.spec_from_file_location("check_orca_repos", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # dataclasses looks the defining module up in sys.modules.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_places_are_project_checkouts_and_steward_or_sde_workdirs(check: ModuleType) -> None:
    found = {p.path: p for p in check.places(tomllib.loads(CONFIG), Path("/etc/hb"))}

    assert set(found) == {Path("/srv/repos/hibernaut"), Path("/srv/repos/team"),
                          Path("~/workspace").expanduser(), Path("/etc/hb/tools/build")}
    assert found[Path("/srv/repos/hibernaut")].branch == "main"
    assert found[Path("/srv/repos/team")].branch == "stable"
    assert found[Path("/etc/hb/tools/build")].branch is None


def test_unregistered_directory_names_the_repo_add_line(check: ModuleType, tmp_path: Path) -> None:
    place = check.Place(tmp_path, "inbox binding sys:ops")

    assert check.problems(place, set()) == [
        f"{tmp_path} (inbox binding sys:ops): not registered in Orca; run: orca repo add --path {tmp_path}"]
    assert check.problems(place, {tmp_path}) == []


def test_missing_checkout_asks_for_a_clone(check: ModuleType, tmp_path: Path) -> None:
    place = check.Place(tmp_path / "shop", "projects.shop.checkout", "main")

    assert check.problems(place, set()) == [
        f"{tmp_path / 'shop'} (projects.shop.checkout): no such directory; clone it first"]
