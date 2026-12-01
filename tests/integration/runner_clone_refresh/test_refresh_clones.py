# deploy/runner/refresh_clones.py brings this Mac's query clone to the upstream main by fetch and a peer's by bundle.
# The peer is a directory standing in for its home; ssh and scp are replaced by commands that act on it.
import importlib.util
import os
import subprocess
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "deploy" / "runner" / "refresh_clones.py"
REF = "refs/remotes/origin/main"


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "maintenance.auto=false", "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                           *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def refresh() -> ModuleType:
    spec = importlib.util.spec_from_file_location("refresh_clones", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Setup:
    def __init__(self, root: Path) -> None:
        self.upstream = root / "upstream"
        self.upstream.mkdir()
        git(self.upstream, "init", "-q", "-b", "main")
        self.commit("one")
        self.clone = root / "mac" / "hibernaut"
        git(root, "clone", "-q", str(self.upstream), str(self.clone))
        self.peer_home = root / "peer"
        (self.peer_home / "runner-agent").mkdir(parents=True)
        git(root, "clone", "-q", str(self.upstream), str(self.peer_home / "runner-agent" / "hibernaut"))
        bin_dir = root / "bin"
        bin_dir.mkdir()
        fake_ssh = bin_dir / "ssh"
        fake_ssh.write_text('#!/bin/sh\nshift\ncd "$PEER_HOME" && HOME="$PEER_HOME" exec sh -c "$1"\n')
        fake_scp = bin_dir / "scp"
        fake_scp.write_text('#!/bin/sh\nexec cp "$1" "$PEER_HOME/${2#*:}"\n')
        for tool in (fake_ssh, fake_scp):
            tool.chmod(0o755)
        self.tools = ["--ssh", str(fake_ssh), "--scp", str(fake_scp)]
        os.environ["PEER_HOME"] = str(self.peer_home)

    def commit(self, name: str) -> str:
        (self.upstream / name).write_text(name)
        git(self.upstream, "add", name)
        git(self.upstream, "commit", "-q", "-m", name)
        return git(self.upstream, "rev-parse", "HEAD")

    def args(self) -> list[str]:
        return ["--clone", str(self.clone), "--url", str(self.upstream),
                "--peer", "mm5:runner-agent/hibernaut:runner-agent/source.bundle", *self.tools]

    def peer_head(self) -> str:
        return git(self.peer_home / "runner-agent" / "hibernaut", "rev-parse", REF)


@pytest.fixture
def setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Setup:
    monkeypatch.setenv("PEER_HOME", "")
    return Setup(tmp_path)


def test_both_clones_reach_the_upstream_main(refresh: ModuleType, setup: Setup, capsys: pytest.CaptureFixture[str]) -> None:
    head = setup.commit("two")
    assert refresh.main(setup.args()) == 0
    assert git(setup.clone, "rev-parse", REF) == head
    assert setup.peer_head() == head
    assert (setup.peer_home / "runner-agent" / "source.bundle").exists()
    assert not (setup.peer_home / "runner-agent" / "source.bundle.tmp").exists()
    out = capsys.readouterr().out
    assert f"-> {head[:12]}" in out and "mm5:" in out
    # Nothing new: no bundle is sent again.
    (setup.peer_home / "runner-agent" / "source.bundle").unlink()
    assert refresh.main(setup.args()) == 0
    assert not (setup.peer_home / "runner-agent" / "source.bundle").exists()
    assert "already at" in capsys.readouterr().out


def test_an_unreachable_peer_is_reported_and_this_mac_still_refreshed(
    refresh: ModuleType, setup: Setup, capsys: pytest.CaptureFixture[str],
) -> None:
    head = setup.commit("two")
    args = setup.args()
    args[args.index("--ssh") + 1] = "false"
    assert refresh.main(args) == 1
    assert git(setup.clone, "rev-parse", REF) == head
    assert "mm5: not refreshed" in capsys.readouterr().out


def test_an_unreachable_upstream_changes_nothing(refresh: ModuleType, setup: Setup, tmp_path: Path) -> None:
    before = git(setup.clone, "rev-parse", REF)
    args = setup.args()
    args[args.index("--url") + 1] = str(tmp_path / "missing")
    assert refresh.main(args) == 1
    assert git(setup.clone, "rev-parse", REF) == before
    assert setup.peer_head() == before


def test_the_launchd_example_runs_the_script_every_15_minutes() -> None:
    import plistlib

    job = plistlib.loads((ROOT / "deploy/runner/com.hibernaut.runner-clone-refresh.plist.example").read_bytes())
    argv = job["ProgramArguments"]
    assert argv[0] == "/usr/bin/python3" and argv[1].endswith("/refresh_clones.py")
    assert job["RunAtLoad"] is True and job["StartInterval"] == 900
    assert len(argv[argv.index("--peer") + 1].split(":")) == 3
    assert job["StandardOutPath"].endswith("/runner-agent/logs/refresh.log")
