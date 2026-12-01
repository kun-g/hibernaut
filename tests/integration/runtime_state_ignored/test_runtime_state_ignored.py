# The auto-updater (scripts/run_updating.py) updates only a clean checkout, and hb keeps its state beside db_path, which
# production puts in the checkout: everything hb writes there by default must be ignored by the repository's own rules.
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


@pytest.fixture(scope="module")
def repo(tmp_path_factory: pytest.TempPathFactory) -> Path:
    # Only .gitignore counts: no .git/info/exclude of the developer's clone, no global excludes file.
    path = tmp_path_factory.mktemp("ignore")
    subprocess.run(["git", "init", "-q"], cwd=path, check=True)
    shutil.copyfile(ROOT / ".gitignore", path / ".gitignore")
    return path


@pytest.mark.parametrize("path", [
    "hibernaut.toml", "hibernaut.db", "ledger.db-wal", "logs/runs/2026-12-01/run_x.log", "runs/sess_x/run_x/out.json",
    # [runner] state_dir: the relay hub's affinity store and the host fallback's state, worktrees and logs.
    "runner/affinity.db", "runner/affinity.db-shm", "runner/fallback/state.json",
    "runner/fallback/logs/2026-12-01/run_x.log",
])
def test_default_runtime_state_is_ignored(repo: Path, path: str) -> None:
    result = subprocess.run(["git", "-c", "core.excludesFile=/dev/null", "check-ignore", "-q", "--no-index", path],
                            cwd=repo, check=False)
    assert result.returncode == 0, f"{path} would make the checkout unclean and stop auto-updates"
