# Production keeps hibernaut.toml in the checkout and the auto-updater (scripts/run_updating.py) updates only a clean
# one: the copy migrate_local_slots.py leaves there must be ignored by the repository's own rules.
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "deploy" / "linux" / "migrate_local_slots.py"


def _git(repo: Path, *args: str) -> str:
    # Only .gitignore counts: no .git/info/exclude of the developer's clone, no global excludes file.
    return subprocess.run(["git", "-c", "core.excludesFile=/dev/null", "-c", "maintenance.auto=false", *args],
                          cwd=repo, check=True, capture_output=True, text=True).stdout


def test_apply_leaves_the_checkout_clean(tmp_path: Path) -> None:
    _git(tmp_path, "init", "-q")
    shutil.copyfile(ROOT / ".gitignore", tmp_path / ".gitignore")
    _git(tmp_path, "add", ".gitignore")
    _git(tmp_path, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-m", "init")
    (tmp_path / "hibernaut.toml").write_text('[runtime]\nmax_concurrency = 2\n', encoding="utf-8")
    assert _git(tmp_path, "status", "--porcelain") == ""
    subprocess.run([sys.executable, str(SCRIPT), "apply", "hibernaut.toml"], cwd=tmp_path, check=True, capture_output=True)
    assert len(list(tmp_path.glob("hibernaut.toml?*"))) == 1
    assert _git(tmp_path, "status", "--porcelain", "--ignored=no") == ""
