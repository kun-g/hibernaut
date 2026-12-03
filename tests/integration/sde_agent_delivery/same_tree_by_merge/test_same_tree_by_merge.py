# The passed review covers a branch that reaches its reviewed tree through plain commits; a merge that lands on the
# same tree (a conflict resolved to the task's side) may have dropped what the base brought, so it is not covered.
import subprocess
from pathlib import Path

from agent_runtime.adapters.executor_cli.base_merge import plain_descendant


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "maintenance.auto=false", *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


def commit(cwd: Path, files: dict[str, str], message: str) -> str:
    for rel, content in files.items():
        (cwd / rel).write_text(content)
    git(cwd, "add", "-A")
    git(cwd, "commit", "-qm", message)
    return git(cwd, "rev-parse", "HEAD")


def test_only_plain_commits_keep_the_reviewed_tree_reviewed(tmp_path: Path) -> None:
    git(tmp_path, "init", "-q", "-b", "main")
    git(tmp_path, "config", "user.email", "t@example.com")
    git(tmp_path, "config", "user.name", "t")
    commit(tmp_path, {"calc.py": "x = 0\n"}, "base")
    git(tmp_path, "checkout", "-qb", "task")
    reviewed = commit(tmp_path, {"calc.py": "x = 1\n"}, "task")
    git(tmp_path, "checkout", "-q", "main")
    commit(tmp_path, {"calc.py": "x = 0\n", "upstream.py": "y = 1\n"}, "upstream")
    git(tmp_path, "checkout", "-q", "task")
    git(tmp_path, "commit", "-q", "--allow-empty", "-m", "message only")
    plain = git(tmp_path, "rev-parse", "HEAD")
    assert plain_descendant(tmp_path, reviewed, reviewed) and plain_descendant(tmp_path, reviewed, plain)
    git(tmp_path, "merge", "-q", "-s", "ours", "-m", "keep the task side", "main")
    merged = git(tmp_path, "rev-parse", "HEAD")
    assert git(tmp_path, "rev-parse", f"{merged}^{{tree}}") == git(tmp_path, "rev-parse", f"{reviewed}^{{tree}}")
    assert not plain_descendant(tmp_path, reviewed, merged)
    assert not plain_descendant(tmp_path, merged, reviewed)
