# Project rules live in the project's own repository (AGENTS.md, CI, pyproject.toml, GitHub settings); the code that
# applies them names no project and none of a project's files.
from pathlib import Path

SRC = Path(__file__).resolve().parents[3] / "src"
# Projects Hibernaut has served and the files their rules once pointed the code at.
NAMES = ("auradesk", "version.go", "fruit-machine", "cheer-store", "yaochan")
SHIPPED = {".py", ".md", ".toml", ".json", ".html", ".js", ".css", ".txt", ".sh"}


def test_no_code_under_src_names_a_served_project() -> None:
    files = [p for p in SRC.rglob("*") if p.is_file() and p.suffix in SHIPPED
             and not any(part.endswith(".egg-info") or part == "__pycache__" for part in p.parts)]
    found = [f"{p.relative_to(SRC)}: {name}" for p in files
             for name in NAMES if name in p.read_text(encoding="utf-8", errors="replace").lower()]
    assert len(files) > 100 and found == []
