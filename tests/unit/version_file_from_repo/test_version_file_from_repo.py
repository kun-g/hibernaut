# The version file is the project's own fact: read from its pyproject.toml, never from the deployment file.
from pathlib import Path

import pytest

from agent_runtime.adapters.delivery import version_file_of
from agent_runtime.app.config import parse_config

SRC_LAYOUT = '''
[tool.setuptools.dynamic]
version = {attr = "pkg.__version__"}

[tool.setuptools.packages.find]
where = ["src"]
'''


def write(root: Path, files: dict[str, str]) -> Path:
    for rel, text in files.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text, encoding="utf-8")
    return root


@pytest.mark.parametrize(("files", "expected"), [
    ({"pyproject.toml": SRC_LAYOUT, "src/pkg/__init__.py": '__version__ = "1.2.3"\n'}, "src/pkg/__init__.py"),
    ({"pyproject.toml": '[tool.setuptools.dynamic]\nversion = {attr = "app.meta.__version__"}\n',
      "app/meta.py": '__version__ = "1.2.3"\n'}, "app/meta.py"),
    ({"pyproject.toml": SRC_LAYOUT}, ""),
    ({"pyproject.toml": '[project]\nversion = "1.2.3"\n'}, ""),
    ({"pyproject.toml": "not toml ["}, ""),
    ({"go.mod": "module x\n"}, ""),
    ({"pyproject.toml": SRC_LAYOUT.replace("pkg.__version__", "pkg.VERSION"), "src/pkg/__init__.py": ""}, ""),
    ({"pyproject.toml": SRC_LAYOUT.replace('"src"', '"../out"'), "src/pkg/__init__.py": ""}, ""),
])
def test_the_version_file_is_where_the_projects_pyproject_says(tmp_path: Path, files: dict[str, str],
                                                               expected: str) -> None:
    assert version_file_of(write(tmp_path, files)) == expected


def test_the_loaded_project_reads_it_from_its_checkout(tmp_path: Path) -> None:
    checkout = write(tmp_path, {"pyproject.toml": SRC_LAYOUT, "src/pkg/__init__.py": '__version__ = "1.2.3"\n'})
    cfg = parse_config({"projects": {"p": {"repo": "o/r", "checkout": str(checkout), "delivery": {"open_pr": True}}}})
    delivery = cfg.projects["p"].delivery
    assert delivery is not None and delivery.version_file == "src/pkg/__init__.py"


def test_a_checkout_under_home_is_read_too(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    write(tmp_path, {"repo/pyproject.toml": SRC_LAYOUT, "repo/src/pkg/__init__.py": '__version__ = "1.2.3"\n'})
    cfg = parse_config({"projects": {"p": {"repo": "o/r", "checkout": "~/repo", "delivery": {"open_pr": True}}}})
    delivery = cfg.projects["p"].delivery
    assert delivery is not None and delivery.version_file == "src/pkg/__init__.py"


@pytest.mark.parametrize(("key", "value", "where"), [
    ("version_file", "src/pkg/__init__.py", "pyproject.toml"),
    ("version_pattern", "x", "__version__"),
    ("merge_method", "merge", "GitHub merge settings"),
    ("title_template", "{title}", "task title"),
])
def test_the_old_deployment_keys_say_where_the_rule_lives_now(key: str, value: str, where: str) -> None:
    with pytest.raises(ValueError, match=rf"projects\.p\.delivery: unknown key\(s\) {key} \(.*{where}"):
        parse_config({"projects": {"p": {"repo": "o/r", "checkout": "/x", "delivery": {key: value}}}})
