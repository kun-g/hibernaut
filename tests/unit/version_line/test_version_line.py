# Where a project keeps its version is deployment wiring (version_file); reading X.Y.Z from it knows no project.
import pytest

from agent_runtime.adapters.delivery import parse_delivery, version_declarations
from agent_runtime.app.release_tools import ReleaseConfig
from agent_runtime.app.release_tools import parse_release as parse_release_table

URLS = {"staging_health_url": "https://pre.example/health", "production_health_url": "https://pro.example/health"}


def parse_release(where: str, raw: dict[str, str]) -> ReleaseConfig:
    return parse_release_table(where, {**URLS, **raw})


PY, GO = "pkg/__init__.py", "backend/internal/version/version.go"


@pytest.mark.parametrize(("path", "text", "quoted", "version"), [
    (PY, '"""pkg"""\n__version__ = "6.0.0"\n', "6.0.0", "6.0.0"),
    (PY, "__version__='1.2.3'\n", "1.2.3", "1.2.3"),
    (GO, 'package version\n\nconst Version = "0.9.54"\n', "0.9.54", "0.9.54"),
    (GO, 'package version\nconst Version = "v0.9.47"\n', "v0.9.47", "0.9.47"),
    (GO, 'package version\nconst Version string = "1.2.3"\n', "1.2.3", "1.2.3"),
    (GO, 'package version\n\nconst (\n\tVersion = "1.0.0" // the product version\n\tOther = 1\n)\n', "1.0.0", "1.0.0"),
    (GO, 'package version\n// was: const Version = "1.2.2"\nconst Version = "1.2.3"\n', "1.2.3", "1.2.3"),
    (PY, '# old: __version__ = "1.2.2"\n__version__ = "1.2.3"  # bumped by delivery\n', "1.2.3", "1.2.3"),
    (GO, 'package version\n/*\n  const Version = "1.2.2"\n*/\nconst Version = "1.2.3"\n', "1.2.3", "1.2.3"),
    (GO, 'package version\n// Marker: """\nconst Version = "1.2.3"\n/* Previous """ example:\n  const Version = "1.2.2"\n*/\n',
     "1.2.3", "1.2.3"),
    (GO, 'package v\nfunc f() {\n\tconst Version = "9.9.9"\n}\nconst Version = "1.0.0"\n', "1.0.0", "1.0.0"),
    (GO, 'package v\nvar s = `\nconst Version = "9.9.9"\n`\nconst Version = "1.0.0"\n', "1.0.0", "1.0.0"),
    (GO, 'package v\nvar s = "/*"\nconst Version = "1.0.0"\nvar t = "*/"\n', "1.0.0", "1.0.0"),
    (PY, '"""pkg\n__version__ = "0.0.1"\n"""\n__version__ = "6.0.0"\n', "6.0.0", "6.0.0"),
    (PY, '# """\n__version__ = "6.0.0"\n# """\n', "6.0.0", "6.0.0"),
    (PY, '"""v"""\nfrom __future__ import annotations\n__all__ = ["__version__"]\n__version__ = "6.0.0"\nBUILD: int = 4\n',
     "6.0.0", "6.0.0"),
    (PY, '__version__ = "1.2.2"\nVERSION = __version__\n', "1.2.2", "1.2.2"),
    (PY, '__version__ = "1.2.2"\nmodules = ["os"]\n', "1.2.2", "1.2.2"),
    (GO, 'package v\nconst Version = "1.2.3"\nconst FieldName = "Version"\n', "1.2.3", "1.2.3"),
    (GO, 'package v\nconst (\n\tA = "(x"\n\tVersion = "1.0.0"\n)\n', "1.0.0", "1.0.0"),
])
def test_python_and_go_version_lines_give_x_y_z(path: str, text: str, quoted: str, version: str) -> None:
    # Read the way the file's language reads it: comments, strings and function bodies are not declarations.
    [m] = version_declarations(text, path)
    assert (m.group("quoted"), m.group("version")) == (quoted, version)
    assert text[m.start("version"):m.end("version")] == version  # a bump rewrites exactly these characters


@pytest.mark.parametrize(("path", "text"), [
    # what the language does not read as the declaration
    (GO, 'package v\n/*\nconst Version = "1.2.3"\n'),
    (PY, "'''\n__version__ = '1.2.3'\n"),
    (PY, 'syntax error (\n__version__ = "1.2.3"\n'),
    ("version.pyw", '"""\n__version__ = "1.2.2"\n"""\n'),
    (PY, 'APP_VERSION = "1.2.3"\n'),
    (PY, '__version__ = "1.2"\n'),
    (PY, 'log(__version__ = "1.2.3")\n'),
    (GO, 'package v\nvar x = y\nx.Version = "1.2.3"\n'),
    # a value something else can change: a Go var (init(), -ldflags -X), a second Python binding
    (GO, 'package version\nvar Version = "v0.9.47"\n'),
    (GO, 'package v\nvar (\n\tVersion = "1.0.0"\n)\n'),
    (GO, 'package version\nvar Version = "1.2.2"\nfunc init() {\n\tVersion = "1.2.3"\n}\n'),
    (GO, 'package version\nconst Version = "0.9.54"\nvar Version = "0.9.55"\n'),
    (GO, 'package v\nconst real = "1.2.3"\nconst Version = real\nconst __version__ = "1.2.2"\n'),
    (PY, '__version__ = "1.2.2"\nif True:\n    __version__ = "1.2.3"\n'),
    (PY, 'def f():\n    __version__ = "9.9.9"\n__version__ = "6.0.0"\n'),
    (PY, '__version__ = "6.0.0"\n__version__ = "6.0.0"\n'),
    (PY, 'import sys\n__version__ = "6.0.0"\nsetattr(sys.modules[__name__], "__version__", "7.0.0")\n'),
    (PY, '__version__ = "6.0.0"\nglobals()["__version__"] = "7.0.0"\n'),
    (PY, '__version__ = "6.0.0"\nfrom ._v import __version__\n'),
    (PY, '__version__ = "6.0.0"\nfrom ._v import *\n'),
    (GO, 'package v\nconst (\n\tLeftParen = "("\n)\nvar (\n\tVersion = "1.2.2"\n)\nfunc init() {\n\tVersion = "1.2.3"\n}\n'),
    (PY, '__version__ = "1.2.2"\nglobals().update({"__version__": "1.2.3"})\n'),
    (PY, '__version__ = "1.2.2"\ntry:\n    pass\nexcept ValueError as __version__:\n    pass\n'),
    # a module that runs code (an import, a call) could change it: only literals are read
    (PY, 'from builtins import globals as g\n__version__ = "1.2.2"\ng().update({"__version__": "1.2.3"})\n'),
    (PY, 'import os\n__version__ = "1.2.3"\n'),
    (PY, 'x = f()\n__version__ = "1.2.3"\n'),
    (PY, 'x: f() = 1\n__version__ = "1.2.3"\n'),
    (PY, 'a = __version__ = "1.2.3"\n'),
    (PY, '__version__ = "1.2.2"\nfrom .__future__ import x as __version__\n'),
    (PY, '__all__ = ["__version__"]\nfrom __future__ import annotations\n__version__ = "6.0.0"\n'),
    (PY, 'VERSION = __version__\n__version__ = "1.2.2"\n'),
    ("VERSION.txt", '__version__ = "1.2.3"\n'),
    ("VERSION", '__version__ = "1.2.3"\n'),
])
def test_anything_not_certainly_the_one_version_is_none(path: str, text: str) -> None:
    assert version_declarations(text, path) == []


def test_two_go_constants_are_two() -> None:
    found = version_declarations('package v\nconst Version = "0.9.54"\nconst Version = "0.9.55"\n', GO)
    assert [m.group("quoted") for m in found] == ["0.9.54", "0.9.55"]


def test_the_version_file_and_the_merge_method_are_deployment_wiring() -> None:
    d = parse_delivery("projects.p.delivery", {"version_file": "backend/version.go", "merge_method": "merge"}, repo="o/r")
    assert (d.version_file, d.merge_method) == ("backend/version.go", "merge")
    assert parse_delivery("projects.p.delivery", {}, repo="o/r").merge_method == "squash"
    assert parse_release("projects.p.release", {"version_file": "backend/version.go"}).version_file == "backend/version.go"
    assert parse_release("projects.p.release", {}).version_file == ""
    # A kind that cannot be read still loads (so one project's file cannot stop the daemon); it has no version.
    assert parse_delivery("projects.p.delivery", {"version_file": "VERSION"}, repo="o/r").version_file == "VERSION"


@pytest.mark.parametrize("where", ["delivery", "release"])
@pytest.mark.parametrize("path", ["/etc/passwd", "../x.go", "a\\b.go"])
def test_a_version_file_outside_the_repository_is_refused(where: str, path: str) -> None:
    with pytest.raises(ValueError, match="version_file must be a path inside the repository"):
        if where == "delivery":
            parse_delivery("projects.p.delivery", {"version_file": path}, repo="o/r")
        else:
            parse_release("projects.p.release", {"version_file": path})


@pytest.mark.parametrize(("key", "value", "says"), [
    ("version_pattern", "x", "Go Version"),
    ("title_template", "{title}", "task title"),
])
def test_removed_keys_say_what_replaced_them(key: str, value: str, says: str) -> None:
    with pytest.raises(ValueError, match=rf"unknown key\(s\) {key} \(.*{says}"):
        parse_delivery("projects.p.delivery", {key: value}, repo="o/r")


def test_an_unknown_merge_method_is_refused() -> None:
    with pytest.raises(ValueError, match="merge_method must be one of squash, merge, rebase"):
        parse_delivery("projects.p.delivery", {"merge_method": "fast-forward"}, repo="o/r")
