# Where a project keeps its version is deployment wiring (version_file); reading X.Y.Z from it knows no project.
import pytest

from agent_runtime.adapters.delivery import VERSION_LINE, parse_delivery, version_declarations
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
    (GO, 'package version\nvar Version = "v0.9.47"\n', "v0.9.47", "0.9.47"),
    (GO, 'package version\n\nconst (\n\tVersion = "1.0.0" // the product version\n)\n', "1.0.0", "1.0.0"),
    (GO, 'package version\n// was: const Version = "1.2.2"\nconst Version = "1.2.3"\n', "1.2.3", "1.2.3"),
    (PY, '# old: __version__ = "1.2.2"\n__version__ = "1.2.3"  # bumped by delivery\n', "1.2.3", "1.2.3"),
    (GO, 'package version\n/*\n  const Version = "1.2.2"\n*/\nconst Version string = "1.2.3"\n', "1.2.3", "1.2.3"),
    (GO, 'package version\n// Marker: """\nconst Version = "1.2.3"\n/* Previous """ example:\n  const Version = "1.2.2"\n*/\n',
     "1.2.3", "1.2.3"),
    (GO, 'package v\nfunc f() {\n\tconst Version = "9.9.9"\n}\nconst Version = "1.0.0"\n', "1.0.0", "1.0.0"),
    (GO, 'package v\nvar s = `\nconst Version = "9.9.9"\n`\nconst Version = "1.0.0"\n', "1.0.0", "1.0.0"),
    (GO, 'package v\nvar s = "/*"\nconst Version = "1.0.0"\nvar t = "*/"\n', "1.0.0", "1.0.0"),
    (PY, '"""pkg\n__version__ = "0.0.1"\n"""\n__version__ = "6.0.0"\n', "6.0.0", "6.0.0"),
    (PY, '# """\n__version__ = "6.0.0"\n# """\n', "6.0.0", "6.0.0"),
    (PY, 'def f():\n    __version__ = "9.9.9"\n__version__ = "6.0.0"\n', "6.0.0", "6.0.0"),
])
def test_python_and_go_version_lines_give_x_y_z(path: str, text: str, quoted: str, version: str) -> None:
    # Read the way the file's language reads it: comments, strings and function bodies are not declarations.
    [m] = version_declarations(text, path)
    assert (m.group("quoted"), m.group("version")) == (quoted, version)
    assert text[m.start("version"):m.end("version")] == version  # a bump rewrites exactly these characters


@pytest.mark.parametrize(("path", "text"), [(GO, 'package v\n/*\nconst Version = "1.2.3"\n'),
                                            (PY, "'''\n__version__ = '1.2.3'\n"),
                                            (PY, 'syntax error (\n__version__ = "1.2.3"\n')])
def test_a_file_that_does_not_read_as_its_language_has_no_version(path: str, text: str) -> None:
    assert VERSION_LINE.search(text) is not None and version_declarations(text, path) == []


@pytest.mark.parametrize("text", ['APP_VERSION = "1.2.3"\n', 'x.Version = "1.2.3"\n', '__version__ = "1.2"\n',
                                  '// Version = "1.2.3"\n', 'log(__version__ = "1.2.3")\n'])
def test_other_assignments_are_not_the_version_line(text: str) -> None:
    assert VERSION_LINE.search(text) is None


def test_the_version_file_and_the_merge_method_are_deployment_wiring() -> None:
    d = parse_delivery("projects.p.delivery", {"version_file": "backend/version.go", "merge_method": "merge"}, repo="o/r")
    assert (d.version_file, d.merge_method) == ("backend/version.go", "merge")
    assert parse_delivery("projects.p.delivery", {}, repo="o/r").merge_method == "squash"
    assert parse_release("projects.p.release", {"version_file": "backend/version.go"}).version_file == "backend/version.go"
    assert parse_release("projects.p.release", {}).version_file == ""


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
