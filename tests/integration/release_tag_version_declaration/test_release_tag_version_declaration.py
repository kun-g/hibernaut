from __future__ import annotations

import dataclasses

from agent_runtime.adapters.executor_cli.steward_git import ToolError
from agent_runtime.app.release_tools import ReleaseTagTools
from tests.support.release_repo import ReleaseRepoCase, git

GO = "backend/internal/version/version.go"


class VersionDeclarationTests(ReleaseRepoCase):
    # A project with a version file gets a tag only when that file, on the commit, declares exactly the tag's version.
    def commit(self, path: str, text: str) -> None:
        seed = self.dir / "seed"
        (seed / path).parent.mkdir(parents=True, exist_ok=True)
        (seed / path).write_text(text)
        git(seed, "add", ".")
        git(seed, "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-qm", path)
        git(seed, "push", "-q", "origin", "HEAD:main")

    def tools_for(self, version_file: str) -> ReleaseTagTools:
        return self.make(dataclasses.replace(self.config, version_file=version_file))

    def refused(self, tools: ReleaseTagTools, tag: str, why: str) -> None:
        with self.assertRaisesRegex(ToolError, why):
            tools.run(tools.plan(tag))
        self.assertNotIn(f"refs/tags/{tag}", self.remote_tags())

    def test_a_python_version_file_is_read_the_same_way(self) -> None:
        self.commit("pkg/__init__.py", '"""pkg\n__version__ = "0.0.1"\n"""\n__version__ = "1.2.3"\n')
        tools = self.tools_for("pkg/__init__.py")
        self.refused(tools, "c0.0.1", r"does not match the product version '1\.2\.3'")
        self.refused(tools, "c1.2.4", r"does not match the product version '1\.2\.3'")
        self.assertIn("pushed", tools.run(tools.plan("c1.2.3")))

    def test_an_old_version_in_a_comment_is_not_read(self) -> None:
        tools = self.tools_for(GO)
        for text in ('package version\n// was: Version = "0.9.53"\nconst Version = "0.9.54"\n',
                     'package version\n/*\n  const Version = "0.9.53"\n*/\nconst Version string = "0.9.54"\n',
                     'package version\n// Marker: """\nconst Version = "0.9.54"\n/* Previous """ example:\n'
                     '  const Version = "0.9.53"\n*/\n'):
            with self.subTest(text=text):
                self.commit(GO, text)
                self.refused(tools, "c0.9.53", r"does not match the product version '0\.9\.54'")

    def test_a_version_something_else_can_change_gets_no_tag(self) -> None:
        # A Go var can be reassigned (init(), -ldflags -X); a second Python binding can win at import time.
        for path, text in ((GO, 'package version\nvar Version = "0.9.54"\nfunc init() {\n\tVersion = "0.9.55"\n}\n'),
                           (GO, 'package version\nconst Version = "0.9.54"\nvar Version = "0.9.55"\n'),
                           (GO, 'package version\nconst (\n\tP = "("\n)\nvar (\n\tVersion = "0.9.54"\n)\n'
                                'func init() {\n\tVersion = "0.9.55"\n}\n'),
                           ("pkg/__init__.py", '__version__ = "0.9.54"\nif True:\n    __version__ = "0.9.55"\n'),
                           ("pkg/__init__.py", '__version__ = "0.9.54"\nglobals().update({"__version__": "0.9.55"})\n')):
            with self.subTest(text=text):
                self.commit(path, text)
                tools = self.tools_for(path)
                for tag in ("c0.9.54", "c0.9.55"):
                    self.refused(tools, tag, f"{path} at [0-9a-f]+ has no single version declaration")

    def test_two_go_constants_get_no_tag(self) -> None:
        self.commit(GO, 'package version\nconst Version = "0.9.54"\nconst Version = "0.9.55"\n')
        self.refused(self.tools_for(GO), "c0.9.54", "more than one version declaration: 0.9.54, 0.9.55")

    def test_a_commit_without_the_version_line_gets_no_tag(self) -> None:
        self.refused(self.tools_for("no/such/file.go"), "c0.9.47", "no/such/file.go at [0-9a-f]+ has no single version declaration")
        self.commit(GO, 'package version\n/*\nconst Version = "0.9.47"\n')
        self.refused(self.tools_for(GO), "c0.9.47", f"{GO} at [0-9a-f]+ has no single version declaration")
