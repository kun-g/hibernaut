# The writable node lets through what a local SDE's CLI uses: the StructuredOutput call that carries its report, and
# NotebookEdit confined to the worktree like the other file tools.
from __future__ import annotations

from pathlib import Path

from runner.workspace_guard import WORKSPACE_WRITE_TOOLS, workspace_write_refusal


def test_report_and_notebook_tools_pass_inside_the_worktree(tmp_path: Path) -> None:
    work = tmp_path / "hb-issue-7"
    work.mkdir()
    assert workspace_write_refusal(work, "StructuredOutput", {"status": "done", "summary": "s"}) is None
    inside = {"notebook_path": str(work / "a.ipynb"), "new_source": "x = 1", "cell_id": "c1"}
    assert workspace_write_refusal(work, "NotebookEdit", inside) is None
    outside = {"notebook_path": str(tmp_path / "a.ipynb"), "new_source": "x = 1"}
    assert workspace_write_refusal(work, "NotebookEdit", outside) == "notebook_path must be a path inside the workspace"
    assert workspace_write_refusal(work, "WebFetch", {"url": "https://example.invalid"}) is not None
    # The CLI adds StructuredOutput itself for --json-schema; it is not one of the tools the node passes to --tools.
    assert "StructuredOutput" not in WORKSPACE_WRITE_TOOLS and "NotebookEdit" in WORKSPACE_WRITE_TOOLS
