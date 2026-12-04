from __future__ import annotations

import subprocess

from agent_runtime.engine.base_ref import ref_format_problem

REFS = (
    "main", "origin/main", "origin/HEAD", "refs/heads/feat-1", "v1.2.3", "release/2026.12", "a-b_c", "deadbeef",
    "origin/main created_at:", "a b", "a\tb", "main~1", "main^", "a:b", "a?", "a*", "a[b", "a\\b", "a..b", "/main",
    "main/", "a//b", "main.", "foo./bar", ".hidden", "a/.b", "feat.lock", "a/b.lock/c", "@", "x@{1}", "a@b", "\x7f",
)


def test_the_rule_agrees_with_git_check_ref_format() -> None:
    for ref in REFS:
        git_ok = subprocess.run(["git", "check-ref-format", "--allow-onelevel", ref], check=False).returncode == 0
        assert (ref_format_problem(ref) == "") == git_ok, ref
