from __future__ import annotations

import re

BASE_REF_KEY = "base_ref"
_FORBIDDEN = re.compile(r"[\x00-\x20\x7f~^:?*\[\\]")


def ref_format_problem(ref: str) -> str:
    # The rules of `git check-ref-format --allow-onelevel`, without git: the Drive poller has no repository.
    # Whitespace is what a value joined with the next frontmatter line shows.
    if _FORBIDDEN.search(ref):
        return "含空白、控制字符或 ~ ^ : ? * [ \\ 之一"
    if not ref or ref == "@" or "@{" in ref or ".." in ref:
        return "不是 git 引用名"
    if ref.startswith("/") or ref.endswith(("/", ".")) or "//" in ref:
        return "不是 git 引用名"
    if any(part.startswith(".") or part.endswith(".lock") for part in ref.split("/")):
        return "不是 git 引用名"
    return ""


def base_ref_problem(value: str) -> str:
    # "" when usable; an empty value means no base_ref was given.
    why = ref_format_problem(value) if value else ""
    return f"{BASE_REF_KEY} 无效：{value}（{why}；应是一个 git 引用，如 origin/main）" if why else ""
