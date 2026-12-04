from __future__ import annotations

from agent_runtime.adapters.channels import parse_task_markdown

# The #193 task: a Google Doc export joined `base_ref` and the key after it, which Hibernaut does not know, into one
# line, and the whole rest became the base the review could not find.
JOINED = "________________\n\nscope: proj:x base_ref: origin/main created_at: 2026-12-01T15:38:00+08:00\n任务目标\n正文"


def test_an_unknown_key_in_a_joined_line_ends_the_value_before_it() -> None:
    meta, body = parse_task_markdown(JOINED)
    assert meta == {"scope": "proj:x", "base_ref": "origin/main"}
    assert body == "2026-12-01T15:38:00+08:00\n任务目标\n正文"


def test_unclosed_joined_line_keeps_everything_after_the_first_trailing_unknown_key() -> None:
    dropped: list[str] = []
    raw = r"## scope: proj:x base\_ref: origin/main note: keep this instruction extra: \*literal\* priority: P1 #"
    meta, body = parse_task_markdown(f"___\n{raw}\ntags: not metadata\nBody", dropped)
    assert meta == {"scope": "proj:x", "base_ref": "origin/main"}
    assert body == "keep this instruction extra: \\*literal\\* priority: P1 #\ntags: not metadata\nBody"
    assert dropped == ["note"]


def test_the_same_line_between_two_rules() -> None:
    meta, body = parse_task_markdown("---\nbase_ref: origin/main created_at: 2026-12-01 priority: P1\n---\nBody")
    assert meta == {"base_ref": "origin/main", "priority": "P1"}
    assert body == "Body"


def test_what_is_not_a_key_stays_in_the_value() -> None:
    cases = {
        # No space after the colon: a scope, a URL, a time.
        "scope: proj:hibernaut base_ref: main": {"scope": "proj:hibernaut", "base_ref": "main"},
        "attachments: https://x.test/a, b": {"attachments": "https://x.test/a, b"},
        # A quoted value is kept whole.
        'activities: "a note: b" base_ref: main': {"activities": "a note: b", "base_ref": "main"},
        # A title is free text: only a known key ends it.
        "title: Fix bug: crash on start priority: P2": {"title": "Fix bug: crash on start", "priority": "P2"},
    }
    for line, meta in cases.items():
        assert parse_task_markdown(f"---\n{line}\n---\nBody") == (meta, "Body"), line


def test_only_unquoted_keys_in_an_unknown_prefix_count_as_metadata() -> None:
    prefix = 'created_at: today note: "use scope: example"'
    dropped: list[str] = []
    raw = f"___\n{prefix}\nBody"
    assert parse_task_markdown(raw, dropped) == ({}, raw)
    assert dropped == []
    assert parse_task_markdown(f"___\n{prefix} base_ref: main\nBody", dropped) == ({"base_ref": "main"}, "Body")
    assert dropped == ["created_at", "note"]


def test_a_line_on_its_own_keeps_every_key_as_before() -> None:
    meta, _ = parse_task_markdown("---\nscope: proj:x\ncreated_at: 2026-12-01 note: kept\n---\nBody")
    assert meta == {"scope": "proj:x", "created_at": "2026-12-01 note: kept"}
