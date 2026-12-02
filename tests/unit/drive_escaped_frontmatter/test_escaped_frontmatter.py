"""A Google Doc exported as Markdown escapes the frontmatter rules (`\\---`, `\\_\\_\\_`) as well as the underscores in
keys; read as written the block is not frontmatter and the task lands in the default inbox."""
from agent_runtime.adapters.channels import parse_task_markdown


def test_escaped_dash_rules_close_the_frontmatter():
    raw = "\\---\nscope: proj:hibernaut\nexecutor\\_id: sde\ntitle: Fix it\n\\---\n\n# Task\nbody text\n"
    meta, body = parse_task_markdown(raw)
    assert meta == {"scope": "proj:hibernaut", "executor_id": "sde", "title": "Fix it"}
    assert body == "# Task\nbody text"


def test_an_escaped_unclosed_rule_opens_the_frontmatter():
    raw = "\\---\n\nscope: proj:hibernaut\n\nagent\\_id: sde\n\nThe task body.\n"
    meta, body = parse_task_markdown(raw)
    assert meta == {"scope": "proj:hibernaut", "agent_id": "sde"}
    assert body == "The task body."


def test_escaped_underscore_rules_count_as_rules():
    raw = "\\_\\_\\_\nscope: proj:hibernaut\n\\_\\_\\_\nbody\n"
    assert parse_task_markdown(raw) == ({"scope": "proj:hibernaut"}, "body")


def test_text_that_only_starts_with_a_backslash_is_still_body():
    raw = "\\-- not a rule\nscope: proj:x\n"
    assert parse_task_markdown(raw) == ({}, raw.strip())
