import time

import pytest

from telemetry import REDACTED, scrub_text


@pytest.mark.parametrize(
    "text",
    [
        "token count: 1234",
        "password reset sent",
        "notasecret=publicname",
        "max_tokens=4096",
        "basic configuration done",
        "preauthorization: approved",
        "https://example.com/a?b=c",
        "http://host:8080/path",
        "def get_secret():",
        "run_id=run_42 inbox_id=proj:demo",
    ],
)
def test_scrub_text_leaves_ordinary_text(text: str) -> None:
    assert scrub_text(text) == text


def test_scrub_text_keeps_neighbouring_query_parameters() -> None:
    assert scrub_text("https://x/?token=examplevalue&page=2") == f"https://x/?token={REDACTED}&page=2"
    assert scrub_text("https://x/?token=examplevalue&flag") == f"https://x/?token={REDACTED}&flag"


def test_scrub_text_keeps_json_fields_after_a_quoted_authorization() -> None:
    text = '{"Authorization": "Digest username=\\"u\\"", "status": 401}'
    assert scrub_text(text) == f'{{"Authorization": "{REDACTED}", "status": 401}}'


@pytest.mark.parametrize("unit", ["a-", "a_", "a://b:", "+a", "token=", "?token=", '"', "authorization: "])
def test_scrub_text_stays_linear_on_long_input(unit: str) -> None:
    # A quadratic pattern takes seconds here; a linear one takes milliseconds.
    text = unit * 100_000
    start = time.perf_counter()
    scrub_text(text)
    assert time.perf_counter() - start < 1.0
