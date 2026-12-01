import pytest

from telemetry import REDACTED, clip_message, scrub_text


def test_scrub_text_redacts_tokens_secrets_and_url_passwords() -> None:
    raw = (
        "Authorization: Bearer super_secret_token_12345 "
        "ghp_abcdefghijklmnopqrstuvwxyz012345 "
        "sk-proj-1234567890abcdef123456 "
        "token=my_inline_secret_value "
        "https://alice:topsecret@example.com/repo.git "
        "custom=MY_CUSTOM_VAL"
    )
    cleaned = scrub_text(raw, secrets=("MY_CUSTOM_VAL",))
    assert "super_secret_token_12345" not in cleaned
    assert "ghp_abcdefghijklmnopqrstuvwxyz012345" not in cleaned
    assert "sk-proj-1234567890abcdef123456" not in cleaned
    assert "my_inline_secret_value" not in cleaned
    assert "topsecret" not in cleaned
    assert "MY_CUSTOM_VAL" not in cleaned
    assert cleaned.count(REDACTED) >= 6


def test_clip_message_collapses_newlines_and_truncates() -> None:
    assert clip_message("line1\n  line2  \n\nline3", limit=50) == "line1 line2 line3"
    clipped = clip_message("a" * 30, limit=10)
    assert len(clipped) == 10
    assert clipped.endswith("…")


@pytest.mark.parametrize(
    ("raw", "leaked"),
    [
        ("Authorization: Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
        ('"Authorization": "Bearer abcdefgh123"', "abcdefgh123"),
        ("postgresql://app:dbpass@db/app", "dbpass"),
        ("token=abcde", "abcde"),
        ('{"password":"multi word password"}', "multi word password"),
        ("{'token': 'samplevalue'}", "samplevalue"),
        ("GITHUB_TOKEN=opaque123", "opaque123"),
        ("X-Api-Key: abc123", "abc123"),
        ("secret_key=abc", "=abc"),
    ],
)
def test_scrub_text_redacts_common_secret_shapes(raw: str, leaked: str) -> None:
    cleaned = scrub_text(raw)
    assert leaked not in cleaned
    assert REDACTED in cleaned


@pytest.mark.parametrize(
    "text",
    [
        "token count: 1234",
        "password reset sent",
        "notasecret=publicname",
        "max_tokens=4096",
        "basic configuration done",
        "https://example.com/a?b=c",
        "def get_secret():",
        "run_id=run_42 inbox_id=proj:demo",
    ],
)
def test_scrub_text_leaves_ordinary_text(text: str) -> None:
    assert scrub_text(text) == text


def test_scrub_text_keeps_neighbouring_query_parameters() -> None:
    assert scrub_text("https://x/?token=examplevalue&page=2") == f"https://x/?token={REDACTED}&page=2"
