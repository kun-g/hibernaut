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
