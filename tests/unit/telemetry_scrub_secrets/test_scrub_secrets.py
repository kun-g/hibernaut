import pytest

from telemetry import REDACTED, scrub_text


def test_scrub_text_redacts_tokens_secrets_and_url_passwords() -> None:
    raw = (
        # An unquoted Authorization value runs to the end of its line, so it sits on its own line.
        "Authorization: Bearer super_secret_token_12345\n"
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


@pytest.mark.parametrize(
    ("raw", "leaked"),
    [
        ("Authorization: Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
        ("Authorization: ApiKey abc123xyz", "abc123xyz"),
        ('Authorization: Digest username="u", response="6629fae49393a053"', "6629fae49393a053"),
        ("proxy-authorization: Basic Zm9vOmJhcg==", "Zm9vOmJhcg=="),
        ('Authorization: OAuth oauth_token="abc", oauth_signature="sig9"', "sig9"),
        ('Authorization: Signature keyId="k",signature="zzz9"', "zzz9"),
        ('{"Authorization": "Digest username=\\"u\\", response=\\"r1r1\\"", "x": 1}', "r1r1"),
        ("password=first&name=second", "second"),
        ('password="first\\\nsecondline"', "secondline"),
        ("+postgres://u:pw1secret@db/app", "pw1secret"),
        ("-redis://:pw2secret@h", "pw2secret"),
        ('"Authorization": "Bearer abcdefgh123"', "abcdefgh123"),
        ("postgresql://app:dbpass@db/app", "dbpass"),
        ("redis://:hunter22@cache:6379/0", "hunter22"),
        ("token=abcde", "abcde"),
        ('token="samplevalue', "samplevalue"),
        ("password=sample&suffix", "suffix"),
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


def test_scrub_text_refuses_explicit_secrets_too_short_to_redact_safely() -> None:
    with pytest.raises(ValueError, match="at least 4 characters"):
        scrub_text("code 123", secrets=("123",))
