import base64
import json

import pytest

from connectors.grant import GrantRefused, GrantSigner, GrantVerifier, args_sha256, load_key, new_key

KEY = b"k" * 32
ARGS = {"keyword": "复盘"}


class Clock:
    def __init__(self, now: float = 1_000_000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def pair():
    clock = Clock()
    return GrantSigner(KEY, ttl=60, clock=clock), GrantVerifier(KEY, max_ttl=60, clock=clock), clock


def refused(verifier, token, service="scys", tool="contentSearch", arguments=ARGS) -> str:
    with pytest.raises(GrantRefused) as caught:
        verifier.verify(token, service, tool, arguments)
    return caught.value.reason


def test_valid_grant_is_accepted_once(pair):
    signer, verifier, _ = pair
    token = signer.issue("scys", "contentSearch", ARGS)
    claims = verifier.verify(token, "scys", "contentSearch", {"keyword": "复盘"})
    assert (claims.service_id, claims.tool_name, claims.args_sha256) == ("scys", "contentSearch", args_sha256(ARGS))
    assert claims.exp - claims.iat == 60
    assert refused(verifier, token) == "replayed"


def test_argument_digest_is_canonical():
    assert args_sha256({"b": 1, "a": "x"}) == args_sha256({"a": "x", "b": 1})
    assert args_sha256({"a": 1}) != args_sha256({"a": "1"})
    with pytest.raises(ValueError):
        args_sha256({"a": float("nan")})


def test_expired_grant_is_refused(pair):
    signer, verifier, clock = pair
    token = signer.issue("scys", "contentSearch", ARGS)
    clock.now += 60
    assert refused(verifier, token) == "expired"


def test_consumed_grant_arriving_at_expiry_is_replayed_before_it_is_forgotten(pair):
    signer, verifier, clock = pair
    token = signer.issue("scys", "contentSearch", ARGS)
    claims = verifier.verify(token, "scys", "contentSearch", ARGS)
    clock.now = claims.exp
    assert refused(verifier, token) == "replayed"
    assert claims.nonce not in verifier.seen
    assert refused(verifier, token) == "expired"


def test_tampered_arguments_are_refused(pair):
    signer, verifier, _ = pair
    token = signer.issue("scys", "contentSearch", ARGS)
    assert refused(verifier, token, arguments={"keyword": "other"}) == "arguments"
    assert refused(verifier, token, arguments={"keyword": "复盘", "pageSize": 50}) == "arguments"


def test_grant_for_another_tool_or_service_is_refused(pair):
    signer, verifier, _ = pair
    token = signer.issue("scys", "contentSearch", ARGS)
    assert refused(verifier, token, tool="startAiYiRenChat") == "tool"
    assert refused(verifier, token, service="github") == "service"
    # A refusal does not use up the nonce of the grant's own call.
    verifier.verify(token, "scys", "contentSearch", ARGS)


def test_tampered_or_foreign_signature_is_refused(pair):
    signer, verifier, clock = pair
    token = signer.issue("scys", "contentSearch", ARGS)
    version, body, signature = token.split(".")
    claims = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
    claims["tool_name"] = "startAiYiRenChat"
    forged = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=").decode()
    assert refused(verifier, f"{version}.{forged}.{signature}", tool="startAiYiRenChat") == "signature"
    other = GrantSigner(b"x" * 32, clock=clock).issue("scys", "contentSearch", ARGS)
    assert refused(verifier, other) == "signature"
    for broken in ("", "v1", "v1..", f"v2.{body}.{signature}", f"{token}.extra", 42):
        assert refused(verifier, broken) == "malformed"


def test_grants_beyond_the_ttl_window_are_refused(pair):
    _, verifier, clock = pair
    long_lived = GrantSigner(KEY, ttl=600, clock=clock).issue("scys", "contentSearch", ARGS)
    assert refused(verifier, long_lived) == "ttl"
    future = GrantSigner(KEY, ttl=60, clock=Clock(clock.now + 30)).issue("scys", "contentSearch", ARGS)
    assert refused(verifier, future) == "ttl"


def test_nonce_window_forgets_only_expired_grants(pair):
    signer, verifier, clock = pair
    first = signer.issue("scys", "contentSearch", ARGS)
    verifier.verify(first, "scys", "contentSearch", ARGS)
    clock.now += 30
    second = signer.issue("scys", "contentSearch", ARGS)
    verifier.verify(second, "scys", "contentSearch", ARGS)
    clock.now += 31
    assert len(verifier.seen) == 2
    assert refused(verifier, second) == "replayed"
    assert len(verifier.seen) == 1


def test_short_keys_are_refused():
    with pytest.raises(ValueError):
        GrantSigner(b"short")
    with pytest.raises(ValueError):
        GrantVerifier(b"short")


def test_key_file_is_owner_only(tmp_path):
    path = tmp_path / "grant.key"
    new_key(path)
    assert path.stat().st_mode & 0o777 == 0o600
    key = load_key(path)
    assert len(key) >= 32
    token = GrantSigner(key).issue("scys", "contentSearch", ARGS)
    GrantVerifier(load_key(path)).verify(token, "scys", "contentSearch", ARGS)
    with pytest.raises(FileExistsError):
        new_key(path)
    path.chmod(0o640)
    with pytest.raises(ValueError):
        load_key(path)
