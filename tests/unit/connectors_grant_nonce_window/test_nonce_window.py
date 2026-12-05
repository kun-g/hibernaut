from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from connectors import grant


def test_concurrent_verifications_consume_the_grant_once():
    key = b"k" * 32
    token = grant.GrantSigner(key).issue("service", "tool", {})
    verifier = grant.GrantVerifier(key)
    ready = Barrier(2, timeout=5)

    def verify():
        ready.wait()
        try:
            verifier.verify(token, "service", "tool", {})
        except grant.GrantRefused as exc:
            return exc.reason
        return "accepted"

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(verify) for _ in range(2)]
        assert sorted(future.result() for future in futures) == ["accepted", "replayed"]


def test_grant_must_still_be_valid_when_consumed(monkeypatch):
    key = b"k" * 32
    now = 100
    token = grant.GrantSigner(key, ttl=1, clock=lambda: now).issue("service", "tool", {})
    verifier = grant.GrantVerifier(key, clock=lambda: now)
    digest = grant.args_sha256

    def finish_at_expiry(arguments):
        nonlocal now
        now += 1
        return digest(arguments)

    monkeypatch.setattr(grant, "args_sha256", finish_at_expiry)
    with pytest.raises(grant.GrantRefused, match="expired"):
        verifier.verify(token, "service", "tool", {})
    assert not verifier.seen
