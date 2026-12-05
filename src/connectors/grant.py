from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import math
import os
import secrets
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

VERSION = "v1"
DEFAULT_TTL = 60
MIN_KEY_BYTES = 32
_SKEW = 5


class GrantRefused(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(f"grant refused: {reason}")
        self.reason = reason


@dataclass(frozen=True, slots=True)
class GrantClaims:
    service_id: str
    tool_name: str
    args_sha256: str
    iat: int
    exp: int
    nonce: str


def args_sha256(arguments: Mapping[str, Any]) -> str:
    # One canonical form on both sides: the signer and the connector hash the same bytes or the call is refused.
    canonical = json.dumps(arguments, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    if not text or not text.isascii():
        raise ValueError("empty or non-ASCII segment")
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _checked_key(key: bytes) -> bytes:
    if len(key) < MIN_KEY_BYTES:
        raise ValueError(f"a grant key needs at least {MIN_KEY_BYTES} bytes")
    return key


def _sign(key: bytes, body: str) -> str:
    return _b64(hmac.new(key, f"{VERSION}.{body}".encode("ascii"), hashlib.sha256).digest())


class GrantSigner:
    def __init__(self, key: bytes, *, ttl: int = DEFAULT_TTL, clock: Callable[[], float] = time.time) -> None:
        self.key = _checked_key(key)
        self.ttl = ttl
        self.clock = clock

    def issue(self, service_id: str, tool_name: str, arguments: Mapping[str, Any]) -> str:
        now = math.floor(self.clock())
        claims = {"v": 1, "service_id": service_id, "tool_name": tool_name, "args_sha256": args_sha256(arguments),
                  "iat": now, "exp": now + self.ttl, "nonce": _b64(secrets.token_bytes(16))}
        body = _b64(json.dumps(claims, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        return f"{VERSION}.{body}.{_sign(self.key, body)}"


class GrantVerifier:
    # The nonce window lives in this process: a restart forgets it, so a grant issued before the restart can be
    # replayed until its exp. max_ttl bounds both that exposure and the memory the window holds.
    def __init__(self, key: bytes, *, max_ttl: int = DEFAULT_TTL, clock: Callable[[], float] = time.time) -> None:
        self.key = _checked_key(key)
        self.max_ttl = max_ttl
        self.clock = clock
        self.seen: dict[str, int] = {}
        self.lock = threading.Lock()

    def verify(self, token: object, service_id: str, tool_name: str, arguments: Mapping[str, Any]) -> GrantClaims:
        claims = self._authentic(token)
        now = self.clock()
        if claims.exp <= now:
            with self.lock:
                raise GrantRefused("replayed" if self._seen_before_pruning(claims.nonce, now) else "expired")
        if claims.exp - claims.iat > self.max_ttl or claims.iat > now + _SKEW or claims.exp > now + self.max_ttl + _SKEW:
            raise GrantRefused("ttl")
        if claims.service_id != service_id:
            raise GrantRefused("service")
        if claims.tool_name != tool_name:
            raise GrantRefused("tool")
        try:
            digest = args_sha256(arguments)
        except (TypeError, ValueError, RecursionError):
            raise GrantRefused("arguments") from None
        if not hmac.compare_digest(claims.args_sha256, digest):
            raise GrantRefused("arguments")
        with self.lock:
            now = self.clock()
            if self._seen_before_pruning(claims.nonce, now):
                raise GrantRefused("replayed")
            if claims.exp <= now:
                raise GrantRefused("expired")
            self.seen[claims.nonce] = claims.exp
        return claims

    def _seen_before_pruning(self, nonce: str, now: float) -> bool:
        # Called under self.lock: an expired entry is evidence of replay for this decision only.
        replayed = nonce in self.seen
        for expired in [n for n, exp in self.seen.items() if exp <= now]:
            del self.seen[expired]
        return replayed

    def _authentic(self, token: object) -> GrantClaims:
        if not isinstance(token, str) or token.count(".") != 2:
            raise GrantRefused("malformed")
        version, body, signature = token.split(".")
        if version != VERSION or not body or not signature:
            raise GrantRefused("malformed")
        try:
            supplied = _unb64(signature)
        except (ValueError, binascii.Error):
            raise GrantRefused("malformed") from None
        # Nothing in the body is parsed before the signature holds.
        if not hmac.compare_digest(supplied, _unb64(_sign(self.key, body))):
            raise GrantRefused("signature")
        try:
            raw: object = json.loads(_unb64(body))
        except (ValueError, binascii.Error, RecursionError):
            raise GrantRefused("malformed") from None
        if not isinstance(raw, dict):
            raise GrantRefused("malformed")
        data = cast(dict[str, Any], raw)
        texts = ("service_id", "tool_name", "args_sha256", "nonce")
        if (data.get("v") != 1 or not all(isinstance(data.get(k), str) and data[k] for k in texts)
                or not all(type(data.get(k)) is int for k in ("iat", "exp"))):
            raise GrantRefused("malformed")
        return GrantClaims(data["service_id"], data["tool_name"], data["args_sha256"], data["iat"], data["exp"],
                           data["nonce"])


def new_key(path: Path) -> None:
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
        stream.write(secrets.token_hex(32))


def load_key(path: Path) -> bytes:
    info = path.stat()
    if info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError(f"grant key {path} must belong to this user and be readable by it alone")
    return _checked_key(path.read_text(encoding="ascii").strip().encode("ascii"))
