from __future__ import annotations

import hashlib
import hmac
from typing import Final

from switchboard.config import ConsumerTokenDigests
from switchboard.ports import CredentialBrokerPort

# The consumer_id an /mcp caller acts as; the relay names it in its hello frame instead.
CONSUMER_HEADER: Final = "X-Switchboard-Consumer"


def token_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


# A consumer listed in [auth.<channel>] is checked only against its own hashes: the shared secret no longer
# works as that consumer, and an empty list revokes it. Callers that are not listed, or name no consumer,
# still need the shared SWITCHBOARD_<CHANNEL>_WEBHOOK_SECRET, so it stays valid for them until it is removed.
class ConsumerTokens:
    def __init__(self, channel: str, credentials: CredentialBrokerPort, digests: ConsumerTokenDigests) -> None:
        self._channel = channel
        self._credentials = credentials
        self._digests = dict(digests)

    def verify(self, consumer_id: str | None, token: str) -> bool:
        if not token:
            return False
        if consumer_id is not None and consumer_id in self._digests:
            supplied = token_digest(token)
            # Every hash is compared, so the time taken does not tell which one matched.
            matches = [hmac.compare_digest(expected, supplied) for expected in self._digests[consumer_id]]
            return any(matches)
        shared = self._credentials.get_webhook_secret(self._channel)
        # Fail closed when no secret is configured; compare in constant time.
        return bool(shared) and hmac.compare_digest(token.encode("utf-8"), (shared or "").encode("utf-8"))
