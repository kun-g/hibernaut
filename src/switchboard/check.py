from __future__ import annotations

import os
import socket
from collections.abc import Mapping

from switchboard.config import SwitchboardConfig, is_ipv4_or_host_name
from switchboard.consumer_auth import token_digest
from switchboard.credentials import EnvCredentialBroker, feishu_app_credentials, github_app_credentials

_RELAY_SECRET = "SWITCHBOARD_RELAY_WEBHOOK_SECRET"
_IPV4_WILDCARD = "0.0.0.0"
_CREDENTIAL_PAIRS = (
    ("SWITCHBOARD_GITHUB_APP_ID", "SWITCHBOARD_GITHUB_APP_PRIVATE_KEY"),
    ("SWITCHBOARD_FEISHU_APP_ID", "SWITCHBOARD_FEISHU_APP_SECRET"),
)


# The address bind() would use, without a lookup: names other than localhost stay names.
def _address(host: str) -> str:
    host = host.lower().removesuffix(".")
    if host == "localhost":
        return "127.0.0.1"
    try:
        # Also reads the short forms bind() accepts ("0", "127.1").
        return socket.inet_ntoa(socket.inet_aton(host))
    except OSError:
        return host


def _overlap(first: str, second: str) -> bool:
    addresses = {_address(first), _address(second)}
    return len(addresses) == 1 or _IPV4_WILDCARD in addresses


# What parse_config lets through but --check must not: listeners that cannot be bound, a relay nobody can
# authenticate to, and settings startup silently ignores because the one they depend on is missing.
def config_problems(config: SwitchboardConfig, environ: Mapping[str, str] | None = None) -> list[str]:
    env = os.environ if environ is None else environ
    delivery, outbound, relay = config.delivery, config.outbound, config.relay
    problems: list[str] = []

    def both(first: object, first_name: str, second: object, second_name: str) -> None:
        if bool(first) != bool(second):
            present, missing = (first_name, second_name) if first else (second_name, first_name)
            problems.append(f"{missing} is missing but {present} is set")

    both(
        delivery.dead_letter_alert_channel,
        "delivery.dead_letter_alert_channel",
        delivery.dead_letter_alert_target,
        "delivery.dead_letter_alert_target",
    )
    if outbound.notify_channel and not outbound.notify_target:
        problems.append("outbound.notify_target is missing but outbound.notify_channel is set")
    if relay.listen_host and relay.listen_port is None:
        problems.append("relay.listen_port is missing but relay.listen_host is set")
    listeners = [("http.host", config.http.host)]
    if relay.enabled:
        if relay.listen_host and relay.listen_port is not None:
            listeners.append(("relay.listen_host", relay.listen_host))
        relay_host = relay.listen_host or config.http.host
        if relay.listen_port and relay.listen_port == config.http.port and _overlap(relay_host, config.http.host):
            problems.append(
                f"relay.listen_port {relay.listen_port} on {relay_host} overlaps http.port on {config.http.host}"
            )
        if not env.get(_RELAY_SECRET, "").strip() and not any(config.auth.relay.values()):
            problems.append(
                f"{_RELAY_SECRET} is missing and [auth.relay] has no consumer token, but relay.enabled is true: "
                "every relay agent would be rejected"
            )
    for channel, digests in (("relay", config.auth.relay), ("mcp", config.auth.mcp)):
        shared = env.get(f"SWITCHBOARD_{channel.upper()}_WEBHOOK_SECRET", "")
        for consumer, hashes in digests.items():
            if shared and token_digest(shared) in hashes:
                problems.append(
                    f"auth.{channel}.{consumer!r} is the hash of SWITCHBOARD_{channel.upper()}_WEBHOOK_SECRET: "
                    "whoever holds the shared token could still act as this consumer; give it a token of its own"
                )
    for name, host in listeners:
        # The servers are IPv4 only.
        if not is_ipv4_or_host_name(host):
            problems.append(f"{name} {host!r} is neither an IPv4 address nor a host name")
    for first_name, second_name in _CREDENTIAL_PAIRS:
        both(env.get(first_name, "").strip(), first_name, env.get(second_name, "").strip(), second_name)
    return problems


def config_summary(config: SwitchboardConfig, environ: Mapping[str, str] | None = None) -> list[str]:
    http, routing, relay = config.http, config.routing, config.relay
    rules = sum(
        len(table)
        for table in (routing.github_repos, routing.github_owners, routing.feishu_chats, routing.event_consumers)
    )
    broker = EnvCredentialBroker(environ)
    auth = config.auth
    inbound = [
        name
        for name in ("github", "feishu", "mcp")
        if broker.get_webhook_secret(name) or (name == "mcp" and any(auth.mcp.values()))
    ]
    outbound = [
        name
        for name, app in (("github", github_app_credentials(environ)), ("feishu", feishu_app_credentials(environ)))
        if app is not None or broker.issue_ephemeral(name)
    ]
    channels = [f"inbound {', '.join(inbound) or 'none'}", f"outbound {', '.join(outbound) or 'none'}"]
    if relay.enabled:
        channels.append(f"relay ({relay.transport})")
    listen = f"{http.host}:{http.port}{http.base_path}"
    if relay.enabled and relay.listen_port is not None:
        listen += f", relay {relay.listen_host or http.host}:{relay.listen_port}"
    summary = [
        f"listen: {listen}",
        f"routing rules: {rules} (unmatched_policy={routing.unmatched_policy})",
        f"channels: {'; '.join(channels)}",
    ]
    tables = (("relay", auth.relay), ("mcp", auth.mcp))
    own = [f"{channel} {', '.join(c for c, h in table.items() if h)}" for channel, table in tables if any(table.values())]
    revoked = [f"{channel} {', '.join(c for c, h in table.items() if not h)}" for channel, table in tables if not all(table.values())]
    if own or revoked:
        summary.append(f"consumer tokens: {'; '.join(own) or 'none'}" + (f"; revoked: {'; '.join(revoked)}" if revoked else ""))
    return summary
