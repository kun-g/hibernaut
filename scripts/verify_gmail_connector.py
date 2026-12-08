"""Local post-registration check. Only the two counts and verdicts leave this process."""
import argparse
import json
from email.utils import parseaddr
from pathlib import Path

from connectors.gmail import BODY_DOMAINS
from connectors.host import private_profile
from connectors.transport import ask, read_secret


def verify(profile: Path, query: str, *, expect_body: bool) -> int:
    try:
        grant = read_secret(private_profile(profile) / "grant")

        def call(tool, arguments):
            return ask(str(profile / "host.sock"), {"service": "gmail", "grant": grant,
                       "tool": tool, "arguments": arguments})

        search = call("gmail_search", {"query": query, "max_results": 10})
        if search.get("isError"):
            return 0
        for message in json.loads(search["content"][0]["text"])["messages"]:
            if set(message) != {"id", "from", "subject", "date", "labels"}:
                return 0
            address = parseaddr(message["from"])[1]
            if "@" not in address or (address.rsplit("@", 1)[1].lower() in BODY_DOMAINS) != expect_body:
                continue
            result = call("gmail_get", {"message_id": message["id"]})
            text = result["content"][0]["text"]
            if result.get("isError"):
                if text != "Gmail sender domain refused":
                    return 0
                if not expect_body:
                    return 1
            elif not expect_body:
                return 0
            elif json.loads(text)["body"].strip():
                return 1
    except (OSError, ValueError, TypeError, LookupError):
        pass
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("profile", type=Path)
    permitted = "{" + " ".join(f"from:{d}" for d in sorted(BODY_DOMAINS)) + "}"
    parser.add_argument("--travel-query", default=permitted + " {subject:行程 subject:订单 subject:订票 subject:confirmation subject:itinerary}")
    args = parser.parse_args()
    allowed = verify(args.profile, args.travel_query, expect_body=True)
    denied = verify(args.profile, " ".join(f"-from:{d}" for d in sorted(BODY_DOMAINS)), expect_body=False)
    print(f"行程类正文 {allowed} 封，{'通过' if allowed else '未验证'}")
    print(f"白名单外拒绝 {denied} 封，{'通过' if denied else '未验证'}")
    return 0 if allowed and denied else 1


if __name__ == "__main__":
    raise SystemExit(main())
