import asyncio
import base64
import json

import pytest

from connectors import host
from connectors.guard import Allowlist


def text_part(text, **extra):
    return {"mimeType": "text/plain", "body": {"data": base64.urlsafe_b64encode(text.encode()).decode()}, **extra}


class Mailbox:
    def __init__(self):
        self.calls = []
        self.next_senders = None
        self.full_senders = None
        self.senders = ['"Rail" <ticket@12306.CN>']

    def get(self, path, params):
        self.calls.append((path, params))
        if path == "messages":
            return {"messages": [{"id": "abc"}]}
        senders = self.full_senders if dict(params)["format"] == "full" and self.full_senders is not None else self.senders
        if self.next_senders is not None:
            self.senders, self.next_senders = self.next_senders, None
        headers = [{"name": "From", "value": s} for s in senders]
        headers += [{"name": "Subject", "value": "Trip"}, {"name": "Date", "value": "today"},
                    {"name": "Bcc", "value": "hidden"}]
        return {"id": "abc", "snippet": "private preview", "labelIds": ["INBOX"], "payload": {
            "headers": headers, "mimeType": "multipart/mixed", "parts": [text_part("confirmed"),
            text_part("attachment contents", filename="foo.txt"),
            text_part("unnamed attachment", headers=[{"name": "Content-Disposition", "value": "attachment"}])]}}


@pytest.fixture
def mailbox(short_tmp_path):
    from connectors import gmail

    client = Mailbox()
    receipts = []
    profile = short_tmp_path / "p"
    host.register(profile, short_tmp_path, "host_gmail", service="gmail")
    broker = host.HostBroker(profile, {"gmail": gmail.GmailClient(client.get)},
                             Allowlist(frozenset(["gmail.gmail_search", "gmail.gmail_get"])), audit=receipts.append)

    def call(tool, **args):
        msg = {"grant": (profile / "grant").read_text(), "service": "gmail", "tool": tool, "arguments": args}
        return asyncio.run(broker.answer(json.dumps(msg).encode()))

    return client, receipts, call


def test_only_two_read_tools():
    tools = host.SERVICES["gmail"].tools
    assert set(tools) == {"gmail_search", "gmail_get"}
    assert all(t.read_only for t in tools.values())


def test_search_only_metadata(mailbox):
    client, receipts, call = mailbox
    client.senders = ["private@example.org"]
    result = call("gmail_search", query="trip", max_results=1)
    assert json.loads(result["content"][0]["text"]) == {"messages": [{"id": "abc", "from": "private@example.org",
            "subject": "Trip", "date": "today", "labels": ["INBOX"]}]}
    assert [path for path, _ in client.calls] == ["messages", "messages/abc"]
    assert dict(client.calls[1][1])["format"] == "metadata"
    assert receipts[-1]["outcome"] == "ok"
    assert "private@example.org" not in json.dumps(receipts)


def test_allowed_body_excludes_attachments(mailbox):
    client, receipts, call = mailbox
    result = call("gmail_get", message_id="abc")
    assert json.loads(result["content"][0]["text"])["body"] == "confirmed"
    assert [dict(params)["format"] for _, params in client.calls] == ["metadata", "metadata", "full"]
    assert receipts[-1]["outcome"] == "ok"
    assert "confirmed" not in json.dumps(receipts)


def test_changed_sender_refused_without_requesting_body(mailbox):
    client, receipts, call = mailbox
    client.next_senders = ["private@example.org"]
    result = call("gmail_get", message_id="abc")
    assert result["isError"] and receipts[-1]["outcome"] == "refused"
    assert [(path, dict(params)["format"]) for path, params in client.calls] == [
        ("messages/abc", "metadata"), ("messages/abc", "metadata")]


def test_sender_is_checked_on_retrieved_body(mailbox):
    client, receipts, call = mailbox
    client.full_senders = ["private@example.org"]
    result = call("gmail_get", message_id="abc")
    assert result["isError"] and receipts[-1]["outcome"] == "refused"
    assert "confirmed" not in json.dumps([result, receipts])


@pytest.mark.parametrize("senders", [["private@example.org"], ["12306.cn <x@other.test>"],
                                     ["x@12306.cn.test"], ["x@sub.12306.cn"], [],
                                     ["x@12306.cn", "y@other.test"], ["x@12306.cn, y@other.test"]])
def test_refused_before_reading_body(mailbox, senders):
    client, receipts, call = mailbox
    client.senders = senders
    assert call("gmail_get", message_id="abc")["isError"]
    assert receipts[-1]["outcome"] == "refused"
    assert [dict(params)["format"] for _, params in client.calls] == ["metadata"]


@pytest.mark.parametrize("tool,args", [("gmail_send", {}), ("gmail_get", {"message_id": "../attachments"}),
                                      ("gmail_search", {"query": "test", "max_results": 0}),
                                      ("gmail_get", {"message_id": "abc", "domains": ["example.org"]})])
def test_unlisted_operations_and_parameters(mailbox, tool, args):
    client, receipts, call = mailbox
    assert call(tool, **args)["isError"]
    assert receipts[-1]["outcome"] == "refused"
    assert client.calls == []
