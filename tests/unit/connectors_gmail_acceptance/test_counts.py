import json
import sys

import pytest

from scripts import verify_gmail_connector as check


@pytest.mark.parametrize("denial,expected", [("Gmail sender domain refused", 0), ("Unavailable", 1)])
def test_local_verdict_only_emits_counts_and_results(tmp_path, monkeypatch, capsys, denial, expected):
    profile = tmp_path / "profile"
    profile.mkdir(mode=0o700)
    (profile / "grant").write_text("fake grant")
    (profile / "grant").chmod(0o600)

    def ask(path, request):
        args = request["arguments"]
        if request["tool"] == "gmail_search":
            outside = args["query"].startswith("-from:")
            message = {"id": "outside" if outside else "trip", "from": "a@private.example" if outside else "a@12306.cn",
                       "subject": "private subject", "date": "private date", "labels": []}
            text = json.dumps({"messages": [message]})
        elif args["message_id"] == "outside":
            return {"isError": True, "content": [{"type": "text", "text": denial}]}
        else:
            text = json.dumps({"body": "private body"})
        return {"content": [{"type": "text", "text": text}]}

    monkeypatch.setattr(check, "ask", ask)
    monkeypatch.setattr(sys, "argv", ["verify_gmail_connector.py", str(profile)])
    assert check.main() == expected
    captured = capsys.readouterr()
    assert captured.out.splitlines() == ["行程类正文 1 封，通过", "白名单外拒绝 0 封，未验证" if expected else "白名单外拒绝 1 封，通过"]
    assert captured.err == ""
