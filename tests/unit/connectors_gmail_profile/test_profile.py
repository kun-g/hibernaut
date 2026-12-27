import asyncio
import json
from urllib.parse import parse_qs

import pytest

from connectors import gmail, host
from connectors.__main__ import main
from connectors.transport import ask, read_secret


@pytest.mark.parametrize("scope_allowed", [True, False])
def test_registered_service_uses_only_readonly_oauth(short_tmp_path, monkeypatch, capsys, scope_allowed):
    profile = short_tmp_path / "p"
    main(["register", str(profile), "--service", "gmail"])
    main(["entry", str(profile)])
    assert json.loads(capsys.readouterr().out)["args"][-3:] == ["connect", str(profile), "gmail"]
    assert host.name_for(profile, "gmail") == "host_gmail"
    credentials = {key: "fake-" + key.upper() for key in ("client_id", "client_secret", "refresh_token")}
    if scope_allowed:
        monkeypatch.setenv("GMAIL_AUTHORIZED_USER_JSON", json.dumps(credentials))
    else:
        monkeypatch.delenv("GMAIL_AUTHORIZED_USER_JSON", raising=False)
        for key, value in credentials.items():
            monkeypatch.setenv("GMAIL_" + key.upper(), value)
    destinations = []

    def request(hostname, method, target, headers, body=None):
        destinations.append(hostname)
        if hostname == "oauth2.googleapis.com":
            assert (method, target) == ("POST", "/token")
            assert parse_qs(body) == {"grant_type": ["refresh_token"], "scope": [gmail.SCOPE],
                "client_id": ["fake-CLIENT_ID"], "client_secret": ["fake-CLIENT_SECRET"],
                "refresh_token": ["fake-REFRESH_TOKEN"]}
            return {"access_token": "fake-access", "scope": gmail.SCOPE if scope_allowed else "https://mail.google.com/",
                    "expires_in": 3600}
        assert (hostname, method) == ("gmail.googleapis.com", "GET")
        assert target.startswith("/gmail/v1/users/me/messages?")
        assert parse_qs(target.split("?")[1]) == {"q": ["private query"], "maxResults": ["10"], "fields": ["messages/id"]}
        assert headers == {"Authorization": "Bearer fake-access"}
        return {}

    monkeypatch.setattr(gmail, "_request", request)

    async def search():
        async with host.serving(profile):
            message = {"grant": read_secret(profile / "grant"), "service": "gmail", "tool": "gmail_search",
                       "arguments": {"query": "private query"}}
            return await asyncio.to_thread(ask, str(profile / "host.sock"), message)

    result = asyncio.run(search())
    if scope_allowed:
        assert json.loads(result["content"][0]["text"]) == {"messages": []}
        assert destinations == ["oauth2.googleapis.com", "gmail.googleapis.com"]
    else:
        assert result["isError"]
        assert destinations == ["oauth2.googleapis.com"]
    audit = capsys.readouterr().err
    for private in ("fake-", "private query"):
        assert private not in audit + json.dumps(result) + (profile / "registry.json").read_text()
