import os
import pwd
from pathlib import Path

import pytest

from switchboard.github_app_broker import (
    Broker,
    BrokerConfig,
    BrokerError,
    BrokerRefused,
    fetch_token,
    load_config,
    load_key,
    read_env_file,
)
from tests.support.github_app_fake import FakeGitHubAPI, make_key, running_broker, write_key

KEY = make_key()
ME = os.getuid()


@pytest.fixture
def api():
    with FakeGitHubAPI(KEY, installed={"kun-g/hibernaut": 77}) as fake:
        yield fake


def broker(tmp_path: Path, api: FakeGitHubAPI, **kw) -> Broker:
    key_file = tmp_path / "app.pem"
    if not key_file.exists():
        write_key(key_file, KEY)
    config = BrokerConfig(app_id=api.app_id, key_file=key_file, owners=("kun-g",), allowed_uids=(ME,),
                          api_url=api.url, **kw)
    return Broker(config, load_key(key_file))


def test_mints_a_token_for_the_one_repository_and_reuses_it(tmp_path, api) -> None:
    b = broker(tmp_path, api)
    first = b.answer(ME, b'{"repo": "kun-g/hibernaut"}\n')
    again = b.answer(ME, b'{"repo": "Kun-G/Hibernaut"}\n')
    assert first["token"] == again["token"] == api.issued[0]
    posts = [r for r in api.requests if r["method"] == "POST"]
    assert posts == [{"method": "POST", "path": "/app/installations/77/access_tokens",
                      "json": {"repositories": ["hibernaut"]}}]


def test_configured_permissions_narrow_the_token(tmp_path, api) -> None:
    broker(tmp_path, api, permissions=(("contents", "write"), ("pull_requests", "write"))).answer(
        ME, b'{"repo": "kun-g/hibernaut"}')
    post = next(r for r in api.requests if r["method"] == "POST")
    assert post["json"] == {"repositories": ["hibernaut"],
                            "permissions": {"contents": "write", "pull_requests": "write"}}


def test_a_caller_outside_the_allowed_users_gets_nothing(tmp_path, api) -> None:
    assert broker(tmp_path, api).answer(ME + 1, b'{"repo": "kun-g/hibernaut"}')["code"] == "forbidden"
    assert api.requests == []


def test_owners_outside_the_list_and_bad_requests_get_nothing(tmp_path, api) -> None:
    b = broker(tmp_path, api)
    assert b.answer(ME, b'{"repo": "someone/else"}')["code"] == "outside"
    for bad in (b"nonsense", b'{"repo": "kun-g"}', b'{"repo": "kun-g/a/b"}', b"[]"):
        assert b.answer(ME, bad)["code"] == "bad_request"
    assert api.requests == []


def test_errors_name_the_status_but_never_the_key(tmp_path, api) -> None:
    reply = broker(tmp_path, api).answer(ME, b'{"repo": "kun-g/not-installed"}')
    assert reply["code"] == "github" and "404" in reply["error"]
    assert "PRIVATE KEY" not in str(reply)


def test_a_key_others_can_read_or_another_user_owns_is_refused(tmp_path) -> None:
    key_file = write_key(tmp_path / "app.pem", KEY)
    for mode in (0o640, 0o500, 0o700, 0o200, 0o000):
        key_file.chmod(mode)
        with pytest.raises(BrokerError, match="0400 or 0600"):
            load_key(key_file)
    key_file.chmod(0o400)
    assert load_key(key_file)
    key_file.chmod(0o600)
    assert load_key(key_file)
    with pytest.raises(BrokerError, match="must belong to the broker's user"):
        load_key(key_file, owner_uid=ME + 1)


def test_config_file(tmp_path) -> None:
    me = pwd.getpwuid(ME).pw_name
    conf = tmp_path / "broker.env"
    conf.write_text(f"# public ids only\nAPP_ID=12\nKEY_FILE=/etc/k.pem\nOWNERS=kun-g, LambdaTheory\n"
                    f"ALLOWED_USERS={me},4242\nPERMISSIONS=contents:write\nSOCKET=/run/x.sock\n")
    cfg = load_config(read_env_file(conf))
    assert cfg.owners == ("kun-g", "lambdatheory")
    assert cfg.allowed_uids == (ME, 4242)
    assert cfg.permissions == (("contents", "write"),)
    assert str(cfg.socket_path) == "/run/x.sock"
    with pytest.raises(BrokerError, match="ALLOWED_USERS is not set"):
        load_config({"APP_ID": "1", "KEY_FILE": "/k", "OWNERS": "kun-g"})
    with pytest.raises(BrokerError, match="not a user on this host"):
        load_config({"APP_ID": "1", "KEY_FILE": "/k", "OWNERS": "kun-g", "ALLOWED_USERS": "no-such-user-hb"})


def test_socket_round_trip_checks_the_peer_uid(api) -> None:
    with running_broker(api) as sock:
        token, expires_at = fetch_token(sock, "kun-g/hibernaut")
        assert token == api.issued[0] and expires_at > 0
        with pytest.raises(BrokerRefused) as refused:
            fetch_token(sock, "other/repo")
        assert refused.value.code == "outside"
    with running_broker(api, allowed_uids=(ME + 1,)) as sock:
        with pytest.raises(BrokerRefused) as refused:
            fetch_token(sock, "kun-g/hibernaut")
        assert refused.value.code == "forbidden"
    assert len(api.issued) == 1


def test_an_absent_broker_is_a_clear_error(tmp_path) -> None:
    with pytest.raises(BrokerError, match="cannot reach the GitHub App broker"):
        fetch_token(tmp_path / "none.sock", "kun-g/hibernaut")
