import json
from pathlib import Path

import pytest

from agent_runtime.app.github_app_identity import (
    AppConfig,
    IdentityError,
    TokenCache,
    git_credential,
    gh_env,
    load_config,
    target_repo,
)
from tests.support.github_app_fake import FakeGitHubAPI, make_key, write_key

KEY = make_key()


def no_origin() -> str | None:
    return None


@pytest.mark.parametrize(("args", "env", "repo"), [
    (["pr", "list", "-R", "kun-g/hibernaut"], {}, "kun-g/hibernaut"),
    (["pr", "view", "--repo=https://github.com/kun-g/sure.git"], {}, "kun-g/sure"),
    (["api", "repos/LambdaTheory/team-context/pulls/3"], {}, "LambdaTheory/team-context"),
    (["api", "https://api.github.com/repos/kun-g/hibernaut/actions/runs/9"], {}, "kun-g/hibernaut"),
    (["repo", "clone", "gy9037/fruit-machine-orders", "/tmp/x"], {}, "gy9037/fruit-machine-orders"),
    (["pr", "merge", "https://github.com/kun-g/hibernaut/pull/7", "--squash"], {}, "kun-g/hibernaut"),
    (["pr", "checks", "7"], {"GH_REPO": "kun-g/hibernaut"}, "kun-g/hibernaut"),
])
def test_target_repo_is_the_one_gh_acts_on(args, env, repo) -> None:
    assert target_repo(args, env, no_origin) == repo


def test_target_repo_falls_back_to_the_origin_remote() -> None:
    assert target_repo(["pr", "create", "--fill"], {}, lambda: "kun-g/hibernaut") == "kun-g/hibernaut"
    assert target_repo(["api", "user"], {}, no_origin) is None


@pytest.fixture
def api(tmp_path: Path):
    with FakeGitHubAPI(KEY, installed={"kun-g/hibernaut": 77}) as fake:
        yield fake


def config(tmp_path: Path, api: FakeGitHubAPI, **kw) -> AppConfig:
    key = tmp_path / "app.pem"
    if not key.exists():
        write_key(key, KEY)
    return AppConfig(app_id=api.app_id, key_file=key, owners=("kun-g",), api_url=api.url,
                     cache_dir=tmp_path / "cache", **kw)


def test_mints_a_token_for_the_one_repository_and_reuses_it(tmp_path, api) -> None:
    cfg = config(tmp_path, api)
    first = TokenCache(cfg).token("kun-g/hibernaut")
    again = TokenCache(cfg).token("kun-g/hibernaut")
    assert first == again == api.issued[0]
    posts = [r for r in api.requests if r["method"] == "POST"]
    assert posts == [{"method": "POST", "path": "/app/installations/77/access_tokens",
                      "json": {"repositories": ["hibernaut"]}}]
    cached = tmp_path / "cache" / "kun-g__hibernaut.json"
    assert cached.stat().st_mode & 0o777 == 0o600
    assert (tmp_path / "cache").stat().st_mode & 0o777 == 0o700


def test_a_token_close_to_expiry_is_replaced(tmp_path, api) -> None:
    api.expires_at = "2000-01-01T00:00:00Z"
    cfg = config(tmp_path, api)
    TokenCache(cfg).token("kun-g/hibernaut")
    TokenCache(cfg).token("kun-g/hibernaut")
    assert len(api.issued) == 2


def test_configured_permissions_narrow_the_token(tmp_path, api) -> None:
    cfg = config(tmp_path, api, permissions=(("contents", "write"), ("pull_requests", "write")))
    TokenCache(cfg).token("kun-g/hibernaut")
    post = next(r for r in api.requests if r["method"] == "POST")
    assert post["json"] == {"repositories": ["hibernaut"],
                            "permissions": {"contents": "write", "pull_requests": "write"}}


def test_a_key_file_others_can_read_is_refused(tmp_path, api) -> None:
    cfg = config(tmp_path, api)
    cfg.key_file.chmod(0o644)
    with pytest.raises(IdentityError, match="chmod 0400"):
        TokenCache(cfg).token("kun-g/hibernaut")
    assert api.requests == []


def test_owners_outside_the_list_get_nothing(tmp_path, api) -> None:
    with pytest.raises(IdentityError, match="outside"):
        TokenCache(config(tmp_path, api)).token("someone/else")
    assert api.requests == []


def test_errors_name_the_status_but_never_the_key(tmp_path, api) -> None:
    with pytest.raises(IdentityError) as err:
        TokenCache(config(tmp_path, api)).token("kun-g/not-installed")
    assert "404" in str(err.value)
    assert "PRIVATE KEY" not in str(err.value)


def _env(tmp_path: Path, api: FakeGitHubAPI) -> dict[str, str]:
    key = write_key(tmp_path / "app.pem", KEY) if not (tmp_path / "app.pem").exists() else tmp_path / "app.pem"
    conf = tmp_path / "github-app.env"
    conf.write_text(f"# public ids only\nHIBERNAUT_GITHUB_APP_ID={api.app_id}\nHIBERNAUT_GITHUB_APP_KEY_FILE={key}\n"
                    f"HIBERNAUT_GITHUB_APP_OWNERS=kun-g, LambdaTheory\nHIBERNAUT_GITHUB_APP_API_URL={api.url}\n"
                    f"HIBERNAUT_GITHUB_APP_CACHE={tmp_path / 'cache'}\n")
    return {"HIBERNAUT_GITHUB_APP_CONFIG": str(conf), "HOME": str(tmp_path)}


def test_config_file_and_environment(tmp_path, api) -> None:
    env = _env(tmp_path, api)
    cfg = load_config(env)
    assert cfg.owners == ("kun-g", "lambdatheory")
    assert cfg.gh == "/usr/bin/gh"
    assert load_config({**env, "HIBERNAUT_GITHUB_APP_GH": "/opt/gh"}).gh == "/opt/gh"
    with pytest.raises(IdentityError, match="is not set"):
        load_config({"HIBERNAUT_GITHUB_APP_CONFIG": str(tmp_path / "absent.env")})


def test_git_credential_answers_only_for_github_repositories_in_the_list(tmp_path, api) -> None:
    env = _env(tmp_path, api)
    got = git_credential("get", "protocol=https\nhost=github.com\npath=kun-g/hibernaut.git\n", env)
    assert got == f"username=x-access-token\npassword={api.issued[0]}\n"
    assert git_credential("get", "protocol=https\nhost=gitlab.com\npath=a/b.git\n", env) == ""
    assert git_credential("get", "protocol=https\nhost=github.com\npath=other/b.git\n", env) == ""
    assert git_credential("store", "protocol=https\nhost=github.com\npath=kun-g/hibernaut.git\n", env) == ""
    with pytest.raises(IdentityError, match="useHttpPath"):
        git_credential("get", "protocol=https\nhost=github.com\n", env)


def test_gh_env_drops_inherited_tokens_and_any_stored_login(tmp_path, api) -> None:
    cfg = config(tmp_path, api)
    env = gh_env(cfg, {"PATH": "/bin", "GH_TOKEN": "inherited", "GITHUB_TOKEN": "x"}, "minted")
    assert env["GH_TOKEN"] == "minted"
    assert "GITHUB_TOKEN" not in env
    assert env["GH_CONFIG_DIR"] == str(tmp_path / "cache" / "gh-config")
    assert "GH_TOKEN" not in gh_env(cfg, {"GH_TOKEN": "inherited"}, None)
    assert json.dumps(env)  # plain strings only
