import json
from pathlib import Path

import pytest

from agent_runtime.app.github_app_identity import AppConfig, IdentityError, git_credential, gh_env, load_config, target_repo
from switchboard.github_app_broker import BrokerRefused
from tests.support.github_app_fake import FakeGitHubAPI, make_key, running_broker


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


def test_config_holds_no_secret_and_has_defaults(tmp_path) -> None:
    conf = tmp_path / "github-app.env"
    conf.write_text("# no secret here\nHIBERNAUT_GITHUB_APP_BROKER=/run/b.sock\n")
    cfg = load_config({"HIBERNAUT_GITHUB_APP_CONFIG": str(conf)})
    assert cfg.broker == Path("/run/b.sock") and cfg.gh == "/usr/bin/gh"
    assert load_config({"HIBERNAUT_GITHUB_APP_CONFIG": str(conf), "HIBERNAUT_GITHUB_APP_GH": "/opt/gh"}).gh == "/opt/gh"
    absent = load_config({"HIBERNAUT_GITHUB_APP_CONFIG": str(tmp_path / "absent.env")})
    assert absent.broker == Path("/run/hibernaut-github-app/broker.sock")


def fetch_for(owners: tuple[str, ...]):
    def fetch(repo: str) -> str:
        if repo.split("/")[0].lower() not in owners:
            raise BrokerRefused(f"{repo} is outside", "outside")
        return "minted-" + repo
    return fetch


def test_git_credential_answers_only_for_the_apps_github_repositories(tmp_path) -> None:
    env = {"HIBERNAUT_GITHUB_APP_CONFIG": str(tmp_path / "absent.env")}
    fetch = fetch_for(("kun-g",))
    got = git_credential("get", "protocol=https\nhost=github.com\npath=kun-g/hibernaut.git\n", env, fetch)
    assert got == "username=x-access-token\npassword=minted-kun-g/hibernaut\n"
    assert git_credential("get", "protocol=https\nhost=gitlab.com\npath=a/b.git\n", env, fetch) == ""
    assert git_credential("get", "protocol=https\nhost=github.com\npath=other/b.git\n", env, fetch) == ""
    assert git_credential("store", "protocol=https\nhost=github.com\npath=kun-g/hibernaut.git\n", env, fetch) == ""
    with pytest.raises(IdentityError, match="useHttpPath"):
        git_credential("get", "protocol=https\nhost=github.com\n", env, fetch)


def test_git_credential_through_the_broker_socket() -> None:
    with FakeGitHubAPI(make_key(), installed={"kun-g/hibernaut": 77}) as api, running_broker(api) as sock:
        env = {"HIBERNAUT_GITHUB_APP_CONFIG": "/nonexistent", "HIBERNAUT_GITHUB_APP_BROKER": str(sock)}
        got = git_credential("get", "protocol=https\nhost=github.com\npath=kun-g/hibernaut.git\n", env)
        assert got == f"username=x-access-token\npassword={api.issued[0]}\n"
        assert git_credential("get", "protocol=https\nhost=github.com\npath=someone/x.git\n", env) == ""


def test_gh_env_drops_inherited_tokens_and_any_stored_login(tmp_path) -> None:
    cfg = AppConfig(gh_config_dir=tmp_path / "gh-config")
    env = gh_env(cfg, {"PATH": "/bin", "GH_TOKEN": "inherited", "GITHUB_TOKEN": "x"}, "minted")
    assert env["GH_TOKEN"] == "minted"
    assert "GITHUB_TOKEN" not in env
    assert env["GH_CONFIG_DIR"] == str(tmp_path / "gh-config")
    assert "GH_TOKEN" not in gh_env(cfg, {"GH_TOKEN": "inherited"}, None)
    assert json.dumps(env)  # plain strings only
