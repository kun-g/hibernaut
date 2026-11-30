"""Run gh and git as the GitHub App on a host that holds no personal GitHub login (deploy/linux).

`gh ARGS` execs the real gh with an installation token for the repository the command targets; `git-credential get`
answers git's credential protocol for https://github.com/<owner>/<repo>. The tokens come from the GitHub App broker
(switchboard.github_app_broker), which runs as its own user and alone can read the App key: nothing that runs as the
hb user, agents included, ever holds the key. No token is printed except to git over the credential protocol.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from switchboard.github_app_broker import DEFAULT_SOCKET, BrokerError, BrokerRefused, fetch_token, read_env_file

CONFIG_ENV = "HIBERNAUT_GITHUB_APP_CONFIG"
DEFAULT_CONFIG = "~/.config/hibernaut/github-app.env"
# Set while the real gh runs, so a gh that resolves back to this shim stops instead of looping.
_DEPTH_ENV = "HIBERNAUT_GITHUB_APP_SHIM"
_TOKEN_ENV = ("GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN")
_NAME = re.compile(r"[A-Za-z0-9_.-]+")
_API_REPO = re.compile(r"^/?repos/([^/]+)/([^/?#]+)")

Fetch = Callable[[str], str]


class IdentityError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class AppConfig:
    broker: Path = Path(DEFAULT_SOCKET)
    gh: str = "/usr/bin/gh"
    gh_config_dir: Path = Path("~/.cache/hibernaut/github-app/gh-config")


def load_config(environ: Mapping[str, str] | None = None) -> AppConfig:
    env = os.environ if environ is None else environ
    path = Path(os.path.expanduser(env.get(CONFIG_ENV, DEFAULT_CONFIG)))
    try:
        from_file = read_env_file(path)
    except FileNotFoundError:
        from_file = {}
    values = {**from_file, **{k: v for k, v in env.items() if k.startswith("HIBERNAUT_GITHUB_APP_")}}

    def get(key: str, default: str) -> str:
        return values.get(key, "").strip() or default

    return AppConfig(
        broker=Path(get("HIBERNAUT_GITHUB_APP_BROKER", DEFAULT_SOCKET)),
        gh=get("HIBERNAUT_GITHUB_APP_GH", "/usr/bin/gh"),
        gh_config_dir=Path(os.path.expanduser(get("HIBERNAUT_GITHUB_APP_GH_CONFIG",
                                                  "~/.cache/hibernaut/github-app/gh-config"))),
    )


def broker_fetch(config: AppConfig) -> Fetch:
    def fetch(repo: str) -> str:
        try:
            return fetch_token(config.broker, repo)[0]
        except BrokerRefused as exc:
            raise IdentityError(f"the GitHub App broker refused {repo}: {exc}") from None
        except BrokerError as exc:
            raise IdentityError(str(exc)) from None
    return fetch


def repo_name(value: str) -> str | None:
    value = value.strip()
    if value.startswith(("https://", "http://")):
        parsed = urllib.parse.urlsplit(value)
        if parsed.hostname != "github.com":
            return None
        value = parsed.path
    elif value.startswith("git@github.com:"):
        value = value.split(":", 1)[1]
    elif value.startswith("github.com/"):
        value = value[len("github.com/"):]
    elif "://" in value or "@" in value:
        return None
    parts = value.strip("/").split("/")
    if len(parts) < 2:
        return None
    owner, name = parts[0], parts[1].removesuffix(".git")
    if not (_NAME.fullmatch(owner) and _NAME.fullmatch(name)):
        return None
    return f"{owner}/{name}"


def _origin(cwd: Path | None) -> str | None:
    try:
        proc = subprocess.run(["git", "remote", "get-url", "origin"], cwd=cwd, capture_output=True, text=True,
                              timeout=10, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    return repo_name(proc.stdout) if proc.returncode == 0 else None


def target_repo(args: Sequence[str], environ: Mapping[str, str],
                origin: Callable[[], str | None] = lambda: _origin(None)) -> str | None:
    """The repository a gh command acts on, the way gh itself picks it; None when it names none."""
    for i, arg in enumerate(args):
        if arg in ("-R", "--repo") and i + 1 < len(args):
            return repo_name(args[i + 1])
        if arg.startswith("--repo="):
            return repo_name(arg.split("=", 1)[1])
        if arg.startswith("-R") and len(arg) > 2:
            return repo_name(arg[2:])
    if args[:1] == ["api"]:
        for arg in args[1:]:
            path = urllib.parse.urlsplit(arg).path if arg.startswith("https://api.github.com/") else arg
            if m := _API_REPO.match(path):
                return repo_name(f"{m.group(1)}/{m.group(2)}")
    if len(args) > 2 and args[0] == "repo" and args[1] in ("clone", "view", "create") and not args[2].startswith("-"):
        return repo_name(args[2])
    for arg in args:
        if arg.startswith("https://github.com/"):
            return repo_name(arg)
    if environ.get("GH_REPO"):
        return repo_name(environ["GH_REPO"])
    return origin()


def gh_env(config: AppConfig, environ: Mapping[str, str], token: str | None) -> dict[str, str]:
    env = {k: v for k, v in environ.items() if k not in _TOKEN_ENV}
    # A login gh may find in ~/.config/gh never stands in for the App.
    env["GH_CONFIG_DIR"] = str(config.gh_config_dir)
    env[_DEPTH_ENV] = "1"
    if token is not None:
        env["GH_TOKEN"] = token
    return env


def run_gh(args: Sequence[str], environ: Mapping[str, str], fetch: Fetch | None = None) -> int:
    if environ.get(_DEPTH_ENV):
        raise IdentityError("HIBERNAUT_GITHUB_APP_GH points back at this shim; set it to the real gh")
    config = load_config(environ)
    repo = target_repo(args, environ, lambda: _origin(Path.cwd()))
    token = None
    if repo is not None:
        token = (fetch or broker_fetch(config))(repo)
    elif args and args[0] not in ("--version", "version", "help", "--help", "completion"):
        sys.stderr.write("hibernaut gh: no repository in this command (-R, a repos/ path, GH_REPO or the origin "
                         "remote), so it runs without a GitHub identity\n")
    config.gh_config_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.execve(config.gh, [config.gh, *args], gh_env(config, environ, token))
    return 127  # pragma: no cover - execve does not return


def git_credential(action: str, request: str, environ: Mapping[str, str], fetch: Fetch | None = None) -> str:
    if action != "get":
        return ""  # store / erase: tokens live only in the broker
    fields = {k: v for k, sep, v in (line.partition("=") for line in request.splitlines()) if sep}
    if fields.get("protocol") != "https" or fields.get("host") != "github.com":
        return ""
    repo = repo_name(fields.get("path", ""))
    if repo is None:
        # Without credential.useHttpPath git sends no path, and the token is per repository.
        raise IdentityError("git sent no repository path; set credential.https://github.com.useHttpPath true")
    config = load_config(environ)
    try:
        token = fetch_token(config.broker, repo)[0] if fetch is None else fetch(repo)
    except BrokerRefused as exc:
        if exc.code == "outside":
            return ""  # not the App's repository: git asks its next helper, or the user
        raise IdentityError(f"the GitHub App broker refused {repo}: {exc}") from None
    except BrokerError as exc:
        raise IdentityError(str(exc)) from None
    return f"username=x-access-token\npassword={token}\n"


def whoami(repo: str, environ: Mapping[str, str], fetch: Fetch | None = None) -> str:
    config = load_config(environ)
    token = (fetch or broker_fetch(config))(repo)
    return f"OK {repo}: installation token from {config.broker} ({len(token)} characters, not shown)"


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    try:
        if args[:1] == ["gh"]:
            return run_gh(args[1:], os.environ)
        if args[:1] == ["git-credential"] and len(args) == 2:
            sys.stdout.write(git_credential(args[1], sys.stdin.read(), os.environ))
            return 0
        if args[:1] == ["whoami"] and len(args) == 2:
            print(whoami(args[1], os.environ))
            return 0
    except IdentityError as exc:
        sys.stderr.write(f"hibernaut github app: {exc}\n")
        return 1
    sys.stderr.write("usage: python -m agent_runtime.app.github_app_identity "
                     "gh ARGS... | git-credential get|store|erase | whoami OWNER/REPO\n")
    return 2


if __name__ == "__main__":
    sys.exit(main())
