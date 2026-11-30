"""Run gh and git as the GitHub App on a host that holds no personal GitHub login (deploy/linux).

`gh ARGS` execs the real gh with an installation token for the repository the command targets; `git-credential get`
answers git's credential protocol for https://github.com/<owner>/<repo>. Each call is its own short process started by
hb, an Orca terminal or an agent: the hb daemon never reads the private key, and no token is ever printed except to git
over the credential protocol.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import stat
import subprocess
import sys
import time
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from switchboard.github_app import GitHubAppError, GitHubAppTokenSource
from switchboard.http_client import HttpClient, UrllibHttpClient
from switchboard.rs256 import RsaKeyError, load_private_key

CONFIG_ENV = "HIBERNAUT_GITHUB_APP_CONFIG"
DEFAULT_CONFIG = "~/.config/hibernaut/github-app.env"
# Set while the real gh runs, so a gh that resolves back to this shim stops instead of looping.
_DEPTH_ENV = "HIBERNAUT_GITHUB_APP_SHIM"
# A cached token is reused only while it has longer than this to live; GitHub issues them for an hour.
_REUSE_MARGIN_SECONDS = 900.0
_TOKEN_ENV = ("GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN")
_NAME = re.compile(r"[A-Za-z0-9_.-]+")
_API_REPO = re.compile(r"^/?repos/([^/]+)/([^/?#]+)")


class IdentityError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class AppConfig:
    app_id: str
    key_file: Path
    owners: tuple[str, ...]
    gh: str = "/usr/bin/gh"
    api_url: str = "https://api.github.com"
    cache_dir: Path = Path("~/.cache/hibernaut/github-app")
    # Empty: every permission the installation grants, narrowed to the one repository.
    permissions: tuple[tuple[str, str], ...] = ()


def _read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return values
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.removeprefix("export ").partition("=")
        if sep:
            values[key.strip()] = value.strip().strip("'\"")
    return values


def load_config(environ: Mapping[str, str] | None = None) -> AppConfig:
    env = os.environ if environ is None else environ
    path = Path(os.path.expanduser(env.get(CONFIG_ENV, DEFAULT_CONFIG)))
    values = {**_read_env_file(path), **{k: v for k, v in env.items() if k.startswith("HIBERNAUT_GITHUB_APP_")}}

    def need(key: str) -> str:
        value = values.get(key, "").strip()
        if not value:
            raise IdentityError(f"{key} is not set (in {path} or the environment)")
        return value

    owners = tuple(o.strip().lower() for o in need("HIBERNAUT_GITHUB_APP_OWNERS").split(",") if o.strip())
    permissions: list[tuple[str, str]] = []
    for item in values.get("HIBERNAUT_GITHUB_APP_PERMISSIONS", "").split(","):
        name, sep, level = item.strip().partition(":")
        if sep and name and level:
            permissions.append((name.strip(), level.strip()))
    return AppConfig(
        app_id=need("HIBERNAUT_GITHUB_APP_ID"),
        key_file=Path(os.path.expanduser(need("HIBERNAUT_GITHUB_APP_KEY_FILE"))),
        owners=owners,
        gh=values.get("HIBERNAUT_GITHUB_APP_GH", "").strip() or "/usr/bin/gh",
        api_url=values.get("HIBERNAUT_GITHUB_APP_API_URL", "").strip() or "https://api.github.com",
        cache_dir=Path(os.path.expanduser(values.get("HIBERNAUT_GITHUB_APP_CACHE", "").strip()
                                          or "~/.cache/hibernaut/github-app")),
        permissions=tuple(permissions),
    )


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


class TokenCache:
    """Installation tokens shared by the short gh/git processes, one 0600 file per repository."""

    def __init__(self, config: AppConfig, *, http: HttpClient | None = None,
                 now: Callable[[], float] = time.time) -> None:
        self._config = config
        self._http = http or UrllibHttpClient(timeout_seconds=20.0)
        self._now = now
        self._dir = config.cache_dir

    def _source(self) -> GitHubAppTokenSource:
        key_file = self._config.key_file
        try:
            mode = key_file.stat().st_mode
        except OSError as exc:
            raise IdentityError(f"cannot read the App private key file {key_file}: {exc.strerror}") from None
        if mode & (stat.S_IRWXG | stat.S_IRWXO):
            raise IdentityError(f"{key_file} must be readable by its owner only (chmod 0400)")
        try:
            key = load_private_key(key_file.read_text(encoding="utf-8"))
        except (OSError, RsaKeyError) as exc:
            # The key never appears in diagnostics, only why it could not be used.
            raise IdentityError(f"the App private key in {key_file} is unusable ({type(exc).__name__})") from None
        return GitHubAppTokenSource(
            self._http, app_id=self._config.app_id, key=key, allowed_owners=self._config.owners,
            api_base=self._config.api_url, now=self._now,
            permissions=dict(self._config.permissions) or None, user_agent="hibernaut-github-app",
        )

    def token(self, repo: str) -> str:
        owner = repo.split("/", 1)[0].lower()
        if owner not in self._config.owners:
            raise IdentityError(f"{repo} is outside HIBERNAUT_GITHUB_APP_OWNERS ({', '.join(self._config.owners)})")
        self._dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self._dir, 0o700)
        path = self._dir / (repo.lower().replace("/", "__") + ".json")
        with open(self._dir / ".lock", "a", encoding="utf-8") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            cached = self._read(path)
            if cached is not None:
                return cached
            try:
                token, expires_at = self._source().token_with_expiry(repo)
            except GitHubAppError as exc:
                raise IdentityError(str(exc)) from None
            fd = os.open(path.with_suffix(".tmp"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump({"token": token, "expires_at": expires_at}, f)
            os.replace(path.with_suffix(".tmp"), path)
            return token

    def _read(self, path: Path) -> str | None:
        try:
            data = cast(dict[str, Any], json.loads(path.read_text(encoding="utf-8")))
        except (OSError, ValueError):
            return None
        token, expires_at = data.get("token"), data.get("expires_at")
        if not isinstance(token, str) or not isinstance(expires_at, (int, float)):
            return None
        return token if expires_at - self._now() > _REUSE_MARGIN_SECONDS else None


def gh_env(config: AppConfig, environ: Mapping[str, str], token: str | None) -> dict[str, str]:
    env = {k: v for k, v in environ.items() if k not in _TOKEN_ENV}
    # A login gh may find in ~/.config/gh never stands in for the App.
    env["GH_CONFIG_DIR"] = str(config.cache_dir / "gh-config")
    env[_DEPTH_ENV] = "1"
    if token is not None:
        env["GH_TOKEN"] = token
    return env


def run_gh(args: Sequence[str], environ: Mapping[str, str], cache: TokenCache | None = None) -> int:
    if environ.get(_DEPTH_ENV):
        raise IdentityError("HIBERNAUT_GITHUB_APP_GH points back at this shim; set it to the real gh")
    config = load_config(environ)
    repo = target_repo(args, environ, lambda: _origin(Path.cwd()))
    token = None
    if repo is not None:
        token = (cache or TokenCache(config)).token(repo)
    elif args and args[0] not in ("--version", "version", "help", "--help", "completion"):
        sys.stderr.write("hibernaut gh: no repository in this command (-R, a repos/ path, GH_REPO or the origin "
                         "remote), so it runs without a GitHub identity\n")
    (config.cache_dir / "gh-config").mkdir(mode=0o700, parents=True, exist_ok=True)
    os.execve(config.gh, [config.gh, *args], gh_env(config, environ, token))
    return 127  # pragma: no cover - execve does not return


def git_credential(action: str, request: str, environ: Mapping[str, str], cache: TokenCache | None = None) -> str:
    if action != "get":
        return ""  # store / erase: tokens live only in this helper's cache
    fields = {k: v for k, sep, v in (line.partition("=") for line in request.splitlines()) if sep}
    if fields.get("protocol") != "https" or fields.get("host") != "github.com":
        return ""
    repo = repo_name(fields.get("path", ""))
    if repo is None:
        # Without credential.useHttpPath git sends no path, and the token is per repository.
        raise IdentityError("git sent no repository path; set credential.https://github.com.useHttpPath true")
    config = load_config(environ)
    if repo.split("/", 1)[0].lower() not in config.owners:
        return ""
    token = (cache or TokenCache(config)).token(repo)
    return f"username=x-access-token\npassword={token}\n"


def whoami(repo: str, environ: Mapping[str, str], cache: TokenCache | None = None) -> str:
    config = load_config(environ)
    token = (cache or TokenCache(config)).token(repo)
    return f"OK {repo}: installation token issued for app {config.app_id} ({len(token)} characters, not shown)"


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
