#!/usr/bin/env python3
# Runs inside a visible Orca terminal: applies the billing environment, checks the session the launcher would open
# exactly as a headless run does, then runs the interactive Claude Code as a child in the terminal's foreground and
# exits with it, so the terminal still ends with the agent.
#
# Orca can report a terminal closed without its signal ever reaching it, so the gate supervises: the probe and the
# agent each run in a process group of their own, ended with everything in it on SIGHUP/SIGTERM/SIGINT or when
# Hibernaut removes this terminal's lease file (it does so whenever it closes the terminal), and the probe at its
# deadline. Started as `python -I <this file> <spec.json>`, so it never imports code from the worktree it runs in.
#
# With "once" in the spec it checks a one-off command instead, inside cli_terminal.py: it reports only by its exit code
# and stderr, prints nothing on the command's stdout, and becomes the command, which that wrapper then supervises.
from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Generator
from pathlib import Path
from typing import Any, cast

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from agent_runtime.adapters.executor_cli.claude_code import (
    PROBE_PROMPT,
    ClaudeCodeError,
    ClaudeCodeLauncher,
    ClaudeCodeProfile,
    EnvCheck,
    check_init,
    is_hook_response,
)
from agent_runtime.adapters.executor_cli.cli_terminal import (
    GRACE_SECONDS,
    check_stop,
    end_group,
    exited,
    one_shot_env,
    starting,
    supervised,
)

_POLL_SECONDS = 0.1


class _Released(Exception):
    pass


def _report(path: Path, body: dict[str, Any]) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(body), encoding="utf-8")
    os.replace(tmp, path)


def main(spec_path: str) -> int:
    spec: dict[str, Any] = {}

    def body(running: list[subprocess.Popen[bytes]]) -> int:
        spec.update(json.loads(Path(spec_path).read_text(encoding="utf-8")))
        try:
            return _main(spec, running)
        except _Released:
            print("\n[hibernaut] Hibernaut closed this terminal; ending it.", file=sys.stderr, flush=True)
            return 1

    # Only the probe can be running in a one-off check; cli_terminal.py ends this process after its own grace.
    return supervised(body, grace=lambda: 0 if spec.get("once") else None)


def _main(spec: dict[str, Any], running: list[subprocess.Popen[bytes]]) -> int:
    once = spec.get("once") is True
    lease = Path(spec["lease"])
    env = {k: v for k, v in os.environ.items() if k not in spec["unset"]}
    env.update(spec["set"])
    if once:
        # The wrapper stripped what it inherited; the configured environment must not bring it back.
        env = one_shot_env(env)
    p = spec["profile"]
    # A daemon started before this file was updated writes specs without the env fields.
    profile = ClaudeCodeProfile(
        name=p["name"],
        launcher=ClaudeCodeLauncher(name=p["launcher"], command=p["launcher_command"], env=p.get("launcher_env", {})),
        billing=p["billing"],
        model=p["model"],
        effort=p["effort"],
        env=p.get("env", {}),
        credential_proxy_url=p["credential_proxy_url"],
    )
    # A spec without env_check (written by an older daemon) cannot confirm a configured credential: check_init stops it.
    raw_check = spec.get("env_check")
    check = None if raw_check is None else EnvCheck(keys=tuple(raw_check["keys"]), salt=raw_check["salt"])
    try:
        init, hooks = _probe(spec["probe"], env, spec["probe_timeout"], lease, running)
        check_init(profile, init, check=check, hooks=hooks)
    except ClaudeCodeError as exc:
        if not once:
            _report(Path(spec["status"]), {"ok": False, "error": str(exc)})
        print(f"[hibernaut] {profile.name}: {exc}", file=sys.stderr, flush=True)
        return 1
    if once:
        return _become(spec["exec"], env, lease)
    _report(Path(spec["status"]), {"ok": True})
    if isinstance(spec.get("trust"), str):
        _trust(env, Path(spec["trust"]))
    print(f"[hibernaut] {spec['title']}: starting {p['launcher']} ({p['billing']}, {p['model']}, effort {p['effort']})",
          flush=True)
    return _supervise(spec["exec"], env, lease, running)


def claude_config_file(env: dict[str, str]) -> Path:
    # Where Claude Code keeps per-folder trust, found the way Claude Code and Orca find it.
    home = env.get("HOME") or str(Path.home())
    config_dir = env.get("CLAUDE_CONFIG_DIR")
    nested = Path(config_dir or Path(home, ".claude"), ".config.json")
    if nested.exists():
        return nested
    suffix = "-custom-oauth" if env.get("CLAUDE_CODE_CUSTOM_OAUTH_URL") else ""
    return Path(config_dir or home, f".claude{suffix}.json")


# Claude Code guards its config with proper-lockfile: `mkdir <config>.lock`, a lock whose mtime is older than 10 s is
# stale and may be taken over with `rmdir` (its holder refreshes the mtime every 5 s). Taking the same lock keeps a
# running session's save and this one from overwriting each other; inside it the file is read again, so neither side's
# keys are lost. The lock stays an empty directory (a file in it would make Claude Code's rmdir fail), so this holder
# is known by the directory's inode and an mtime only it sets, renewed every second.
LOCK_STALE_SECONDS = 10.0
LOCK_TIMEOUT_SECONDS = 15.0
LOCK_RENEW_SECONDS = 1.0


class ConfigLockBusy(Exception):
    pass


class ConfigLockLost(Exception):
    pass


class ConfigLock:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._ino = -1
        self._mtime_ns = -1
        self._guard = threading.Lock()
        self._lost = False

    def _stamp(self) -> None:
        # An mtime nobody else writes: now, with this process's own nanoseconds below the millisecond.
        stamp = time.time_ns() // 1_000_000 * 1_000_000 + (os.getpid() * 7919 + threading.get_ident()) % 999_983 + 1
        os.utime(self.path, ns=(stamp, stamp))
        self._mtime_ns = os.stat(self.path).st_mtime_ns

    def acquire(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while True:
            if time.monotonic() >= deadline:
                raise ConfigLockBusy(f"{self.path} not acquired within {timeout:g}s")
            try:
                os.mkdir(self.path)
            except FileExistsError:
                try:
                    stale = time.time() - self.path.stat().st_mtime > LOCK_STALE_SECONDS
                except FileNotFoundError:
                    continue
                if stale:
                    # Taken over as Claude Code does; when the rmdir fails the deadline still ends the wait.
                    with contextlib.suppress(OSError):
                        os.rmdir(self.path)
                time.sleep(0.02)
                continue
            self._ino = os.stat(self.path).st_ino
            self._stamp()
            return

    def owned(self) -> bool:
        with self._guard:
            if self._lost:
                return False
            try:
                st = os.stat(self.path)
            except OSError:
                self._lost = True
                return False
            if st.st_ino != self._ino or st.st_mtime_ns != self._mtime_ns:
                self._lost = True
            return not self._lost

    def renew(self) -> bool:
        with self._guard:
            if self._lost:
                return False
            try:
                st = os.stat(self.path)
                if st.st_ino != self._ino or st.st_mtime_ns != self._mtime_ns:
                    self._lost = True
                    return False
                self._stamp()
            except OSError:
                self._lost = True
                return False
            return True

    def release(self) -> None:
        # Removed only while still this holder's: a lock someone took over after it went stale is theirs.
        if self.owned():
            with contextlib.suppress(OSError):
                os.rmdir(self.path)


@contextlib.contextmanager
def config_lock(config: Path, *, timeout: float = LOCK_TIMEOUT_SECONDS) -> Generator[ConfigLock]:
    lock = ConfigLock(config.with_name(f"{config.name}.lock"))
    lock.acquire(timeout)
    done = threading.Event()

    def keep() -> None:
        while not done.wait(LOCK_RENEW_SECONDS) and lock.renew():
            pass

    renewer = threading.Thread(target=keep, daemon=True)
    renewer.start()
    try:
        yield lock
    finally:
        done.set()
        renewer.join()
        lock.release()


def trust_folder(config: Path, folder: Path, *, timeout: float = LOCK_TIMEOUT_SECONDS) -> str:
    # Marks the folder trusted, as Orca does for the agents it launches itself. Claude Code on Linux asks about every
    # new worktree (a trusted parent does not count), and an unanswered prompt keeps the session from ever registering.
    # Only the canonical path is recorded: a folder reached through a symbolic link is refused.
    key = os.path.abspath(folder)
    if os.path.realpath(key) != key:
        return f"refused ({key} resolves to {os.path.realpath(key)})"
    with config_lock(config, timeout=timeout) as lock:
        try:
            raw: object = json.loads(config.read_text(encoding="utf-8"))
            mode = config.stat().st_mode & 0o777
        except FileNotFoundError:
            raw, mode = {}, 0o600
        if not isinstance(raw, dict):
            return "refused"
        data = cast(dict[str, Any], raw)
        projects: object = data.get("projects", {})
        if not isinstance(projects, dict):
            return "refused"
        entries = cast(dict[str, Any], projects)
        found: object = entries.get(key)
        entry = cast(dict[str, Any], found) if isinstance(found, dict) else {}
        if entry.get("hasTrustDialogAccepted") is True:
            return "unchanged"
        entries[key] = {**entry, "hasTrustDialogAccepted": True}
        data["projects"] = entries
        # Same directory and mode, then one rename: a reader never sees a half-written file.
        tmp = config.with_name(f"{config.name}.hibernaut-{os.getpid()}-{threading.get_ident()}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(json.dumps(data, indent=2) + "\n")
            os.chmod(tmp, mode)
            # A lock lost meanwhile (taken over as stale) means another writer may be in the file: write nothing.
            if not lock.owned():
                raise ConfigLockLost(f"{lock.path} is no longer held by this writer")
            os.replace(tmp, config)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    return "granted"


def _trust(env: dict[str, str], folder: Path, *, timeout: float = LOCK_TIMEOUT_SECONDS) -> None:
    config = claude_config_file(env)
    try:
        result = trust_folder(config, folder, timeout=timeout)
    except (OSError, ValueError, ConfigLockBusy, ConfigLockLost) as exc:
        result = f"failed ({type(exc).__name__}: {exc})"
    if result == "granted":
        print(f"[hibernaut] trust for {folder} in {config}: granted", flush=True)
    elif result != "unchanged":
        # Not fatal: without trust Claude Code shows its prompt and Hibernaut reports that it never registered.
        print(f"[hibernaut] WARNING: trust for {folder} in {config}: {result}", file=sys.stderr, flush=True)


def _probe(argv: list[str], env: dict[str, str], timeout: float, lease: Path,
           running: list[subprocess.Popen[bytes]]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    # Starts the harness headless and stops it at its init message, before any model request matters.
    try:
        with starting():
            proc = subprocess.Popen(argv, env=env, start_new_session=True,
                                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            running.append(proc)
    except OSError as exc:
        raise ClaudeCodeError(f"cannot start launcher ({argv[0]}): {exc.strerror or exc}") from exc
    assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
    try:
        proc.stdin.write(PROBE_PROMPT.encode())
        proc.stdin.close()
    except (BrokenPipeError, ConnectionResetError):
        pass
    initialized = threading.Event()
    found: list[dict[str, Any]] = []
    hooks: list[dict[str, Any]] = []
    errors = bytearray()
    stdout, stderr = proc.stdout, proc.stderr

    def read_init() -> None:
        for line in stdout:
            try:
                parsed: object = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                message = cast(dict[str, Any], parsed)
                if is_hook_response(message):
                    hooks.append(message)
                elif message.get("type") == "system" and message.get("subtype") == "init":
                    found.append(message)
                    initialized.set()
                    return

    def read_errors() -> None:
        while chunk := stderr.read(65536):
            errors.extend(chunk)

    reader = threading.Thread(target=read_init, daemon=True)
    drain = threading.Thread(target=read_errors, daemon=True)
    reader.start()
    drain.start()
    deadline = time.monotonic() + timeout
    while True:
        remaining = max(0.0, deadline - time.monotonic())
        ready = initialized.wait(timeout=min(_POLL_SECONDS, remaining))
        check_stop()
        if not lease.exists():
            raise _Released
        if not ready and exited(proc.pid, 0):
            reader.join(timeout=GRACE_SECONDS)
            break
        if time.monotonic() >= deadline:
            raise ClaudeCodeError(f"no session report within {timeout}s")
        if ready:
            break
    end_group(proc, grace=0)
    running.remove(proc)
    drain.join(timeout=GRACE_SECONDS)
    if not found:
        text = errors.decode("utf-8", errors="replace").strip()
        raise ClaudeCodeError(f"exited ({proc.returncode}) before reporting its session: {text[-2000:]}")
    return found[0], hooks


def _become(argv: list[str], env: dict[str, str], lease: Path) -> int:
    check_stop()
    if not lease.exists():
        raise _Released
    # Python ignores these, and an ignored signal stays ignored in the program that takes this one's place.
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)
    signal.signal(signal.SIGXFSZ, signal.SIG_DFL)
    try:
        os.execvpe(argv[0], argv, env)
    except OSError as exc:
        print(f"[hibernaut] cannot start {argv[0]}: {exc.strerror or exc}", file=sys.stderr, flush=True)
        return 127


def _supervise(argv: list[str], env: dict[str, str], lease: Path, running: list[subprocess.Popen[bytes]]) -> int:
    try:
        with starting():
            proc = subprocess.Popen(argv, env=env, process_group=0)
            running.append(proc)
    except OSError as exc:
        print(f"[hibernaut] cannot start {argv[0]}: {exc.strerror or exc}", file=sys.stderr, flush=True)
        return 127
    if sys.stdin.isatty():
        # The agent's group takes the terminal's foreground, as a shell hands it to a job; it may already have
        # stopped on reading the terminal before that, so it is continued.
        signal.signal(signal.SIGTTOU, signal.SIG_IGN)
        try:
            os.tcsetpgrp(sys.stdin.fileno(), proc.pid)
            os.killpg(proc.pid, signal.SIGCONT)
        except OSError:
            pass
    while not exited(proc.pid, _POLL_SECONDS):
        check_stop()
        if not lease.exists():
            raise _Released
    # Exit with the agent, after ending whatever it left in its group.
    end_group(proc, grace=0)
    running.remove(proc)
    code = proc.returncode
    return code if code >= 0 else 128 - code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
