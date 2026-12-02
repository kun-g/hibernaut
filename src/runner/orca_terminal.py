# A writable node's interactive Run: the CLI runs in a visible Orca terminal of the Run's worktree, which a person can
# watch and close. A node without Orca, or an Orca that will not open the terminal, refuses the Run: it never falls back
# to a headless subprocess.
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import hashlib
import json
import os
import shlex
import shutil
import sys
import tempfile
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, Protocol, cast

from runner.cli_drivers import CommandSpec, ParsedCLIOutput, TemplateCLIDriver, ToolHookStyle
from runner.protocol import (
    MAX_STDOUT_EXCERPT_BYTES,
    DriverKind,
    ExecutorCapability,
    InteractiveSurfaceKind,
    LogRef,
    RunRequest,
)
from runner.supervisor import SupervisedRunOutput, build_child_env
from runner.tool_gate import ToolGateBinding

_POLL_INTERVAL_S: Final = 0.2
_LIVENESS_INTERVAL_S: Final = 5.0
_ORCA_TIMEOUT_S: Final = 90.0
_STDERR_EXCERPT_CHARS: Final = 32_768
_ORCA_ERRORS: Final = (OSError, TimeoutError, ValueError, RuntimeError)


class OrcaTerminalError(RuntimeError):
    pass


class OrcaCommandRunner(Protocol):
    # `orca <args> --json`: exit code, stdout, stderr.
    async def run(self, args: Sequence[str], *, cwd: Path) -> tuple[int, str, str]: ...


class SubprocessOrcaRunner:
    async def run(self, args: Sequence[str], *, cwd: Path) -> tuple[int, str, str]:
        if shutil.which("orca") is None:
            raise OrcaTerminalError("orca is not installed on this node")
        # The allowlist the CLI gets: the terminal Orca opens is not handed the node's own secrets. A session of its own,
        # so nothing the orca CLI does on its way out reaches the node's process group or the terminal it created.
        proc = await asyncio.create_subprocess_exec(
            "orca", *args, "--json", cwd=str(cwd), env=build_child_env(os.environ), start_new_session=True,
            stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=_ORCA_TIMEOUT_S)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        return proc.returncode or 0, out.decode(errors="replace"), err.decode(errors="replace")


# Runs inside the terminal with the node's interpreter (-I). The CLI gets exactly the node's filtered child environment,
# not the terminal shell's; its output goes to the terminal and to files the node reads back.
_WRAPPER: Final = """\
import json, os, subprocess, sys, threading
spec = json.load(open(sys.argv[1], encoding='utf-8'))
def pump(src, path, dst):
    with open(path, 'wb') as fp:
        for chunk in iter(lambda: src.read1(65536), b''):
            fp.write(chunk)
            fp.flush()
            try:
                dst.write(chunk)
                dst.flush()
            except OSError:
                pass
code, error = 1, ''
try:
    stdin = open(spec['stdin_path'], 'rb') if spec['stdin_path'] else subprocess.DEVNULL
    proc = subprocess.Popen(spec['argv'], cwd=spec['cwd'], env=spec['env'], stdin=stdin,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    pumps = [threading.Thread(target=pump, args=(proc.stdout, spec['stdout_path'], sys.stdout.buffer)),
             threading.Thread(target=pump, args=(proc.stderr, spec['stderr_path'], sys.stderr.buffer))]
    for t in pumps:
        t.start()
    code = proc.wait()
    for t in pumps:
        t.join()
except OSError as exc:
    error = str(exc)
tmp = spec['exit_path'] + '.tmp'
with open(tmp, 'w', encoding='utf-8') as fp:
    json.dump({'exit_code': code, 'error': error}, fp)
os.replace(tmp, spec['exit_path'])
"""


class OrcaTerminalSession:
    def __init__(
        self,
        *,
        runner_id: str,
        logs_dir: Path,
        orca: OrcaCommandRunner | None = None,
        poll_interval: float = _POLL_INTERVAL_S,
        liveness_interval: float = _LIVENESS_INTERVAL_S,
    ) -> None:
        self._runner_id = runner_id
        self._logs_dir = logs_dir
        self._orca: OrcaCommandRunner = orca or SubprocessOrcaRunner()
        self._poll_interval = poll_interval
        self._liveness_interval = liveness_interval

    async def execute(
        self,
        *,
        run_id: str,
        title: str,
        argv: Sequence[str],
        cwd: Path,
        env: Mapping[str, str],
        stdin_text: str | None,
        timeout_seconds: float,
        cancel_event: asyncio.Event,
    ) -> SupervisedRunOutput:
        # mkdtemp makes the directory owner-only: the spec holds the child environment.
        run_dir = Path(tempfile.mkdtemp(prefix=f"hb-orca-{run_id}-"))
        try:
            stdout_path, stderr_path, exit_path = run_dir / "stdout", run_dir / "stderr", run_dir / "exit.json"
            stdin_path: Path | None = None
            if stdin_text is not None:
                stdin_path = run_dir / "stdin"
                stdin_path.write_text(stdin_text, encoding="utf-8")
            wrapper_path, spec_path = run_dir / "wrap.py", run_dir / "spec.json"
            wrapper_path.write_text(_WRAPPER, encoding="utf-8")
            spec_path.write_text(json.dumps({
                "argv": list(argv), "cwd": str(cwd), "env": dict(env),
                "stdin_path": str(stdin_path) if stdin_path else None,
                "stdout_path": str(stdout_path), "stderr_path": str(stderr_path), "exit_path": str(exit_path),
            }), encoding="utf-8")
            # `exec` ends the terminal's shell with the wrapper.
            command = shlex.join(["exec", sys.executable, "-I", str(wrapper_path), str(spec_path)])
            handle = await self._create(cwd, title, command)
            try:
                # A handle Orca no longer lists is no terminal: refuse rather than report a run nobody can see.
                if await self._listed(handle, cwd) is False and not exit_path.exists():
                    raise OrcaTerminalError(f"Orca terminal {handle} is not listed after create")
                status, timeout_kind, note = await self._wait(handle, cwd, exit_path, timeout_seconds, cancel_event)
            finally:
                # Orca keeps the tab of a command that ended; an unfinished one is stopped by closing it.
                await self._close(handle, cwd)
            return self._collect(run_id, stdout_path, stderr_path, exit_path, status, timeout_kind, note)
        finally:
            shutil.rmtree(run_dir, ignore_errors=True)

    async def _call(self, *args: str, cwd: Path) -> dict[str, Any]:
        try:
            rc, out, err = await self._orca.run(args, cwd=cwd)
            if rc != 0:
                raise OrcaTerminalError(f"orca {' '.join(args[:2])} failed ({rc}): {(err or out).strip()[:2000]}")
            reply: object = json.loads(out)
        except OrcaTerminalError:
            raise
        except _ORCA_ERRORS as exc:
            raise OrcaTerminalError(f"orca {' '.join(args[:2])}: {type(exc).__name__} {exc}") from exc
        result = cast(dict[str, Any], reply).get("result") if isinstance(reply, dict) else None
        if not isinstance(result, dict) or not cast(dict[str, Any], reply).get("ok"):
            raise OrcaTerminalError(f"orca {' '.join(args[:2])} returned no result")
        return cast(dict[str, Any], result)

    async def _create(self, cwd: Path, title: str, command: str) -> str:
        create = asyncio.ensure_future(self._call(
            "terminal", "create", "--worktree", f"path:{cwd}", "--title", title, "--command", command, cwd=cwd))
        try:
            created = await asyncio.shield(create)
        except asyncio.CancelledError:
            # The create may still land: close the terminal it opens rather than leak it.
            with contextlib.suppress(OrcaTerminalError):
                late = _handle((await create).get("terminal"))
                if late is not None:
                    await self._close(late, cwd)
            raise
        handle = _handle(created.get("terminal"))
        if handle is None:
            raise OrcaTerminalError("orca terminal create returned no terminal handle")
        return handle

    async def _wait(
        self, handle: str, cwd: Path, exit_path: Path, timeout_seconds: float, cancel_event: asyncio.Event,
    ) -> tuple[str, str | None, str]:
        start = last_check = time.monotonic()
        while not exit_path.exists():
            if cancel_event.is_set():
                return "interrupted", None, ""
            now = time.monotonic()
            if now - start >= timeout_seconds:
                return "timed_out", "hard", ""
            if now - last_check >= self._liveness_interval:
                last_check = now
                # Only a terminal Orca no longer lists has ended; a failed listing says nothing about it.
                listed = await self._listed(handle, cwd)
                if listed is False and not exit_path.exists():
                    return "failed", None, f"Orca terminal {handle} closed before the CLI exited"
            await asyncio.sleep(self._poll_interval)
        return "succeeded", None, ""

    async def _listed(self, handle: str, cwd: Path) -> bool | None:
        try:
            result = await self._call("terminal", "list", "--worktree", f"path:{cwd}", "--limit", "500", cwd=cwd)
        except OrcaTerminalError:
            return None
        terms: object = result.get("terminals")
        if not isinstance(terms, list):
            return None
        return any(_handle(t) == handle for t in cast(list[object], terms))

    async def _close(self, handle: str, cwd: Path) -> None:
        with contextlib.suppress(OrcaTerminalError):
            await self._call("terminal", "close", "--terminal", handle, cwd=cwd)

    def _collect(
        self, run_id: str, stdout_path: Path, stderr_path: Path, exit_path: Path, status: str,
        timeout_kind: str | None, note: str,
    ) -> SupervisedRunOutput:
        stdout = stdout_path.read_bytes() if stdout_path.exists() else b""
        stderr = stderr_path.read_bytes() if stderr_path.exists() else b""
        exit_code: int | None = None
        if exit_path.exists():
            try:
                raw: object = json.loads(exit_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                raw = None
            if isinstance(raw, dict):
                exit_info = cast(dict[str, Any], raw)
                code = exit_info.get("exit_code")
                exit_code = code if isinstance(code, int) and not isinstance(code, bool) else None
                if isinstance(error := exit_info.get("error"), str) and error:
                    note = f"{note}\n{error}".strip()
        if status == "succeeded" and exit_code != 0:
            status = "failed"
        if note:
            stderr += f"\n{note}".encode()
        day_dir = self._logs_dir / datetime.now(UTC).strftime("%Y-%m-%d")
        day_dir.mkdir(parents=True, exist_ok=True)
        log_path = day_dir / f"{run_id}.log"
        combined = stdout + (b"\n--- stderr ---\n" + stderr if stderr else b"")
        log_path.write_bytes(combined)
        return SupervisedRunOutput(
            status=status,
            exit_code=exit_code,
            stdout_excerpt=stdout.decode(errors="replace")[:MAX_STDOUT_EXCERPT_BYTES],
            stderr_excerpt=stderr.decode(errors="replace")[-_STDERR_EXCERPT_CHARS:],
            log_ref=LogRef(
                runner_id=self._runner_id, path=str(log_path), bytes=len(combined),
                sha256=hashlib.sha256(combined).hexdigest(),
            ),
            timeout_kind=timeout_kind,
        )


def _handle(terminal: object) -> str | None:
    if not isinstance(terminal, dict):
        return None
    handle = cast(dict[str, Any], terminal).get("handle")
    return handle if isinstance(handle, str) and handle.strip() else None


@dataclass(frozen=True, slots=True)
class OrcaCLIDriver:
    # A template driver whose Runs the node may open in an Orca terminal; it builds and parses commands the same way.
    base: TemplateCLIDriver

    @property
    def executor_id(self) -> str:
        return self.base.executor_id

    @property
    def driver_kind(self) -> DriverKind:
        return self.base.driver_kind

    @property
    def calls_tools(self) -> bool | None:
        return self.base.calls_tools

    @property
    def tool_hook(self) -> ToolHookStyle | None:
        return self.base.tool_hook

    def capability(self, *, interactive_surface: InteractiveSurfaceKind = "none") -> ExecutorCapability:
        # Everything else, tool_authorization included, is the base driver's: the hub picks nodes by it.
        return dataclasses.replace(self.base.capability(), interactive_surface=interactive_surface)

    def build_command(
        self, req: RunRequest, workdir: Path, *, tool_gate: ToolGateBinding | None = None
    ) -> CommandSpec:
        return self.base.build_command(req, workdir, tool_gate=tool_gate)

    def parse_output(self, stdout: str, stderr: str, exit_code: int | None) -> ParsedCLIOutput:
        return self.base.parse_output(stdout, stderr, exit_code)
