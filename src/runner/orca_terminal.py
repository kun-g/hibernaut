# Orca visible terminal launcher & CLI driver inside src/runner/ (W4: one-shot interactive terminal support).
# Strictly zero business/agent_runtime imports; never silently falls back to headless when interactive=True.
from __future__ import annotations

import asyncio
import json
import os
import shlex
import shutil
import signal
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final, Protocol, cast

from runner.cli_drivers import (
    CommandSpec,
    ParsedCLIOutput,
    TemplateCLIDriver,
    ToolHookStyle,
)
from runner.protocol import (
    DriverKind,
    ExecutorCapability,
    InteractiveSurfaceKind,
    LogRef,
    MAX_STDOUT_EXCERPT_BYTES,
    RunRequest,
)
from runner.supervisor import ChildEnvError, SupervisedRunOutput, build_child_env
from runner.tool_gate import ToolGateBinding

_POLL_INTERVAL_S: Final = 0.2
_LIVENESS_INTERVAL_S: Final = 5.0
# Every `orca` call is bounded, so a stuck Orca cannot hold the Run past its hard timeout.
_ORCA_CALL_TIMEOUT_S: Final = 90.0
# How long the wrapper gets to end the CLI's process group (it allows SIGTERM 5 s) before the Runner kills it.
_STOP_GRACE_S: Final = 10.0
_GROUP_GONE_WAIT_S: Final = 5.0


class OrcaTerminalError(RuntimeError):
    pass


class OrcaCommandRunner(Protocol):
    async def run(self, args: Sequence[str], *, cwd: Path) -> tuple[int, str, str]: ...


class SubprocessOrcaRunner:
    async def run(self, args: Sequence[str], *, cwd: Path) -> tuple[int, str, str]:
        # The same allowlisted environment as the worktree commands (docs/runner.md §6): no ORCA_* or credentials.
        try:
            env = build_child_env(os.environ)
        except ChildEnvError as exc:
            raise OrcaTerminalError(str(exc)) from exc
        proc = await asyncio.create_subprocess_exec(
            "orca",
            *args,
            cwd=str(cwd),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=_ORCA_CALL_TIMEOUT_S)
        except TimeoutError:
            return (124, "", f"orca {' '.join(args[:2])} did not answer in {_ORCA_CALL_TIMEOUT_S:.0f}s")
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        return (
            proc.returncode if proc.returncode is not None else 1,
            out.decode("utf-8", errors="replace"),
            err.decode("utf-8", errors="replace"),
        )


def _wrapper_script() -> str:
    # Runs the CLI in its own process group and always ends that whole group before it writes exit.json: when the
    # CLI exits, when asked to stop (stop file, or the run directory removed), or on SIGTERM / SIGHUP / SIGINT. It
    # writes the group id first, so the Runner can end the group itself if this wrapper is killed outright.
    return (
        "import json, os, signal, subprocess, sys, time\n"
        "spec = json.loads(open(sys.argv[1], encoding='utf-8').read())\n"
        "run_dir = os.path.dirname(spec['exit_path'])\n"
        "stop_path = os.path.join(run_dir, 'stop')\n"
        "proc = None\n"
        "def end_group():\n"
        "    if proc is None: return\n"
        "    try: os.killpg(proc.pid, signal.SIGTERM)\n"
        "    except OSError: pass\n"
        "    deadline = time.monotonic() + 5\n"
        "    while proc.poll() is None and time.monotonic() < deadline: time.sleep(0.1)\n"
        "    try: os.killpg(proc.pid, signal.SIGKILL)\n"
        "    except OSError: pass\n"
        "    proc.wait()\n"
        "def on_signal(signum, frame):\n"
        "    raise SystemExit(128 + signum)\n"
        "for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT): signal.signal(sig, on_signal)\n"
        "code = 1\n"
        "err_msg = ''\n"
        "try:\n"
        "    stdin_path = spec.get('stdin_path')\n"
        "    stdin_fp = open(stdin_path, 'rb') if stdin_path else subprocess.DEVNULL\n"
        "    out_fp = open(spec['stdout_path'], 'wb')\n"
        "    err_fp = open(spec['stderr_path'], 'wb')\n"
        "    if not os.path.exists(stop_path):\n"
        "        proc = subprocess.Popen(spec['argv'], cwd=spec['cwd'], env=dict(spec['env']), stdin=stdin_fp,\n"
        "                                stdout=out_fp, stderr=err_fp, start_new_session=True)\n"
        "        tmp = os.path.join(run_dir, 'pgid.tmp')\n"
        "        open(tmp, 'w', encoding='utf-8').write(str(proc.pid))\n"
        "        os.replace(tmp, os.path.join(run_dir, 'pgid'))\n"
        "        while True:\n"
        "            try:\n"
        "                code = proc.wait(timeout=0.5)\n"
        "                break\n"
        "            except subprocess.TimeoutExpired:\n"
        "                if os.path.exists(stop_path) or not os.path.isdir(run_dir):\n"
        "                    err_msg = 'stopped by the runner'\n"
        "                    break\n"
        "except OSError as exc:\n"
        "    err_msg = str(exc)\n"
        "except SystemExit as exc:\n"
        "    err_msg = f'wrapper ended by signal (exit {exc.code})'\n"
        "finally:\n"
        "    end_group()\n"
        "    if proc is not None and proc.returncode is not None and not err_msg: code = proc.returncode\n"
        "    try:\n"
        "        tmp = spec['exit_path'] + '.tmp'\n"
        "        open(tmp, 'w', encoding='utf-8').write(json.dumps({'exit_code': code, 'error': err_msg}))\n"
        "        os.replace(tmp, spec['exit_path'])\n"
        "    except OSError:\n"
        "        pass\n"
    )


class OrcaTerminalSession:
    def __init__(
        self,
        *,
        runner_id: str,
        logs_dir: Path,
        orca: OrcaCommandRunner | None = None,
        poll_interval: float = _POLL_INTERVAL_S,
        liveness_interval: float = _LIVENESS_INTERVAL_S,
        stop_grace: float = _STOP_GRACE_S,
    ) -> None:
        self._runner_id = runner_id
        self._logs_dir = logs_dir
        self._orca: OrcaCommandRunner = orca or SubprocessOrcaRunner()
        self._poll_interval = poll_interval
        self._liveness_interval = liveness_interval
        self._stop_grace = stop_grace

    def available(self) -> bool:
        return not isinstance(self._orca, SubprocessOrcaRunner) or shutil.which("orca") is not None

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
        on_stdout_line: Callable[[str], None] | None = None,
    ) -> SupervisedRunOutput:
        if not self.available():
            raise OrcaTerminalError("orca binary is not installed on this node")

        run_dir = Path(tempfile.mkdtemp(prefix=f"hb-orca-{run_id}-"))
        os.chmod(run_dir, 0o700)
        stdout_path = run_dir / "stdout.log"
        stderr_path = run_dir / "stderr.log"
        exit_path = run_dir / "exit.json"
        wrapper_path = run_dir / "wrap.py"
        spec_path = run_dir / "spec.json"
        stdin_path: Path | None = None
        if stdin_text is not None:
            stdin_path = run_dir / "stdin.txt"
            stdin_path.write_text(stdin_text, encoding="utf-8")

        wrapper_path.write_text(_wrapper_script(), encoding="utf-8")
        spec_path.write_text(
            json.dumps(
                {
                    "argv": list(argv),
                    "cwd": str(cwd),
                    "env": dict(env),
                    "stdin_path": str(stdin_path) if stdin_path else None,
                    "stdout_path": str(stdout_path),
                    "stderr_path": str(stderr_path),
                    "exit_path": str(exit_path),
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        cmd_str = f"exec python3 -I {shlex.quote(str(wrapper_path))} {shlex.quote(str(spec_path))}"
        rc, out, err = await self._orca.run(
            ("terminal", "create", "--worktree", f"path:{cwd}", "--title", title, "--command", cmd_str, "--json"),
            cwd=cwd,
        )
        handle = _parse_handle(out) if rc == 0 else None
        if not handle:
            # create may have timed out after the terminal already started the wrapper.
            await self._stop_cli(run_dir, exit_path)
            shutil.rmtree(run_dir, ignore_errors=True)
            if rc != 0:
                raise OrcaTerminalError(f"orca terminal create failed ({rc}): {err.strip() or out.strip()}")
            raise OrcaTerminalError("orca terminal create returned no terminal handle")

        start = time.monotonic()
        last_live_check = start
        status = "succeeded"
        timeout_kind: str | None = None

        try:
            while not exit_path.exists():
                if cancel_event.is_set():
                    status = "interrupted"
                    break
                now = time.monotonic()
                if now - start >= timeout_seconds:
                    status = "timed_out"
                    timeout_kind = "hard"
                    break
                if now - last_live_check >= self._liveness_interval:
                    last_live_check = now
                    # A failed `list` is not proof the terminal is gone; only a listing without it is.
                    if await self._is_alive(handle, cwd) is False and not exit_path.exists():
                        status = "failed"
                        break
                await asyncio.sleep(self._poll_interval)
        except asyncio.CancelledError:
            await self._stop_cli(run_dir, exit_path)
            await self._close_terminal(handle, cwd)
            shutil.rmtree(run_dir, ignore_errors=True)
            raise
        if status != "succeeded":
            # The workspace stays held by the caller until this returns, so the CLI's group must be gone first.
            await self._stop_cli(run_dir, exit_path)
            await self._close_terminal(handle, cwd)

        stdout_bytes = stdout_path.read_bytes() if stdout_path.exists() else b""
        if on_stdout_line is not None:
            # Like the supervisor's line callback: the caller keeps the final `type=result` line past the excerpt.
            for line in stdout_bytes.decode("utf-8", errors="replace").splitlines():
                on_stdout_line(line)
        stderr_bytes = stderr_path.read_bytes() if stderr_path.exists() else b""
        exit_code: int | None = None
        if exit_path.exists():
            try:
                raw_exit = cast(dict[str, Any], json.loads(exit_path.read_text(encoding="utf-8")))
                ec = raw_exit.get("exit_code")
                if isinstance(ec, int):
                    exit_code = ec
                if raw_exit.get("error"):
                    stderr_bytes += f"\n{raw_exit['error']}".encode()
            except (OSError, ValueError):
                pass
        if status == "succeeded" and exit_code not in (0, None):
            status = "failed"

        self._logs_dir.mkdir(parents=True, exist_ok=True)
        final_log = self._logs_dir / f"{run_id}.orca.log"
        combined = stdout_bytes + (b"\n--- stderr ---\n" + stderr_bytes if stderr_bytes else b"")
        final_log.write_bytes(combined)
        shutil.rmtree(run_dir, ignore_errors=True)

        return SupervisedRunOutput(
            status=status,
            exit_code=exit_code,
            stdout_excerpt=stdout_bytes.decode("utf-8", errors="replace")[:MAX_STDOUT_EXCERPT_BYTES],
            stderr_excerpt=stderr_bytes.decode("utf-8", errors="replace")[:32_768],
            log_ref=LogRef(
                runner_id=self._runner_id,
                path=str(final_log),
                bytes=len(combined),
            ),
            timeout_kind=timeout_kind,
        )

    async def _stop_cli(self, run_dir: Path, exit_path: Path) -> None:
        # Ask the wrapper to end the CLI's process group; if it does not report back in time (killed, never started
        # the CLI), end the group named in its pgid file here and wait until no member is left.
        try:
            (run_dir / "stop").touch()
        except OSError:
            pass
        deadline = time.monotonic() + self._stop_grace
        while not exit_path.exists() and time.monotonic() < deadline:
            if not (run_dir / "pgid").exists() and not (run_dir / "pgid.tmp").exists() and self._wrapper_never_ran(run_dir):
                break
            await asyncio.sleep(self._poll_interval)
        if exit_path.exists():
            return
        try:
            pgid = int((run_dir / "pgid").read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return
        await asyncio.to_thread(_kill_group, pgid, _GROUP_GONE_WAIT_S)

    def _wrapper_never_ran(self, run_dir: Path) -> bool:
        # No output files means the wrapper has not opened them; with the stop file in place it will not start the CLI.
        return not (run_dir / "stdout.log").exists()

    async def _is_alive(self, handle: str, cwd: Path) -> bool | None:
        # None: Orca did not answer, so whether the terminal is alive is unknown.
        rc, out, _ = await self._orca.run(
            ("terminal", "list", "--worktree", f"path:{cwd}", "--limit", "500", "--json"), cwd=cwd
        )
        if rc != 0:
            return None
        try:
            parsed: object = json.loads(out)
        except ValueError:
            return None
        result = cast(dict[str, Any], parsed).get("result") if isinstance(parsed, dict) else None
        terminals = cast(dict[str, Any], result).get("terminals") if isinstance(result, dict) else None
        if not isinstance(terminals, list):
            return None
        return any(
            isinstance(t, dict) and cast(dict[str, Any], t).get("handle") == handle
            for t in cast(list[object], terminals)
        )

    async def _close_terminal(self, handle: str, cwd: Path) -> None:
        try:
            await self._orca.run(("terminal", "close", "--terminal", handle, "--json"), cwd=cwd)
        except OrcaTerminalError:
            pass


def _kill_group(pgid: int, wait_seconds: float) -> None:
    try:
        os.killpg(pgid, signal.SIGKILL)
    except OSError:
        return
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        try:
            os.killpg(pgid, 0)
        except OSError:
            return
        time.sleep(0.05)


def _parse_handle(raw: str) -> str | None:
    try:
        parsed: object = json.loads(raw)
    except ValueError:
        return None
    # `orca terminal create --json` answers {"ok": true, "result": {"terminal": {"handle": ...}}}; the top-level
    # "id" is the request id, not a terminal.
    node: object = parsed
    for key in ("result", "terminal"):
        if not isinstance(node, dict):
            return None
        node = cast(dict[str, Any], node).get(key)
    if isinstance(node, dict):
        val = cast(dict[str, Any], node).get("handle")
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def _empty_env() -> dict[str, str]:
    return {}


@dataclass(frozen=True, slots=True)
class OrcaCLIDriver:
    base: TemplateCLIDriver
    interactive_surface: InteractiveSurfaceKind = "orca"
    extra_env: dict[str, str] = field(default_factory=_empty_env)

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
        surface: InteractiveSurfaceKind = "orca" if interactive_surface == "orca" and self.interactive_surface == "orca" else "none"
        return ExecutorCapability(
            executor_id=self.base.executor_id,
            driver=self.base.driver_kind,
            supports_resume=bool(self.base.resume_args),
            supports_stream_json=self.base.supports_stream_json,
            interactive_surface=surface,
        )

    def build_command(
        self, req: RunRequest, workdir: Path, *, tool_gate: ToolGateBinding | None = None
    ) -> CommandSpec:
        spec = self.base.build_command(req, workdir, tool_gate=tool_gate)
        if not self.extra_env:
            return spec
        merged = dict(spec.env)
        merged.update(self.extra_env)
        return CommandSpec(
            argv=spec.argv,
            stdin_text=spec.stdin_text,
            env=merged,
            idle_timeout_seconds=spec.idle_timeout_seconds,
        )

    def parse_output(self, stdout: str, stderr: str, exit_code: int | None) -> ParsedCLIOutput:
        return self.base.parse_output(stdout, stderr, exit_code)
