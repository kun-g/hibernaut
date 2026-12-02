# Orca visible terminal launcher & CLI driver inside src/runner/ (W4: one-shot interactive terminal support).
# Strictly zero business/agent_runtime imports; never silently falls back to headless when interactive=True.
from __future__ import annotations

import asyncio
import json
import os
import shlex
import shutil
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
    return (
        "import json, os, subprocess, sys\n"
        "spec = json.loads(open(sys.argv[1], encoding='utf-8').read())\n"
        "env = dict(spec['env'])\n"
        "stdin_path = spec.get('stdin_path')\n"
        "stdin_fp = open(stdin_path, 'rb') if stdin_path else subprocess.DEVNULL\n"
        "out_fp = open(spec['stdout_path'], 'wb')\n"
        "err_fp = open(spec['stderr_path'], 'wb')\n"
        "code = 1\n"
        "err_msg = ''\n"
        "try:\n"
        "    proc = subprocess.Popen(spec['argv'], cwd=spec['cwd'], env=env, stdin=stdin_fp, stdout=out_fp, stderr=err_fp)\n"
        "    code = proc.wait()\n"
        "except OSError as exc:\n"
        "    err_msg = str(exc)\n"
        "finally:\n"
        "    if hasattr(stdin_fp, 'close'): stdin_fp.close()\n"
        "    out_fp.close()\n"
        "    err_fp.close()\n"
        "tmp = spec['exit_path'] + '.tmp'\n"
        "open(tmp, 'w', encoding='utf-8').write(json.dumps({'exit_code': code, 'error': err_msg}))\n"
        "os.replace(tmp, spec['exit_path'])\n"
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
    ) -> None:
        self._runner_id = runner_id
        self._logs_dir = logs_dir
        self._orca: OrcaCommandRunner = orca or SubprocessOrcaRunner()
        self._poll_interval = poll_interval
        self._liveness_interval = liveness_interval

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
        if rc != 0:
            shutil.rmtree(run_dir, ignore_errors=True)
            raise OrcaTerminalError(f"orca terminal create failed ({rc}): {err.strip() or out.strip()}")

        handle = _parse_handle(out)
        if not handle:
            shutil.rmtree(run_dir, ignore_errors=True)
            raise OrcaTerminalError("orca terminal create returned no terminal handle")

        start = time.monotonic()
        last_live_check = start
        status = "succeeded"
        timeout_kind: str | None = None

        try:
            while not exit_path.exists():
                if cancel_event.is_set():
                    status = "interrupted"
                    await self._close_terminal(handle, cwd)
                    break
                now = time.monotonic()
                if now - start >= timeout_seconds:
                    status = "timed_out"
                    timeout_kind = "hard"
                    await self._close_terminal(handle, cwd)
                    break
                if now - last_live_check >= self._liveness_interval:
                    last_live_check = now
                    # A failed `list` is not proof the terminal is gone; only a listing without it is.
                    if await self._is_alive(handle, cwd) is False and not exit_path.exists():
                        status = "failed"
                        await self._close_terminal(handle, cwd)
                        break
                await asyncio.sleep(self._poll_interval)
        except asyncio.CancelledError:
            await self._close_terminal(handle, cwd)
            raise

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
