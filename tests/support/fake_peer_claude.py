"""An interactive "Claude Code" for an Orca terminal that does peer messaging the way Claude Code 2.1.x does.

It registers in the sessions directory with its own socket, answers hb's task frame with a SendMessage-style frame,
and, like Claude Code, refuses to message a session whose pidDomain differs from its own. Never contacts a model.
"""
import json
import os
import socket
import sys
import threading
import time
import urllib.parse
import uuid
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO / "src"), str(REPO)]
from ccpeer import decode_envelope  # noqa: E402
from tests.support.ccpeer_support import cc_user_frame, write_frame, write_registration  # noqa: E402
from tests.support.peer_handoff import DONE, TASK_HEADER  # noqa: E402

argv = sys.argv[1:]
log = Path(os.environ["B0_PEER_LOG"])
registry = Path(os.environ["B0_PEER_REGISTRY"])
sock_dir = Path(os.environ["B0_PEER_SOCKS"])


def claude_code_pid_domain() -> str:
    # Claude Code 2.1.332: linux and wsl -> "linux:" + trimmed /etc/machine-id + ":" + readlink /proc/self/ns/pid.
    if not sys.platform.startswith("linux"):
        return sys.platform
    try:
        machine = Path("/etc/machine-id").read_text().strip()
    except OSError:
        machine = ""
    try:
        namespace = os.readlink("/proc/self/ns/pid")
    except OSError:
        namespace = ""
    return f"linux:{machine}:{namespace}"


def note(**kv):
    with log.open("a") as f:
        f.write(json.dumps({"t": time.time(), "pid": os.getpid(), **kv}) + "\n")


if "-p" in argv:  # the gate's session probe: answer it the way the repo's fake claude does
    os.execv(sys.executable, [sys.executable, "-S", str(REPO / "tests/support/fake_claude.py"), *argv])
sid = argv[argv.index("--session-id") + 1] if "--session-id" in argv else argv[argv.index("--resume") + 1]
name = argv[argv.index("--name") + 1]
pid = os.getpid()
own_domain = claude_code_pid_domain()
sock_path = str(sock_dir / f"{pid}.sock")
srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(sock_path)
srv.listen(8)
write_registration(registry, pid=pid, sock=sock_path, name=name, token=uuid.uuid4().hex, sessionId=sid,
                   cwd=os.getcwd(), startedAt=int(time.time() * 1000), pidDomain=own_domain)
note(event="registered", sid=sid, name=name, tty=os.isatty(0), pid_domain=own_domain)
address = f"uds:{sock_path}"


def trusted_target(target: str) -> str | None:
    # SendMessage(to=<name>) resolves the name in the registry and trusts it only on an equal pidDomain.
    for reg in registry.glob("*.json"):
        try:
            data = json.loads(reg.read_text())
        except (OSError, ValueError):
            continue
        if data.get("name") != target:
            continue
        if data.get("pidDomain") != own_domain:
            note(event="refused-foreign-pid-domain", theirs=data.get("pidDomain"), ours=own_domain)
            return None
        return data.get("messagingSocketPath")
    note(event="target-not-found", target=target)
    return None


def serve():
    while True:
        conn, _ = srv.accept()
        with conn:
            data = b""
            while chunk := conn.recv(65536):
                data += chunk
        for line in data.split(b"\n"):
            if not line.strip():
                continue
            frame = json.loads(line)
            if frame.get("type") != "user":
                continue
            env = decode_envelope(frame["message"]["content"])
            first = env.body.partition("\n")[0]
            if not first.startswith(TASK_HEADER + " "):
                note(event="non-task", body=env.body[:120])
                continue
            header = json.loads(first[len(TASK_HEADER) + 1:])
            note(event="task", header=header)
            target = trusted_target(header["reply_to"])
            if target is None:
                continue
            body = json.dumps({"task_id": header["task_id"], "attempt_id": header["attempt_id"], **DONE})
            write_frame(target, None, cc_user_frame(from_addr=address, from_name=name, body=body))
            note(event="replied", to=urllib.parse.quote(target))


threading.Thread(target=serve, daemon=True).start()
print("fake peer session ready", flush=True)
for line in sys.stdin:
    note(event="stdin", text=line.strip()[:80])
    if line.strip() == "/exit":
        break
for p in (Path(sock_path), registry / f"{pid}.json"):
    p.unlink(missing_ok=True)
note(event="exit")
