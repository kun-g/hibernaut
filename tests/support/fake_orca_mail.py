"""Test double for the orca CLI's mail: terminals, sends to bots and mailboxes live in one JSON file.

Behaves as the real CLI did when tried by hand (2026-12-08): a send needs a live terminal handle as --from to get an
answer back, a bot's reply lands in that terminal's mailbox, and `inbox` lists the newest message first.
"""
import contextlib
import fcntl
import json
import os
import sys
from pathlib import Path


@contextlib.contextmanager
def locked(state_file):
    with open(f"{state_file}.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def opt(args, name, default=None):
    return args[args.index(name) + 1] if name in args else default


def main(argv):
    state_file = Path(os.environ["FAKE_ORCA_STATE"])
    state = json.loads(state_file.read_text()) if state_file.exists() else {}
    state.setdefault("calls", []).append(argv)
    terminals = state.setdefault("terminals", {})
    messages = state.setdefault("messages", [])
    bots = os.environ.get("FAKE_ORCA_BOTS", "").split(",")

    def done(result):
        state_file.write_text(json.dumps(state, ensure_ascii=False, indent=1))
        print(json.dumps({"ok": True, "result": result}, ensure_ascii=False))
        return 0

    def fail(code, message):
        state_file.write_text(json.dumps(state, ensure_ascii=False, indent=1))
        print(json.dumps({"ok": False, "error": {"code": code, "message": message}}))
        print(f"error: {code}: {message}", file=sys.stderr)
        return 1

    command = argv[:2]
    if command == ["terminal", "create"]:
        handle = f"term_{len(terminals) + 1}"
        terminals[handle] = {"title": opt(argv, "--title"), "worktree": opt(argv, "--worktree"), "open": True}
        return done({"terminal": {"handle": handle}})
    if command == ["terminal", "close"]:
        terminals[opt(argv, "--terminal")]["open"] = False
        return done({"closed": True})
    if command == ["orchestration", "send"]:
        to = opt(argv, "--to", "")
        if not to.startswith("bot:") or to[4:] not in bots:
            return fail("bot_not_found", f"no bot {to}")
        message_id = f"msg_{len(messages) + 1}"
        messages.append({"id": message_id, "from_handle": opt(argv, "--from"), "to_handle": "orca_session_id:chat",
                         "type": opt(argv, "--type"), "thread_id": opt(argv, "--thread-id"),
                         "subject": opt(argv, "--subject"), "body": Path(opt(argv, "--body-file")).read_text()})
        return done({"messageId": message_id})
    if command == ["orchestration", "inbox"]:
        handle = opt(argv, "--terminal")
        if handle is not None and not terminals.get(handle, {}).get("open"):
            return fail("terminal_not_found", handle)
        rows = [m for m in messages if handle is None or m["to_handle"] == handle]
        return done({"messages": list(reversed(rows))[: int(opt(argv, "--limit", "50"))], "count": len(rows)})
    return fail("unknown_command", " ".join(argv))


def reply(state_file, handle, body, *, thread_id=None):
    # What a bot's `orchestration reply` or `send --to <handle>` leaves in the terminal's mailbox.
    with locked(state_file):
        _reply(state_file, handle, body, thread_id)


def _reply(state_file, handle, body, thread_id):
    state = json.loads(Path(state_file).read_text())
    if not state["terminals"].get(handle, {}).get("open"):
        raise RuntimeError(f"terminal_not_found: {handle}")
    state["messages"].append({"id": f"msg_{len(state['messages']) + 1}", "from_handle": "orca_session_id:chat",
                              "to_handle": handle, "type": "status", "thread_id": thread_id, "subject": "Re",
                              "body": body})
    Path(state_file).write_text(json.dumps(state, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    with locked(os.environ["FAKE_ORCA_STATE"]):
        code = main(sys.argv[1:])
    sys.exit(code)
