#!/usr/bin/env python3
# Test double for Claude Code running a role written as data: logs what it was started with and hands back the report
# in FAKE_ROLE_OUTPUT. FAKE_ROLE_WRITE names a file it writes in its working directory first; FAKE_ROLE_STAGE set
# stages what is there.
import json
import os
import subprocess
import sys
from pathlib import Path

argv = sys.argv[1:]
prompt = sys.stdin.read()
log = os.environ.get("FAKE_ROLE_LOG")
if log:
    with open(log, "a", encoding="utf-8") as f:
        agents_md = Path("AGENTS.md").read_text(encoding="utf-8") if Path("AGENTS.md").is_file() else None
        f.write(json.dumps({"argv": argv, "prompt": prompt, "cwd": os.getcwd(), "agents_md": agents_md}) + "\n")
if os.environ.get("FAKE_ROLE_WRITE"):
    Path(os.environ["FAKE_ROLE_WRITE"]).write_text("written by the role\n", encoding="utf-8")
if os.environ.get("FAKE_ROLE_STAGE"):
    subprocess.run(["git", "add", "-A"], check=True)
model = argv[argv.index("--model") + 1]
print(json.dumps({"type": "system", "subtype": "init", "apiKeySource": "none", "model": model,
                  "session_id": "fake-role"}), flush=True)
output = json.loads(os.environ.get("FAKE_ROLE_OUTPUT", "{}"))
print(json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": json.dumps(output),
                  "structured_output": output, "session_id": "fake-role"}), flush=True)
