import json
import sys
from contextlib import ExitStack, contextmanager
from pathlib import Path

from tests.support.coder_reviewer import git
from tests.support.mixed_node import HUB, NODE, Trial, port, until
from tests.support.switchboard_support import post

INBOX = "demo:task-7"
KEY = "issue:221"


class CleanupTrial(Trial):
    def __init__(self, root, *, host=False):
        super().__init__(root)
        relay, self.http = port(), port()
        while self.http == relay:
            self.http = port()
        self.host = host
        self.runner = "host" if host else "local-node"
        self.physical = "hibernaut.db" if host else "node-state/node_runtime.db"
        self.registry = ("host-state" if host else "node-state") + "/autonomous_workspaces.db"
        # The node, control plane and bare origin have independent object stores.
        git(root, "clone", "-q", "--bare", str(self.repo), "origin.git")
        git(self.repo, "remote", "add", "origin", str(root / "origin.git"))
        git(self.repo, "fetch", "-q", "origin")
        git(root, "clone", "-q", "--no-local", str(root / "origin.git"), "peer")
        self.checkout = self.repo if host else root / "peer"
        git(self.checkout, "config", "user.name", "node")
        git(self.checkout, "config", "user.email", "node@example.invalid")
        self.env["HIBERNAUT_MCP_TOKEN"] = "loopback-trial"
        cli = root / "write.py"
        cli.write_text("""from pathlib import Path
import time
root = Path(__file__).parent
print(Path.cwd(), flush=True)
if (root / "hold-write").exists():
    (root / "entered").touch()
    while not (root / "release").exists():
        time.sleep(.02)
""")
        hb = self.hb.replace("18780", str(relay)).replace("[runner]\n", '[runner]\nstate_dir = "./host-state"\n').replace(
            'executors = ["query", "review", "dev"]', 'executors = ["query", "review", "write", "empty", "portable", "merge"]')
        hb += f"""
[channels]
port = {self.http}
mcp_enabled = true
[executors.write]
command = {json.dumps(sys.executable)}
args = [{json.dumps(str(cli))}]
workspace = "managed"
[executors.empty]
command = "pwd"
workspace = "none"
[executors.merge]
factory = "tests.support.autonomous_cleanup:MergeAndClose"
[executors.portable]
factory = "tests.support.autonomous_cleanup:Portable"
workspace_lease = false
"""
        if host:
            hb = hb.replace("[runner]\n", "[runner]\nmax_concurrent = 3\n")
            hb = hb.replace("[runner.autonomous]\n", "[runner.autonomous]\ninclude_host_node = true\n")
        hb = hb.replace('allow_tools = ["cli.launch"]', 'allow_tools = ["cli.launch", "trial.merge"]')
        node = self.node.replace("18780", str(relay)).replace("./hibernaut.toml", "./peer.toml")
        self.write(hb, node)
        (root / "peer.toml").write_text(hb.replace('checkout = "./repo"', 'checkout = "./peer"'))

    @contextmanager
    def live(self):
        with ExitStack() as stack:
            stack.enter_context(self.running(HUB))
            if self.host:
                until(lambda: (self.root / self.registry).is_file())
            stack.enter_context(self.running(NODE))
            until(self.connected)
            yield

    def call(self, name, **args):
        status, response = post(f"http://127.0.0.1:{self.http}/mcp",
                                {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                 "params": {"name": "hibernaut_" + name, "arguments": args}},
                                {"Authorization": "Bearer loopback-trial", "Content-Type": "application/json"})
        assert status == 200 and "result" in response, (status, response)
        return response["result"]["structuredContent"]

    def done(self, event):
        until(lambda: self.rows("SELECT status FROM event_inbox WHERE event_id=?", (event,)) == [("done",)])

    def write_tree(self):
        event = self.post(INBOX, "write", {"executor_id": "write", "text": "report workdir"}, KEY)
        self.done(event)
        [(path, branch)] = self.rows("SELECT workdir, branch FROM workspaces", db=self.physical)
        assert Path(path).is_dir() and path in self.messages(INBOX)
        assert self.rows("SELECT owner_scope,work_key FROM autonomous_worktrees", db=self.registry) == [(INBOX, KEY)]
        assert self.ledger() == [("active", self.runner)]
        assert self.affinity() == [(self.runner,)]
        return Path(path), branch

    def ledger(self):
        return self.rows("SELECT status,runner_id FROM node_workspaces")

    def affinity(self):
        return self.rows("SELECT runner_id FROM workspace_affinity", db="runner/affinity.db")

    def close_task(self, inbox=INBOX, key=KEY):
        [(sid,)] = self.rows("SELECT session_id FROM sessions WHERE inbox_id=? AND correlation_key=?", (inbox, key))
        return self.call("close_session", session_id=sid)

    def assert_clean(self, path):
        until(lambda: self.ledger() == [("reclaimed", self.runner)])
        assert not path.exists()
        assert self.rows("SELECT work_key FROM workspaces", db=self.physical) == []
        assert self.rows("SELECT work_key FROM autonomous_worktrees", db=self.registry) == []
        assert self.affinity() == []
        assert self.call("list_workspaces")["node_workspaces"] == []


class Portable:
    def __init__(self, name, project):
        self.executor_id = name

    async def execute(self, events, session, caps):
        from agent_runtime.core.models import Emit

        return Emit(messages=("portable complete",), close_session=True)


class MergeAndClose:
    # Installed through the public factory configuration. The local origin receives an actual fast-forward merge.
    def __init__(self, name, project):
        self.executor_id = name
        self.checkout = Path(project.checkout)

    async def execute(self, events, session, caps):
        from agent_runtime.core.models import DeliveryOutcome, Emit

        branch = events[-1].payload["branch"]
        decision = caps.permissions.check("trial.merge", {"branch": branch})
        if decision.action != "allow":
            return Emit(messages=(decision.reason,), status="refused")
        git(self.checkout, "merge", "--ff-only", branch)
        git(self.checkout, "push", "origin", "main")
        return Emit(messages=("merged into main",), close_session=True, delivery=DeliveryOutcome(state="merged"))
