import os
import subprocess
from pathlib import Path
from unittest.mock import patch

from tests.integration.host_mcp.test_native_clients import environment


def test_native_fixture_keeps_the_deploy_wrapper_offline_across_home_changes(tmp_path, monkeypatch):
    wrappers = Path(__file__).resolve().parents[3] / "deploy/linux/bin"
    host = tmp_path / "host"
    client = host / ".local/bin/claude"
    client.parent.mkdir(parents=True)
    client.write_text('#!/bin/sh\nprintf "%s\\n" "$HOME" "$HTTPS_PROXY" "$NO_PROXY"\n')
    client.chmod(0o700)
    monkeypatch.setenv("HOME", str(host))
    monkeypatch.delenv("HIBERNAUT_CLAUDE", raising=False)
    monkeypatch.setenv("PATH", f"{wrappers}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("HIBERNAUT_CLAUDE_DIRECT", "1")
    monkeypatch.setenv("HIBERNAUT_CLAUDE_PROXY_ENV", str(host / "not-for-tests.env"))

    owner = environment(tmp_path / "owner")
    with patch.dict(os.environ, owner, clear=True):
        session = environment(tmp_path / "session")
    for env in (owner, session):
        assert "HIBERNAUT_CLAUDE_DIRECT" not in env
        output = subprocess.check_output(["claude"], env=env, text=True)
        assert output.splitlines() == [env["HOME"], "http://127.0.0.1:1", "localhost,127.0.0.1"]
