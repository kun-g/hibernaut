# What the deployment wires: POST /events, MCP and Drive go through intake for a project whose main inbox has a
# Steward; a project without one takes events where they are sent.
import asyncio
import json
import tempfile
import tomllib
import unittest
from pathlib import Path
from typing import Any

from agent_runtime.adapters.channels import DriveTaskPoller
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from agent_runtime.core.models import SessionRef
from agent_runtime.engine.handler import IntakeRefused
from tests.support.coder_reviewer import fake_command
from tests.support.gdrive_tasks import _FakeDriveClient  # pyright: ignore[reportPrivateUsage]
from tests.support.steward import CONFIG


class DaemonIntakeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()

    def daemon(self, *, steward_main: bool = True) -> Any:
        raw = tomllib.loads(CONFIG.format(root=self.root, repo=self.root / "checkout", command=fake_command(self.root)))
        if not steward_main:
            project = raw["projects"]["x"]
            project["default_agent"] = "sde"
            project["inbox_bindings"][0].update(default_agent="sde", agents=["sde"])
            raw["runtime"]["default_agent"] = "sde"
        daemon = build_daemon_from_config(parse_config(raw))
        self.addCleanup(daemon.close)
        return daemon

    def test_an_event_sent_to_a_project_inbox_reaches_the_main_inbox(self) -> None:
        daemon = self.daemon()
        result = daemon.handler.ingest(inbox_id="proj:x:sde", source="http", external_id="1", correlation_key="t-1",
                                       payload={"text": "build it", "agent_id": "sde"})
        self.assertEqual(result.inbox_id, "proj:x")
        [event] = daemon.inbox.fetch_pending("proj:x")
        self.assertEqual((event.payload["requested_inbox"], event.payload["requested_agent"]), ("proj:x:sde", "sde"))
        self.assertEqual(daemon.inbox.fetch_pending("proj:x:sde"), [])

    def test_an_event_of_an_open_task_goes_to_it(self) -> None:
        daemon = self.daemon()
        daemon.sessions.save(SessionRef(session_id="s1", inbox_id="proj:x:sde:t-1", executor_id="sde",
                                        correlation_key="t-1", status="active"))
        result = daemon.handler.ingest(inbox_id="proj:x", source="http", external_id="2", correlation_key="t-1",
                                       payload={"text": "more"})
        self.assertEqual(result.inbox_id, "proj:x:sde:t-1")

    def test_a_drive_task_scoped_to_a_project_inbox_reaches_the_main_inbox(self) -> None:
        daemon = self.daemon()
        drive = _FakeDriveClient()
        drive.add_file("F", "task.md", "---\nscope: proj:x:sde\nagent_id: sde\n---\nDo it.\n")
        DriveTaskPoller(daemon.handler, client=drive, default_inbox_id="proj:x:drive", root_folder_id="root-1").poll_once()
        [event] = daemon.inbox.fetch_pending("proj:x")
        self.assertEqual(event.payload["requested_inbox"], "proj:x:sde")

    def test_a_project_without_a_steward_at_its_main_inbox_takes_events_where_they_are_sent(self) -> None:
        daemon = self.daemon(steward_main=False)
        result = daemon.handler.ingest(inbox_id="proj:x:sde", source="http", external_id="1",
                                       payload={"text": "build it", "agent_id": "sde"})
        self.assertEqual(result.inbox_id, "proj:x:sde")
        [event] = daemon.inbox.fetch_pending("proj:x:sde")
        self.assertNotIn("requested_inbox", event.payload)
        self.assertEqual(json.dumps(event.payload, sort_keys=True),
                         json.dumps({"text": "build it", "agent_id": "sde"}, sort_keys=True))

    def test_a_message_no_entrance_of_its_project_takes_is_refused(self) -> None:
        raw = tomllib.loads(CONFIG.format(root=self.root, repo=self.root / "checkout", command=fake_command(self.root)))
        raw["feishu_groups"] = [{"chat_id": "oc_group", "inbox_id": "proj:x", "members": ["ou_kun"],
                                 "approvers": ["ou_kun"]}]
        daemon = build_daemon_from_config(parse_config(raw))
        self.addCleanup(daemon.close)

        def send(external_id: str, chat: str, actor: str) -> str:
            return daemon.handler.ingest(
                inbox_id="proj:x:sde", source="sb:feishu", external_id=external_id, correlation_key=f"t-{external_id}",
                payload={"text": "hi", "actor": actor, "metadata": {"chat_id": chat, "chat_type": "group"}},
            ).inbox_id

        # The inbox it was sent to is a role's standing queue, which takes no new task: nothing takes it.
        for external_id, chat, actor in (("1", "oc_elsewhere", "ou_stranger"), ("2", "oc_group", "ou_stranger")):
            with self.assertRaises(IntakeRefused):
                send(external_id, chat, actor)
        self.assertEqual(send("3", "oc_group", "ou_kun"), "proj:x")
        self.assertEqual([e.inbox_id for e in daemon.inbox.list_events()], ["proj:x"])

    def test_an_agent_a_sender_names_at_the_main_inbox_is_a_hint_and_the_steward_runs_it(self) -> None:
        daemon = self.daemon()
        daemon.handler.ingest(inbox_id="proj:x", source="http", external_id="1", payload={"text": "x", "agent_id": "sde"})
        [event] = daemon.inbox.fetch_pending("proj:x")
        self.assertEqual((event.payload["agent_id"], event.payload["requested_agent"]), ("steward", "sde"))

    def test_a_group_s_member_writing_in_a_task_s_thread_reaches_the_group_s_steward(self) -> None:
        raw = tomllib.loads(CONFIG.format(root=self.root, repo=self.root / "checkout", command=fake_command(self.root)))
        raw["feishu_groups"] = [{"chat_id": "oc_group", "inbox_id": "proj:x", "members": ["ou_kun"],
                                 "approvers": ["ou_kun"]}]
        daemon = build_daemon_from_config(parse_config(raw))
        self.addCleanup(daemon.close)
        daemon.sessions.save(SessionRef(session_id="s1", inbox_id="proj:x:sde:t-1", executor_id="sde",
                                        correlation_key="t-1", status="active"))
        result = daemon.handler.ingest(
            inbox_id="proj:x", source="sb:feishu", external_id="1", correlation_key="t-1",
            payload={"text": "hi", "actor": "ou_kun", "metadata": {"chat_id": "oc_group", "chat_type": "group"}},
        )
        self.assertEqual(result.inbox_id, "proj:x")

    def test_more_for_a_task_that_ended_before_it_ran_goes_to_the_steward_as_new_work(self) -> None:
        daemon = self.daemon()
        task = "proj:x:sde:t-1"
        daemon.sessions.save(SessionRef(session_id="s1", inbox_id=task, executor_id="sde", correlation_key="t-1",
                                        status="active"))
        sent = daemon.handler.ingest(inbox_id="proj:x", source="http", external_id="2", correlation_key="t-1",
                                     payload={"text": "more", "tags": ["review"], "agent_id": "code-reviewer"})
        self.assertEqual(sent.inbox_id, task)
        daemon.sessions.close_session("s1")
        asyncio.run(daemon.pool._worker_factory(task, "w").process_inbox(task))  # pyright: ignore[reportPrivateUsage]
        [moved] = daemon.inbox.fetch_pending("proj:x")
        self.assertEqual((moved.payload["text"], moved.payload["agent_id"], moved.payload["requested_inbox"]),
                         ("more", "steward", task))
