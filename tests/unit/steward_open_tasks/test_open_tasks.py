# The Steward sees every open task of its project at once: inbox, key, title and the first sentence of the task.
from agent_runtime.adapters.executor_cli.steward import open_tasks_prompt
from agent_runtime.core.models import Event, SessionRef
from agent_runtime.engine.intake import OpenTask, open_tasks
from tests.support.inbox_forwarding import MAIN, OTHER, SDE
from tests.support.one_task_per_inbox import GROUP, TASK, OneTaskCase, task_routes


class OpenTaskTests(OneTaskCase):
    def tasks(self) -> list[OpenTask]:
        return open_tasks(project="hibernaut", routes=task_routes, sessions=self.sessions, inbox=self.inbox)

    def started(self, inbox_id: str, key: str, text: str, *, status: str = "active", at: str = "") -> None:
        session = SessionRef(session_id=f"s-{key}", inbox_id=inbox_id, executor_id="sde", correlation_key=key,
                             status=status, updated_at=at or "2026-12-01T10:00:00Z")
        self.sessions.save(session)
        if status not in ("active", "suspended"):
            return
        self.inbox.append(Event(inbox_id=inbox_id, source="agent:forward", external_id=f"f-{key}",
                                session_id=session.session_id, correlation_key=key,
                                payload={"title": f"Title {key}", "text": text}))

    def test_open_tasks_of_the_project_newest_first_with_the_first_sentence(self) -> None:
        self.started(TASK, "k1", "## Goal\nReject zero in divide. Then tell me.", at="2026-12-01T10:00:00Z")
        self.started(SDE, "k2", "Old queue work。还有别的。", status="suspended", at="2026-12-01T11:00:00Z")
        self.inbox.append(Event(inbox_id=f"{SDE}:issue-9", source="agent:forward", external_id="q",
                                correlation_key="k3", occurred_at="2026-12-01T12:00:00Z",
                                payload={"title": "Queued", "text": "Not yet."}))
        self.assertEqual(
            [(t.inbox_id, t.key, t.status, t.title, t.summary) for t in self.tasks()],
            [(f"{SDE}:issue-9", "k3", "queued", "Queued", "Not yet."),
             (SDE, "k2", "suspended", "Title k2", "Old queue work"),
             (TASK, "k1", "active", "Title k1", "Reject zero in divide")],
        )

    def test_entrances_ended_tasks_and_other_projects_are_not_tasks_of_it(self) -> None:
        self.started(MAIN, "steward-turn", "x")
        self.started(GROUP, "group-turn", "x")
        self.started(OTHER, "other-project", "x")
        self.started(TASK, "ended", "x", status="closed")
        self.assertEqual(self.tasks(), [])

    def test_the_prompt_lists_them_one_line_each(self) -> None:
        self.started(TASK, "k1", "Reject zero in divide. Then tell me.")
        text = open_tasks_prompt(self.tasks())
        self.assertIn("## Open tasks", text)
        row = f"- `{TASK}`, key `k1`, sde, active, updated 2026-12-01T10:00:00Z: Title k1 — Reject zero in divide"
        self.assertIn(row, text)
        self.assertIn("continues", text)
        self.assertTrue(open_tasks_prompt([]).endswith("(none)"))
