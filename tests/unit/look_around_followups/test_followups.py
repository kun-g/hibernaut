from datetime import time, timedelta, timezone

import pytest

from agent_runtime.adapters.executor_cli.look_around_followups import FOLLOWUP_SOURCE, Dispatched
from agent_runtime.adapters.executor_cli.look_around_report import LookAroundReporter
from agent_runtime.adapters.executor_cli.look_around_triage import TriageResult
from collaboration.suggestions import SuggestionStore
from tests.support.look_around_followups import MAIN, NOW, REPO, World, pr_url

ALL = ("review", "ci", "conflict", "retry")


def arrange(world: World, kind: str) -> str:
    # One follow-up of the kind, as Hibernaut's own work leaves it; returns the key of the task it follows up.
    if kind == "review":
        world.merged("proj:x:a/github:acme/x#7", 11)
        return "proj:x:a/github:acme/x#7"
    if kind == "ci":
        world.merged("proj:x:b/github:acme/x#8", 12, sha="abc123", body="## Summary\nx")
        world.ci("abc123")
        return "proj:x:b/github:acme/x#8"
    if kind == "conflict":
        world.open_pr("proj:x:c/github:acme/x#9", 13)
        return "proj:x:c/github:acme/x#9"
    world.fail("run-1", "proj:x:d", "sess-d", "github:acme/x#10")
    return "github:acme/x#10"


@pytest.mark.parametrize("kind", ALL)
def test_each_kind_goes_to_the_main_inbox_when_the_table_allows_it(kind):
    world = World({kind: "allow"})
    origin = arrange(world, kind)

    found = world.followups().run()

    [sent] = found.dispatched
    assert (sent.kind, sent.inbox_id, sent.origin) == (kind, MAIN, origin)
    [event] = world.inbox.list_queued()
    assert (event.inbox_id, event.source) == (MAIN, FOLLOWUP_SOURCE)
    # With the task it follows up ended, it is a task of its own, known again by its key.
    assert event.correlation_key == f"look-around:{kind}:{origin}"
    assert event.payload["look_around"]["origin"] == origin
    assert found.suggestions == []


@pytest.mark.parametrize("kind", ALL)
def test_each_kind_is_a_suggestion_where_the_table_does_not_allow_it(kind):
    # No table: a tool the gate does not know waits for a person, so a person hears of it.
    world = World()
    origin = arrange(world, kind)

    found = world.followups().run()

    assert found.dispatched == [] and world.inbox.list_queued() == []
    [(title, detail)] = found.suggestions
    assert title.startswith("x ") and origin in detail and f"look_around.{kind}" in detail


def test_the_review_notes_are_what_it_sends():
    world = World({"review": "allow"})
    arrange(world, "review")

    world.followups().run()

    [event] = world.inbox.list_queued()
    assert "- 补一条重试的测试\n- README 里写上新开关" in event.payload["text"]
    assert pr_url(11) in event.payload["text"]


def test_a_merged_pr_without_review_notes_and_a_pr_that_merges_cleanly_are_left_alone():
    world = World({"review": "allow", "conflict": "allow"})
    world.merged("proj:x:a/k1", 11, body="## Summary\nx")
    world.open_pr("proj:x:c/k2", 13, mergeable="MERGEABLE")

    assert world.followups().run().dispatched == []


def test_a_blocked_kind_is_neither_sent_nor_suggested():
    world = World({"conflict": "block"})
    arrange(world, "conflict")

    found = world.followups().run()

    assert (found.dispatched, found.suggestions) == ([], [])


def test_ci_counts_only_the_latest_run_of_each_workflow():
    world = World({"ci": "allow"})
    arrange(world, "ci")
    world.ci("def456", conclusion="success")

    assert world.followups().run().dispatched == []


def test_a_failing_ci_on_a_commit_hibernaut_did_not_merge_is_only_told():
    world = World({"ci": "allow"})
    world.ci("fff000")

    found = world.followups().run()

    assert (found.dispatched, found.suggestions) == ([], [])
    [note] = found.notes
    assert "不是 Hibernaut 合并的提交" in note and f"https://github.com/{REPO}/actions/runs/1" in note


def test_an_idle_open_task_gets_its_follow_up_under_its_own_key():
    # The SDE session of an unmerged PR stays open: the conflict goes to that task, past the Steward.
    world = World({"conflict": "allow"})
    world.open_pr("proj:x:c/hb-task-9", 13)
    world.task("sess-c", "proj:x:c", "github:acme/x#9", work_key="hb-task-9")
    world.task("sess-review", "proj:x:c", "review:hb-task-9", work_key="hb-task-9", parent="sess-c")

    [sent] = world.followups().run().dispatched

    [event] = world.inbox.list_queued()
    assert event.correlation_key == "github:acme/x#9"
    assert sent.origin == "proj:x:c/hb-task-9"


@pytest.mark.parametrize("kind", ALL)
def test_the_same_finding_is_sent_once(kind):
    world = World({kind: "allow"})
    arrange(world, kind)
    assert len(world.followups().run().dispatched) == 1
    [event] = world.inbox.list_queued()
    world.inbox.mark_done([event.event_id])

    # The next day the same PR, CI run or failed Run is still there, and nothing is open for it any more.
    assert world.followups().run().dispatched == []
    assert len(world.ingested) == 1


@pytest.mark.parametrize("kind", ["conflict", "retry"])
def test_a_new_finding_waits_while_the_task_sent_for_the_last_one_is_open(kind):
    world = World({kind: "allow"})
    origin = arrange(world, kind)
    world.followups().run()
    [event] = world.inbox.list_queued()
    world.inbox.mark_done([event.event_id])
    # The Steward opened a task for it, which is still at work.
    world.task("sess-fix", f"{MAIN}:fix", event.correlation_key)

    def again():
        # Another head that conflicts, or another Run of the task that failed.
        if kind == "conflict":
            world.prs[pr_url(13)]["headRefOid"] = f"h{len(world.ingested) + 1}"
        else:
            world.failed = []
            world.fail(f"run-{len(world.ingested) + 1}", "proj:x:d", "sess-d", origin)

    again()
    assert world.followups().run().dispatched == []
    assert len(world.ingested) == 1

    # Once that task has ended, the new finding goes out.
    world.sessions.close_session("sess-fix")
    assert len(world.followups().run().dispatched) == 1


@pytest.mark.parametrize("status", ["suspended", "queued"])
def test_an_open_task_that_waits_or_has_work_queued_is_left_to_finish(status):
    world = World({"conflict": "allow"})
    world.open_pr("proj:x:c/hb-task-9", 13)
    world.task("sess-c", "proj:x:c", "github:acme/x#9", work_key="hb-task-9",
               status="suspended" if status == "suspended" else "active")
    if status == "queued":
        world.call("hibernaut_ingest_event", {"inbox_id": "proj:x:c", "source": "github", "external_id": "c1",
                                              "payload": {"text": "再看一下"}, "correlation_key": "github:acme/x#9"})
    world.ingested.clear()

    assert world.followups().run().dispatched == []
    assert world.ingested == []


def test_a_round_sends_at_most_five_per_project():
    world = World({"review": "allow"})
    for n in range(7):
        world.merged(f"proj:x:t{n}/k{n}", 20 + n)

    found = world.followups().run()

    assert len(found.dispatched) == 5
    assert any("2 件这轮没处理" in note for note in found.notes)
    # The next round takes the rest.
    assert len(world.followups().run().dispatched) == 2


def test_suggestions_waiting_on_the_table_never_crowd_out_what_may_go():
    # Codex review: five persistent conflict suggestions used up the round before an allowed review.
    world = World({"review": "allow"})
    for n in range(6):
        world.open_pr(f"proj:x:c{n}/k{n}", 30 + n)
    world.merged("proj:x:a/k", 11)

    for _round in range(2):
        found = world.followups().run()
        assert len(found.suggestions) == 5
    assert len(world.ingested) == 1 and world.ingested[0]["external_id"] == f"review:{pr_url(11)}"


def test_a_commit_merged_by_hibernaut_in_another_repository_is_not_this_ones():
    # A fork and its upstream share commits: the delivery merged it upstream, not here.
    world = World({"ci": "allow"})
    world.deliveries.save("proj:up:t/k", {"state": "merged", "pr_url": "https://github.com/up/x/pull/3",
                                         "merge_sha": "abc123"})
    world.ci("abc123")

    found = world.followups().run()

    assert found.dispatched == [] and "不是 Hibernaut 合并的提交" in found.notes[0]


def test_work_queued_under_the_tasks_own_key_is_in_hand():
    world = World({"review": "allow"})
    origin = arrange(world, "review")
    world.call("hibernaut_ingest_event", {"inbox_id": MAIN, "source": "sb:feishu", "external_id": "m1",
                                          "payload": {"text": "再做一次"}, "correlation_key": origin})
    world.ingested.clear()

    assert world.followups().run().dispatched == [] and world.ingested == []


def test_one_that_cannot_be_sent_keeps_what_went_before_it(monkeypatch):
    world = World({"review": "allow"})
    world.merged("proj:x:t1/k1", 21)
    world.merged("proj:x:t2/k2", 22)
    calls = world.call

    def flaky(tool, args):
        if world.ingested:
            raise RuntimeError("database is locked")
        return calls(tool, args)

    world.call = flaky
    found = world.followups().run()

    assert len(found.dispatched) == 1 and any("database is locked" in note for note in found.notes)
    world.call = calls
    assert len(world.followups().run().dispatched) == 1


def test_the_morning_report_lists_what_it_sent(tmp_path):
    store = SuggestionStore(tmp_path / "s.db", clock=lambda: NOW.timestamp())
    report = LookAroundReporter(store, time(8, 30, tzinfo=timezone(timedelta(hours=8))), clock=lambda: NOW)
    sent = Dispatched("conflict", "PR #13 task 13", "proj:x:c", "proj:x:c/hb-task-9", pr_url(13))
    report.record(TriageResult(dispatched=(sent,)))

    text = report.report(TriageResult()).text

    dispatched = text.split("已派出（巡视自己找到的跟进）：\n", 1)[1].split("\n", 1)[0]
    assert dispatched == (f"- 合并冲突：PR #13 task 13 → 投到 proj:x:c（原任务 proj:x:c/hb-task-9；{pr_url(13)}）")
