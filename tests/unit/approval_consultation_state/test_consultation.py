import pytest

from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteInboxAdapter
from agent_runtime.core.models import ADVICE_SOURCE, QUESTION_SOURCE, Event


@pytest.fixture
def inbox():
    db = SQLiteDatabase(":memory:")
    yield SQLiteInboxAdapter(db)
    db.close()


def question(request, parents=0):
    return Event(inbox_id="proj:x", source=QUESTION_SOURCE, external_id=f"{request}:{parents}",
                 payload={"request": request})


def test_a_question_asked_again_while_the_first_is_queued_is_still_open(inbox):
    inbox.append(question("req_1"))
    stored, duplicate = inbox.append(question("req_1"))
    # The repeat is stored as dropped: its own status says nothing about the first.
    assert (duplicate, stored.status) == (True, "dropped")
    assert inbox.consultation("req_1") == "open"


def test_an_answered_question_whose_advice_is_still_queued_is_open(inbox):
    first, _ = inbox.append(question("req_1", parents=1))
    inbox.mark_done([first.event_id])
    inbox.append(Event(inbox_id="proj:x:sde", source=ADVICE_SOURCE, external_id="req_1", payload={}))
    assert inbox.consultation("req_1") == "open"


def test_a_settled_consultation_is_asked_and_another_request_is_not(inbox):
    first, _ = inbox.append(question("req_1"))
    inbox.mark_done([first.event_id])
    # req_10 shares the prefix but is another approval.
    inbox.append(question("req_10"))
    assert (inbox.consultation("req_1"), inbox.consultation("req_2")) == ("asked", "")
