import json

from agent_runtime.core.models import PR_WAKE_SOURCE, Event
from tests.support.ci_failure import CIStates
from tests.support.sde_delivery import SDEDeliveryCase, dev, event

OPEN, WAIT, MERGE = "open_pr", "wait_ci", "merge"


def deliver(*tools, after=(), files=None, commit=None, summary="delivered through the tools"):
    # A delivery turn of the fake developer: it calls the tools in order (and after its work, `after`), commits
    # nothing unless it writes files, and reports done.
    step = dev(files or {}, kind="feature", commit=commit, summary=summary)
    step["delivery"] = list(tools)
    if after:
        step["delivery_after"] = list(after)
    return step


def wake(request_id):
    return Event(inbox_id="proj:x", source=PR_WAKE_SOURCE, external_id=f"wake-{request_id}",
                 payload={"approval_request_id": request_id}, correlation_key="task:1")


class AgentDeliveryCase(CIStates, SDEDeliveryCase):
    # SDE tasks of a project whose delivery driver is "agent": the developer session calls open_pr, wait_ci, merge.
    def agent_delivery(self, **overrides):
        return self.delivery(driver="agent", **{"auto_merge": True, **overrides})

    def answers(self):
        # Every delivery call the fake developer made: (failed, the answer parsed from JSON, or its text), in order.
        out = []
        for row in self.calls("sde"):
            for failed, text in row.get("delivery") or []:
                try:
                    out.append((failed, json.loads(text)))
                except json.JSONDecodeError:
                    out.append((failed, text))
        return out

    def turns(self):
        # The developer turns (the log has a row per turn and one per batch of delivery calls).
        return [r for r in self.calls("sde") if "delivery" not in r]

    def results(self):
        return [a["result"] if isinstance(a, dict) else "refused" for _, a in self.answers()]

    async def start(self, executor):
        return await executor.execute([event(self.payload())], None, self.caps)
