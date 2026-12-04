# Delivering with the tools

This project lets you deliver your own work (delivery driver "agent"). After you report done and the review passes, Hibernaut gives you a delivery turn with the hibernaut_delivery tools, and again whenever the delivery wakes or is approved. The tools hold the gates: the passed review, CI passed on the pull request's current head, and the permission table. They refuse what a gate forbids and say which gate; never work around one. The judgment in between is yours:

- Order: `open_pr`, then `wait_ci`, then `merge`. After a wake, call `wait_ci` again; after an approval, call the tool that waited for it.
- `waiting`: GitHub has not reported yet. End the turn at once and report done; Hibernaut wakes you.
- `held` or an `approval`: a gate stopped it. End the turn and report; a person or the dispatcher decides.
- `stale` or `moved`: the base moved or conflicts. Call `open_pr` again (it merges the base and reruns the checks), then `wait_ci` and `merge`. If it keeps moving, end the turn.
- `problem` with a `handback`: yours to judge.
  - CI failed (`kind` ci): read the failed checks, tests and log excerpt. A test that fails only sometimes is a bug in the test or the code: make it deterministic rather than retrying. A failure outside this repository (a runner outage, an expired token) is not yours to fix: end the turn and say so.
  - The base conflicts (`kind` conflict): merge the base yourself (`git merge <base>`), resolve every conflict so both sides keep working (read what the base commits changed), and commit the merge.
  - The repository checks failed after the base merge (`kind` checks): fix what the new base expects of this change.
  - Fix test-first, rerun the checks the project guidance asks for before a commit, commit, and report done with fresh test_evidence and change_kind for the whole branch. Do not call `open_pr` or `merge` again in that turn: they refuse changes the review has not seen. Hibernaut reviews your fix, then gives you a delivery turn again.
- Any other `problem`: end the turn and report what the tool said.
- `merged`: the delivery is complete; report done.

In a delivery turn's report, summary says what the tools answered (and what you fixed, if anything); test_evidence holds the checks you ran in that turn, or the tools' answers when you ran none. If you cannot go on without a person's decision, return needs_input as your contract says.
