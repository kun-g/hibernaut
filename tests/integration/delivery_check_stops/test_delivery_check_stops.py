# 12-04 (MBP, pr-228): the delivery's pytest ran on for 111 s after the autonomous Run's time limit, because a check
# was waited for to the end. A running check stops as soon as the delivery is stopped, and at its own time limit,
# with the processes it started.
import json
import os
import time

from agent_runtime.adapters.delivery import DeliveryInterrupted
from tests.support.fakes import InMemoryPermission
from tests.support.pr_delivery import DeliveryCase, git


def _gone(pid: int) -> bool:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.05)
    return False


class TestDeliveryCheckStops(DeliveryCase):
    def _slow_check(self) -> tuple[tuple[str, ...], ...]:
        self.worker = self.root / "worker.pid"
        return (("/bin/sh", "-c", f'sleep 60 & echo $! > "{self.worker}"; wait'),)

    def test_a_stopped_delivery_stops_its_running_check(self):
        wt = self.task("task-a", {"calc.py": "def divide(a, b):\n    return a / b\n"})
        checks = self._slow_check()
        # Stopped once the check is running.
        started = time.monotonic()
        with self.assertRaises(DeliveryInterrupted):
            self.delivery(checks=checks).deliver(self.request(wt), permissions=InMemoryPermission(),
                                                 is_interrupted=self.worker.exists)
        self.assertLess(time.monotonic() - started, 20)
        self.assertTrue(_gone(int(self.worker.read_text())))
        self.assertEqual(self.gh_state().get("prs", []), [])

    def test_a_check_past_its_time_limit_fails_with_its_processes_stopped(self):
        wt = self.task("task-b", {"calc.py": "def divide(a, b):\n    return a / b\n"})
        started = time.monotonic()
        rec = self.delivery(checks=self._slow_check(), check_timeout_seconds=1).deliver(
            self.request(wt), permissions=InMemoryPermission())
        self.assertLess(time.monotonic() - started, 20)
        self.assertEqual([c["exit_code"] for c in rec.checks], [124])
        self.assertIn("timed out after 1s", rec.problem)
        self.assertTrue(_gone(int(self.worker.read_text())))

    def test_a_stop_while_the_last_check_finishes_pushes_nothing(self):
        wt = self.task("task-c", {"calc.py": "def divide(a, b):\n    return a / b\n"})
        stop = self.root / "stop"
        with self.assertRaises(DeliveryInterrupted):
            self.delivery(checks=(("/bin/sh", "-c", f'touch "{stop}"'),)).deliver(
                self.request(wt), permissions=InMemoryPermission(), is_interrupted=stop.exists)
        self.assertEqual(self.gh_state().get("prs", []), [])
        self.assertEqual(git(self.bare, "branch", "--list", "hb/*"), "")

    def test_a_stop_while_the_remote_branch_is_looked_up_pushes_nothing(self):
        wt = self.task("task-d", {"calc.py": "def divide(a, b):\n    return a / b\n"})
        delivery = self.delivery()
        stopped = []
        run = delivery._run

        def looking_up(argv, cwd, *, timeout=300.0):
            if "ls-remote" in argv and any(a.startswith("refs/heads/hb/") for a in argv):
                stopped.append(True)
            return run(argv, cwd, timeout=timeout)

        delivery._run = looking_up
        with self.assertRaises(DeliveryInterrupted):
            delivery.deliver(self.request(wt), permissions=InMemoryPermission(), is_interrupted=lambda: bool(stopped))
        self.assertEqual(stopped, [True])
        self.assertEqual(git(self.bare, "branch", "--list", "hb/*"), "")

    def test_a_stop_in_a_retry_after_the_push_opens_no_pr(self):
        # The branch went out but the PR was not opened; the retry is stopped after its base fetch.
        wt = self.task("task-e", {"calc.py": "def divide(a, b):\n    return a / b\n"})
        state = self.gh_state()
        state["fail"] = {"create": 1}
        self.state_file.write_text(json.dumps(state))
        first = self.delivery().deliver(self.request(wt), permissions=InMemoryPermission())
        self.assertTrue(first.problem)
        self.assertNotEqual(git(self.bare, "branch", "--list", "hb/*"), "")
        self.assertEqual(self.gh_state().get("prs", []), [])

        delivery = self.delivery()
        stopped = []
        run = delivery._run

        def fetching(argv, cwd, *, timeout=300.0):
            if "fetch" in argv:
                stopped.append(True)
            return run(argv, cwd, timeout=timeout)

        delivery._run = fetching
        with self.assertRaises(DeliveryInterrupted):
            delivery.deliver(self.request(wt), permissions=InMemoryPermission(), is_interrupted=lambda: bool(stopped))
        self.assertEqual(self.gh_state().get("prs", []), [])
