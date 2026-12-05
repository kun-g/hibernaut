from tests.support.fakes import InMemoryPermission
from tests.support.pr_delivery import VERSION_FILE, DeliveryCase, git


class TestVersionFileThatIsALink(DeliveryCase):
    # The version file now comes from the project's own pyproject.toml; the bump still writes only inside the worktree.

    def test_a_linked_version_file_is_reported_and_the_target_is_left_alone(self):
        outside = self.root / "outside.py"
        outside.write_text('__version__ = "0.4.0"\n')
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        (wt / VERSION_FILE).unlink()
        (wt / VERSION_FILE).symlink_to(outside)
        git(wt, "add", "-A")
        git(wt, "commit", "-qm", "link the version file")
        rec = self.delivery().deliver(self.request(wt), permissions=InMemoryPermission())
        self.assertIn("is a link or lies outside it", rec.problem)
        self.assertEqual(outside.read_text(), '__version__ = "0.4.0"\n')
        self.assertEqual(self.gh_calls("create"), [])

    def test_a_hard_linked_version_file_is_replaced_not_written_through(self):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        other = self.root / "other-worktree-copy.py"
        other.hardlink_to(wt / VERSION_FILE)
        before = other.read_text()
        rec = self.delivery().deliver(self.request(wt), permissions=InMemoryPermission())
        self.assertEqual(rec.problem, "")
        self.assertIn('__version__ = "0.5.0"', (wt / VERSION_FILE).read_text())
        self.assertEqual(other.read_text(), before)
