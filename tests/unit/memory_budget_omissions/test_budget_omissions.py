from agent_runtime.adapters.memory_fs import WorkspacePartitionRegistry, baseline_segments
from agent_runtime.adapters.memory_fs.hub import GovernedMemoryHub
from memory_hub import BaselineBudgetConfig, MemoryHubConfig


def test_budget_notice_counts_whole_entries_and_search_recovers_the_original(tmp_path):
    budget = BaselineBudgetConfig(project_instructions=5, project_index=7, total_max_tokens=5)
    hub = GovernedMemoryHub(MemoryHubConfig(memory_root=str(tmp_path), default_budget=budget))
    try:
        memory = WorkspacePartitionRegistry(tmp_path, hub=hub).memory_for("proj:planet")
        project = hub.project_dir("planet")
        (project / "instructions.md").write_text("- keep\n- 中文\n  continuation of the Mercury entry\n\n- Venus\n")
        (project / "index.md").write_text("- `notes/earth.md`\n")
        (project / "notes" / "earth.md").write_text("Earth")
        (project / "notes" / "moon.md").write_text("Lunar")
        (project / "reported.md").write_text("- first\n- second\n")
        (project / "notes" / "reported_archive" / "2026-11.md").write_text(
            "- 2026-11-01 Neptune\n  continued\n- 2026-11-02 Pluto\n")
        bundle = memory.load_baseline_bundle()
        assert bundle.total_est_tokens <= 5
        stable = dict(baseline_segments(memory).stable)
        assert stable["instructions.md"].startswith("- keep\n[TRUNCATED] Omitted 2 entries. Use memory_search")
        assert "Omitted 1 entry" in stable["index.md"] and "index omits 1 project note" in stable["index.md"]
        tail = dict(baseline_segments(memory).volatile)["reported.md"]
        assert "2 archived reports" in tail and "include_archived=true" in tail
        for query, path in (("Mercury", "instructions.md"), ("Lunar", "notes/moon.md"),
                            ("Pluto", "notes/reported_archive/2026-11.md")):
            hits = memory.search({"query": query, "include_archived": True})["items"]
            assert [hit["uri"] for hit in hits] == [f"proj://planet/{path}"]
    finally:
        hub.close()
