# The pool admits remote Runs without a limit of their own by the relay nodes' online slots: the registry reports them
# and says when they change.
from runner.protocol import ExecutorCapability, RunnerCapabilities, SlotSnapshot
from runner.registry import NodeRegistry


def _caps(runner_id: str, slots: int) -> RunnerCapabilities:
    return RunnerCapabilities(
        runner_id=runner_id, namespaces=("hb",), projects=("hibernaut",), worktree_backend="git",
        interactive_surface="none",
        executors=(ExecutorCapability(executor_id="claude", driver="claude", supports_resume=True,
                                      supports_stream_json=True, tool_authorization=True),),
        slots=SlotSnapshot(max_concurrent=slots, active_runs=0, available=slots),
    )


def test_online_capacity_and_its_changes_are_reported() -> None:
    registry = NodeRegistry()
    changes: list[int] = []
    registry.on_change = lambda: changes.append(registry.online_capacity())
    assert registry.online_capacity() == 0
    registry.register("mm5", 1, _caps("mm5", 1))
    registry.register("mbp", 1, _caps("mbp", 2))
    assert changes == [1, 3]
    # A heartbeat reports the same slots: nothing changed.
    assert registry.calibrate_heartbeat("mbp", 1, _caps("mbp", 2))
    assert changes == [1, 3]
    assert registry.calibrate_heartbeat("mbp", 1, _caps("mbp", 4))
    assert registry.mark_offline("mm5", 1)
    assert not registry.mark_offline("mm5", 7)
    assert registry.sweep_stale(stale_after_seconds=0) == ["mbp"]
    assert changes == [1, 3, 5, 4, 0]


def test_the_relay_hub_registry_feeds_the_pools_limiter(tmp_path, monkeypatch) -> None:
    from agent_runtime.app.config import parse_config
    from agent_runtime.app.main import build_daemon_from_config
    from tests.support.runner_composition import TOKEN_ENV, raw_config, relay

    monkeypatch.setenv(TOKEN_ENV, "t" * 32)
    daemon = build_daemon_from_config(parse_config(raw_config(tmp_path, relay(executors=["claude"]))))
    try:
        registry = daemon.runner._hub.registry  # type: ignore[union-attr]  # pyright: ignore[reportPrivateUsage]
        changes: list[str] = []
        daemon.pool.limiter.subscribe(lambda: changes.append("changed"))
        registry.register("mm5", 1, _caps("mm5", 3))
        assert changes == ["changed"]
        assert daemon.runner.node_capacity() == 3  # type: ignore[union-attr]
    finally:
        daemon.close()
