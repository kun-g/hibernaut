# A result cache keeps the bundles of only the latest few results; older cached results drop theirs. Results
# without a bundle (or with "" for no commits) never count.
from __future__ import annotations

from runner.bundle_retention import RecentBundles
from runner.protocol import RunResult


def _result(bundle: str | None) -> RunResult:
    return RunResult(run_id="r", runner_id="mm5", status="succeeded", executor_id="sde",
                     started_at="2026-12-02T00:00:00+00:00", ended_at="2026-12-02T00:00:01+00:00", duration_ms=0,
                     bundle=bundle)


def test_only_the_latest_bundles_are_kept() -> None:
    kept = RecentBundles(keep=2)
    assert kept.admit("a", _result("QQ==")) == []
    assert kept.admit("none", _result(None)) == []
    assert kept.admit("empty", _result("")) == []
    assert kept.admit("b", _result("Qg==")) == []
    assert kept.admit("b", _result("Qg==")) == []
    assert kept.admit("c", _result("Qw==")) == ["a"]
    assert kept.admit("d", _result("RA==")) == ["b"]
