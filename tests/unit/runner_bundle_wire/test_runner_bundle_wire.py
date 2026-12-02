# On the wire a result carries "bundle" only when its Run asked for one ("" when it made no commits), so results of
# every other Run look as before; and the branch a bundle Run follows is part of what makes a run_id the same request.
from __future__ import annotations

from runner.protocol import RunRequest, RunResult, run_identity


def _result(bundle: str | None) -> RunResult:
    return RunResult(run_id="run_1", runner_id="mm5", status="succeeded", executor_id="sde", started_at="2026-12-02T00:00:00+00:00",
                     ended_at="2026-12-02T00:00:01+00:00", duration_ms=0, bundle=bundle)


def _request(track_branch: str) -> RunRequest:
    return RunRequest(run_id="run_1", namespace="hb", project_key="demo", owner_scope="proj:demo", work_key="gh#7",
                      executor_id="sde", readonly=False, interactive=False, prompt="work",
                      metadata={"return_bundle": True, "track_branch": track_branch})


def test_bundle_is_on_the_wire_only_for_bundle_runs() -> None:
    assert "bundle" not in _result(None).to_dict()
    assert RunResult.from_dict(_result(None).to_dict()).bundle is None
    assert RunResult.from_dict(_result("").to_dict()).bundle == ""
    assert RunResult.from_dict(_result("UEsDBA==").to_dict()).bundle == "UEsDBA=="
    assert run_identity(_request("hb/a"), "hibernaut") != run_identity(_request("hb/b"), "hibernaut")
