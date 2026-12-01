import json
import random
from pathlib import Path

from scripts.ci_test_matrix import ROOT, SPLIT_SECONDS, build_matrix, file_weights, load_durations, record_durations


def _touch(root: Path, paths: list[str]) -> None:
    for rel in paths:
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).touch()


def _discover(root: Path) -> list[str]:
    return sorted(p.relative_to(root).as_posix() for p in (root / "tests").rglob("test_*.py"))


def _full_split(root: Path, durations: dict[str, float]) -> tuple[list[str], list[str]]:
    primary, second = build_matrix(root, None, durations)["include"]
    offload = list(second["args"])
    # Lane 1 runs pytest's own discovery minus exactly what lane 2 runs.
    assert primary["args"] == [f"--ignore={path}" for path in offload]
    assert primary["mode"] == second["mode"] == "parallel"
    return [path for path in _discover(root) if path not in set(offload)], offload


def _assert_balanced(weights: dict[str, float], lane1: list[str], lane2: list[str]) -> None:
    gap = abs(sum(weights[p] for p in lane1) - sum(weights[p] for p in lane2))
    assert gap <= max(weights.values())


def test_full_mode_balances_unit_and_integration_files_across_both_lanes(tmp_path: Path) -> None:
    # The old split kept every unit test and half the integration files on lane 1.
    durations = {f"tests/unit/test_u{i}.py": 0.2 for i in range(60)}
    durations |= {f"tests/integration/test_i{i}.py": 1.0 + i % 7 for i in range(30)}
    # pytest also collects *_test.py; such a file is never ignored, so lane 1's own discovery runs it.
    _touch(tmp_path, [*durations, "tests/integration/support/helper.py", "tests/custom/future_test.py"])
    lane1, lane2 = _full_split(tmp_path, durations)
    assert sorted(lane1 + lane2) == sorted(durations)
    _assert_balanced(durations, lane1, lane2)
    assert any(path.startswith("tests/unit/") for path in lane2)
    assert not any("future_test" in path for path in lane2)


def test_full_mode_spreads_test_files_the_recording_has_not_seen(tmp_path: Path) -> None:
    recorded = {f"tests/integration/test_{i}.py": 4.0 for i in range(10)}
    unseen = [f"tests/unit/new/test_new_{i}.py" for i in range(20)]
    _touch(tmp_path, [*recorded, *unseen])
    lane1, lane2 = _full_split(tmp_path, recorded)
    assert sorted(lane1 + lane2) == sorted([*recorded, *unseen])
    # Unseen files weigh the recorded median, so they do not all fall on one lane.
    assert 0 < len(set(lane2) & set(unseen)) < len(unseen)


def test_affected_files_run_exactly_once_and_short_selections_use_one_runner(tmp_path: Path) -> None:
    durations = {f"tests/integration/test_{i}.py": 3.0 for i in range(16)} | {"tests/unit/test_only.py": 0.1}
    files = tuple(sorted(durations))
    for count in range(len(files) + 1):
        selection = files[:count]
        lanes = build_matrix(tmp_path, selection, durations)["include"]
        args = [path for lane in lanes for path in lane["args"]]
        assert sorted(args) == sorted(selection) and len(args) == len(set(args))
        split = sum(durations[p] for p in selection) >= SPLIT_SECONDS
        assert len(lanes) == (2 if split else 1)
        expected = "skip" if count == 0 else "parallel" if split or count >= 4 else "serial"
        assert lanes[0]["mode"] == expected
        if split:
            _assert_balanced(durations, list(lanes[0]["args"]), list(lanes[1]["args"]))


def test_the_split_does_not_depend_on_selection_order(tmp_path: Path) -> None:
    durations = {f"tests/integration/test_{i}.py": float(i % 5 + 1) for i in range(40)}
    files = sorted(durations)
    expected = build_matrix(tmp_path, tuple(files), durations)["include"][1]["args"]
    shuffled = files[:]
    random.Random(7).shuffle(shuffled)
    assert build_matrix(tmp_path, tuple(shuffled), durations)["include"][1]["args"] == expected


def test_the_repository_suite_splits_into_two_balanced_lanes_that_cover_every_test_file() -> None:
    durations = load_durations()
    lane1, lane2 = _full_split(ROOT, durations)
    every = _discover(ROOT)
    assert sorted(lane1 + lane2) == every
    _assert_balanced(file_weights(every, durations), lane1, lane2)


def test_durations_are_recorded_per_file_from_both_junit_families(tmp_path: Path) -> None:
    _touch(tmp_path, ["tests/unit/pkg/test_a.py", "tests/integration/test_b.py"])
    xunit2 = tmp_path / "x2.xml"
    xunit2.write_text(
        '<testsuites><testsuite name="pytest">'
        '<testcase classname="tests.unit.pkg.test_a" name="test_one" time="0.25"/>'
        '<testcase classname="tests.unit.pkg.test_a.TestCase" name="test_two" time="0.5"/>'
        '<testcase classname="tests.integration.test_b" name="test_three" time="1.1"/>'
        "</testsuite></testsuites>",
        encoding="utf-8",
    )
    xunit1 = tmp_path / "x1.xml"
    xunit1.write_text(
        '<testsuite><testcase classname="whatever" file="tests/integration/test_b.py" name="t" time="2"/></testsuite>',
        encoding="utf-8",
    )
    recorded = record_durations(tmp_path, [xunit2, xunit1])
    assert recorded == {"tests/integration/test_b.py": 3.1, "tests/unit/pkg/test_a.py": 0.75}
    path = tmp_path / "durations.json"
    path.write_text(json.dumps(recorded), encoding="utf-8")
    assert load_durations(path) == recorded
    assert load_durations(tmp_path / "missing.json") == {}
