from pathlib import Path

from scripts.ci_test_matrix import build_matrix


def test_full_discovery_excludes_exactly_the_files_assigned_to_the_second_runner(tmp_path: Path) -> None:
    integ_dir = tmp_path / "tests/integration"
    unit_dir = tmp_path / "tests/unit"
    extra_dir = tmp_path / "tests/custom"
    integ_dir.mkdir(parents=True)
    unit_dir.mkdir(parents=True)
    extra_dir.mkdir(parents=True)
    for index in range(13):
        (integ_dir / f"test_{index}.py").touch()
    for index in range(10):
        (unit_dir / f"test_u_{index}.py").touch()
    (extra_dir / "test_future.py").touch()

    primary, second = build_matrix(tmp_path, None)["include"]
    second_args = second["args"]
    assert isinstance(second_args, list)
    assert primary["args"] == [f"--ignore={path}" for path in second_args]
    # 7 of 13 integration + 5 of 10 unit = 12 offloaded to Lane 2; future custom test stays on Lane 1
    assert sum(p.startswith("tests/integration/") for p in second_args) == 7
    assert sum(p.startswith("tests/unit/") for p in second_args) == 5
    assert "tests/custom/test_future.py" not in second_args
    assert primary["mode"] == second["mode"] == "parallel"


def test_affected_files_run_exactly_once_and_small_changes_use_one_runner(tmp_path: Path) -> None:
    files = tuple(f"tests/integration/test_{i}.py" for i in range(16)) + (
        tuple(f"tests/unit/test_u_{i}.py" for i in range(10))
    )
    for count in range(len(files) + 1):
        selection = files[:count]
        lanes = build_matrix(tmp_path, selection)["include"]
        all_assigned = [path for lane in lanes for path in lane["args"]]  # type: ignore[union-attr]
        assert sorted(all_assigned) == sorted(selection)
        assert len(all_assigned) == len(set(all_assigned))
        integ_count = sum(p.startswith("tests/integration/") for p in selection)
        expect_two = integ_count >= 12 or count >= 24
        assert len(lanes) == (2 if expect_two else 1)
        if expect_two:
            assert abs(len(lanes[0]["args"]) - len(lanes[1]["args"])) <= 2  # type: ignore[arg-type]
        assert lanes[0]["mode"] == ("skip" if count == 0 else "serial" if count < 4 else "parallel")


def test_large_unit_only_selection_balances_across_two_lanes(tmp_path: Path) -> None:
    selection = tuple(f"tests/unit/test_u_{i:02d}.py" for i in range(26))
    lanes = build_matrix(tmp_path, selection)["include"]
    assert len(lanes) == 2
    assert len(lanes[0]["args"]) == 13  # type: ignore[arg-type]
    assert len(lanes[1]["args"]) == 13  # type: ignore[arg-type]
    assert sorted(lanes[0]["args"] + lanes[1]["args"]) == sorted(selection)  # type: ignore[operator]
