"""Plan GitHub Actions test jobs after applying the PR's affected-test selection."""

import argparse
import json
import statistics
import sys
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from pathlib import Path

from scripts.select_tests import ROOT, git_changed_files, select_tests

DURATIONS = ROOT / "scripts/ci_test_durations.json"
# Below this many recorded serial seconds a second runner's start-up costs more than it saves.
SPLIT_SECONDS = 30.0
# Files the recording has not seen yet must still count, or a batch of new tests could all land on one lane.
UNSEEN_SECONDS_FLOOR = 0.5


def load_durations(path: Path = DURATIONS) -> dict[str, float]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    return {str(name): float(seconds) for name, seconds in raw.items()}


def file_weights(files: list[str], durations: Mapping[str, float]) -> dict[str, float]:
    unseen = max(statistics.median(durations.values()) if durations else 0.0, UNSEEN_SECONDS_FLOOR)
    return {path: durations.get(path, unseen) for path in files}


def build_matrix(
    root: Path,
    selected: tuple[str, ...] | None,
    durations: Mapping[str, float] | None = None,
) -> dict[str, list[dict[str, object]]]:
    full = selected is None
    files = sorted(p.relative_to(root).as_posix() for p in (root / "tests").rglob("test_*.py")) if full else list(selected)
    weight = file_weights(files, durations or {})

    offload: list[str] = []
    if len(files) >= 2 and sum(weight.values()) >= SPLIT_SECONDS:
        # Longest-first onto the lighter lane; ties go to lane 1, so the split is deterministic.
        loads = [0.0, 0.0]
        for path in sorted(files, key=lambda p: (-weight[p], p)):
            lane = 0 if loads[0] <= loads[1] else 1
            loads[lane] += weight[path]
            if lane:
                offload.append(path)
        offload.sort()

    if full:
        # Retain pytest's default discovery, including future tests outside today's file pattern.
        primary = [f"--ignore={path}" for path in offload]
    else:
        excluded = set(offload)
        primary = [path for path in files if path not in excluded]

    # A split only happens for long selections, where xdist pays off even on few files.
    mode = "parallel" if full or offload or len(primary) >= 4 else "serial" if primary else "skip"
    lanes = [{"lane": 1, "mode": mode, "args": primary}]
    if offload:
        lanes.append({"lane": 2, "mode": "parallel", "args": offload})
    return {"include": lanes}


def record_durations(root: Path, reports: list[Path]) -> dict[str, float]:
    # Sum each test file's cases from pytest --junitxml reports (xunit1 has `file`; xunit2 only the class path).
    totals: dict[str, float] = {}
    for report in reports:
        for case in ET.parse(report).iter("testcase"):
            path = case.get("file") or _file_of_classname(root, case.get("classname", ""))
            if path:
                totals[path] = totals.get(path, 0.0) + float(case.get("time") or 0.0)
    return {path: round(seconds, 2) for path, seconds in sorted(totals.items())}


def _file_of_classname(root: Path, classname: str) -> str | None:
    parts = classname.split(".")
    for end in range(len(parts), 0, -1):
        candidate = "/".join(parts[:end]) + ".py"
        if (root / candidate).is_file():
            return candidate
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="Select tests affected since the merge base. Omit to run the full suite.")
    parser.add_argument(
        "--record",
        nargs="+",
        type=Path,
        metavar="JUNIT_XML",
        help=f"Rewrite {DURATIONS.relative_to(ROOT)} from serial pytest --junitxml reports instead of planning.",
    )
    args = parser.parse_args()
    if args.record:
        recorded = record_durations(ROOT, args.record)
        DURATIONS.write_text(json.dumps(recorded, indent=1) + "\n", encoding="utf-8")
        print(f"recorded {len(recorded)} test files, {sum(recorded.values()):.1f}s", file=sys.stderr)
        return
    selected = None
    if args.base:
        result = select_tests(git_changed_files(args.base, include_worktree=False))
        print(result.reason, file=sys.stderr)
        if not result.full_suite:
            selected = result.tests
    print(json.dumps(build_matrix(ROOT, selected, load_durations()), separators=(",", ":")))


if __name__ == "__main__":
    main()
