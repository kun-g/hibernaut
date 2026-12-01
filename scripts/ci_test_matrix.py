"""Plan GitHub Actions test jobs after applying the PR's affected-test selection."""

import argparse
import json
import sys
from pathlib import Path

from scripts.select_tests import ROOT, git_changed_files, select_tests

MULTI_LANE_INTEGRATION_THRESHOLD = 12
MULTI_LANE_TOTAL_THRESHOLD = 24


def _discover_tests(root: Path, subdir: str) -> list[str]:
    base = root / subdir
    if not base.exists():
        return []
    return sorted(p.relative_to(root).as_posix() for p in base.rglob("test_*.py"))


def build_matrix(root: Path, selected: tuple[str, ...] | None) -> dict[str, list[dict[str, object]]]:
    full = selected is None
    if full:
        integration = _discover_tests(root, "tests/integration")
        unit = _discover_tests(root, "tests/unit")
        use_two_lanes = (
            len(integration) >= MULTI_LANE_INTEGRATION_THRESHOLD
            or (len(unit) + len(integration)) >= MULTI_LANE_TOTAL_THRESHOLD
        )
        # Split both unit and integration tests evenly across lanes so Lane 1 and Lane 2 finish together.
        offload = sorted(integration[::2] + unit[::2]) if use_two_lanes else []
        # Retain pytest's default discovery on Lane 1, including future tests outside today's file pattern.
        primary = [f"--ignore={path}" for path in offload]
    else:
        integration = sorted(path for path in selected if path.startswith("tests/integration/"))
        other = sorted(path for path in selected if not path.startswith("tests/integration/"))
        use_two_lanes = (
            len(integration) >= MULTI_LANE_INTEGRATION_THRESHOLD
            or len(selected) >= MULTI_LANE_TOTAL_THRESHOLD
        )
        offload = sorted(integration[::2] + other[::2]) if use_two_lanes else []
        excluded = set(offload)
        primary = [path for path in selected if path not in excluded]

    mode = "parallel" if full or len(primary) >= 4 else "serial" if primary else "skip"
    lanes: list[dict[str, object]] = [{"lane": 1, "mode": mode, "args": primary}]
    if offload:
        offload_mode = "parallel" if len(offload) >= 4 else "serial"
        lanes.append({"lane": 2, "mode": offload_mode, "args": offload})
    return {"include": lanes}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="Select tests affected since the merge base. Omit to run the full suite.")
    args = parser.parse_args()
    selected = None
    if args.base:
        result = select_tests(git_changed_files(args.base, include_worktree=False))
        print(result.reason, file=sys.stderr)
        if not result.full_suite:
            selected = result.tests
    print(json.dumps(build_matrix(ROOT, selected), separators=(",", ":")))


if __name__ == "__main__":
    main()
