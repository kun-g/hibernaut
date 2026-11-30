"""deploy/linux/systemd: the user units start at boot without an ordering cycle."""
import configparser
from pathlib import Path

UNITS = Path(__file__).resolve().parents[3] / "deploy" / "linux" / "systemd"


def load() -> dict[str, configparser.ConfigParser]:
    units = {}
    for path in sorted(UNITS.glob("*.service")) + sorted(UNITS.glob("*.timer")):
        parser = configparser.ConfigParser(strict=False, interpolation=None)
        parser.optionxform = str  # type: ignore[assignment,method-assign]  # unit keys are case-sensitive
        parser.read(path)
        units[path.name] = parser
    return units


def words(unit: configparser.ConfigParser, section: str, key: str) -> list[str]:
    return unit.get(section, key, fallback="").split()


def test_no_unit_orders_itself_after_the_target_that_wants_it() -> None:
    for name, unit in load().items():
        wanted_by = set(words(unit, "Install", "WantedBy"))
        assert not wanted_by & set(words(unit, "Unit", "After")), name


def test_ordering_has_no_cycle() -> None:
    units = load()
    after: dict[str, set[str]] = {name: set(words(u, "Unit", "After")) for name, u in units.items()}
    # A target is ordered after the units it wants (systemd's default dependencies for targets).
    for name, unit in units.items():
        for target in words(unit, "Install", "WantedBy"):
            after.setdefault(target, set()).add(name)
    state: dict[str, int] = {}

    def visit(node: str, path: list[str]) -> None:
        if state.get(node) == 1:
            raise AssertionError("ordering cycle: " + " -> ".join([*path, node]))
        if state.get(node) == 2:
            return
        state[node] = 1
        for dep in after.get(node, ()):
            visit(dep, [*path, node])
        state[node] = 2

    for node in list(after):
        visit(node, [])


def test_the_cycle_check_catches_the_old_ccpeer_unit() -> None:
    unit = configparser.ConfigParser(strict=False, interpolation=None)
    unit.read_string("[Unit]\nAfter=default.target\n[Install]\nWantedBy=default.target\n")
    assert set(words(unit, "Install", "WantedBy")) & set(words(unit, "Unit", "After"))
