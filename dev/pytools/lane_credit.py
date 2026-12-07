#!/usr/bin/env python3
"""The ignored tests a Python entry point runs, read from the argv a step starts it with and from the owner of each selection.

    gate       `-m dev.release_oracle ARGV`: the stages ARGV selects (`--half`, `--live-shard`, `--island`), each credited with the live tests its half's plan
               holds (dev/release_oracle/live_modules.py `run_plan`, `dedicated_cases`) under the label `gate:<half>`, and the seeds ARGV runs
    seeded     `-m dev.seeded ARGV`: the cells of the rows `recall.select` keeps for ARGV
    refusal    `property_refusal_names_true_cause.py live`: the sabotage-matrix tests the script runs by a name only one live_suite test carries
    open_defects  `-m dev.release_oracle.open_defects`: its own `RUN` argv, read like any command

An argv an owner does not accept, or a narrowing this module does not read, raises LaneError: it credits nothing.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import io
import sys
import types
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path

import yaml

if __package__:
    from .lane_reader import LaneError
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from lane_reader import LaneError  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
LIVE_SUITE = "rivet-cli::live_suite"
SEEDED_LABEL = "seeded recall"
UNRESOLVED = "@unresolved("


@dataclasses.dataclass(frozen=True)
class Case:
    """One test of a nextest binary."""

    binary: str
    name: str

    @property
    def key(self) -> str:
        """The ledger key: the binary id and the test path."""
        return f"{self.binary} {self.name}"


Credit = dict[str, frozenset[Case]]


def named(universe: frozenset[Case], binary: str | None, names: Iterable[str]) -> frozenset[Case]:
    """The cases of `universe` (of `binary` when given) one of `names` is a whole path segment of: the gate's own match (`core.test_passed`)."""
    from dev.release_oracle import core

    wanted = list(names)
    return frozenset(c for c in universe if (binary is None or c.binary == binary) and any(core.test_passed(n, {c.name}) for n in wanted))


def owner_argv(parse: Callable[[list[str]], object], argv: Sequence[str], who: str) -> object:
    """`parse(argv)` through the entry point's own parser; a refusal of the parser raises LaneError."""
    if any(UNRESOLVED in a for a in argv):
        raise LaneError(f"{who}: an argument this check cannot resolve: {' '.join(argv)[:160]}")
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            return parse(list(argv))
    except SystemExit as e:
        raise LaneError(f"{who} refuses its argv {' '.join(argv)[:160]!r}: {e}") from e


@functools.cache
def cell_binaries(cell: str) -> tuple[str, ...]:
    """The nextest binary ids the recall run picks for one cell."""
    from dev.seeded import recall

    flags = recall.Cargo.binaries(types.SimpleNamespace(tree=ROOT), [cell])
    return tuple(sorted({"rivet-cli" if flags[i] == "--lib" else f"rivet-cli::{flags[i + 1]}" for i in range(len(flags)) if flags[i] in ("--lib", "--test")}))


def seeded_cases(rows: Sequence, universe: frozenset[Case]) -> frozenset[Case]:
    """The cells the recall rows name, each in the binary the recall run picks for it."""
    from dev.seeded import recall

    out: set[Case] = set()
    for cell in sorted({c for r in rows if not r.na for c in r.cells}):
        for b in cell_binaries(cell):
            out |= named(universe, b, [cell.removeprefix(recall.LIB)])
    return frozenset(out)


def manifest_rows() -> list:
    """The seeded-recall manifest rows."""
    from dev.seeded import recall

    return recall.parse_manifest(yaml.safe_load(recall.MANIFEST.read_text()))


def seeded_credit(argv: Sequence[str], universe: frozenset[Case]) -> Credit:
    """What `-m dev.seeded ARGV` grades: the selected rows' cells, nothing for `--self-test` or `--build-archive`."""
    from dev.seeded import recall

    ns = owner_argv(recall.parse_args, argv, "dev.seeded")
    if ns.self_test or ns.build_archive:
        return {}
    rows = owner_argv(lambda a: recall.select(manifest_rows(), ns.seeds, ns.engines), argv, "dev.seeded")
    rows = recall.platform_rows(rows) if ns.platform_rows else rows
    return {SEEDED_LABEL: seeded_cases(rows, universe)}


def gate_seed_rows(ns: object) -> list:
    """The seeded rows a gate run grades: the platform rows for the island, all with `--with-seeded-recall`, under a half only the seeds `halves` places there."""
    from dev.release_oracle import halves
    from dev.seeded import recall

    rows = manifest_rows()
    if ns.island:
        return recall.platform_rows(rows)
    if not ns.with_seeded_recall:
        return []
    if not ns.half:
        return rows
    mine = halves.half_seeds(ns.half) if ns.half != halves.HOSTED else []
    return recall.select(rows, ",".join(mine), "") if mine else []


@functools.cache
def plan_pairs(half: str, shard: tuple[int, int] | None) -> frozenset[tuple[str, str]]:
    """The (module, test) pairs of the live plan of one half, one slice of it when `shard` is set."""
    from dev.release_oracle import live_modules

    return frozenset((m, n) for m, names in live_modules.run_plan(half, shard).items() for n in names)


@functools.cache
def dedicated_pairs(half: str) -> frozenset[tuple[str, str]]:
    """The (module, test) pairs the dedicated live stages of one half run."""
    from dev.release_oracle import live_modules

    return frozenset(live_modules.dedicated_cases(half))


def gate_credit(argv: Sequence[str], universe: frozenset[Case]) -> Credit:
    """What `-m dev.release_oracle ARGV` runs: per selected stage the live plan or dedicated tests of its half, `gate:<half>`, plus the seeded cells."""
    from dev.release_oracle import __main__ as gate
    from dev.release_oracle import halves

    if list(argv) == ["--self-test"]:
        return {}
    ns = owner_argv(gate.parse_args, argv, "dev.release_oracle")
    if ns.list_stages:
        return {}
    if ns.engines:
        raise LaneError(f"dev.release_oracle --engines narrows the live modules: not read here ({' '.join(argv)[:160]})")
    shard = gate.live_shard(ns)
    pairs: dict[str, set[tuple[str, str]]] = {}
    for st in gate.selected_stages(ns, gate.gate_stages(ns)):
        if gate.ALONE in st.needs:
            continue
        half = halves.stage_half(st.name)
        if st.name == halves.LIVE_HOSTED_STAGE:
            got = plan_pairs(half, shard)
        elif st.name == halves.LIVE_DEVBOX_STAGE:
            got = plan_pairs(half, None)
        else:
            got = dedicated_pairs(half)
        pairs.setdefault(f"gate:{half}", set()).update(got)
    out: Credit = {label: frozenset(Case(LIVE_SUITE, f"{m}::{n}") for m, n in got) & universe for label, got in pairs.items()}
    seeds = seeded_cases(gate_seed_rows(ns), universe)
    return {**out, **({f"gate:{SEEDED_LABEL}": seeds} if seeds else {})}


def refusal_credit(argv: Sequence[str], universe: frozenset[Case], live_tests: Callable[[], dict[str, list[str]]] | None = None) -> Credit:
    """What `property_refusal_names_true_cause.py live` runs: each sabotage test of live_suite by the one path `unique_live_path` finds for its name."""
    from dev.pytools import property_refusal_names_true_cause as prnc

    if tuple(argv) != ("live",):
        raise LaneError(f"property_refusal_names_true_cause.py {' '.join(argv)}: only `live` is read here")
    doc = yaml.safe_load((ROOT / "docs" / "sabotage-matrix.yaml").read_text())
    tests = (live_tests or prnc.live_tests)()
    paths = {prnc.unique_live_path(tests, cell["test"]) for _, _, cell in prnc.sabotage_cells(doc) if "test" in cell}
    return {"refusal names the true cause (live)": frozenset(Case(LIVE_SUITE, p) for p in paths if p) & universe}
