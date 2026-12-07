#!/usr/bin/env python3
"""Every `#[ignore]` test runs in at least one lane, or sits in the ledger with a dated reason.

    ignored_lanes.py check      grade the tree: needs the test binaries built (the CI `test` job and `make pr-ready` build them first)
    ignored_lanes.py report     every lane with its test count, the tests only a release manager runs, and the ignored tests no lane selects as ledger rows
    ignored_lanes.py --self-test

The universe is nextest's own list of the ignored tests of the lib, bin and integration-test targets the offline suite builds. A lane is read from where it
lives, never copied (dev/pytools/lane_reader.py: workflow `run:` steps and the Makefile targets they reach; dev/pytools/lane_credit.py: what the gate, seeded
recall, the refusal script and open_defects run, from the argv a step starts them with). A lane whose step is not known to run (an `if:` the run decides, a
`continue-on-error`, `|| true`) counts only through a `step:` ledger row that names the condition. A selector this module cannot read is an error, never a skip.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import re
import shutil
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path

import yaml

if __package__:
    from . import lane_credit, lane_reader, review_dates
    from .lane_credit import Case
    from .lane_reader import Entry, Found, LaneError, Origin
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import lane_credit  # type: ignore[no-redef]
    import lane_reader  # type: ignore[no-redef]
    import review_dates  # type: ignore[no-redef]
    from lane_credit import Case  # type: ignore[no-redef]
    from lane_reader import Entry, Found, LaneError, Origin  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
LEDGER = ROOT / "dev" / "pytools" / "ignored_lanes_ledger.yaml"
CARGO = str(Path.home() / ".cargo/bin/cargo") if (Path.home() / ".cargo/bin/cargo").exists() else (shutil.which("cargo") or "cargo")
UNIVERSE_ARGS = ("--lib", "--bins", "--tests", "--run-ignored", "ignored-only")
UNBUILT_TARGETS = ("benches", "examples")
PRE_RELEASE = " [pre-release]"
REASON = re.compile(r"^\d{4}-\d{2}-\d{2}: \S")
FIELDS = {"test": ("test", "reason", "runs_with", "review"), "step": ("step", "condition", "reason", "review")}

Lister = Callable[[tuple[str, ...]], frozenset[Case]]
OpenDefects = Callable[[], Sequence[str]]
LiveTests = Callable[[], dict[str, list[str]]]


def parse_listing(raw: str) -> frozenset[Case]:
    """The ignored tests a `cargo nextest list --message-format json` selected."""
    suites = json.loads(raw)["rust-suites"]
    return frozenset(Case(sid, name) for sid, s in suites.items() for name, t in s["testcases"].items()
                     if t["ignored"] and t["filter-match"]["status"] == "matches")


def nextest_list(args: tuple[str, ...]) -> frozenset[Case]:
    """Run `cargo nextest list` with `args` over the built test binaries; a failed list raises LaneError."""
    p = subprocess.run([CARGO, "nextest", "list", "--message-format", "json", *args], cwd=ROOT, capture_output=True, text=True)
    if p.returncode != 0:
        raise LaneError(f"`cargo nextest list {' '.join(args)}` exited {p.returncode}: {p.stderr.strip()[-300:]}")
    return parse_listing(p.stdout)


def unbuilt_ignores(root: Path = ROOT) -> list[str]:
    """The `#[ignore` attributes in the targets the offline suite does not build (benches, examples)."""
    return [f"{p.relative_to(root)}:{i + 1}" for d in UNBUILT_TARGETS for p in sorted((root / d).rglob("*.rs"))
            for i, line in enumerate(p.read_text().splitlines()) if "#[ignore" in line]


def universe_of(lister: Lister, root: Path = ROOT) -> frozenset[Case]:
    """Every ignored test of the targets the offline suite builds; an empty list, or an ignore in a target outside it, raises LaneError."""
    if hidden := unbuilt_ignores(root):
        raise LaneError(f"ignored tests in targets the universe does not list: {', '.join(hidden[:5])}")
    universe = lister(UNIVERSE_ARGS)
    if not universe:
        raise LaneError("nextest lists no ignored test: the universe is blind")
    return universe


def load_ledger(path: Path = LEDGER) -> list[dict]:
    """The ledger rows; a file that is not a list of mappings, or a row that is neither a `test:` nor a `step:` row, raises LaneError."""
    doc = yaml.safe_load(path.read_text()) if path.exists() else []
    if doc is None:
        return []
    if not isinstance(doc, list) or not all(isinstance(r, dict) for r in doc):
        raise LaneError(f"{path.name}: want a list of rows")
    for r in doc:
        if sum(k in r for k in FIELDS) != 1:
            raise LaneError(f"{path.name}: a row is a `test:` row or a `step:` row, not {sorted(r)}")
    return doc


def kind_of(row: dict) -> str:
    """`test` or `step`: which of the two a ledger row is."""
    return "test" if "test" in row else "step"


def key_of(row: dict) -> str:
    """The test key or step label a ledger row is about."""
    return str(row[kind_of(row)])


def row_problems(rows: Sequence[dict], today: dt.date) -> list[str]:
    """Rows that are malformed, duplicated, or past their review date."""
    out, seen = [], set()
    for r in rows:
        kind, key = kind_of(r), key_of(r)
        if (kind, key) in seen:
            out.append(f"ledger row {key!r} is listed twice")
        seen.add((kind, key))
        out += [f"ledger row {key!r} has no `{f}`" for f in FIELDS[kind] if not str(r.get(f, "")).strip()]
        if r.get("reason") and not REASON.match(str(r["reason"])):
            out.append(f"ledger row {key!r}: `reason` must open with its date and a colon (`YYYY-MM-DD: why`)")
        if r.get("runs_with") and len(str(r["runs_with"]).split()) < review_dates.MIN_WORDS:
            out.append(f"ledger row {key!r}: `runs_with` names what would run it in at least {review_dates.MIN_WORDS} words")
        if r.get("review") and (why := review_dates.date_problem(str(r["review"]), today)):
            out.append(f"ledger row {key!r}: {why}")
    return out


@dataclasses.dataclass(frozen=True)
class Unit:
    """What one lane or entry runs: its label, the step it sits under, and the ignored tests it selects."""

    label: str
    origin: Origin
    cases: frozenset[Case]


@dataclasses.dataclass
class Measure:
    """What the lanes selected: each lane's cases, every ignored test with the lanes that run it, and the steps held to a condition."""

    universe: frozenset[Case]
    per_lane: dict[str, frozenset[Case]]
    covered: dict[str, list[str]]
    conditioned: dict[str, str]
    pre_release_only: frozenset[str]


def with_release(label: str, origin: Origin) -> str:
    """`label`, marked when the step it came from is one only a release manager runs."""
    return label + PRE_RELEASE if origin.pre_release else label


def entry_units(entry: Entry, universe: frozenset[Case], lister: Lister, open_defects: OpenDefects, live_tests: LiveTests | None) -> list[Unit]:
    """The units one Python entry runs: its credit by kind, or for open_defects the lane its own argv is."""
    if entry.kind == "open_defects":
        reading = lane_reader.read_command(lane_reader.Cmd(tuple(open_defects())), lane_reader.Scope())
        return [Unit(with_release("open-defects (open_defects.RUN)", entry.origin), entry.origin, lister(args) & universe) for args, _ in reading.lanes]
    if entry.kind == "refusal":
        got = lane_credit.refusal_credit(entry.argv, universe, live_tests)
    elif entry.kind == "gate":
        got = lane_credit.gate_credit(entry.argv, universe)
    elif entry.kind == "seeded":
        got = lane_credit.seeded_credit(entry.argv, universe)
    else:
        raise LaneError(f"no credit is defined for the entry kind {entry.kind!r}")
    return [Unit(with_release(label, entry.origin), entry.origin, cases & universe) for label, cases in got.items()]


def units_of(found: Found, universe: frozenset[Case], lister: Lister, open_defects: OpenDefects, live_tests: LiveTests | None = None) -> list[Unit]:
    """Every unit the tree defines; a tree with no lane at all raises LaneError."""
    cache: dict[tuple[str, ...], frozenset[Case]] = {}
    units: list[Unit] = []
    for lane in found.lanes:
        if lane.args not in cache:
            cache[lane.args] = lister(lane.args) & universe
        units.append(Unit(with_release(lane.label, lane.origin), lane.origin, cache[lane.args]))
    for entry in found.entries:
        units += entry_units(entry, universe, lister, open_defects, live_tests)
    if not units:
        raise LaneError("no workflow or Makefile command selects an ignored test: the lane reader is blind")
    return units


def accepted_steps(rows: Sequence[dict]) -> dict[str, str]:
    """The step rows of the ledger: step label to the condition it accepts."""
    return {key_of(r): str(r.get("condition", "")) for r in rows if kind_of(r) == "step"}


def measure(universe: frozenset[Case], units: Sequence[Unit], rows: Sequence[dict] = ()) -> Measure:
    """Grade every unit against `universe`: a unit whose step is not known to run counts only when a `step:` row accepts its exact condition."""
    accepted = accepted_steps(rows)
    per_lane: dict[str, frozenset[Case]] = {}
    conditioned: dict[str, str] = {}
    for u in units:
        if u.origin.problem is not None and u.cases:
            conditioned.setdefault(u.origin.step, u.origin.problem)
        if u.origin.problem is None or accepted.get(u.origin.step) == u.origin.problem:
            per_lane[u.label] = per_lane.get(u.label, frozenset()) | (u.cases & universe)
    covered: dict[str, list[str]] = {}
    for label, cases in per_lane.items():
        for c in cases:
            covered.setdefault(c.key, []).append(label)
    only = frozenset(k for k, labels in covered.items() if all(x.endswith(PRE_RELEASE) for x in labels))
    return Measure(universe, per_lane, covered, conditioned, only)


def verdict(m: Measure, rows: Sequence[dict], today: dt.date) -> list[str]:
    """Every problem: an ignored test no lane selects and no row holds, a step held to a condition no row accepts, and each row that is stale, expired or malformed."""
    problems = row_problems(rows, today)
    keys = {c.key for c in m.universe}
    held = {key_of(r) for r in rows if kind_of(r) == "test"}
    steps = accepted_steps(rows)
    for key in sorted(keys - set(m.covered) - held):
        problems.append(f"{key}: no lane selects this ignored test and the ledger has no row for it")
    for step, cond in sorted(m.conditioned.items()):
        if steps.get(step) != cond:
            problems.append(f"step {step!r} runs only when ({cond}): not known to run; add a `step:` ledger row naming this condition, or make the step unconditional")
    for r in rows:
        key = key_of(r)
        if kind_of(r) == "step":
            if m.conditioned.get(key) != r.get("condition"):
                problems.append(f"ledger step row {key!r} is stale: no lane step runs under this condition any more, delete the row")
        elif key not in keys:
            problems.append(f"ledger row {key!r} is stale: no ignored test has this key")
        elif key in m.covered:
            problems.append(f"ledger row {key!r} is stale: {m.covered[key][0]} now selects it, delete the row")
    return problems


def measured(rows: Sequence[dict], lister: Lister = nextest_list, root: Path = ROOT, open_defects: OpenDefects | None = None) -> Measure:
    """The tree's lanes measured against nextest's universe, the ledger's step rows applied."""
    from dev.release_oracle import core
    from dev.release_oracle import open_defects as od

    universe = universe_of(lister, root)
    found = lane_reader.reachable(root, [core.FULL_GATE])
    units = units_of(found, universe, lister, open_defects or (lambda: od.RUN))
    return measure(universe, units, rows)


def check(today: dt.date | None = None, lister: Lister = nextest_list) -> tuple[list[str], str]:
    """(problems, summary line) of the tree as it stands."""
    today = today or dt.date.today()
    try:
        rows = load_ledger()
        m = measured(rows, lister)
    except LaneError as e:
        return [f"REFUSING (a selector this check cannot read is not a pass): {e}"], "ignored-test lanes: refused"
    problems = verdict(m, rows, today)
    ran = sum(1 for c in m.universe if c.key in m.covered)
    tests, steps = sum(kind_of(r) == "test" for r in rows), sum(kind_of(r) == "step" for r in rows)
    return problems, (f"{len(m.universe)} ignored tests: {ran} in a lane across {len(m.per_lane)} lanes ({len(m.pre_release_only)} run only in the pre-release gate), "
                      f"{tests} in the ledger, {steps} steps accepted under a condition")


def report() -> int:
    """Print every lane with its count, the tests only the pre-release gate runs, the accepted steps, then the ignored tests no lane selects as ready-to-paste ledger rows."""
    try:
        rows = load_ledger()
        m = measured(rows)
    except LaneError as e:
        print(f"REFUSING: {e}", file=sys.stderr)
        return 1
    for label, cases in sorted(m.per_lane.items()):
        print(f"{len(cases):6}  {label}")
    print(f"{len(m.pre_release_only)} ignored tests only the pre-release gate runs (make release-oracle-full, never from a workflow):")
    for key in sorted(m.pre_release_only):
        print(f"  {key}  [{', '.join(m.covered[key])}]")
    print(f"{len(m.conditioned)} lane steps that run only under a condition the run decides:")
    for step, cond in sorted(m.conditioned.items()):
        print(f"- step: {step}\n  condition: {cond}\n  accepted: {accepted_steps(rows).get(step) == cond}")
    bare = sorted(c.key for c in m.universe if c.key not in m.covered)
    print(f"{len(bare)} ignored tests no lane selects:")
    for key in bare:
        print(f"- test: {key}")
    return 0


def main(argv: list[str]) -> int:
    """`check` (exit 1 with every problem), `report`, or `--self-test`."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", nargs="?", choices=["check", "report"])
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args(argv)
    if args.self_test:
        if __package__:
            from . import ignored_lanes_selftest
        else:
            import ignored_lanes_selftest  # type: ignore[no-redef]
        return ignored_lanes_selftest.self_test()
    if args.cmd == "report":
        return report()
    if args.cmd != "check":
        ap.error("name a command or --self-test")
    problems, line = check()
    for p in problems:
        print(f"FAIL {p}")
    print(f"ignored-test lanes: {'FAIL' if problems else 'PASS'}: {line}" + (f"; {len(problems)} problem(s)" if problems else ""))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
