"""Open defects against their ledger, outside the release gate.

An `open_defect_*` live cell asserts the correct behaviour and so fails until the fix lands;
dev/release_oracle/known_red.py records each with a short fragment of the first line of its panic. CI does not run
these cells, so a harness or fixture change that breaks one for ANOTHER reason is seen by nobody
until the full gate runs: the cell is red before and red after. This command runs them (or reads
a saved nextest log) and holds each to its ledger line, with the gate's own parser and matcher.

    make open-defects                      # run every open_defect_ cell on this stand
    python3 -m dev.release_oracle.open_defects LOG   # grade a saved `cargo nextest` output

A cell is one of: `as recorded` (red with a first line that carries its ledger pin), `OTHER REASON`
(red with a first line that does not: something else broke it), `FIXED` (green: remove the entry), `NO ENTRY` (an
`open_defect_` cell the ledger does not know), `not run` (in the ledger, absent from the log: a
stand this machine lacks). The first three kinds of surprise exit 1; `not run` is listed only.
An empty ledger beside a run whose filter matched no cell is the state without open defects: exit 0.
"""

from __future__ import annotations

import datetime
import os
import subprocess
import sys

from . import known_red
from .core import nextest_outcomes, nextest_panics, nextest_pinned

OPEN = "open_defect_"
RUN = ["cargo", "nextest", "run", "--test", "live_suite", "--run-ignored", "only", "--no-fail-fast",
       "-E", f"test(/{OPEN}/)"]


def recorded() -> dict[str, known_red.KnownRed]:
    """The ledger's open-defect entries by cell (`module::fn`)."""
    return {c: k for c, k in known_red.cells().items() if f"::{OPEN}" in c}


def grade(log: str, ledger: dict[str, known_red.KnownRed]) -> dict[str, list[str]]:
    """Each open-defect cell of `ledger` and of `log` under its kind, as one printable line."""
    outcomes, panics = nextest_outcomes(log), nextest_panics(log)
    kinds: dict[str, list[str]] = {k: [] for k in ("as recorded", "OTHER REASON", "FIXED", "NO ENTRY", "not run")}
    for cell, entry in sorted(ledger.items()):
        status = outcomes.get(cell)
        if status is None:
            kinds["not run"].append(cell)
        elif status in ("PASS", "LEAK"):
            kinds["FIXED"].append(f"{cell}: green; remove its entry from dev/release_oracle/known_red.py")
        elif known_red.holds(known_red.RedKey(known_red.Stage.LIVE, None, cell, panics.get(cell) or "-"), entry.key):
            kinds["as recorded"].append(cell)
        else:
            kinds["OTHER REASON"].append(f"{cell}\n      recorded: {entry.key.detail}\n      now:      {panics.get(cell, '(no panic line read)')}")
    for cell in sorted(outcomes):
        if f"::{OPEN}" in cell and cell not in ledger:
            kinds["NO ENTRY"].append(f"{cell}: {outcomes[cell]}, and the ledger has no entry for it")
    return kinds


def report(kinds: dict[str, list[str]]) -> int:
    """Print the verdict; 1 when a cell is red for another reason, green, or unknown to the ledger."""
    for kind in ("OTHER REASON", "FIXED", "NO ENTRY"):
        for line in kinds[kind]:
            print(f"  {kind}  {line}")
    if kinds["not run"]:
        print(f"  not run on this stand ({len(kinds['not run'])}):")
        for cell in kinds["not run"]:
            print(f"    {cell}")
    bad = sum(len(kinds[k]) for k in ("OTHER REASON", "FIXED", "NO ENTRY"))
    print(f"open defects: {len(kinds['as recorded'])} as recorded, {len(kinds['OTHER REASON'])} red for another reason, "
          f"{len(kinds['FIXED'])} fixed, {len(kinds['NO ENTRY'])} without an entry, {len(kinds['not run'])} not run")
    return 1 if bad else 0


_SAMPLE = """
        FAIL [   1.0s] (1/5) rivet-cli::live_suite m::open_defect_as_recorded
        FAIL [   1.0s] (2/5) rivet-cli::live_suite m::open_defect_broken_by_a_fixture
        PASS [   1.0s] (3/5) rivet-cli::live_suite m::open_defect_fixed
        FAIL [   1.0s] (4/5) rivet-cli::live_suite m::open_defect_nobody_recorded
        PASS [   1.0s] (5/5) rivet-cli::live_suite m::a_regular_cell
    thread 'm::open_defect_as_recorded' (1) panicked at tests/x.rs:1:1:
    refusal contract: the invocation ended with success (exit 0), expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]
    thread 'm::open_defect_broken_by_a_fixture' (2) panicked at tests/x.rs:2:2:
    mysql exec: Unknown column 'label' in 'field list'
    thread 'm::open_defect_nobody_recorded' (4) panicked at tests/x.rs:4:4:
    anything
"""


def _self_test() -> None:
    def entry(cell: str, line: str) -> known_red.KnownRed:
        """A ledger entry of the fixture, keyed by its cell and the one product code its line carries."""
        return known_red.KnownRed(known_red.held(f"m::{cell} — {line}", known_red.Code.RIVET_TYPE_UNSAFE_MAPPING), known_red.Cause.PRODUCT, "self-test", "2099-01-01", datetime.date(2026, 1, 1))

    coded = "expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]"
    ledger = {f"m::{c}": entry(c, line) for c, line in [
        ("open_defect_as_recorded", f"refusal contract: check was not refused, it ended with success (exit 0), {coded}"),
        ("open_defect_broken_by_a_fixture", f"refusal contract: {coded}"),
        ("open_defect_fixed", coded),
        ("open_defect_on_another_stand", coded),
    ]}
    kinds = grade(_SAMPLE, ledger)
    assert kinds["as recorded"] == ["m::open_defect_as_recorded"], kinds
    assert len(kinds["OTHER REASON"]) == 1 and "Unknown column 'label'" in kinds["OTHER REASON"][0], kinds
    assert len(kinds["FIXED"]) == 1 and kinds["FIXED"][0].startswith("m::open_defect_fixed"), kinds
    assert len(kinds["NO ENTRY"]) == 1 and kinds["NO ENTRY"][0].startswith("m::open_defect_nobody_recorded"), kinds
    assert kinds["not run"] == ["m::open_defect_on_another_stand"], kinds
    assert not any("a_regular_cell" in line for lines in kinds.values() for line in lines), kinds
    all_recorded = grade(_SAMPLE, {"m::open_defect_as_recorded": ledger["m::open_defect_as_recorded"]})
    assert all_recorded["OTHER REASON"] == [] and len(all_recorded["NO ENTRY"]) == 3
    assert all(f"::{OPEN}" in cell for cell in recorded()), "the real ledger's open cells are named open_defect_"
    import contextlib
    import io
    import tempfile
    from unittest import mock
    with tempfile.TemporaryDirectory() as d, contextlib.redirect_stdout(io.StringIO()):
        empty, ran_none = os.path.join(d, "empty.log"), os.path.join(d, "none.log")
        open(empty, "w").close()
        with open(ran_none, "w") as f:
            f.write("    Starting 1 test across 1 binary\n        PASS [   1.0s] (1/1) rivet-cli::live_suite m::a_regular_cell\n")
        no_cell = os.path.join(d, "no_cell.log")
        with open(no_cell, "w") as f:
            f.write("    Starting 0 tests across 1 binary (4206 tests skipped)\n")
        graded_empty, graded_none = main([empty]), main([ran_none])
        with mock.patch.object(known_red, "cells", return_value={}):
            none_open, other_cell_ran = main([no_cell]), main([ran_none])
        with mock.patch.object(known_red, "cells", return_value=ledger):
            recorded_but_absent = main([no_cell])
    assert graded_empty == 2, "an empty log graded as a pass (#1098)"
    assert graded_none == 2, "a run with no open_defect_ cell graded as a pass (#1098)"
    assert (none_open, other_cell_ran, recorded_but_absent) == (0, 2, 2), "only an empty ledger beside an empty filter is a pass"
    print("self-test ok: a cell red for another reason, a fixed one and one without an entry each fail; a cell not run is listed")


def main(argv: list[str]) -> int:
    if argv == ["--self-test"]:
        _self_test()
        return 0
    if argv:
        with open(argv[0], encoding="utf-8", errors="replace") as f:
            log = f.read()
        if "Starting " not in log:
            print(f"open defects: {argv[0]} holds no nextest run; nothing was graded")
            return 2
    else:
        ran = subprocess.run(RUN, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
                             env=nextest_pinned(dict(os.environ)))
        log = ran.stdout
        if "Starting " not in log:
            print(log[-3000:])
            print("open defects: nextest did not start; nothing was graded")
            return 2
    ledger = recorded()
    if not ledger and "Starting 0 tests" in log:
        print("open defects: none is recorded, and the tree holds no open_defect_ cell")
        return 0
    kinds = grade(log, ledger)
    if not any(kinds[k] for k in ("as recorded", "OTHER REASON", "FIXED", "NO ENTRY")):
        report(kinds)
        print("open defects: no open_defect_ cell ran; nothing was graded")
        return 2
    return report(kinds)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
