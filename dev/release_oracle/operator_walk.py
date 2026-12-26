"""The operator walk: every journey of docs/operator-journeys.yaml with its breakages, per engine, by the previous release and by this binary on one stand.

A step holds or fails by its own expectation (an exit, a code, rows read back by the engine's client and by DuckDB
or ClickHouse). A step that holds on the previous release and fails here is a regression; one that is new here and
fails, or that this binary never reached, is red as well. One that fails on both releases is printed and is not red:
the previous release is the baseline, so no list of known failures is kept. The generated cells of
tests/live/journeys.rs walk the commands of the docs; this stage adds what goes wrong between them.
`python3 -m dev.release_oracle.operator_walk --self-test`, or one journey on one engine: `NAME ENGINE`.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Sequence
from pathlib import Path

from .core import Ledger, rivet_bin, run_lanes
from .journeys import (  # noqa: F401  (they register the journeys)
    exports,
    loads,
    recovery,
)
from .journeys.stand import ENGINES, GCS
from .journeys.walk import JOURNEYS, STOPPED, Step, keyed, walk
from .regression import _require_prev_binary

__all__ = ["SERVERS", "verify_operator_walk"]

SCEN = "operator_walk"
SERVERS = (*dict.fromkeys(s for e in ENGINES.values() for s in (e.batch, e.stream)), "postgres-state", "clickhouse", "fake-gcs")
#: The release whose state schema is older than the previous release's: the state J13 migrates.
OLDER_RELEASE = "RIVET_LEASE_CARRIER_BIN"
LOGS = Path("target/operator-walk")


def judge(before: Sequence[Step], now: Sequence[Step]) -> tuple[list[str], list[str]]:
    """(what is red, what fails on both releases) of one journey walked by the previous release and by this binary."""
    old, new, red, both = keyed(before), keyed(now), [], []
    for key, step in new.items():
        if step.ok:
            continue
        was = old.get(key)
        if step.what != STOPPED and was is not None and not was.ok:
            both.append(f"{step.name}: {step.detail}")
        else:
            red.append(f"{step.name}: {step.detail}{' (the previous release passes it)' if was is not None and was.ok else ''}")
    red += [f"{step.name}: never reached" for key, step in old.items() if key not in new and step.what != STOPPED]
    return red, both


def verify_operator_walk(led: Ledger) -> None:
    """Walk every journey per engine with both binaries, an engine's journeys one after another and the engines side by side."""
    led.phase("operator walk — every journey and its breakages, the previous release against this binary")
    prev = _require_prev_binary(led, "-", "-", SCEN, "-", "the operator walk")
    if prev is None:
        return
    older = Path(os.environ[OLDER_RELEASE]).resolve() if os.environ.get(OLDER_RELEASE) else None
    GCS.create()
    root = LOGS.resolve()

    def cell(name: str, engine: str):
        """The cell of one journey on one engine."""
        def graded(sub: Ledger) -> None:
            """Walk it twice and compare."""
            with sub.span(f"walk {name} {engine}"):
                before = walk(name, engine, Path(prev).resolve(), older, root / "previous", graded=False)
                now = walk(name, engine, rivet_bin().resolve(), older, root / "this", graded=True)
            red, both = judge(before, now)
            for line in both:
                sub.skip(f"{name}[{engine}] fails on both releases: {line}")
            for line in red:
                sub.bad(f"{name}[{engine}] {line}")
            msg = f"operator walk {name}[{engine}]: {len(now)} steps, {len(red)} worse than the previous release, {len(both)} failing on both"
            (sub.failed if red else sub.passed)(engine, "-", SCEN, name, msg, "; ".join(red)[:2000])
        return (engine, graded, (engine, "-", SCEN, name))

    run_lanes(led, [cell(name, e) for name, j in JOURNEYS.items() for e in j.engines])


def _self_test() -> None:
    """The verdict: a step the previous release passes, a new failing step, a step never reached and a stopped walk are red; one failing on both is not."""
    def step(what: str, ok: bool) -> Step:
        """One step of the part `p`."""
        return Step("p", what, "", ok, "d")

    assert judge([step("a", True)], [step("a", True)]) == ([], [])
    red, both = judge([step("a", True), step("b", False)], [step("a", False), step("b", False)])
    assert red == ["[p] a: d (the previous release passes it)"] and both == ["[p] b: d"], (red, both)
    assert judge([], [step("a", False)])[0] == ["[p] a: d"], "a step only this binary walks must hold"
    assert judge([step("a", True), step("b", True)], [step("a", True)])[0] == ["[p] b: never reached"]
    assert judge([step(STOPPED, False)], [step(STOPPED, False)])[0], "a walk that stopped graded nothing after it, whatever the previous release did"
    assert judge([step("a", True), step("a", False)], [step("a", True), step("a", False)]) == ([], ["[p] a: d"]), "the second repeat of a step is its own step"
    from .stand_stacks import stack_services

    missing = set(SERVERS) - set(stack_services("lean"))
    assert not missing, f"the lean stack lacks {sorted(missing)}"
    print("operator walk self-test ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        _self_test()
    else:
        GCS.create()
        name, engine = sys.argv[1:3]
        steps = walk(name, engine, rivet_bin().resolve(), None, LOGS.resolve() / "this", graded=False)
        for s in steps:
            print("ok  " if s.ok else "FAIL", s.name, "" if s.ok else s.detail)
        sys.exit(0 if all(s.ok for s in steps) else 1)
