"""Shared plumbing for the release oracle: the result ledger, process running,
and the store/engine helpers every layer needs.

Why this exists in Python at all — the bash it replaces was correct in shape but
kept losing to the SHELL rather than to the checks it makes. Three bites, all in
`dev/release-oracle/`:

* `local store=$1 ... dl="…${store}…"` on ONE line. macOS bash 3.2 expands the
  same-line `${store}` against the ENCLOSING scope, so it silently took the
  caller's value where one existed (the batch load path, which has a `store`
  local) and, under `set -u`, ABORTED the function where none did (the CDC
  path). The CDC layer of the go/no-go gate therefore reported
  `independent-readback[!=5]` for every engine and could never pass.
* the same gotcha twice more in `run.sh` (`bring_up`, `seed_engine`), each fixed
  with a "# own line (bash 3.2 …)" comment — a fix that has to be remembered per
  site rather than made impossible.
* `$?` after a pipeline reading the exit status of the LAST stage, so a failing
  check read as a pass.

None of those failure modes exist here: names are function-local by
construction, a subprocess result is an object with its own returncode, and
strings are passed as argv lists rather than re-parsed by a shell.

The output format is deliberately IDENTICAL to the bash version — same glyphs,
same colours, same final table and exit code — so a reader (or a CI log diff)
cannot tell which implementation produced a run, and the rewrite can be verified
by comparing transcripts rather than by trust.
"""

from __future__ import annotations

import functools
import io
import os
import platform
import re
import subprocess
import sys
import threading
import time
from contextlib import contextmanager, redirect_stdout
from dataclasses import dataclass, field, replace
from enum import Enum
from pathlib import Path
from typing import Callable, Iterable, Sequence
from unittest import mock

try:
    from ..pytools.shell import have, mysql_client, wait_until
except ImportError:  # loaded as a top-level module by rowhash.py
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pytools"))
    from shell import have, mysql_client, wait_until  # type: ignore

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
#: The gate kind whose green verdict may support a tag: `make release-oracle-full`, nothing given up.
FULL_GATE = "release-oracle-full"
#: The measured island alone (`make release-oracle-island`): the other record a tag needs.
ISLAND_GATE = "release-oracle-island"
#: Every other run that writes a verdict line (the bare `make release-oracle`, a run with an escape).
REDUCED_GATE = "release-oracle"
#: The verdict of a run whose tree (HEAD or a tracked file) changed between its first stage and its report.
TREE_MOVED = "TREE-MOVED"
#: The two machines one gate sha is graded on (`--half`); each writes its own record kind, `half_gate(half)`.
HOSTED, DEVBOX = "hosted", "devbox"
HALVES = (HOSTED, DEVBOX)
#: The place of a live test the hosted half runs on the runner that holds the replica topologies instead of the lean stand.
REPLICAS = "replicas"


def half_gate(half: str) -> str:
    """The record kind of one half of the full gate."""
    return f"{FULL_GATE}-{half}"


#: The record kind of one slice of the hosted half (`--live-shard i/n`): never the half, so no reader takes one slice for the whole of it.
HOSTED_SHARD_GATE = f"{FULL_GATE}-{HOSTED}-shard"

#: The gate kinds a tag rests on: an env skip no `skip_allow` entry excuses is ungraded in each, at the gate and at the tag.
TAG_GATES = (FULL_GATE, ISLAND_GATE, *map(half_gate, HALVES), HOSTED_SHARD_GATE)


class OracleUnavailable(Exception):
    """The oracle's own transport failed on every try: the cell graded nothing, which is not a product verdict."""


class Status(str, Enum):
    """A cell's outcome.

    `SKIP` is load-bearing: a down service or an absent credential must never
    read as a pass. `FAIL` and `INFRA` set the non-zero exit; only `FAIL` says the product is wrong.
    """

    PASS = "PASS"
    FAIL = "FAIL"
    SKIP = "SKIP"
    KNOWN = "KNOWN"  # a failure recorded in known_red.py with a reason, in date
    INFRA = "INFRA"  # the ORACLE could not read (its own transport), so the cell graded nothing
    NA = "N/A"


class SkipCause(str, Enum):
    """Why a cell did not run: only ENV can hide a broken stand, so only ENV is graded in a full gate."""

    ENV = "ENV"
    DESIGN = "DESIGN"
    REDUCED = "REDUCED"
    DOWNSTREAM = "DOWNSTREAM"


@dataclass(frozen=True)
class Cell:
    engine: str
    version: str
    scenario: str
    store: str
    status: Status
    detail: str = ""
    cause: SkipCause | None = None

    def __post_init__(self) -> None:
        """A SKIP names its cause (coerced to the one enum), and no other status carries one."""
        if self.cause is not None:
            object.__setattr__(self, "cause", SkipCause(self.cause))
        if (self.status is Status.SKIP) != (self.cause is not None):
            raise TypeError(f"{self.scenario}: a SKIP row names its SkipCause and no other row does ({self.status}, {self.cause})")

    @property
    def skip_id(self) -> tuple[str, str, str]:
        """The key `skip_allow` and the timings record name a skipped cell by."""
        return (self.scenario, self.engine, self.store)


#: Stage function name -> ledger rows it recorded this run (filled by `record_stage_runs` wrappers).
STAGES_RUN: dict[str, int] = {}
#: Every `sc_*` / `verify_*` name `record_stage_runs` found in the gate's modules.
STAGES_DEFINED: set[str] = set()
_STAGES_LOCK = threading.Lock()


def record_stage_runs(modules: Iterable[object]) -> None:
    """Wrap every `sc_*` / `verify_*` bound in `modules` so a call records its name and the rows it added, and a raise becomes a FAIL row instead of ending the gate."""
    for mod in modules:
        for name, fn in list(vars(mod).items()):
            if not (name.startswith(("sc_", "verify_")) and callable(fn)):
                continue
            STAGES_DEFINED.add(name)
            if getattr(fn, "_stage_recorded", False):
                continue

            def wrapped(*args, _name=name, _fn=fn, **kw):
                led = args[0] if args and isinstance(args[0], Ledger) else None
                before = len(led.cells) if led else 0
                try:
                    return _fn(*args, **kw)
                except (Exception, SystemExit) as e:
                    if led is None:
                        raise
                    import traceback
                    traceback.print_exc()
                    eng = args[1] if len(args) > 1 and isinstance(args[1], str) else "-"
                    first = next((ln for ln in str(e).splitlines() if ln.strip()), "")
                    led.failed(eng, "-", _name, "-", f"{_name} raised {type(e).__name__}: {first}")
                    return None
                finally:
                    added = len(led.cells) - before if led else 0
                    with _STAGES_LOCK:
                        STAGES_RUN[_name] = STAGES_RUN.get(_name, 0) + added

            wrapped._stage_recorded = True  # type: ignore[attr-defined]
            wrapped.__name__ = name
            setattr(mod, name, wrapped)


def matrix_test_stages(doc: dict, defined: set[str]) -> dict[str, str]:
    """The `test` rows of the gate matrix -> the stage each must run: `verify_<id>` for a preflight (and an infra row that has one), `sc_<id>` for a scenario with any `test` cell."""
    out: dict[str, str] = {}
    for row in doc.get("preflights") or []:
        if row.get("status") == "test":
            out[f"verify_{row['id']}"] = f"preflight `{row['id']}`"
    for row in doc.get("infra") or []:
        if row.get("status") == "test" and f"verify_{row['id']}" in defined:
            out[f"verify_{row['id']}"] = f"infra `{row['id']}`"
    for row in doc.get("scenarios") or []:
        if any(v == "test" for k, v in row.items() if k not in ("id", "what")):
            out[f"sc_{row['id']}"] = f"scenario `{row['id']}`"
    return out


class Ledger:
    """Every check's outcome, and the one place that decides releasability.

    The bash version kept a `RESULTS` array of `|`-joined strings plus a separate
    `RED` flag mutated by `bad()`. Two representations of one fact drift: a check
    could print `✗` without adding a row, or add a FAIL row without setting RED
    (the exit code then said releasable). Here the verdict is DERIVED from the
    rows, so the printed table and the exit code cannot disagree.
    """

    def __init__(self, *, colour: bool | None = None) -> None:
        self.cells: list[Cell] = []
        self.known_seen: set[str] = set()
        self.known_passed: set[str] = set()
        self.known_ran: set[str] = set()
        if colour is None:
            colour = sys.stdout.isatty() or os.environ.get("FORCE_COLOR") == "1"
        self._colour = colour
        # Per-phase wall-clock, so the gate self-reports WHERE the 30–60 min goes
        # (each `phase()` closes the previous one; `report()` prints the breakdown
        # sorted slowest-first). Answers "what takes so long" every run, cheaply.
        self._phase_times: list[tuple[str, float]] = []
        #: Phase -> the machine's 1-minute load average when it opened and when it closed.
        self._phase_load: dict[str, tuple[float, float]] = {}
        self._load_at_start = 0.0
        self._cur_phase: str | None = None
        self._phase_start: float = time.perf_counter()
        # Buffered mode: a per-ENGINE sub-ledger under parallel `engine_loop`
        # collects its lines here instead of printing them, so concurrent engines
        # do not interleave into an unreadable stream. The parent `flush_into`s
        # each engine's block in engine order after the join. `None` = print live.
        self._buf: list[str] | None = None
        # Named sub-spans INSIDE a phase — the granularity `phase()` cannot give
        # under the PARALLEL engine matrix, where every engine collapses into one
        # wrapping phase and the buffered children's `_phase_times` are dropped at
        # merge (summing overlapping child phases would overcount). A `span` is a
        # single wall-clock ("mssql: blessed_flow", "postgres: seed"); `flush_into`
        # folds a child's spans into the parent, and `report()` prints them as a
        # SEPARATE breakdown that is honest about the overlap — spans in different
        # engines run concurrently, so they are ranked, never summed into a total.
        self._spans: list[tuple[str, float]] = []
        self._splits: list[tuple[str, float]] = []
        #: Why the stand stopped grading the product mid-run (a disk under its floor); set = STAND-INVALID.
        self.stand_invalid = ""

    # ── printing ──
    def _c(self, code: str, text: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self._colour else text

    def _emit(self, line: str) -> None:
        if self._buf is None:
            print(line, flush=True)
        else:
            self._buf.append(line)

    def phase(self, msg: str) -> None:
        # Close the previous phase's wall-clock before opening this one.
        now, load = time.perf_counter(), os.getloadavg()[0]
        if self._cur_phase is not None:
            self._phase_times.append((self._cur_phase, now - self._phase_start))
            self._phase_load[self._cur_phase] = (self._load_at_start, load)
        self._load_at_start = load
        self._cur_phase = msg
        self._phase_start = now
        self._emit(self._c("1;34", f"▸ {msg}"))

    def ok(self, msg: str) -> None:
        self._emit(self._c("1;32", f"  ✓ {msg}"))

    def bad(self, msg: str) -> None:
        self._emit(self._c("1;31", f"  ✗ {msg}"))

    def skip(self, msg: str) -> None:
        self._emit(self._c("1;33", f"  ⊘ {msg}"))

    @contextmanager
    def span(self, name: str):
        """Time a named step inside a phase (e.g. one scenario of one engine).
        Records a single wall-clock into `_spans`; survives the buffered-child
        merge that drops `_phase_times`, so the parallel engine matrix's internals
        are visible in the final timing breakdown. Nesting is fine — a span and a
        sub-span it contains are ranked independently, not netted."""
        t0 = time.perf_counter()
        try:
            yield
        finally:
            self._spans.append((name, time.perf_counter() - t0))

    def record_span(self, name: str, seconds: float) -> None:
        """Record a wall-clock measured by the caller (a step between two marks)."""
        self._spans.append((name, seconds))

    @contextmanager
    def split(self, name: str):
        """Time one internal split of a stage into `_splits`, which the timings record keeps whole."""
        t0 = time.perf_counter()
        try:
            yield
        finally:
            self.record_split(name, time.perf_counter() - t0)

    def record_split(self, name: str, seconds: float) -> None:
        """Record a split's wall-clock measured by the caller."""
        self._splits.append((name, seconds))

    def buffered_child(self) -> "Ledger":
        """A sub-ledger that BUFFERS output (for one parallel engine). Its cells +
        buffered lines are folded back with `flush_into` after the engine finishes."""
        child = Ledger(colour=self._colour)
        child._buf = []
        return child

    def flush_into(self, parent: "Ledger") -> None:
        """Fold this buffered child into `parent`: print its collected block (in one
        contiguous run, so an engine's output is not interleaved with a sibling's)
        and merge its cells. Per-phase timings are NOT merged — the parent's
        wrapping phase already holds the parallel wall-clock; summing overlapping
        child phases would overcount."""
        for line in self._buf or []:
            parent._emit(line)
        parent.cells.extend(self.cells)
        parent.known_seen |= self.known_seen
        parent.known_passed |= self.known_passed
        parent.known_ran |= self.known_ran
        # Spans DO travel (unlike _phase_times): each is a per-engine wall-clock
        # the parent reports ranked, not summed, so overlap across engines is not
        # double-counted. This is the only window into the parallel matrix.
        parent._spans.extend(self._spans)
        parent._splits.extend(self._splits)

    # ── recording ──
    def add(
        self,
        engine: str,
        version: str,
        scenario: str,
        store: str,
        status: Status,
        detail: str = "",
        cause: SkipCause | None = None,
    ) -> None:
        self.cells.append(Cell(engine, version, scenario, store, status, detail, cause))

    def passed(self, engine: str, version: str, scenario: str, store: str, msg: str, detail: str = "") -> None:
        """Print the ✓ AND record the row — one call, so the two cannot diverge."""
        from . import known_red
        ran = {k.match for k in known_red.of_cell(msg)}
        self.known_passed |= ran
        self.known_ran |= ran
        self.ok(msg)
        self.add(engine, version, scenario, store, Status.PASS, detail or msg)

    def failed(self, engine: str, version: str, scenario: str, store: str, msg: str, detail: str = "") -> None:
        from . import known_red
        self.known_ran |= {k.match for k in known_red.of_cell(msg)}
        entry, in_date = known_red.match(msg)
        if entry is not None:
            self.known_seen.add(entry.match)
        if entry is not None and in_date:
            self.skip(f"KNOWN RED ({entry.cause.value}, until {entry.expires}: {entry.reason}) — {msg}")
            self.add(engine, version, scenario, store, Status.KNOWN, detail or msg)
            return
        if entry is not None:
            msg = f"{msg} — its known-red entry EXPIRED {entry.expires}: fix it or renew the entry"
        self.bad(msg)
        self.add(engine, version, scenario, store, Status.FAIL, detail or msg)

    def cell_passed(self, cell: str) -> None:
        """A passing live cell: the known-red entry written for its failure (`<cell> — <symptom>`) is fixed, not unexercised."""
        from . import known_red
        ran = {k.match for k in known_red.KNOWN_RED if k.match.startswith(f"{cell} — ")}
        self.known_passed |= ran
        self.known_ran |= ran

    def record_evidence(self) -> None:
        """Every live cell that passed this run goes to docs/evidence/last-green.yaml as a gate run of this tree; a failure to write is said, never raised."""
        if not GREEN_CELLS:
            return
        try:
            from ..pytools import evidence
            n = evidence.record_greens(sorted(GREEN_CELLS), by="gate", path=evidence.LEDGER)
            print(f"  evidence: {n} green live cell(s) recorded in {evidence.LEDGER.relative_to(ROOT)}")
        except Exception as e:  # noqa: BLE001 — evidence must not fail the gate it describes
            print(f"  evidence: NOT recorded ({e})")

    def close_known_red(self, lane: str, island: re.Pattern[str]) -> None:
        """After a FULL run of `lane`: a known-red entry that lane owes (the island grades what `island` matches) and no failure matched is FAIL, so it is fixed, re-keyed or run again."""
        from . import known_red
        for k in known_red.KNOWN_RED:
            if known_red.owed_by(k, lane, island) and k.match not in self.known_seen:
                why = ("its cell PASSED this run — it is fixed; remove it from dev/release_oracle/known_red.py"
                       if k.match in self.known_passed else
                       "its cell ran and failed without this entry's pin: the failure changed; re-key the entry to the new cause, or fix it"
                       if k.match in self.known_ran else
                       "no cell this run exercised it, so it excuses nothing; its engine leg or stage may not have run: "
                       "run that leg again, and remove the entry only after a run in which its cell passed")
                msg = f"known-red entry `{k.match}` matched no failure: {why}"
                self.bad(msg)
                self.add("-", "-", "known_red", "-", Status.FAIL, msg)

    def close_matrix_rows(self, doc: dict | None = None, owned: Callable[[str], bool] = lambda fn: True) -> None:
        """After a FULL run: every `test` row of docs/release-gate-matrix.yaml whose stage this run `owned` ran it, and the stage recorded a row."""
        if doc is None:
            doc = read_yaml(ROOT / "docs/release-gate-matrix.yaml")
        for fn, row in sorted(matrix_test_stages(doc, STAGES_DEFINED).items()):
            if not owned(fn):
                continue
            rows = STAGES_RUN.get(fn)
            if rows is None:
                why = f"{row} is `test` in docs/release-gate-matrix.yaml but {fn}() never ran this gate"
            elif rows == 0:
                why = f"{row} ran {fn}() and it recorded no ledger row: a check that graded nothing"
            else:
                continue
            self.bad(why)
            self.add("-", "-", "matrix_rows", "-", Status.FAIL, why)

    def ungraded(self, engine: str, version: str, scenario: str, store: str, msg: str, detail: str = "") -> None:
        """The oracle's own infrastructure failed: blocking, and never a verdict on the product."""
        self._emit(self._c("1;35", f"  ⚠ ORACLE INFRA (the cell graded nothing; re-run it) — {msg}"))
        self.add(engine, version, scenario, store, Status.INFRA, detail or msg)

    def incident(self, engine: str, version: str, scenario: str, store: str, msg: str, detail: str, target: str) -> bool:
        """When `target` answered earlier in this run it went away mid-run: record INFRA (a stand incident) and return True."""
        if not (target and _stand_health().BOOK.seen_up(target)):
            return False
        self.ungraded(engine, version, scenario, store, f"{msg} [stand incident: {target} answered earlier in this run]", detail or msg)
        return True

    def skipped(self, engine: str, version: str, scenario: str, store: str, msg: str, detail: str = "", *,
                cause: SkipCause, target: str = "") -> None:
        """Print the ⊘ AND record a SKIP row that names why it did not run; an ENV skip of a `target` that answered earlier is a stand incident (INFRA)."""
        if cause is SkipCause.ENV and self.incident(engine, version, scenario, store, msg, detail, target):
            return
        self.skip(msg)
        self.add(engine, version, scenario, store, Status.SKIP, detail or msg, cause=cause)

    def not_applicable(self, engine: str, version: str, scenario: str, store: str, reason: str) -> None:
        """Record a declared N/A row with its reason; it neither passes nor fails."""
        self.add(engine, version, scenario, store, Status.NA, reason)

    # ── verdict ──
    @property
    def red(self) -> bool:
        return any(c.status is Status.FAIL for c in self.cells)

    def grade(self, cell: Cell, gate: str) -> Cell:
        """The cell as the verdict reads it: an ENV skip in a gate a tag rests on is INFRA unless `skip_allow` excuses it today."""
        if gate not in TAG_GATES or cell.cause != SkipCause.ENV:
            return cell
        from . import skip_allow
        if skip_allow.excused(*cell.skip_id) is not None:
            return cell
        return replace(cell, status=Status.INFRA, cause=None,
                       detail=f"{cell.detail} [env skip, not excused in skip_allow.py: a tag gate does not pass on a stand that was not there]")

    def graded(self, gate: str) -> list[Cell]:
        """Every row as the verdict reads it."""
        return [self.grade(c, gate) for c in self.cells]

    def ungraded_count(self, gate: str = REDUCED_GATE) -> int:
        """How many rows grade nothing: the oracle's own failures and the unexcused env skips of a tag gate."""
        return sum(c.status is Status.INFRA for c in self.graded(gate))

    def skip_counts(self) -> dict[str, int]:
        """SKIP rows per cause."""
        return {k.value: n for k in SkipCause if (n := sum(c.cause == k for c in self.cells))}

    def env_skips(self) -> list[tuple[str, str, str]]:
        """Every env-skipped cell's id, excused or not: the tag re-reads them against the ledger as it is then."""
        return sorted({c.skip_id for c in self.cells if c.cause == SkipCause.ENV})

    def verdict(self, gate: str = REDUCED_GATE) -> str:
        """The run's verdict, derived from the rows: a stand that failed mid-run outranks a product FAIL, which outranks an ungraded cell."""
        if self.stand_invalid:
            return "STAND-INVALID"
        return "NOT RELEASABLE" if self.red else "NOT GRADED" if self.ungraded_count(gate) else "RELEASE-READY"

    def report(self, *, full: bool = False, gate: str = REDUCED_GATE, tree: tuple[str, bool] | None = None,
               config: dict | None = None, reread: Callable[[], tuple[str, bool]] | None = None, shard: str = "",
               stages: Sequence[str] = ()) -> int:
        """Print the table and the verdict; only a `full` gate run records a timings line (naming `gate`) and may say RELEASE-READY, and not when the tree `reread` returns is no longer the `tree` the run began on."""
        self.record_evidence()
        print()
        self.phase("Release Oracle result")
        print(f"  {'ENGINE':<10} {'VER':<6} {'SCENARIO':<16} {'STORE':<8} STATUS")
        for c in self.graded(gate):
            print(
                f"  {c.engine:<10} {c.version:<6} {c.scenario:<16} {c.store:<8} "
                f"{c.status.value} {c.detail}"
            )
        print()
        if skips := self.skip_counts():
            print("  SKIPPED " + sum_line(skips))
            print()
        # Wall-clock breakdown — the phases that actually cost the 30–60 min,
        # slowest first. `phase("Release Oracle result")` above closed the last
        # real phase, so `_phase_times` now holds every phase but this report line.
        timed = [t for t in self._phase_times if not t[0].startswith("Release Oracle result")]
        if timed:
            total = sum(d for _, d in timed)
            self.phase("Timing (wall-clock, slowest first)")
            for name, dur in sorted(timed, key=lambda p: p[1], reverse=True)[:15]:
                pct = (dur / total * 100.0) if total > 0 else 0.0
                lo, hi = self._phase_load.get(name, (0.0, 0.0))
                print(f"  {dur / 60.0:6.1f} min  {pct:4.0f}%  load {lo:5.1f}->{hi:5.1f}  {name}")
            print(f"  {total / 60.0:6.1f} min  total (sum of phases)")
            print()
        # Inside-the-phase breakdown — the per-engine / per-scenario spans that the
        # opaque "Engine matrix" phase hides. Ranked slowest-first; NOT summed,
        # because spans in different engines overlap under `--engine-parallel`. This
        # is the "where does the time go INSIDE the calls" view.
        if self._spans:
            self.phase("Timing — inside the parallel stages (per span; concurrent, so ranked not summed)")
            for name, dur in sorted(self._spans, key=lambda p: p[1], reverse=True)[:40]:
                print(f"  {dur / 60.0:6.1f} min  {name}")
            print()
            # Per-CELL rollup: a matrix cell span is named "cell <engine> <kind> …".
            # There are too many to list flat, and the distribution — not any one
            # cell — is what decides whether cell-level parallelism would pay. Bucket
            # by "<engine> <kind>" and show count / sum / mean / max / slowest. Sums
            # are within ONE engine's SEQUENTIAL cell loop, so they ARE additive; the
            # gap between a group's SUM and its MAX is exactly the wall-clock a
            # parallel cell loop could reclaim.
            cells = [(n, d) for n, d in self._spans if n.startswith("cell ")]
            if cells:
                groups: dict[str, list[tuple[str, float]]] = {}
                for n, d in cells:
                    key = " ".join(n.split()[1:3])  # "<engine> <kind>"
                    groups.setdefault(key, []).append((n, d))
                self.phase("Timing — matrix cells per engine×kind (SUM is sequential; SUM−MAX = parallelisable slack)")
                for key in sorted(groups, key=lambda k: sum(d for _, d in groups[k]), reverse=True):
                    members = groups[key]
                    tot = sum(d for _, d in members)
                    mx_name, mx = max(members, key=lambda p: p[1])
                    print(f"  {tot / 60.0:6.1f} min  {key:22} n={len(members):<3} "
                          f"mean={tot / len(members):4.1f}s  max={mx:4.1f}s ({mx_name.split(maxsplit=3)[-1]})")
                print()
            # Per-STEP rollup across every cell: "step <engine> <stage> <store>"
            # spans, grouped by stage × store — which step of the chain the
            # matrix's time actually goes to.
            steps = [(n, d) for n, d in self._spans if n.startswith("step ")]
            if steps:
                by: dict[str, list[float]] = {}
                for n, d in steps:
                    _, _eng, stage, store = n.split(maxsplit=3)
                    by.setdefault(f"{stage} {store}", []).append(d)
                self.phase("Timing — chain steps per stage×store (summed over every cell and engine)")
                for key in sorted(by, key=lambda k: sum(by[k]), reverse=True):
                    ds = by[key]
                    print(f"  {sum(ds) / 60.0:6.1f} min  {key:28} n={len(ds):<4} "
                          f"mean={sum(ds) / len(ds):5.1f}s  max={max(ds):5.1f}s")
                print()
        if self._splits:
            self.phase("Timing - stage splits (concurrent, so ranked not summed)")
            for name, minutes in split_minutes(self._splits).items():
                print(f"  {minutes:6.1f} min  {name}")
            print()
        end_tree = (reread or tree_identity)() if full and tree is not None else tree
        moved = end_tree != tree
        verdict = TREE_MOVED if moved else self.verdict(gate)
        ungraded = self.ungraded_count(gate)
        if full:
            record_timings(
                TIMINGS_HISTORY, timed, self._spans, verdict,
                sum(c.status is Status.PASS for c in self.cells),
                sum(c.status is Status.FAIL for c in self.cells),
                self._phase_load, gate=gate, tree=tree, config=config, splits=self._splits,
                skipped=sum(self.skip_counts().values()), skipped_env=self.env_skips(), shard=shard, stages=stages,
            )
        known = [c for c in self.cells if c.status is Status.KNOWN]
        if known:
            print(self._c("1;33", f"  {len(known)} KNOWN RED cell(s), each recorded in known_red.py with a reason and an expiry."))
        if ungraded:
            print(self._c("1;35", f"  {ungraded} cell(s) NOT GRADED: the oracle's own read failed or an env skip no skip_allow entry excuses. "
                                  "Not a product verdict; re-run them."))
            for c in (c for c in self.graded(gate) if c.status is Status.INFRA):
                print(self._c("1;35", f"    {c.engine}/{c.scenario}/{c.store}: {c.detail[:160]}"))
        if moved:
            print(self._c("1;31", f"  {TREE_MOVED} — the tree was {tree} when the run began and {end_tree} when it ended; the stages "
                                  "graded more than one tree. Run the gate again on a tree nobody touches."))
            return 1
        if self.stand_invalid:
            print(self._c("1;35", f"  STAND-INVALID — {self.stand_invalid} during the run; its reds grade the stand, "
                                  "not the product. Restore the stand (disk, state DB, containers) and run the gate again."))
            return 1
        if self.red:
            print(self._c("1;31", "  NOT RELEASABLE — one or more cells failed (see ✗ above)."))
            return 1
        if ungraded:
            print(self._c("1;35", "  NOT GRADED — no cell failed, and the cells above were never graded."))
            return 1
        if not full:
            print(self._c("1;33", f"  PARTIAL RUN — the {len(self.cells)} row(s) selected carry no failure. Not a gate "
                                  "verdict, and no timings line was written."))
            return 0
        print(self._c("1;32", "  RELEASE-READY — every non-skipped cell is green, and no skip is an env skip the gate has not excused."))
        return 0


def read_yaml(path: Path) -> object:
    """`yaml.safe_load` of the file at `path`, parsed by libyaml when the install has it."""
    import yaml
    return yaml.load(path.read_text(), Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))


def sum_line(counts: dict[str, int]) -> str:
    """`N rows (CAUSE n, ...)` for a per-cause count."""
    return f"{sum(counts.values())} row(s): " + ", ".join(f"{k} {n}" for k, n in counts.items())


def first_error(text: str) -> str:
    """The first line of a command's output that names an error, else its last non-empty line."""
    lines = [ln.strip() for ln in (text or "").splitlines() if ln.strip()]
    return next((ln for ln in lines if re.match(r"(?i)(error\b|\[RIVET_|.*\berror:)", ln)), lines[-1] if lines else "")


#: One JSON line per full gate run (gitignored): where the wall-clock went, and the verdict `dev/pytools/release.py` reads.
TIMINGS_HISTORY = ROOT / "dev" / "release-oracle" / "timings.jsonl"
GATE_FAILURES = ROOT / "target" / "gate-failures"


def keep_failure_log(src: Path, name: str) -> Path:
    """Copy `src` to `target/gate-failures/<name>`, outside the work dir the gate deletes; return the kept path."""
    import shutil

    GATE_FAILURES.mkdir(parents=True, exist_ok=True)
    kept = GATE_FAILURES / name
    shutil.copy2(src, kept)
    return kept


def tree_identity(root: Path = ROOT) -> tuple[str, bool]:
    """HEAD's full commit and whether tracked files differ from it, the evidence ledger every gate run rewrites apart."""
    from ..pytools import evidence

    sha = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"],
                         capture_output=True, text=True).stdout.strip()
    return sha, evidence.tree_dirty(root)


def split_minutes(splits: list[tuple[str, float]]) -> dict[str, float]:
    """Minutes per split name, slowest first; a name recorded twice (two passes of one stage) is the sum."""
    total: dict[str, float] = {}
    for name, seconds in splits:
        total[name] = total.get(name, 0.0) + seconds
    return {n: round(d / 60.0, 2) for n, d in sorted(total.items(), key=lambda p: p[1], reverse=True)}


def record_timings(path: Path, phases: list[tuple[str, float]], spans: list[tuple[str, float]],
                   verdict: str, passed: int, failed: int, loads: dict[str, tuple[float, float]] | None = None,
                   gate: str = REDUCED_GATE, tree: tuple[str, bool] | None = None, config: dict | None = None,
                   splits: list[tuple[str, float]] | None = None, skipped: int = 0,
                   skipped_env: list[tuple[str, str, str]] | None = None, shard: str = "", stages: Sequence[str] = ()) -> dict:
    """Append this run's verdict (full commit, the graded binary's stamp and SHA-256, gate kind, the configuration it ran under, dirty tree, the skip count, every env-skipped cell, the stages it ran and the host's system and machine), phase, span and split timings (`splits_min`, uncut) and load averages to `path`; print the phase deltas against the previous run."""
    import datetime as _dt
    import json as _json

    sha, dirty = tree or tree_identity()
    rec = {
        "at": _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds"),
        "commit": sha[:8],
        "sha": sha,
        "binary": binary_stamp(),
        "binary_sha256": file_sha256(rivet_bin()),
        "gate": gate,
        **({"shard": shard} if shard else {}),
        "config": config,
        "dirty": dirty,
        "verdict": verdict,
        "passed": passed,
        "failed": failed,
        "skipped": skipped,
        "skipped_env": [list(i) for i in skipped_env or []],
        "stages": list(stages),
        "host": {"system": platform.system(), "machine": platform.machine()},
        "total_min": round(sum(d for _, d in phases) / 60.0, 1),
        "phases_min": {n.split(" — ")[0]: round(d / 60.0, 2) for n, d in phases},
        "phases_load1": {n.split(" — ")[0]: [round(x, 1) for x in v] for n, v in (loads or {}).items()},
        "cores": os.cpu_count(),
        "top_spans_min": {n: round(d / 60.0, 2) for n, d in sorted(spans, key=lambda p: p[1], reverse=True)[:40]},
        "splits_min": split_minutes(splits or []),
    }
    prev = None
    if path.exists():
        lines = [x for x in path.read_text().splitlines() if x.strip()]
        same = [r for r in map(_json.loads, lines) if r.get("gate") == gate and r.get("shard", "") == shard]
        prev = same[-1] if same else None
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as f:
        f.write(_json.dumps(rec) + "\n")
    if prev:
        print(f"  vs previous run ({prev.get('commit')} {prev.get('at')}): total "
              f"{prev.get('total_min')} -> {rec['total_min']} min")
        before = prev.get("phases_min", {})
        deltas = sorted(((rec["phases_min"].get(n, 0.0) - before.get(n, 0.0), n)
                         for n in set(before) | set(rec["phases_min"])), reverse=True)
        for d, n in [x for x in deltas if abs(x[0]) >= 0.5][:10]:
            print(f"    {d:+6.1f} min  {n}")
    print(f"  timings appended to {path}")
    return rec


# ── process running ────────────────────────────────────────────────────────────
# rivet's release binary only WARNS when a run skipped a per-export facade (debug
# builds panic); every command the gate runs is scanned for it, and the gate fails on it.
INVARIANT_MARKER = "run-integrity invariant violated"
INVARIANT_HITS: list[tuple[str, str]] = []


#: rivet's INTERNAL errors (a broken invariant — a bug) carry a `RIVET_INTERNAL_*` code, in the
#: `[CODE]` text prefix and the JSON `code` field alike. One in ANY gated command fails the gate,
#: even where the test expected the command to fail.
INTERNAL_MARKER = "RIVET_INTERNAL_"
INTERNAL_HITS: list[tuple[str, str]] = []


def note_invariant_violations(argv: Sequence[str], text: str) -> None:
    """Record each run-integrity invariant warning and each INTERNAL error in a command's output."""
    for line in text.splitlines():
        cmd = " ".join(str(a) for a in argv)[:200]
        if INVARIANT_MARKER in line:
            INVARIANT_HITS.append((cmd, line.strip()[:400]))
        if INTERNAL_MARKER in line and ("Error" in line or '"code"' in line):
            INTERNAL_HITS.append((cmd, line.strip()[:400]))


def verify_no_invariant_violations(led: "Ledger") -> None:
    """Fail the gate for every run that reported an incomplete integrity record."""
    led.phase("Run-integrity invariant — no gated run may skip a per-export facade")
    for cmd, line in INTERNAL_HITS:
        led.failed("all", "-", "internal-error", "-",
                   f"internal error (a rivet bug) in `{cmd}` — {line}", "internal")
    if not INVARIANT_HITS:
        led.passed("all", "-", "run-integrity", "-",
                   "run-integrity: no gated run reported a skipped facade", "clean")
        return
    for cmd, line in INVARIANT_HITS:
        led.failed("all", "-", "run-integrity", "-", f"run-integrity: `{cmd}` — {line}", "violated")


@dataclass
class Proc:
    """A finished process. `ok` is the EXIT STATUS, never a grep over the output.

    The bash version decided some checks with `grep -qaiE "error|failed"` over
    combined output, which fires on a row whose DATA contains the word "error"
    and misses a silent non-zero exit. Both facts are kept separate here.
    """

    argv: Sequence[str]
    returncode: int
    stdout: str
    stderr: str
    gated: bool = True

    def __post_init__(self) -> None:
        if self.gated:
            note_invariant_violations(self.argv, self.stdout + self.stderr)

    @property
    def ok(self) -> bool:
        return self.returncode == 0

    @property
    def out(self) -> str:
        """stdout+stderr, for the cases that genuinely want the transcript."""
        return self.stdout + self.stderr

    @property
    def why(self) -> str:
        """`exit N [RIVET_CODE]: <first error line>` for a ledger row; the whole stderr goes to the gate's stderr."""
        err = (self.stderr or self.stdout or "").strip()
        if err:
            print(f"── {' '.join(map(str, self.argv))[-200:]} (exit {self.returncode}) ──\n{err}", file=sys.stderr, flush=True)
        code = re.search(r"\[(RIVET_[A-Z0-9_]+)\]", err)
        return f"exit {self.returncode}{f' [{code.group(1)}]' if code else ''}: {first_error(err)[:300]}"


#: RIVET_* variables the gate, the Rust harness or the Makefile's GATE_ENV read from the shell and that change no verdict; graded by harness_env_hygiene_guard.rs.
HARNESS_ENV: frozenset[str] = frozenset((
    "RIVET_BIN_OVERRIDE",
    "RIVET_CDC_STATE_URL", "RIVET_CONC_SRC_CONTAINER", "RIVET_CONC_SRC_URL", "RIVET_CONC_STATE_URL",
    "RIVET_FAILURE_MONGO_URL", "RIVET_FIELD_LOCK", "RIVET_FIELD_CONTAINER", "RIVET_FIELD_REPLAY_BIN",
    "RIVET_FLOW_VERDICTS", "RIVET_GATE_STATE_URL",
    "RIVET_LEASE_CARRIER_BIN", "RIVET_LIVE_SLOT", "RIVET_MIGRATION_CARRIER_BIN",
    "RIVET_ORACLE_AB_TIMEOUT", "RIVET_ORACLE_CHILD_GRACE", "RIVET_ORACLE_DOCKER", "RIVET_ORACLE_FIELD_TIMEOUT",
    "RIVET_ORACLE_LATEST_ONLY", "RIVET_ORACLE_LOG", "RIVET_ORACLE_SEEDED_RECALL", "RIVET_ORACLE_SELFTEST_FLAG",
    "RIVET_ORACLE_VERSIONS", "RIVET_ORACLE_WITHOUT_PREV_RELEASE", "RIVET_ORACLE_WITHOUT_REPLICA_TOPOLOGIES",
    "RIVET_ORACLE_WORK",
    "RIVET_NO_DEBRIS_AFTER_STOP_CELLS",
    "RIVET_PLAN_PIN_BASE_REQUIRED", "RIVET_PREV_RELEASE_BIN", "RIVET_REGENERATE_FIXTURES",
    "RIVET_STATE_COPY_FROM_BIN", "RIVET_REGRESSION_SOURCE_URL",
    "RIVET_SF_CONNECTION", "RIVET_SF_DATABASE", "RIVET_SF_SCHEMA", "RIVET_SF_STORAGE_INTEGRATION",
    "RIVET_SEEDED_DIR", "RIVET_SF_WAREHOUSE", "RIVET_SKIP_LOG", "RIVET_SNOWFLAKE_ACCOUNT", "RIVET_SNOWFLAKE_KEY",
    "RIVET_SNOWFLAKE_ROLE", "RIVET_SNOWFLAKE_USER",
    "RIVET_SOAK_BYTE_CAP", "RIVET_SOAK_ROLLOVER", "RIVET_SOAK_ROLLOVER_MB", "RIVET_SWEEP_STATE_CONTAINER",
    "RIVET_TEST_BQ_DATASET", "RIVET_TEST_EXCLUSIVE", "RIVET_TEST_GCS_BUCKET", "RIVET_TEST_GCS_HMAC_ID",
    "RIVET_TEST_GCS_HMAC_SECRET", "RIVET_TEST_MONGO_RS_PORT", "RIVET_TEST_MONGO_SHARD_PORT",
    "RIVET_TEST_ORACLE_LATIN1_URL",
    "RIVET_TEST_STATE_TOXI_URL", "RIVET_TEST_STATE_URL", "RIVET_TINYFS_DIR",
    "RIVET_UPG_KEEP", "RIVET_UPG_ORACLE_CDC_URL",
))
#: RIVET_* variables that move a tolerance, what a stage measures or which state DB it runs on: allowed in the shell, recorded in the gate's configuration, and any one set makes the run no full gate.
GRADING_KNOBS: frozenset[str] = frozenset((
    "RIVET_GATE_SHARED_STATE", "RIVET_HARM_SLACK", "RIVET_HARM_TOL", "RIVET_JOURNEY_SEED", "RIVET_LOSS_RATIO",
    "RIVET_PERF_BQ_WALL_TOL",
    "RIVET_PERF_CPU_TOL", "RIVET_PERF_RSS_TOL", "RIVET_PERF_WALL_TOL", "RIVET_REGRESSION_WALL_TOL", "RIVET_SCALE_CHUNK",
    "RIVET_SCALE_RSS_TOL",
))
#: The per-engine URL families (`RIVET_CDC_<ENGINE>_URL`, `RIVET_ORACLE_<ENGINE>_URL`), read by name.
HARNESS_ENV_FAMILY = re.compile(r"^RIVET_(CDC|ORACLE)_[A-Z0-9]+_URL$")
#: NEXTEST_* variables that change which tests count, how often one is tried or what its lines say: refused in the shell, stripped from every child, the first two pinned.
NEXTEST_ENV: frozenset[str] = frozenset((
    "NEXTEST_FINAL_STATUS_LEVEL", "NEXTEST_FLAKY_RESULT", "NEXTEST_MESSAGE_FORMAT", "NEXTEST_MESSAGE_FORMAT_VERSION",
    "NEXTEST_NO_TESTS", "NEXTEST_PROFILE", "NEXTEST_RETRIES", "NEXTEST_STATUS_LEVEL", "NEXTEST_USER_CONFIG_FILE",
))
NEXTEST_PIN = {"NEXTEST_RETRIES": "0", "NEXTEST_PROFILE": "default"}


def is_harness_env(name: str) -> bool:
    """Is `name` a RIVET_* variable the harness itself reads (so the shell may hand it in)?"""
    return name in HARNESS_ENV or name in GRADING_KNOBS or bool(HARNESS_ENV_FAMILY.match(name))


PLAN_PIN_BASE_ENV = "RIVET_PLAN_PIN_BASE_REQUIRED"
SELF_TEST_KEPT_ENV: frozenset[str] = frozenset((PLAN_PIN_BASE_ENV,))


@contextmanager
def cleared_rivet_env():
    """Run with every RIVET_* variable unset but SELF_TEST_KEPT_ENV (the CI's own requirements on a self-test), the inherited environment back afterwards."""
    with mock.patch.dict(os.environ):
        for name in [k for k in os.environ if k.startswith("RIVET_") and k not in SELF_TEST_KEPT_ENV]:
            del os.environ[name]
        yield


def unlisted_env() -> list[str]:
    """Every inherited RIVET_* the harness does not read, every BLESS_* and every NEXTEST_ENV name: the gate refuses to start while any is set."""
    return sorted(k for k in os.environ
                  if (k.startswith("RIVET_") and not is_harness_env(k)) or k.startswith("BLESS_") or k in NEXTEST_ENV)


def nextest_pinned(env: dict[str, str]) -> dict[str, str]:
    """`env` without any NEXTEST_ENV name, then retries 0 on the default profile: what a nextest leg of the gate runs under."""
    return {**{k: v for k, v in env.items() if k not in NEXTEST_ENV}, **NEXTEST_PIN}


_NEXTEST_RETRY = re.compile(r"^\s*(TRY \d+ [A-Z][A-Z +]*[A-Z]|FLAKY[A-Z-]*(?: \d+/\d+)?)\s+\[", re.M)


def nextest_retries(out: str) -> list[str]:
    """Every retry line nextest printed (`TRY n FAIL`, `FLAKY a/b`): a test that failed once and was tried again."""
    return [m.strip() for m in _NEXTEST_RETRY.findall(out)]


def run_retried(call: Callable[[], Proc], tries: int, pause: float, what: str) -> Proc:
    """The first passing result of `call` in `tries`, else the last; each failure that is tried again is printed, so a later pass leaves its trace."""
    got = call()
    for n in range(1, tries):
        if got.ok:
            break
        said = ((got.stderr or got.stdout or "").strip().splitlines() or [""])[-1][:200]
        print(f"  RETRIED {what}: attempt {n} of {tries} exited {got.returncode}: {said}", flush=True)
        time.sleep(pause)
        got = call()
    return got


def run(
    argv: Sequence[str],
    *,
    stdin: str | None = None,
    timeout: float | None = 600,
    env: dict[str, str] | None = None,
    cwd: Path | None = None,
) -> Proc:
    """Run `argv` (a LIST — no shell, so no quoting or word-splitting bugs)."""
    full_env = nextest_pinned({**os.environ, "RIVET_LOCK_WAIT": "0", **(env or {})})
    gated = full_env.get("RIVET_BIN_OVERRIDE", str(rivet_bin())) == str(rivet_bin())
    try:
        p = subprocess.run(
            list(argv),
            input=stdin,
            capture_output=True,
            text=True,
            errors="replace",
            timeout=timeout,
            env=full_env,
            cwd=str(cwd) if cwd else None,
        )
        rc, err = p.returncode, p.stderr
        retried = nextest_retries(f"{p.stdout}\n{p.stderr}") if "nextest" in argv else []
        if retried:
            rc, err = rc or 1, f"{err}\nGATE: nextest retried {len(retried)} test(s), a test that needs a second try is red: {retried[0]}"
        return Proc(argv, rc, p.stdout, err, gated)
    except subprocess.TimeoutExpired as e:
        # TimeoutExpired carries raw bytes even under `text=True`; decode both streams.
        def _text(v: "bytes | str | None") -> str:
            if v is None:
                return ""
            return v if isinstance(v, str) else v.decode(errors="replace")

        return Proc(argv, 124, _text(e.stdout), _text(e.stderr) + f"\n[timeout after {timeout}s]", gated)
    except FileNotFoundError as e:
        return Proc(argv, 127, "", str(e), gated)


def docker(*args: str, **kw) -> Proc:
    return run(["docker", *args], **kw)


def docker_exec(container: str, *args: str, stdin: str | None = None, **kw) -> Proc:
    flags = ["-i"] if stdin is not None else []
    return docker("exec", *flags, container, *args, stdin=stdin, **kw)


def checked_exports(p: Proc) -> list[tuple[str, str]]:
    """(export name, `Strategy:` line) of every export a `rivet check` printed."""
    name, out = "", []
    for ln in (x.strip() for x in p.out.splitlines()):
        if ln.startswith("Export:"):
            name = ln[len("Export:"):].strip()
        elif ln.startswith("Strategy:"):
            out.append((name, ln))
    return out


def strategy_lines(p: Proc) -> list[str]:
    """The `Strategy:` lines a `rivet check` printed."""
    return [line for _, line in checked_exports(p)]


# ── matrix cell concurrency ──────────────────────────────────────────────────────
# The engine matrix is I/O-wait-bound (measured: ~62% CPU idle on 12 cores while
# 4 engines run), so its many small, INDEPENDENT cells (own work-dir/prefix each)
# can run concurrently to fill the idle cores. Engines ALSO run in parallel, so a
# per-engine cell pool alone would oversubscribe (engines × pool); this ONE global
# semaphore, shared by every engine's cell pool, caps TOTAL in-flight cells so the
# shared state DB and source containers are not stampeded. Tune with --cell-parallel.
_cell_parallel_n = 8
_cell_gate = threading.BoundedSemaphore(_cell_parallel_n)


def set_cell_parallel(n: int) -> None:
    """Resize the global cell-concurrency cap (called once from main after arg parse)."""
    global _cell_gate, _cell_parallel_n
    _cell_parallel_n = max(1, n)
    _cell_gate = threading.BoundedSemaphore(_cell_parallel_n)


def cell_parallel() -> int:
    """The configured cap value — for sizing a per-engine pool (the semaphore is the
    real global limiter; this just avoids spawning far more threads than can ever run)."""
    return _cell_parallel_n


def cell_gate() -> threading.BoundedSemaphore:
    """The shared limiter. Use as `with cell_gate(): run_cell(...)`. Read via a
    function, not a captured value, so `set_cell_parallel` is honoured after import."""
    return _cell_gate


def server_of(url: str) -> str:
    """`host:port` of a connection URL: two cells with the same value share one server (localhost is 127.0.0.1)."""
    import urllib.parse

    u = urllib.parse.urlsplit(url)
    host = (u.hostname or "").lower()
    return f"{'127.0.0.1' if host == 'localhost' else host}:{u.port}"


def run_lanes(led: "Ledger", cells: Sequence[tuple], *, workers: int | None = None) -> None:
    """Run `(lane, fn[, (engine, version, scenario, store)])` cells: a lane's cells in list order, lanes side by side, rows flushed in list order; a raising cell leaves one INFRA row, its lane goes on, and the first exception is re-raised after the flush."""
    from concurrent.futures import ThreadPoolExecutor

    subs = [led.buffered_child() for _ in cells]
    lanes: dict[object, list[int]] = {}
    for i, cell in enumerate(cells):
        lanes.setdefault(cell[0], []).append(i)

    def _lane(idx: list[int]) -> tuple[BaseException | None, float]:
        t0, first = time.perf_counter(), None
        for i in idx:
            try:
                cells[i][1](subs[i])
            except (Exception, SystemExit) as e:  # noqa: BLE001
                engine, version, scenario, store = cells[i][2] if len(cells[i]) > 2 else ("-", "-", "run_lanes", str(cells[i][0]))
                why = f"{type(e).__name__}: {next((ln for ln in str(e).splitlines() if ln.strip()), '')}"
                subs[i].ungraded(engine, version, scenario, store, f"{scenario} cell raised {why}")
                first = e if first is None else first
        return first, time.perf_counter() - t0

    with ThreadPoolExecutor(max_workers=max(1, min(workers or len(lanes), len(lanes)))) as ex:
        done = list(ex.map(_lane, lanes.values()))
    stage = (led._cur_phase or "").split(" — ")[0]
    for lane, (_, seconds) in zip(lanes, done):
        led.record_split(f"lane {stage or '-'} / {lane}", seconds)
    raised = [e for e, _ in done if e is not None]
    for sub in subs:
        sub.flush_into(led)
    if raised:
        raise raised[0]


_BLESSING = {"verdicts": False, "duckdb": False, "cdc": False}


def set_blessing(*, local: bool, cdc: bool) -> None:
    """The golden re-capture modes of this run, from `--bless-local` / `--bless-cdc`; the environment turns none on."""
    _BLESSING.update(verdicts=local, duckdb=local, cdc=cdc)


def blessing(kind: str) -> bool:
    """Is the `verdicts`, `duckdb` or `cdc` golden being re-captured by this run?"""
    return _BLESSING[kind]


# ── the release binary under test ──────────────────────────────────────────────
def target_dir() -> Path:
    """Cargo's target directory: $CARGO_TARGET_DIR (relative to the repo) when set."""
    return ROOT / os.environ.get("CARGO_TARGET_DIR", "target")


#: live_suite tests (bare fn names) and modules a dedicated cell has already run this gate;
#: the derived `live_modules` cell runs everything else.
RAN_LIVE_TESTS: set[str] = set()
#: `module::fn` of every live cell that passed through the gate this run: written to the evidence ledger by the report.
GREEN_CELLS: set[str] = set()
RAN_LIVE_MODULES: set[str] = set()

#: Live tests allowed to SELF-SKIP in a gate run (`module::fn` → why). Any other self-skip
#: fails its cell: libtest counts a skip green, so an unlisted one is a row that graded nothing.
SKIP_ALLOWED: dict[str, str] = {
    "live_cdc::regenerate_the_pgoutput_fixture_from_the_rig_scenarios":
        "a fixture GENERATOR (RIVET_REGENERATE_FIXTURES=1), not a check (review 2027-02-01)",
    "live_cdc_mbt::cdc_destination_disk_full_is_loud_and_lossless":
        "needs a mounted tiny filesystem (RIVET_TINYFS_DIR) the stand does not provision (review 2027-02-01)",
    "live_clickhouse_load::a_rolled_back_state_loads_the_tables_the_newer_release_created_once_they_are_dropped":
        "skips only when the previous release writes this tree's state schema: nothing migrates, so no copy is left "
        "to roll back to; it runs again with the next migration (review 2027-02-01)",
    "live_destination_parity::a_relative_destination_path_moved_by_the_upgrade_is_refused_until_the_files_follow":
        "skips only when the previous release already anchors a relative destination.path beside its config "
        "(0.32.0 on): the move it refuses arises from a release before 0.32 only (review 2027-02-01)",
    "live_clickhouse_load::a_cdc_stream_staged_on_real_gcs_is_pulled_by_clickhouse":
        "2026-11-02: needs a GCS HMAC key pair (RIVET_TEST_GCS_HMAC_ID / _SECRET) that no gate host holds, "
        "and minting one is an owner action; closes when the keys are provisioned and the gate env exports them (review 2027-02-01)",
    "live_load_key_admission::an_oracle_number_cursor_is_refused_into_clickhouse":
        "2026-12-04: the refuse-then-remedy copy-back (tests/common/rig/remedy.rs) cannot restore a cloud destination to the refused state; "
        "0.34 ships it ungraded, 0.34.1 closes it (review 2027-01-15)",
}


def self_skipped(skip_log: Path) -> dict[str, str]:
    """The tests that wrote `RIVET-SKIP <module::fn> — <why>` to `skip_log`."""
    if not skip_log.exists():
        return {}
    # Split on the marker, not on lines: records written by parallel tests can interleave.
    out: dict[str, str] = {}
    for rec in skip_log.read_text().split("RIVET-SKIP ")[1:]:
        m = re.match(r"(\S+) — (.*)", rec.strip(), re.S)
        if m:
            out[m.group(1)] = m.group(2).strip()
    return out


def rivet_bin() -> Path:
    """The release binary cargo builds under `target_dir()`: the one locator every stage uses, never an inherited variable."""
    return target_dir() / "release" / "rivet"


_VERSION_STAMP = re.compile(r"\(([0-9a-f]{7,40})\)")


def version_stamp(binary: Path) -> str:
    """The commit `BINARY --version` prints, or "" when it prints none (an `unknown` build)."""
    m = _VERSION_STAMP.search(run([str(binary), "--version"]).stdout)
    return m.group(1) if m else ""


def binary_stamp() -> str:
    """The commit stamp of the gate's binary."""
    return version_stamp(rivet_bin())


def file_sha256(path: Path) -> str:
    """The SHA-256 hex of the file's bytes, or "" when it is not a readable file."""
    import hashlib

    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return ""


def release_bin_env() -> dict[str, str]:
    """Env that makes a `cargo nextest` leg drive the gate's release binary: the Rust
    tests resolve rivet from RIVET_BIN_OVERRIDE (tests/common/runner.rs), not RIVET_BIN."""
    return {"RIVET_BIN": str(rivet_bin()), "RIVET_BIN_OVERRIDE": str(rivet_bin())}


def rivet(*args: str, **kw) -> Proc:
    return run([str(rivet_bin()), *args], **kw)


# ── containers this gate owns ──────────────────────────────────────────────────
ENGINE_PREFIX = "rivet-oracle-eng-"


def engine_container(engine: str, tag: str) -> str:
    """The container name for one engine×version.

    A plain function of its arguments — the bash equivalent had to be split onto
    its own line because a same-line `${eng}` read the enclosing scope, which is
    how the BigQuery stage once named its container after whichever engine the
    main loop had last visited.
    """
    return f"{ENGINE_PREFIX}{engine}-{tag.replace('.', '_')}"


def remove_engine_containers() -> None:
    ps = docker("ps", "-aq", "--filter", f"name={ENGINE_PREFIX}")
    for cid in ps.stdout.split():
        docker("rm", "-fv", cid)


def isolate_state_db(url: str, tag: str) -> str | None:
    """Create a fresh database beside `url`'s and return a URL to it (dropped at exit), or None.

    One gate run gets its own state DB: a build that bumps the state schema must not migrate
    the shared stand DB every other branch and session on this machine still opens."""
    import atexit
    import urllib.parse
    u = urllib.parse.urlsplit(url)
    c = container_for_port(u.port or 5432)
    if c is None or not u.username:
        return None
    db = f"rivet_state_gate_{tag}"
    psql = ["psql", "-U", urllib.parse.unquote(u.username), "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c"]
    if not docker_exec(c, *psql, f"DROP DATABASE IF EXISTS {db}").ok or \
            not docker_exec(c, *psql, f"CREATE DATABASE {db}").ok:
        return None
    atexit.register(lambda: docker_exec(c, *psql, f"DROP DATABASE IF EXISTS {db} WITH (FORCE)"))
    return urllib.parse.urlunsplit((u.scheme, u.netloc, f"/{db}", u.query, u.fragment))


def state_db_name() -> str:
    """The gate's Postgres state database (the per-run one when isolated)."""
    import urllib.parse
    url = os.environ.get("RIVET_GATE_STATE_URL", "")
    return urllib.parse.urlsplit(url).path.lstrip("/") or "rivet_state"


def container_for_port(port: int) -> str | None:
    """The running container publishing `port` — how the CDC layer finds the
    engine behind a URL. Returns None rather than an empty string, so a caller
    cannot pass ""/None into `docker exec` and get "invalid container name or ID:
    value is empty" (which is exactly what the bash version did)."""
    names = docker("ps", "--filter", f"publish={port}", "--format", "{{.Names}}").stdout.split()
    return names[0] if names else None


def port_of(url: str) -> int | None:
    """The TCP port in a connection URL, or None."""
    import re

    m = re.search(r":(\d+)(?:/|$)", url)
    return int(m.group(1)) if m else None


@functools.cache
def sqlcmd(container: str) -> tuple[str, ...]:
    """sqlcmd for THIS SQL Server image: tools18 (2022, needs `-C`) or tools (2019, no `-C`)."""
    for path, flags in (("/opt/mssql-tools18/bin/sqlcmd", ("-C",)), ("/opt/mssql-tools/bin/sqlcmd", ())):
        if docker_exec(container, "test", "-x", path, timeout=20).ok:
            return (path, *flags)
    raise SystemExit(f"{container}: no sqlcmd at tools18 or tools — the image changed its layout")


# A nextest status line: `<STATUS> [ 1.2s] (3/7) <binary> <test>`. The status is the whole
# run of capitals before `[`, so `FAIL + LEAK` is read whole: matching `(PASS|LEAK) [`
# found the `LEAK [` inside it and graded a failed, leaky test green.
_NEXTEST_LINE = re.compile(r"^\s*([A-Z][A-Z +\d/-]*[A-Z\d])\s+\[\s*([^\]]*?)\s*\] \([^)]*\) \S+ (\S+)", re.M)


def _final_nextest_lines(out: str) -> list[tuple[str, str, str]]:
    """Every final status line as (status, its bracket text, test); `SLOW` and `TRY n …` are not final."""
    return [(s, t, n) for s, t, n in _NEXTEST_LINE.findall(out) if s != "SLOW" and not s.startswith("TRY ")]


def nextest_outcomes(out: str) -> dict[str, str]:
    """Each test's final nextest status (`PASS`, `LEAK`, `FAIL`, `FAIL + LEAK`, `FLAKY a/b`, …); `SLOW` and `TRY n …` are not final."""
    return {name: status for status, _, name in _final_nextest_lines(out)}


def nextest_started(out: str) -> int | None:
    """How many tests nextest said it would run (`Starting N tests`), or None if it never started."""
    m = re.search(r"Starting (\d+) tests?\b", out)
    return int(m.group(1)) if m else None


_NEXTEST_PANIC = re.compile(r"^\s*thread '([^']+)'(?: \(\d+\))? panicked at [^\n]*\n[ \t]*([^\n]*)(?:\n[ \t]+- ([^\n]*))?", re.M)


_NEXTEST_PANIC_BODY = re.compile(
    r"^\s*thread '([^']+)'(?: \(\d+\))? panicked at [^\n]*\n((?:(?![ \t]*(?:note: |thread '|--- (?:STDOUT|STDERR): |[A-Z][A-Z +]* +\[)).*\n?)*)", re.M)


def _stand_health():
    """The stand_health module, imported on first use (it imports this one)."""
    try:
        from . import stand_health
    except ImportError:  # pragma: no cover - bare sys.path entry
        import stand_health  # type: ignore
    return stand_health


def nextest_panics(out: str) -> dict[str, str]:
    """Each test's first panic as one line: the rig oracle's own crash line wherever its message holds it, else the message's first line, or the rig oracle's first finding; a red test with no panic gets its nextest status and time."""
    first: dict[str, str] = {}
    for name, head, finding in _NEXTEST_PANIC.findall(out):
        first.setdefault(name, (f"rig oracle: {finding}" if head.startswith("rig oracle: ") and finding else head).strip()[:300])
    seen: set[str] = set()
    for name, body in _NEXTEST_PANIC_BODY.findall(out):
        if name not in seen and (crash := _stand_health().ORACLE_LINE.search(body)):
            first[name] = crash.group(0).strip()[:300]
        seen.add(name)
    for name, (status, took) in {n: (s, t) for s, t, n in _final_nextest_lines(out)}.items():
        if status not in ("PASS", "LEAK") and name not in first:
            first[name] = f"nextest {status} [{took}], no panic line (the test process timed out or was killed)"
    return first


def nextest_passed(out: str) -> set[str]:
    """The tests nextest reports green: `PASS`, or `LEAK` (passed, left a handle open)."""
    return {n for n, s in nextest_outcomes(out).items() if s in ("PASS", "LEAK")}


# nextest's real line shapes, each with the verdict the gate must give it.
_NEXTEST_SAMPLE = (
    "        SLOW [> 60.000s] (1/4) rivet-cli::live_suite m::slow_then_pass\n"
    "        PASS [  61.000s] (1/4) rivet-cli::live_suite m::slow_then_pass\n"
    "        LEAK [   0.400s] (2/4) rivet-cli::live_suite m::leaky_pass\n"
    " FAIL + LEAK [   0.476s] (3/4) rivet-cli::live_suite m::leaky_fail\n"
    "        FAIL [   0.200s] (4/4) rivet-cli::live_suite m::plain_fail\n"
    "        FAIL [   0.200s] (   5/1038) rivet-cli::live_suite m::padded_fail\n"
    "     TRY 1 FAIL [   0.200s] (6/7) rivet-cli::live_suite m::flaky\n"
    "    FLAKY 2/2 [   0.400s] (6/7) rivet-cli::live_suite m::flaky\n"
)


# A failed test's stderr as nextest prints it (once when it fails, once in the final list): a plain panic and the rig oracle's.
_NEXTEST_PANIC_SAMPLE = (
    "    thread 'm::plain_fail' (9992744) panicked at tests/live/m.rs:190:5:\n"
    "    P-00: delivered 6 of 10\n"
    "    note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace\n"
    "    thread 'm::oracle_fail' panicked at tests/common/verify.rs:1172:13:\n"
    "    rig oracle: export 't_62083_0' disagrees with its source / rivet's own ledger (rig_oracle.py grade):\n"
    "      - COUNT(*): source 10, delivered 6\n"
    "      - COUNT(`id`) (non-null): source 10, delivered 6\n"
    "    thread 'm::plain_fail' (9992744) panicked at tests/live/m.rs:190:5:\n"
    "    a later print of the same test\n"
    "    thread 'm::oracle_crash' panicked at tests/common/verify.rs:255:13:\n"
    "    the oracle's grade panicked; rivet's own verdict was: exit Some(0)\n"
    "    --- oracle panic ---\n"
    "    oracle error: dev/release_oracle/rig_oracle.py grade exited exit status: 1 (an oracle bug, never a verdict)\n"
    "    stderr:\n"
    "\n"
    "        FAIL [   0.200s] (1/1) rivet-cli::live_suite m::next_test\n"
    "    thread 'm::wrapped_finding' panicked at tests/common/verify.rs:255:13:\n"
    "    the oracle's grade panicked; rivet's own verdict was: exit Some(0)\n"
    "    --- oracle panic ---\n"
    "    rig oracle: export 'e' disagrees with its source:\n"
    "      - COUNT(*): source 10, delivered 6\n"
    "\n"
    "        FAIL [   0.200s] (1/1) rivet-cli::live_suite m::wrapped_finding\n"
    "    oracle error: a line after the test's stderr that is not its panic\n"
    " TERMINATING [>240.000s] (───────) rivet-cli::live_suite m::timed_out\n"
    "     TIMEOUT [ 240.019s] (7/9) rivet-cli::live_suite m::timed_out\n"
    "  stdout ───\n"
    "    running 1 test\n"
    "    (test timed out)\n"
    "     SIGSEGV [   1.500s] (8/9) rivet-cli::live_suite m::killed\n"
    "     TIMEOUT [ 240.019s] (7/9) rivet-cli::live_suite m::timed_out\n"
)


def self_skip_error() -> str | None:
    """Why a self-skip marker would not be read, or None when it is."""
    import tempfile
    d = Path(tempfile.mkdtemp())
    # Two records interleaved the way parallel tests wrote them (line, line, newline, newline).
    (d / "s").write_text("RIVET-SKIP live_x::needs_bq — BIGQUERY_TEST_PROJECT unsetRIVET-SKIP live_x::b — no state\n\n")
    got = self_skipped(d / "s")
    want = {"live_x::needs_bq": "BIGQUERY_TEST_PROJECT unset", "live_x::b": "no state"}
    return None if got == want else f"read {got}"


def nextest_grading_error() -> str | None:
    """Why the nextest parser would misgrade a real line shape, or None when it grades all correctly."""
    if self_skip_error():
        return f"self-skips are not read: {self_skip_error()}"
    if nextest_started("    Starting 1038 tests across 1 binary (11 tests skipped)") != 1038:
        return "the `Starting N tests` count is not read"
    seen = set(nextest_outcomes(_NEXTEST_SAMPLE))
    every = {"m::slow_then_pass", "m::leaky_pass", "m::leaky_fail", "m::plain_fail", "m::padded_fail", "m::flaky"}
    if seen != every:
        return f"read {sorted(seen)}, dropped {sorted(every - seen)} (a dropped FAIL line is a silent pass)"
    passed = nextest_passed(_NEXTEST_SAMPLE)
    want = {"m::slow_then_pass", "m::leaky_pass"}
    if passed != want:
        return f"graded green {sorted(passed)}, want {sorted(want)} (a FAIL + LEAK and a FLAKY must stay red)"
    if nextest_retries(_NEXTEST_SAMPLE) != ["TRY 1 FAIL", "FLAKY 2/2"]:
        return f"retries read as {nextest_retries(_NEXTEST_SAMPLE)} (a test tried twice is red)"
    said, answers = io.StringIO(), iter([Proc(("x",), 1, "", "blip"), Proc(("x",), 0, "", "")])
    with redirect_stdout(said):
        last = run_retried(lambda: next(answers), 3, 0, "cell")
    if not last.ok or "RETRIED cell: attempt 1 of 3 exited 1: blip" not in said.getvalue():
        return f"a failed attempt before a pass leaves no trace: {said.getvalue()!r}"
    panics = nextest_panics(_NEXTEST_PANIC_SAMPLE)
    want_panics = {"m::plain_fail": "P-00: delivered 6 of 10", "m::oracle_fail": "rig oracle: COUNT(*): source 10, delivered 6",
                   "m::oracle_crash": "oracle error: dev/release_oracle/rig_oracle.py grade exited exit status: 1 (an oracle bug, never a verdict)",
                   "m::wrapped_finding": "the oracle's grade panicked; rivet's own verdict was: exit Some(0)",
                   "m::next_test": "nextest FAIL [0.200s], no panic line (the test process timed out or was killed)",
                   "m::timed_out": "nextest TIMEOUT [240.019s], no panic line (the test process timed out or was killed)",
                   "m::killed": "nextest SIGSEGV [1.500s], no panic line (the test process timed out or was killed)"}
    if panics != want_panics:
        return f"read the panics {panics}, want {want_panics} (a known red is matched by this line)"
    return None


def verify_nextest_grading(led: "Ledger") -> None:
    """Refuse a gate whose parser would read a failed, leaky test as green."""
    why = nextest_grading_error()
    if why:
        led.failed("-", "harness", "nextest-grading", "-", f"nextest parser misgrades: {why}")
    else:
        led.passed("-", "harness", "nextest-grading", "-",
                   "nextest parser: FAIL + LEAK and FLAKY are red, LEAK green, SLOW and TRY not final", "ok")


def nextest_filter(tests: Sequence[str]) -> str:
    """A nextest `-E` expression selecting exactly these test fns, by their whole last path segment."""
    return " or ".join(f"test(/(^|::){t}$/)" for t in tests)


def test_passed(name: str, passed: set[str]) -> bool:
    """Whether the test fn `name` is among `passed` — a whole path segment, never a suffix of another name."""
    return any(q == name or q.endswith("::" + name) for q in passed)
