"""Two stated guarantees graded by measurement, per engine.

`flat_rss` (docs/why/flat-memory.md): this binary's own `init` config in each batch mode over a
table of 10 thousand, 1 million and 5 million rows, and a CDC drain of 10 and of 30 change sets
(both past the default `rollover`). Every peak RSS stays under the engine's ceiling, and where the
smaller size already fills the buffer (keyset pages, a CDC part) the larger one costs no more.
`full` and `incremental` level off once the Parquet row group is full, so the SQL engines run both
again under the row-group cap the docs name, which a million rows already fill: see `CAPPED`.

`same_content_parts` (docs/semantics.md): the previous release and this binary export the same
rows through the previous release's `init` config. With `exported_at` off the parts have equal
content (`parquet_content.content_differs`); as `init` writes it the parts hold one schema and the same rows in every column but
`STAMP`, which is later on every row of the later run.

One stage alone: `python -m dev.release_oracle.guarantees flat_rss|same_content_parts`.
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Callable, ClassVar, NamedTuple
from unittest import mock

from . import parquet_content
from ..pytools.engines import Engine
from ..pytools.per_engine import PerEngine, SomeEngines
from .core import Ledger, SkipCause, rivet_bin, run, run_lanes
from .engines import SOURCES

__all__ = ["verify_flat_rss", "verify_same_content_parts"]

RSS_SCEN, BYTES_SCEN = "flat_rss", "same_content_parts"
ENGINES = SOURCES
#: Engines measured side by side: one process's peak RSS does not depend on a neighbour's CPU.
RSS_WORKERS = len(ENGINES)
#: Table sizes: below one batch, past a keyset page, and five times that.
SIZES = (10_000, 1_000_000, 5_000_000)
#: Change sets (of perf.CDC_CHANGES changes each) waiting when a drain starts; both exceed the default `rollover`.
BACKLOGS = (10, 30)
#: A larger input may cost this much more than a smaller one that already fills the buffer.
FLAT_TOL = 1.25
#: A path whose peaks fail is measured again up to this many times; each point keeps its lowest reading.
RESAMPLES = 2
#: `parquet.target_row_group_mb` of the capped runs: the cap docs/why/flat-memory.md names; a million rows of the seeded table fill it.
GROUP_CAP_MB = 16
#: The cell that grades `full` and `incremental` under GROUP_CAP_MB as flat from SIZES[1] to SIZES[2]. MongoDB is not claimed: the doc says its `full` grows.
CAPPED = "full_and_incremental_under_a_row_group_cap"
#: The modes CAPPED runs; a keyset page is its own part, so `chunked` needs no cap.
CAPPED_MODES = ("full", "incremental")
BYTES_ROWS = 250_000
MIB = 1024 * 1024
_ENV = {"RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}

#: MiB. The largest peak measured per engine on 2026-10-08 (release build, the stand), plus half:
#: batch 96 / 128 / 141 / 141 / 135 at 5 million rows in `mode: full`, CDC 187 / 123 / 301 / 274 / 116 at 600,000 changes.
class Ceiling(PerEngine):
    """One engine's ceilings: of a batch run and of a CDC drain."""

    batch: ClassVar[int]
    cdc: ClassVar[int]


# ratchet-pin: flat-rss-ceiling-mib (review 2027-02-01) sum
class PostgresCeiling(Ceiling):
    """Measured."""

    engine = "postgres"
    batch, cdc = 144, 281


class MysqlCeiling(Ceiling):
    """Measured."""

    engine = "mysql"
    batch, cdc = 192, 185


class MssqlCeiling(Ceiling):
    """Measured."""

    engine = "mssql"
    batch, cdc = 212, 452


class OracleCeiling(Ceiling):
    """Measured."""

    engine = "oracle"
    batch, cdc = 212, 174


class MongoCeiling(Ceiling):
    """Measured."""

    engine = "mongo"
    batch, cdc = 203, 411
# ratchet-pin: end


RSS_CEILING_MIB: dict[str, dict[str, int]] = {e: {"batch": c.batch, "cdc": c.cdc} for e, c in Ceiling.every().items()}


def over_ceiling(peaks: dict[str, int | None], ceiling_mib: int) -> list[str]:
    """What breaks the ceiling among labelled peaks in bytes: a run that gave no measurement, or a peak above it."""
    return [f"{k}: no measurement" if not v else f"{k}: {v // MIB} MiB > {ceiling_mib} MiB"
            for k, v in peaks.items() if not v or v > ceiling_mib * MIB]


def grew(peaks: dict[str, int | None], shape: str, small: int, large: int, slack_mib: int = 0) -> str | None:
    """How `shape`'s peak at `large` exceeds its peak at `small` by more than FLAT_TOL (plus `slack_mib`); None when it does not, or either is unmeasured."""
    a, b = peaks.get(f"{shape}/{small}"), peaks.get(f"{shape}/{large}")
    if not a or not b or b <= a * FLAT_TOL + slack_mib * MIB:
        return None
    return f"{shape}: {b // MIB} MiB at {large} against {a // MIB} MiB at {small}"


def uneven(peaks: dict[str, int | None], shape: str, small: int, large: int) -> list[str]:
    """What keeps `shape` from being flat from `small` to `large`: a missing measurement, or growth past FLAT_TOL."""
    pair = {f"{shape}/{n}": peaks.get(f"{shape}/{n}") for n in (small, large)}
    return over_ceiling(pair, 1 << 30) + [g for g in (grew(peaks, shape, small, large),) if g]


def settled(measure: Callable[[], dict[str, int | None]], failing: Callable[[dict[str, int | None]], list[str]]) -> tuple[dict[str, int | None], int]:
    """Peaks of `measure`, taken again up to RESAMPLES times while `failing` finds fault, each point keeping its lowest reading; a point any run failed to measure stays unmeasured. Also the number of measurements."""
    peaks, n = measure(), 1
    while n <= RESAMPLES and failing(peaks) and all(peaks.values()):
        again = measure()
        peaks = {k: min(v, again[k]) if v and again.get(k) else None for k, v in peaks.items()}
        n += 1
    return peaks, n


def _flaws(path: str, engine: str, peaks: dict[str, int | None], flat: list[str | None]) -> list[str]:
    """What fails one path's peaks: a missing measurement, a peak over the engine's ceiling, or a `flat` finding."""
    ceiling = RSS_CEILING_MIB[engine][path]
    return over_ceiling(peaks, ceiling) + [f for f in flat if f]


def batch_flaws(engine: str, peaks: dict[str, int | None]) -> tuple[list[str], list[str]]:
    """The findings against one engine's batch peaks: those of the `batch` cell, and those of the CAPPED cell."""
    flat = [grew(peaks, "chunked", SIZES[1], SIZES[2])]
    capped = [] if Engine.of(engine).documents else [u for m in CAPPED_MODES for u in uneven(peaks, f"{m}_capped", SIZES[1], SIZES[2])]
    return _flaws("batch", engine, peaks, flat), capped


def cdc_flaws(engine: str, peaks: dict[str, int | None]) -> list[str]:
    """The findings against one engine's CDC peaks."""
    from .perf import CDC_CHANGES

    return _flaws("cdc", engine, peaks, [grew(peaks, "backlog", *(n * CDC_CHANGES for n in BACKLOGS))])


def parts_differ(prev: list[str], cur: list[str]) -> str | None:
    """Why two runs' parts do not hold the same content in as many files; None when they do, and there is one."""
    if not prev or not cur:
        return f"no declared part (previous {len(prev)}, this {len(cur)})"
    if len(prev) != len(cur):
        return f"{len(cur)} parts against the previous release's {len(prev)}"
    return parquet_content.content_differs(prev, cur)


def _modes(engine: str) -> tuple[str, ...]:
    """The batch modes `init` writes for this engine."""
    return ("full",) if Engine.of(engine).documents else ("full", "chunked", "incremental")


def _seed_any(engine: str, url: str, table: str, rows: int, decimal: bool = False) -> bool:
    """(Re)create `table` holding ids 1..rows on any engine, with a Decimal128 column `d` on the SQL ones when asked (MongoDB renders a document as JSON, which has no such column)."""
    from .engines import sql
    from .upgrade import _seed

    if not Engine.of(engine).documents:
        return _seed(engine, url, table, rows, with_cursor=True, decimal=decimal)
    return sql(engine, url, (
        f"db.{table}.drop(); for (let b = 0; b < {rows}; b += 50000) db.{table}.insertMany("
        f"Array.from({{length: Math.min(50000, {rows} - b)}}, (_, i) => ({{_id: b + i + 1, v: b + i + 1}})));")).ok


def _drop(engine: str, url: str, table: str) -> None:
    """Drop what `_seed_any` made."""
    from .engines import sql

    sql(engine, url, f"db.{table}.drop();" if Engine.of(engine).documents else f"DROP TABLE IF EXISTS {table};")


def _resized(engine: str, url: str, table: str, rows: int, had: int) -> bool:
    """`table` holding ids 1..rows and a decimal column: seeded afresh, or a 1-million-row SQL table copied up in 1-million steps."""
    if Engine.of(engine).documents or had != 1_000_000:
        return _seed_any(engine, url, table, rows, decimal=True)
    from .engines import sql

    return all(sql(engine, url, f"INSERT INTO {table} SELECT id + {lo}, v, updated_at, d FROM {table} "
                                f"WHERE id <= 1000000;").ok for lo in range(had, rows, had))


def _capped(cfg: Path) -> bool:
    """Set `parquet.target_row_group_mb: GROUP_CAP_MB` in init's config, which names 128 or no group at all; False when it could not."""
    cap, lines, out = f"      target_row_group_mb: {GROUP_CAP_MB}", cfg.read_text().splitlines(), []
    for ln in lines:
        key = ln.strip().split(":")[0]
        out += [cap] if key == "target_row_group_mb" else [ln]
        if key == "format" and "    parquet:" not in lines:
            out += ["    parquet:", "      row_group_strategy: auto", cap]
    cfg.write_text("\n".join(out) + "\n")
    return out.count(cap) == 1


def _batch_peaks(engine: str, url: str) -> dict[str, int | None]:
    """Peak RSS of this binary's `init` config per batch mode and table size, and of CAPPED_MODES under the cap past the smallest size.

    None where a run failed or came back short.
    """
    from .perf import _init_dir, _timed
    from .upgrade import _declared

    def peak(mode: str, rows: int, cap: bool) -> int | None:
        d = _init_dir(rivet_bin(), root, f"{table}_{mode}{'_capped' if cap else ''}_{rows}", url, table, mode)
        if d is None or (cap and not _capped(d / "c.yaml")):
            return None
        s = _timed(rivet_bin(), d, {"RIVET_PERF_URL": url, **_ENV}, "run", "-c", "c.yaml")
        got = _declared(d / "output", "SELECT count(*) FROM {parts}")
        shutil.rmtree(d / "output", ignore_errors=True)  # 5 million rows per run: counted, not kept
        return s.rss if s.ok and got and got[0][0] == rows else None

    peaks: dict[str, int | None] = {}
    root, table, had = Path(tempfile.mkdtemp(prefix="rivet-oracle-rss-")), f"rss_{engine[:2]}_{os.getpid()}", 0
    try:
        for rows in SIZES:
            sized = _resized(engine, url, table, rows, had)
            had = rows
            for mode in _modes(engine):
                peaks[f"{mode}/{rows}"] = peak(mode, rows, False) if sized else None
            for mode in CAPPED_MODES if not Engine.of(engine).documents and rows > SIZES[0] else ():
                peaks[f"{mode}_capped/{rows}"] = peak(mode, rows, True) if sized else None
    finally:
        _drop(engine, url, table)
        shutil.rmtree(root, ignore_errors=True)
    return peaks


def _cdc_peaks(engine: str, url: str) -> dict[str, int | None]:
    """Peak RSS of a CDC drain per backlog; None where the stream failed or a drain missed an inserted id."""
    from .perf import CDC_CHANGES, _timed
    from .upgrade import _declared, cdc_stream

    peaks: dict[str, int | None] = {f"backlog/{n * CDC_CHANGES}": None for n in BACKLOGS}
    probe_cm, changes = cdc_stream(engine, url)
    with probe_cm as probe:
        if probe is None:
            return peaks
        eng, work, _ = probe
        if not run([str(rivet_bin()), "run", "-c", "c.yaml"], env=_ENV, cwd=work, timeout=None).ok:
            return peaks
        lo = 1
        for n in BACKLOGS:
            for _ in range(n):
                changes(engine, url, lo)
                lo += CDC_CHANGES
            s = _timed(rivet_bin(), work, _ENV, "run", "-c", "c.yaml")
            got = _declared(work / "output", f"SELECT count(DISTINCT CAST({eng.id_col} AS BIGINT)) FROM {{parts}}")
            if not s.ok or not got or got[0][0] != lo - 1:
                return peaks
            peaks[f"backlog/{n * CDC_CHANGES}"] = s.rss
    return peaks


def _shown(peaks: dict[str, int | None], samples: int, only: str = "") -> str:
    """The peaks in MiB, with how many measurements the lowest of each came from."""
    got = " ".join(f"{k}={v // MIB if v else '-'}MiB" for k, v in peaks.items() if only in k)
    return f"{got} (lowest of {samples})" if samples > 1 else got


def _grade_rss(led: Ledger, engine: str, path: str, peaks: dict[str, int | None], bad: list[str], samples: int) -> None:
    """Record one engine's peaks against the findings `bad` (none = held)."""
    shown = f"{_shown(peaks, samples)} ceiling {RSS_CEILING_MIB[engine][path]}MiB"
    if bad:
        led.failed(engine, "-", RSS_SCEN, path, f"flat-rss[{engine}/{path}]: {'; '.join(bad)} ({shown})", shown)
    else:
        led.passed(engine, "-", RSS_SCEN, path, f"flat-rss[{engine}/{path}]: {shown}", shown)


def verify_flat_rss(led: Ledger) -> None:
    """Peak RSS per engine under its ceiling and flat past the buffer: batch at three table sizes, CDC at two backlogs."""
    from .upgrade import CDC_ENGINES, CDC_URL_VARS

    def timed(split: str, fn: Callable[..., None], *args: object) -> Callable[[Ledger], None]:
        def run_cell(sub: Ledger) -> None:
            with sub.split(split):
                fn(sub, *args)
        return run_cell

    led.phase("Flat RSS (peak resident memory per engine against its ceiling)")
    run_lanes(led, [*((e, timed(f"flat rss {e} batch", _batch_rss, e), (e, "-", RSS_SCEN, "batch")) for e in ENGINES),
                    *((e, timed(f"flat rss {e} cdc", _cdc_rss, e, CDC_URL_VARS), (e, "-", RSS_SCEN, "cdc")) for e in CDC_ENGINES)],
              workers=RSS_WORKERS)


def _batch_rss(led: Ledger, engine: str) -> None:
    """One engine's batch peaks at three table sizes, graded plain and with the row-group cap."""
    var = f"RIVET_ORACLE_{engine.upper()}_URL"
    if not os.environ.get(var):
        led.skipped(engine, "-", RSS_SCEN, "batch", f"flat-rss[{engine}/batch]: no {var}", "no url", cause=SkipCause.ENV)
        return
    peaks, n = settled(lambda: _batch_peaks(engine, os.environ[var]), lambda p: sum(batch_flaws(engine, p), []))
    batch, capped = batch_flaws(engine, peaks)
    _grade_rss(led, engine, "batch", peaks, batch, n)
    if Engine.of(engine).documents:
        return
    shown = _shown(peaks, n, "_capped/")
    if capped:
        led.failed(engine, "-", RSS_SCEN, CAPPED, f"flat-rss[{engine}/{CAPPED}]: target_row_group_mb={GROUP_CAP_MB} "
                   f"did not level the run off: {'; '.join(capped)} ({shown})", shown)
    else:
        led.passed(engine, "-", RSS_SCEN, CAPPED, f"flat-rss[{engine}/{CAPPED}]: target_row_group_mb={GROUP_CAP_MB}, "
                   f"within {FLAT_TOL}x from {SIZES[1]} to {SIZES[2]} rows: {shown}", shown)


def _cdc_rss(led: Ledger, engine: str, url_vars: dict[str, str]) -> None:
    """One engine's CDC peaks at two backlogs."""
    var = url_vars.get(engine, f"RIVET_CDC_{engine.upper()}_URL")
    if not os.environ.get(var):
        led.skipped(engine, "-", RSS_SCEN, "cdc", f"flat-rss[{engine}/cdc]: no {var}", "no url", cause=SkipCause.ENV)
        return
    peaks, n = settled(lambda: _cdc_peaks(engine, os.environ[var]), lambda p: cdc_flaws(engine, p))
    _grade_rss(led, engine, "cdc", peaks, cdc_flaws(engine, peaks), n)


#: The technical column `meta_columns.exported_at` adds (crates/rivet-config/src/enrich.rs `COL_EXPORTED_AT`): the time of the write.
STAMP = "_rivet_exported_at"
#: Suffix of the cells that run init's config as written, `STAMP` on.
STAMPED = "as_init_writes_it"


class Stamped(NamedTuple):
    """What a reader found in two runs' declared parts, the earlier run first.

    `only` and the two stamps are None when the schemas gave nothing to compare.
    """

    parts: tuple[int, int]
    schemas: tuple[object, object]
    rows: tuple[int, int]
    only: tuple[int, int] | None
    last_prev: object
    first_cur: object


def stamped_differ(f: Stamped, rows: int) -> str | None:
    """Why two runs' parts are not one schema and the same `rows` rows in every column but STAMP, STAMP later on every row of the later run; None when they are."""
    if not all(f.parts):
        return f"no declared part (previous {f.parts[0]}, this {f.parts[1]})"
    was, now = f.schemas
    if was != now:
        return f"the schemas differ: previous {was[0]}, this {now[0]}"
    if STAMP not in [name for name, _ in now[0]]:
        return f"no {STAMP} column: the config as init wrote it no longer stamps its rows"
    if not f.rows[0] == f.rows[1] == rows:
        return f"{f.rows[1]} rows against the previous run's {f.rows[0]}, of {rows} at the source"
    if f.only is None:
        return "the reader compared no rows"
    if any(f.only):
        return f"outside {STAMP}, {f.only[0]} rows are only in the previous run's parts and {f.only[1]} only in this one's"
    if f.last_prev is None or f.first_cur is None or not f.last_prev < f.first_cur:
        return f"{STAMP} is not later on every row of the later run: the previous run's reach {f.last_prev}, this one's start at {f.first_cur}"
    return None


def _stamped(prev: list[str], cur: list[str]) -> Stamped:
    """Read the facts `stamped_differ` grades from two runs' parts with DuckDB."""
    import duckdb

    if not prev or not cur:
        return Stamped((len(prev), len(cur)), (None, None), (0, 0), None, None, None)
    with duckdb.connect() as con:
        one = lambda q, *a: con.execute(q, list(a)).fetchone()[0]  # noqa: E731
        schemas = (parquet_content.shape(con, prev), parquet_content.shape(con, cur))
        rows = (one("SELECT count(*) FROM read_parquet(?)", prev), one("SELECT count(*) FROM read_parquet(?)", cur))
        if schemas[0] != schemas[1] or STAMP not in [name for name, _ in schemas[1][0]]:
            return Stamped((len(prev), len(cur)), schemas, rows, None, None, None)
        only = parquet_content.only_rows(con, prev, cur, f"* EXCLUDE ({STAMP})")
        return Stamped((len(prev), len(cur)), schemas, rows, only,
                       one(f"SELECT max({STAMP}) FROM read_parquet(?)", prev), one(f"SELECT min({STAMP}) FROM read_parquet(?)", cur))


class KeptUnit(SomeEngines):
    """The declaration under which an engine's seeded table keeps the time unit of the previous release, whose default changed on purpose since."""

    declared: ClassVar[str]


class SqlServerUnit(KeptUnit):
    """`datetime2(7)` is microseconds by default since #2184 and nanoseconds before; declared, both releases keep its seven digits."""

    engine = "mssql"
    declared = "updated_at: timestamp_ns"


def _as_before(config: str, engine: str) -> str:
    """`config` with the engine's `KeptUnit` declared in its one export; the same text for an engine without one."""
    kept = KeptUnit.every().get(engine)
    if kept is None:
        return config
    head, at, tail = config.partition("    format: parquet\n")
    if not at or "    columns:" in config:
        raise ValueError("init's config has no one place for a `columns:` block")
    return f"{head}    columns:\n      {kept.declared}\n{at}{tail}"


def _same_parts(prev: Path, root: Path, engine: str, url: str, table: str, mode: str, stamped: bool) -> tuple[str | None, int]:
    """Why the two releases' parts of `table` in `mode` differ (None = they do not) and how many this binary wrote.

    Both run the previous release's `init` config under `_as_before`: as written when `stamped` (graded by
    `stamped_differ`), else with its `exported_at` column off (graded by `parts_differ`).
    """
    from .perf import _init_dir
    from .scenarios import _manifest_declared_parts
    from .upgrade import _declared

    tag = f"{table}_{mode}_{'stamped' if stamped else 'plain'}"
    d_prev = _init_dir(prev, root, f"{tag}_prev", url, table, mode)
    if d_prev is None:
        return "the previous release's init failed", 0
    cfg = d_prev / "c.yaml"
    text = _as_before(cfg.read_text(), engine)
    cfg.write_text(text if stamped else text.replace("exported_at: true", "exported_at: false"))
    d_cur = root / f"{tag}_cur"
    d_cur.mkdir()
    shutil.copy(d_prev / "c.yaml", d_cur / "c.yaml")
    env = {"RIVET_PERF_URL": url, **_ENV}
    ran = [run([str(b), "run", "-c", "c.yaml"], env=env, cwd=d, timeout=None).ok
           for b, d in ((prev, d_prev), (rivet_bin(), d_cur))]
    if not all(ran):
        return f"a run failed (previous ok={ran[0]}, this ok={ran[1]})", 0
    was, now = (_manifest_declared_parts(d / "output") for d in (d_prev, d_cur))
    if stamped:
        return stamped_differ(_stamped(was, now), BYTES_ROWS), len(now)
    got = _declared(d_cur / "output", "SELECT count(*) FROM {parts}")
    if not got or got[0][0] != BYTES_ROWS:
        return f"this binary delivered {got[0][0] if got else 0} of {BYTES_ROWS} rows", 0
    return parts_differ(was, now), len(now)


def verify_same_content_parts(led: Ledger) -> None:
    """The previous release and this binary write the same parts for the same rows, per engine and batch mode: equal content, or equal outside STAMP."""
    from .regression import _require_prev_binary

    led.phase("Same content of the parts (the previous release and this binary, same rows)")
    prev = _require_prev_binary(led, "all", "-", BYTES_SCEN, "local", "same-content parts")
    if prev is None:
        return
    root = Path(tempfile.mkdtemp(prefix="rivet-oracle-bytes-"))
    for engine in ENGINES:
        var = f"RIVET_ORACLE_{engine.upper()}_URL"
        url = os.environ.get(var, "")
        if not url:
            led.skipped(engine, "-", BYTES_SCEN, "local", f"same-content[{engine}]: no {var}", "no url", cause=SkipCause.ENV)
            continue
        table = f"bytes_{engine[:2]}_{os.getpid()}"
        try:
            if not _seed_any(engine, url, table, BYTES_ROWS):
                led.failed(engine, "-", BYTES_SCEN, "seed", f"same-content[{engine}]: the seed failed", "seed")
                continue
            for mode, stamped in ((m, s) for s in (False, True) for m in _modes(engine)[:2]):
                cell = f"{mode}_{STAMPED}" if stamped else mode
                why, n = _same_parts(prev, root, engine, url, table, mode, stamped)
                if why:
                    led.failed(engine, "-", BYTES_SCEN, cell, f"same-content[{engine}/{cell}]: {why}", why)
                else:
                    led.passed(engine, "-", BYTES_SCEN, cell, f"same-content[{engine}/{cell}]: {n} parts, {BYTES_ROWS} rows, "
                               f"equal {f'in every column but {STAMP}' if stamped else 'content'}", f"{n} parts")
        finally:
            _drop(engine, url, table)


def _stamped_self_test() -> None:
    """`stamped_differ` on hand-written facts: only a later STAMP over equal rows and one schema passes."""
    def shape(*cols: str) -> tuple[list[tuple], list[tuple]]:
        return [(c, "BIGINT") for c in cols], [(c, "INT64") for c in sorted(cols)]

    plain, both = shape("id", "v"), shape("id", "v", STAMP)

    def facts(**kw) -> Stamped:
        return Stamped(**{"parts": (1, 1), "schemas": (both, both), "rows": (4, 4), "only": (0, 0), "last_prev": 1, "first_cur": 2, **kw})

    assert stamped_differ(facts(), 4) is None
    assert "1 rows are only in the previous run's parts and 1 only in this one's" in stamped_differ(facts(only=(1, 1)), 4)
    assert "0 rows are only in the previous run's parts and 2 only in this one's" in stamped_differ(facts(only=(0, 2)), 4)
    assert "is not later on every row" in stamped_differ(facts(first_cur=1), 4)
    assert "is not later on every row" in stamped_differ(facts(last_prev=2, first_cur=1), 4)
    assert "is not later on every row" in stamped_differ(facts(first_cur=None), 4)
    assert f"no {STAMP} column" in stamped_differ(facts(schemas=(plain, plain), only=None), 4)
    assert "the schemas differ" in stamped_differ(facts(schemas=(both, shape("id", "v", "extra", STAMP)), only=None), 4)
    assert "the schemas differ" in stamped_differ(facts(schemas=(both, plain), only=None), 4)
    assert "the schemas differ" in stamped_differ(facts(schemas=(both, ([("id", "BIGINT"), ("v", "INTEGER"), (STAMP, "BIGINT")], both[1]))), 4)
    assert "3 rows against the previous run's 4" in stamped_differ(facts(rows=(4, 3)), 4)
    assert "of 5 at the source" in stamped_differ(facts(), 5)
    assert stamped_differ(facts(only=None), 4) == "the reader compared no rows"
    assert stamped_differ(facts(parts=(0, 1), schemas=(None, None)), 4) == "no declared part (previous 0, this 1)"


def _settled_self_test() -> None:
    """`settled` and the per-path findings on scripted measurements: noise is absorbed, growth that repeats and a failed run are not."""
    def script(*rounds: dict[str, int | None]) -> tuple[Callable[[], dict[str, int | None]], list[int]]:
        left, calls = list(rounds), []

        def measure() -> dict[str, int | None]:
            calls.append(1)
            assert left, "measured more often than scripted"
            return dict(left.pop(0))

        return measure, calls

    def grows(p: dict[str, int | None]) -> list[str]:
        return [g for g in (grew(p, "s", 1, 5),) if g]

    quiet, spike = {"s/1": 100 * MIB, "s/5": 105 * MIB}, {"s/1": 102 * MIB, "s/5": 130 * MIB}
    measure, calls = script(quiet)
    assert settled(measure, grows) == (quiet, 1) and len(calls) == 1, "a clean path is measured once"
    measure, calls = script(spike, quiet)
    got, n = settled(measure, grows)
    assert (n, len(calls), got, grows(got)) == (2, 2, {"s/1": 100 * MIB, "s/5": 105 * MIB}, []), "a spike is absorbed by the next reading"
    measure, calls = script(spike, spike, spike, spike)
    got, n = settled(measure, grows)
    assert n == 1 + RESAMPLES == len(calls) and grows(got), "growth that repeats fails, in a bounded number of measurements"
    real = [{"s/1": 100 * MIB, "s/5": 200 * MIB}, {"s/1": 105 * MIB, "s/5": 190 * MIB}, {"s/1": 102 * MIB, "s/5": 210 * MIB}]
    got, n = settled(script(*real)[0], grows)
    assert got == {"s/1": 100 * MIB, "s/5": 190 * MIB} and grows(got), "the lowest readings of a real regression still grow"
    measure, calls = script({"s/1": None, "s/5": 130 * MIB})
    got, n = settled(measure, lambda p: over_ceiling(p, 1 << 20))
    assert n == 1 and got["s/1"] is None, "a run that gave no measurement is not measured again"
    got, n = settled(script(spike, {"s/1": None, "s/5": 105 * MIB})[0], grows)
    assert got["s/1"] is None and uneven(got, "s", 1, 5) == ["s/1: no measurement"], "a failed re-measurement is not read as the other run's number"
    peaks = {f"{m}_capped/{n}": 90 * MIB for m in CAPPED_MODES for n in SIZES[1:]} | {"full/1": 1, "chunked/1000000": 90 * MIB, "chunked/5000000": 100 * MIB}
    assert batch_flaws("postgres", peaks)[1] == [] and batch_flaws("mongo", peaks)[1] == []
    peaks["incremental_capped/5000000"] = 130 * MIB
    assert len(batch_flaws("postgres", peaks)[1]) == 1 and batch_flaws("mongo", peaks)[1] == [], "MongoDB is not claimed capped"
    peaks["chunked/5000000"] = 200 * MIB
    assert any("chunked" in f for f in batch_flaws("mysql", peaks)[0]), "a growing keyset page fails the batch cell"
    from .perf import CDC_CHANGES

    cdc = {f"backlog/{n * CDC_CHANGES}": v * MIB for n, v in zip(BACKLOGS, (100, 120))}
    assert cdc_flaws("postgres", cdc) == []
    cdc[f"backlog/{BACKLOGS[1] * CDC_CHANGES}"] = 300 * MIB
    assert len(cdc_flaws("postgres", cdc)) == 2, "a drain that grows with its backlog, and passes the ceiling, is two findings"


def _rss_lanes_self_test() -> None:
    """Three fake engines through `verify_flat_rss`: the lanes record the serial run's rows and splits in its order, and cost one cell's wall."""
    import time
    from unittest import mock

    from . import upgrade

    real = run_lanes

    def fake(path: str, naps: dict[str, float]) -> Callable[..., None]:
        def measure(led: Ledger, engine: str, *rest: object) -> None:
            time.sleep(naps[engine])
            led.passed(engine, "-", RSS_SCEN, path, f"flat-rss[{engine}/{path}]: {engine}")
        return measure

    def stage(engines: tuple[str, ...], cdc: tuple[str, ...], naps: dict[str, float], one_lane: bool = False) -> tuple[Ledger, float]:
        led = Ledger(colour=False)
        led._buf = []

        def one(target: Ledger, cells: list[tuple], *, workers: int | None = None) -> None:
            real(target, [("all", *c[1:]) for c in cells], workers=workers)

        with mock.patch.object(sys.modules[__name__], "ENGINES", engines), \
                mock.patch.object(upgrade, "CDC_ENGINES", cdc), \
                mock.patch.object(sys.modules[__name__], "_batch_rss", fake("batch", naps)), \
                mock.patch.object(sys.modules[__name__], "_cdc_rss", fake("cdc", naps)), \
                mock.patch.object(sys.modules[__name__], "run_lanes", one if one_lane else real):
            t0 = time.perf_counter()
            verify_flat_rss(led)
            return led, time.perf_counter() - t0

    engines = ENGINES[:3]
    naps = dict(zip(engines, (0.15, 0.05, 0.0)))

    def rows(led: Ledger) -> list[tuple]:
        return [(c.engine, c.version, c.scenario, c.store, c.status, c.detail) for c in led.cells]

    def splits(led: Ledger) -> list[str]:
        return [n for n, _ in led._splits if n.startswith("flat rss ")]

    serial, _ = stage(engines, engines, naps, one_lane=True)
    lanes, _ = stage(engines, engines, naps)
    assert [r[0] for r in rows(serial)] == [*engines, *engines] and [r[3] for r in rows(serial)] == ["batch"] * 3 + ["cdc"] * 3, rows(serial)
    assert rows(lanes) == rows(serial), "lanes must record the serial run's rows in the serial run's order"
    assert splits(lanes) == splits(serial) and len(splits(lanes)) == 6, lanes._splits
    side_by_side, wall = stage(engines, (), {e: 0.3 for e in engines})
    assert len(side_by_side.cells) == 3 and wall < 0.6, f"three 0.3 s engines took {wall:.2f} s: they did not run side by side"


def _seed_decimal_self_test() -> None:
    """Every SQL engine's flat_rss table holds a decimal column, whether seeded afresh or copied up from a million rows."""
    from unittest import mock

    from . import engines, upgrade

    for engine in upgrade.DECIMAL_TYPE:
        seen: list[str] = []
        with mock.patch.object(upgrade, "_sql", lambda e, u, q, seen=seen: seen.append(q) or mock.Mock(ok=True)):
            assert _resized(engine, "url", "t", SIZES[1], 0) and len(seen) == 1
        assert f"d {upgrade.DECIMAL_TYPE[engine]} NOT NULL" in seen[0] and "/ 4" in seen[0], f"{engine}: {seen[0]}"
        with mock.patch.object(engines, "sql", lambda e, u, q, seen=seen: seen.append(q) or mock.Mock(ok=True)):
            assert _resized(engine, "url", "t", SIZES[2], SIZES[1])
        assert all("updated_at, d FROM" in q for q in seen[1:]) and len(seen) == 5, seen[1:]


def self_test() -> None:
    """The verdicts on hand-made inputs."""
    assert over_ceiling({"full/10000": 40 * MIB, "full/1000000": 41 * MIB}, 41) == []
    assert over_ceiling({"full/1000000": 42 * MIB}, 41) == ["full/1000000: 42 MiB > 41 MiB"]
    assert over_ceiling({"full/10000": None, "chunked/10000": 0}, 41) == [
        "full/10000: no measurement", "chunked/10000: no measurement"]
    flat = {"chunked/1": 100 * MIB, "chunked/5": 125 * MIB, "full/1": 40 * MIB, "full/5": 59 * MIB, "x/1": None, "x/5": 9}
    assert grew(flat, "chunked", 1, 5) is None and grew(flat, "x", 1, 5) is None
    assert grew(flat, "full", 1, 5) == "full: 59 MiB at 5 against 40 MiB at 1"
    assert grew(flat, "full", 1, 5, slack_mib=9) is None
    assert uneven(flat, "chunked", 1, 5) == []
    assert uneven(flat, "full", 1, 5) == ["full: 59 MiB at 5 against 40 MiB at 1"]
    assert uneven(flat, "x", 1, 5) == ["x/1: no measurement"] and uneven({}, "y", 1, 5) == ["y/1: no measurement", "y/5: no measurement"]
    cfg = Path(tempfile.mkdtemp(prefix="rivet-oracle-capped-")) / "c.yaml"
    for body in ("    format: parquet\n    parquet:\n      row_group_strategy: auto\n      target_row_group_mb: 128\n", "    format: parquet\n"):
        cfg.write_text(body)
        assert _capped(cfg) and cfg.read_text().count(f"target_row_group_mb: {GROUP_CAP_MB}\n") == 1 and "128" not in cfg.read_text()
    cfg.write_text("    mode: full\n")
    assert not _capped(cfg), "a config with no place for the cap is not a capped run"
    shutil.rmtree(cfg.parent)
    with mock.patch.object(parquet_content, "content_differs", lambda was, now: f"{was} {now}"):
        assert parts_differ(["a", "b"], ["c", "d"]) == "['a', 'b'] ['c', 'd']", "as many parts are compared by content"
    assert parts_differ(["a"], ["a", "b"]) == "2 parts against the previous release's 1"
    assert parts_differ([], []) == "no declared part (previous 0, this 0)"
    _stamped_self_test()
    _seed_decimal_self_test()
    _settled_self_test()
    _rss_lanes_self_test()
    assert set(RSS_CEILING_MIB) == set(ENGINES), "every source engine has its ceilings"
    for engine, per_path in RSS_CEILING_MIB.items():
        assert all(v > 0 for v in per_path.values()), f"an {engine} ceiling of 0 fails every run"
    print("self-test ok: a peak over its ceiling, a missing measurement or growth past the buffer fails flat-rss, capped or not; "
          "parts that differ, differ in number or are absent fail same-content, and so do stamped parts that "
          f"differ outside {STAMP}, in schema or in count, or whose {STAMP} did not move")


if __name__ == "__main__":
    _stages = {RSS_SCEN: verify_flat_rss, BYTES_SCEN: verify_same_content_parts}
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        raise SystemExit(0)
    _led = Ledger()
    for _name in sys.argv[1:] or list(_stages):
        _stages[_name](_led)
    raise SystemExit(_led.report())
