"""`memory_within_budget`: what memory a run over rows of 1 MiB holds, per engine, against the bound docs/reference/tuning.md documents.

The canonical seed holds `wide_rows` (200 rows of 1 MiB each, in the engine's large text or binary type). The
cell reads the table back through the server's own client (a per-row length and md5) and refuses a stand that
holds anything else, then runs the built binary under `/usr/bin/time` once per leg of `legs(engine)` and compares
the peak resident set with `bound_mib`: the engine's batch ceiling of `guarantees.RSS_CEILING_MIB` plus COPIES
copies of the rows one batch holds. Postgres, MySQL and SQL Server fetch a first batch of `min(ROWS, PROBE_ROWS)`
rows whatever `batch_size_memory_mb` says, so their budget leg holds that many rows and their `batch_size` leg is the
operator remedy. Oracle and MongoDB honor the budget; the ceiling leaves slack a run that ignores it fits in, so
their `budget_x4` leg (a budget four times as large) must peak at least one copy of the rows it adds above the
`budget` leg, and at most COPIES copies of them. The delivered parts are read back by DuckDB, never by rivet's own counters.

One stage alone: `python -m dev.release_oracle.memory_within_budget`; `--self-test` grades the graders.
"""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import sys
import tempfile
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from .core import ROOT, Ledger, SkipCause, rivet_bin, run_lanes
from .guarantees import _ENV, ENGINES, MIB, RSS_CEILING_MIB, over_ceiling

__all__ = ["verify_memory_within_budget"]

SCEN = "memory_within_budget"
SEED_TABLES = ("wide_rows",)
TABLE = SEED_TABLES[0]
ROWS = 200
BLOCK_TAIL = "abcdefghijklmnopqrstuvwx"
REPEATS = 32768
BUDGET_MB = 16
WIDE_MB = 4 * BUDGET_MB
SMALL_BATCH = 16
COPIES = 3
OVER = "peak RSS above the documented bound"
UNSCALED = "peak RSS did not grow with the budget"
OVERGROWN = "peak RSS grew past three copies of the rows the budget added"
KEYS = rf"^{SCEN}\["
BUDGET_KEY = {"mongo": "max_batch_memory_mb"}
PROBE_FIRST = ("postgres", "mysql", "mssql")
COLUMNS = {"mongo": ("_id", "json_extract_string(document, '$.payload')")}
_ROW = re.compile(r"^(\d+) (\d+) ([0-9a-f]{32})$")
Rows = dict[int, tuple[int, str]]


@dataclass(frozen=True)
class Leg:
    """One run of the cell: the `source.tuning` line it sets, the rows one batch of it holds and the leg (if any) it must outgrow."""

    name: str
    tuning: str
    rows: int
    outgrows: str = ""


@lru_cache(maxsize=1)
def probe_rows() -> int:
    """`PROBE_BATCH_SIZE` as the product declares it in crates/rivet-core/src/sql/dialect.rs."""
    m = re.search(r"const PROBE_BATCH_SIZE: usize = (\d+);", (ROOT / "crates/rivet-core/src/sql/dialect.rs").read_text())
    if not m:
        raise RuntimeError("crates/rivet-core/src/sql/dialect.rs declares no PROBE_BATCH_SIZE")
    return int(m[1])


def profile_budgets() -> set[int]:
    """The `batch_size_memory_mb` every tuning profile sets by itself, read from crates/rivet-config/src/tuning/profile.rs."""
    product = (ROOT / "crates/rivet-config/src/tuning/profile.rs").read_text().split("#[cfg(test)]")[0]
    return {int(n) for n in re.findall(r"batch_size_memory_mb: Some\((\d+)\)", product)}


def row_bytes() -> int:
    """The byte length of one seeded row's payload."""
    return len(payload(1))


def legs(engine: str) -> tuple[Leg, ...]:
    """The runs of `engine`: the budget leg, then for a budget-honoring engine the `budget_x4` leg that must outgrow it, for the probe-first engines the explicit `batch_size` leg that is the operator remedy."""
    key = BUDGET_KEY.get(engine, "batch_size_memory_mb")
    if engine not in PROBE_FIRST:
        return (Leg("budget", f"{key}: {BUDGET_MB}", BUDGET_MB * MIB // row_bytes()),
                Leg("budget_x4", f"{key}: {WIDE_MB}", WIDE_MB * MIB // row_bytes(), outgrows="budget"))
    return (Leg("budget", f"{key}: {BUDGET_MB}", min(ROWS, probe_rows())), Leg("batch_size", f"batch_size: {SMALL_BATCH}", SMALL_BATCH))


def bound_mib(engine: str, rows: int) -> int:
    """The peak RSS (MiB) a run holding `rows` rows per batch may reach: the engine's batch ceiling plus COPIES copies of those rows."""
    return RSS_CEILING_MIB["batch"][engine] + -(-COPIES * rows * row_bytes() // MIB)


def payload(i: int) -> bytes:
    """Row `i`'s payload: its zero-padded id and BLOCK_TAIL, repeated REPEATS times."""
    return ((f"{i:08d}" + BLOCK_TAIL) * REPEATS).encode()


@lru_cache(maxsize=1)
def expected() -> Rows:
    """`id -> (bytes, md5)` of every row the seed writes."""
    return {i: (len(p), hashlib.md5(p).hexdigest()) for i in range(1, ROWS + 1) for p in (payload(i),)}


def parse_rows(text: str) -> Rows:
    """The `<id> <length> <md5>` lines of a client's output; header, padding and blank lines are no row."""
    out: Rows = {}
    for line in text.splitlines():
        if m := _ROW.match(line.strip()):
            out[int(m[1])] = (int(m[2]), m[3])
    return out


def rows_differ(want: Rows, got: Rows) -> str | None:
    """How `got` differs from `want`: the rows missing, extra or different in length or md5; None when equal."""
    if want == got:
        return None
    gone, extra = sorted(want.keys() - got.keys()), sorted(got.keys() - want.keys())
    bad = sorted(i for i in want.keys() & got.keys() if want[i] != got[i])
    parts = [f"{n} {what} (first id {ids[0]})" for n, what, ids in
             ((len(gone), "missing", gone), (len(extra), "extra", extra), (len(bad), "differing", bad)) if n]
    return ", ".join(parts)


def server_rows(engine: str, url: str) -> Rows | str:
    """The table as the server holds it, read by the engine's own client; the reason when it could not be read."""
    from .cdc import _mysql, _psql, _sqlcmd

    if engine == "oracle":
        return _oracle_rows(url)
    if engine == "mongo":
        return _mongo_rows(url)
    if engine == "postgres":
        p = _psql(url, "-Atc", f"SELECT id || ' ' || octet_length(payload) || ' ' || md5(payload) FROM {TABLE} ORDER BY id")
    elif engine == "mysql":
        p = _mysql(url, f"SELECT CONCAT(id, ' ', LENGTH(payload), ' ', MD5(payload)) FROM {TABLE} ORDER BY id;")
    else:
        p = _sqlcmd(url, q=("SET NOCOUNT ON; SELECT CONCAT(id, ' ', DATALENGTH(payload), ' ', "
                            f"LOWER(CONVERT(VARCHAR(32), HASHBYTES('MD5', payload), 2))) FROM dbo.{TABLE} ORDER BY id"))
    return parse_rows(p.stdout) if p.ok else f"client exit {p.returncode}: {(p.stderr or p.stdout).strip()[:200]}"


def _oracle_rows(url: str) -> Rows | str:
    """Oracle's `wide_rows` read through python-oracledb: the length by the server, the md5 of the BLOBs by the host (the stand's user holds no DBMS_CRYPTO)."""
    from .value_diff import oracle_available, oracle_rows

    if not oracle_available():
        return "python-oracledb is not installed"
    out: Rows = {}
    for lo in range(1, ROWS + 1, 20):
        for r in oracle_rows(url, f"SELECT id, DBMS_LOB.GETLENGTH(payload) AS len, payload FROM {TABLE} WHERE id BETWEEN {lo} AND {lo + 19}"):
            blob = bytes(r["PAYLOAD"])
            out[int(r["ID"])] = (int(r["LEN"]), hashlib.md5(blob).hexdigest()) if len(blob) == int(r["LEN"]) else (-1, "")
    return out


def _mongo_rows(url: str) -> Rows | str:
    """MongoDB's `wide_rows` read through pymongo: the byte length by the server (`$strLenBytes`), the md5 by the host."""
    from pymongo import MongoClient

    with MongoClient(url, serverSelectionTimeoutMS=20000) as client:
        coll = client.get_default_database()[TABLE]
        sizes = {d["_id"]: d["n"] for d in coll.aggregate([{"$project": {"n": {"$strLenBytes": "$payload"}}}])}
        return {int(d["_id"]): (int(sizes[d["_id"]]), hashlib.md5(d["payload"].encode()).hexdigest())
                for d in coll.find({}, {"payload": 1})}


def config(engine: str, leg: Leg, out: Path) -> str:
    """The run's config: `wide_rows` in full mode to Parquet under `out`, with the leg's `source.tuning` line."""
    tls = "\n  tls: {accept_invalid_certs: true}" if engine == "mssql" else ""
    return (f"source:\n  type: {engine}\n  url_env: RIVET_MEMORY_URL{tls}\n"
            f"  tuning:\n    {leg.tuning}\n"
            f"exports:\n  - name: {TABLE}\n    table: {TABLE}\n    mode: full\n    format: parquet\n"
            f"    destination: {{type: local, path: {out}/}}\n")


def delivery_sql(engine: str) -> str:
    """The DuckDB select of `(id, byte length, md5)` over the delivered relation `{parts}`, in the engine's column shape."""
    key, body = COLUMNS.get(engine, ("id", "payload"))
    return f"SELECT CAST({key} AS BIGINT), octet_length(CAST({body} AS BLOB)), md5({body}) FROM {{parts}}"


def delivered(engine: str, out: Path) -> Rows | str:
    """The rows of the parts the run's manifests declare, read by DuckDB; the reason when it read none."""
    from .upgrade import _declared

    got = _declared(out, delivery_sql(engine))
    return {int(i): (int(n), str(h)) for i, n, h in got} if got else "no declared part"


def message(engine: str, leg: str, what: str) -> str:
    """The whole line of a finding: stable across runs, so the ledger of accepted reds can hold it; the numbers go in the detail."""
    return f"{SCEN}[{engine}/{leg}]: {what}"


def grade(engine: str, leg: Leg, peak: int | None) -> list[str]:
    """What the peak RSS (bytes) breaks of the leg's bound: no measurement, or a peak over it."""
    return over_ceiling({TABLE: peak}, bound_mib(engine, leg.rows))


def growth_off(engine: str, leg: Leg, peak: int | None, base: int | None) -> tuple[str, str] | None:
    """The finding and the detail when `peak` does not rise above the `base` peak by one copy of the extra rows the leg holds, or rises by more than COPIES copies; None when it rises within that or the leg outgrows none."""
    if not leg.outgrows:
        return None
    rows = leg.rows - next(b.rows for b in legs(engine) if b.name == leg.outgrows)
    need = rows * row_bytes()
    if not base:
        return UNSCALED, f"the {leg.outgrows} leg gave no peak to measure the growth from"
    grew = (peak or 0) - base
    if peak and grew < need:
        return UNSCALED, f"{leg.name} peaked {peak // MIB} MiB against {base // MIB} MiB at {leg.outgrows}, short of the {need // MIB} MiB its {rows} more rows hold once"
    if peak and grew > COPIES * need:
        return OVERGROWN, f"{leg.name} peaked {peak // MIB} MiB against {base // MIB} MiB at {leg.outgrows}, past the {COPIES * need // MIB} MiB ({COPIES} copies) its {rows} more rows hold"
    return None if peak else (UNSCALED, f"{leg.name} gave no peak")


def _leg(led: Ledger, engine: str, url: str, leg: Leg, want: Rows, peaks: dict[str, int | None]) -> None:
    """One run of one leg: the delivery compared with the source, the peak graded against the leg's bound and the leg it must outgrow; the peak lands in `peaks`."""
    from .perf import _timed

    root = Path(tempfile.mkdtemp(prefix="rivet-oracle-wide-"))
    try:
        (root / "c.yaml").write_text(config(engine, leg, root / "output"))
        s = _timed(rivet_bin(), root, {"RIVET_MEMORY_URL": url, **_ENV}, "run", "-c", "c.yaml")
        got = delivered(engine, root / "output") if s.ok else s.why
        shown = f"peak {s.rss // MIB} MiB at `{leg.tuning}` ({leg.rows} rows a batch), bound {bound_mib(engine, leg.rows)} MiB"
        if not s.ok:
            led.failed(engine, "-", SCEN, leg.name, message(engine, leg.name, "the run failed"), s.why)
        elif isinstance(got, str) or (why := rows_differ(want, got)):
            led.failed(engine, "-", SCEN, leg.name, message(engine, leg.name, "the delivered rows differ from the source"),
                       got if isinstance(got, str) else why)
        elif grade(engine, leg, s.rss):
            led.failed(engine, "-", SCEN, leg.name, message(engine, leg.name, OVER), shown)
        elif off := growth_off(engine, leg, s.rss, peaks.get(leg.outgrows)):
            led.failed(engine, "-", SCEN, leg.name, message(engine, leg.name, off[0]), f"{shown}: {off[1]}")
        else:
            led.passed(engine, "-", SCEN, leg.name, message(engine, leg.name, f"{shown}, {ROWS} rows equal the source"), shown)
        peaks[leg.name] = s.rss if s.ok else None
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _cell(led: Ledger, engine: str) -> None:
    """One engine: the seed read back, then each of its legs run and graded."""
    var = f"RIVET_ORACLE_{engine.upper()}_URL"
    if not os.environ.get(var):
        led.skipped(engine, "-", SCEN, TABLE, message(engine, "-", f"no {var}"), "no url", cause=SkipCause.ENV)
        return
    url, want = os.environ[var], expected()
    held = server_rows(engine, url)
    if isinstance(held, str) or (why := rows_differ(want, held)):
        led.failed(engine, "-", SCEN, TABLE, message(engine, "-", f"the stand does not hold the seed's {TABLE}"),
                   held if isinstance(held, str) else why)
        return
    peaks: dict[str, int | None] = {}
    for leg in legs(engine):
        _leg(led, engine, url, leg, want, peaks)


def verify_memory_within_budget(led: Ledger, engines: tuple[str, ...] = ENGINES) -> None:
    """`wide_rows` on every engine: delivered whole, its peak RSS within the documented bound at a BUDGET_MB budget, growing with the budget by one to three copies of the rows it adds where the engine honors it, and within its bound at a SMALL_BATCH batch where the probe batch ignores the budget."""
    led.phase(f"Memory within budget (1 MiB rows, a {BUDGET_MB} MB budget, peak RSS per engine)")
    run_lanes(led, [(e, lambda sub, e=e: _cell(sub, e), (e, "-", SCEN, TABLE)) for e in engines], workers=len(ENGINES))


def self_test() -> None:
    """The seed's formula, the client parsers, the row comparison and the ceiling each go RED on the harm they exist for."""
    want = expected()
    assert len(want) == ROWS and {n for n, _ in want.values()} == {1 << 20}, "every row is 1 MiB"
    assert len({h for _, h in want.values()}) == ROWS, "every row differs in bytes"
    out = "id len\n-- ---\n" + "".join(f"{i}  {n} {h}   \n" for i, (n, h) in want.items()) + "(200 rows affected)\n"
    assert rows_differ(want, parse_rows(out.replace("  ", " "))) is None, "padding and header lines are no row"
    assert parse_rows("1 2 xyz\n1 2\n") == {}, "a line that is not id, length and md5 is no row"
    short = {i: v for i, v in want.items() if i != 7}
    assert rows_differ(want, short) == "1 missing (first id 7)", rows_differ(want, short)
    assert rows_differ(want, {**want, 201: (1, "0" * 32)}) == "1 extra (first id 201)"
    flipped = {**want, 9: (want[9][0], "0" * 32)}
    assert rows_differ(want, flipped) == "1 differing (first id 9)", "a changed byte is a row that differs"
    assert rows_differ(want, {**want, 9: (want[9][0] - 1, want[9][1])}) == "1 differing (first id 9)", "a short row differs"
    assert row_bytes() == 1 << 20 and probe_rows() == 500, (row_bytes(), probe_rows())
    for engine in ENGINES:
        for leg in legs(engine):
            bound = bound_mib(engine, leg.rows)
            assert bound > RSS_CEILING_MIB["batch"][engine], f"{engine}/{leg.name}: the bound adds the rows a batch holds to the ceiling"
            assert not grade(engine, leg, bound * MIB), f"{engine}/{leg.name}: a peak at its bound holds"
            assert grade(engine, leg, bound * MIB + 1) and grade(engine, leg, 1 << 40), f"{engine}/{leg.name}: a peak over its bound fails"
            assert grade(engine, leg, None) and grade(engine, leg, 0), f"{engine}/{leg.name}: a run that gave no measurement fails"
            text = config(engine, leg, Path("/o"))
            assert f"    {leg.tuning}\n" in text and f"type: {engine}" in text and text.count("tuning:") == 1
        names = [leg.name for leg in legs(engine)]
        assert names == (["budget", "batch_size"] if engine in PROBE_FIRST else ["budget", "budget_x4"]), f"{engine}: {names}"
    pg, ora = legs("postgres"), legs("oracle")
    assert [leg.rows for leg in pg] == [ROWS, SMALL_BATCH] and ora[0].rows == BUDGET_MB, "a probe-first engine holds the whole table at the budget leg; a budget-honoring one holds the budget"
    assert bound_mib("postgres", ROWS) > bound_mib("postgres", SMALL_BATCH), "the explicit small batch has a tighter bound than the probe batch"
    for engine in ENGINES:
        for leg in legs(engine):
            base = next((b for b in legs(engine) if b.name == leg.outgrows), None)
            assert (base is None) == (engine in PROBE_FIRST or leg.name == "budget"), f"{engine}/{leg.name}: only a budget-honoring engine's wide leg outgrows the budget leg"
            if base is None:
                assert growth_off(engine, leg, 1, 1) is None, f"{engine}/{leg.name}: a leg that outgrows none is never short"
                continue
            need = (leg.rows - base.rows) * row_bytes()
            assert leg.rows == base.rows * 4 and need >= 48 * MIB, f"{engine}: the wide leg holds four times the budget leg's rows, 48 of them more"
            base_peak = 100 * MIB
            for grew, finding in ((need, None), (3 * need, None), (need - 1, UNSCALED), (0, UNSCALED), (3 * need + 1, OVERGROWN), (50 * need, OVERGROWN)):
                got = growth_off(engine, leg, base_peak + grew, base_peak)
                assert (got[0] if got else None) == finding, f"{engine}: a peak {grew} bytes above the budget leg's is graded {got}, want {finding}"
            assert growth_off(engine, leg, None, base_peak) and growth_off(engine, leg, 200 * MIB, None), f"{engine}: a run without a measurement fails"
            assert "gave no peak" in growth_off(engine, leg, 200 * MIB, None)[1], f"{engine}: a failed budget leg is named, not read as 0 MiB"
    assert "max_batch_memory_mb" in legs("mongo")[0].tuning and "batch_size_memory_mb" in legs("mysql")[0].tuning and "batch_size: " in legs("mssql")[1].tuning
    assert profile_budgets() >= {32, 64} and BUDGET_MB not in profile_budgets(), "the budget is not a profile's own default, so only the key can have set it"
    assert message("mysql", "budget", "x") == "memory_within_budget[mysql/budget]: x"
    assert re.search(KEYS, message("mongo", "budget", OVER)) and not re.search(KEYS, f"flat-rss[mongo/batch]: {SCEN}")
    assert delivery_sql("postgres") == "SELECT CAST(id AS BIGINT), octet_length(CAST(payload AS BLOB)), md5(payload) FROM {parts}"
    assert delivery_sql("mongo").count("document") == 2 and "_id" in delivery_sql("mongo")
    print(f"memory_within_budget self-test: ok ({ROWS} rows of {row_bytes()} bytes, budget {BUDGET_MB} MB, batch {SMALL_BATCH})")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        raise SystemExit(0)
    _led = Ledger()
    verify_memory_within_budget(_led, tuple(sys.argv[1:]) or ENGINES)
    raise SystemExit(_led.report())
