"""`memory_within_budget`: what memory a run over rows of 1 MiB holds, per engine, against the bound docs/reference/tuning.md documents.

The canonical seed holds `wide_rows` (200 rows of 1 MiB each, in the engine's large text or binary type). The
cell reads the table back through the server's own client (a per-row length and md5) and refuses a stand that
holds anything else, then runs the built binary under `/usr/bin/time` once per leg of `LEGS` and compares
the peak resident set with `bound_mib`: the engine's batch ceiling of `guarantees.RSS_CEILING_MIB` plus COPIES
copies of the rows one batch holds. A batch is built from one megabyte of rows (`MAX_HELD_BYTES`) whatever
`batch_size_memory_mb` says, so the leg with a budget of BUDGET_MB is held to the bound of the leg with no tuning.
The delivered parts are read back by DuckDB, never by rivet's own counters.

One stage alone: `python -m dev.release_oracle.memory_within_budget`; `--self-test` grades the graders.
"""

from __future__ import annotations

import abc
import hashlib
import os
import re
import shutil
import sys
import tempfile
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from . import cdc
from ..pytools.engines import Engine
from ..pytools.per_engine import PerEngine
from .core import ROOT, Ledger, Proc, SkipCause, rivet_bin, run_lanes
from .guarantees import _ENV, ENGINES, MIB, RSS_CEILING_MIB, over_ceiling

__all__ = ["verify_memory_within_budget"]

SCEN = "memory_within_budget"
SEED_TABLES = ("wide_rows",)
TABLE = SEED_TABLES[0]
ROWS = 200
BLOCK_TAIL = "abcdefghijklmnopqrstuvwx"
REPEATS = 32768
BUDGET_MB = 64
COPIES = 3
OVER = "peak RSS above the documented bound"
_ROW = re.compile(r"^(\d+) (\d+) ([0-9a-f]{32})$")
Rows = dict[int, tuple[int, str]]


@dataclass(frozen=True)
class Leg:
    """One run of the cell: its name and the `source.tuning` line it sets, or none."""

    name: str
    tuning: str


LEGS = (Leg("defaults", ""), Leg("budget", f"batch_size_memory_mb: {BUDGET_MB}"))


@lru_cache(maxsize=1)
def held_bytes() -> int:
    """`MAX_HELD_BYTES` as the product declares it in crates/rivet-source/src/source/batch_controller.rs."""
    product = (ROOT / "crates/rivet-source/src/source/batch_controller.rs").read_text()
    if not re.search(r"const MAX_HELD_BYTES: usize = BYTES_PER_MB;", product):
        raise RuntimeError("crates/rivet-source/src/source/batch_controller.rs declares no MAX_HELD_BYTES of one megabyte")
    return MIB


def default_budget() -> int:
    """The batch budget rivet takes when a config names none, read from crates/rivet-config/src/tuning/profile.rs."""
    product = (ROOT / "crates/rivet-config/src/tuning/profile.rs").read_text()
    return int(re.findall(r"const DEFAULT_BUDGET_MB: usize = (\d+);", product)[0])


def row_bytes() -> int:
    """The byte length of one seeded row's payload."""
    return len(payload(1))


def batch_rows() -> int:
    """The seeded rows one batch is built from: those that fill `held_bytes`."""
    return -(-held_bytes() // row_bytes())


def bound_mib(engine: str) -> int:
    """The peak RSS (MiB) a run may reach: the engine's batch ceiling plus COPIES copies of the rows one batch holds."""
    return RSS_CEILING_MIB[engine]["batch"] + -(-COPIES * batch_rows() * row_bytes() // MIB)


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


class Held(PerEngine):
    """`wide_rows` as one engine holds it, and the columns it is delivered in."""

    delivered = ("id", "payload")

    @abc.abstractmethod
    def rows(self, url: str) -> Rows | str:
        """The table read by the engine's own client; the reason when it could not be read."""


class PrintedHeld(Held):
    """An engine whose client prints `id length md5` lines."""

    @abc.abstractmethod
    def printed(self, url: str) -> Proc:
        """The client's answer."""

    def rows(self, url: str) -> Rows | str:
        """The parsed lines."""
        p = self.printed(url)
        return parse_rows(p.stdout) if p.ok else f"client exit {p.returncode}: {(p.stderr or p.stdout).strip()[:200]}"


class PostgresHeld(PrintedHeld):
    """psql."""

    engine = "postgres"

    def printed(self, url: str) -> Proc:
        """Length and md5 by the server."""
        return cdc._psql(url, "-Atc", f"SELECT id || ' ' || octet_length(payload) || ' ' || md5(payload) FROM {TABLE} ORDER BY id")


class MysqlHeld(PrintedHeld):
    """The mysql client."""

    engine = "mysql"

    def printed(self, url: str) -> Proc:
        """Length and md5 by the server."""
        return cdc._mysql(url, f"SELECT CONCAT(id, ' ', LENGTH(payload), ' ', MD5(payload)) FROM {TABLE} ORDER BY id;")


class MssqlHeld(PrintedHeld):
    """sqlcmd."""

    engine = "mssql"

    def printed(self, url: str) -> Proc:
        """Length and md5 by the server."""
        return cdc._sqlcmd(url, q=("SET NOCOUNT ON; SELECT CONCAT(id, ' ', DATALENGTH(payload), ' ', "
                                   f"LOWER(CONVERT(VARCHAR(32), HASHBYTES('MD5', payload), 2))) FROM dbo.{TABLE} ORDER BY id"))


class OracleHeld(Held):
    """python-oracledb."""

    engine = "oracle"

    def rows(self, url: str) -> Rows | str:
        """The length by the server, the md5 of the BLOBs by the host (the stand's user holds no DBMS_CRYPTO)."""
        from .value_diff import oracle_available, oracle_rows

        if not oracle_available():
            return "python-oracledb is not installed"
        out: Rows = {}
        for lo in range(1, ROWS + 1, 20):
            for r in oracle_rows(url, f"SELECT id, DBMS_LOB.GETLENGTH(payload) AS len, payload FROM {TABLE} WHERE id BETWEEN {lo} AND {lo + 19}"):
                blob = bytes(r["PAYLOAD"])
                out[int(r["ID"])] = (int(r["LEN"]), hashlib.md5(blob).hexdigest()) if len(blob) == int(r["LEN"]) else (-1, "")
        return out


class MongoHeld(Held):
    """pymongo."""

    engine = "mongo"
    delivered = ("_id", "json_extract_string(document, '$.payload')")

    def rows(self, url: str) -> Rows | str:
        """The byte length by the server (`$strLenBytes`), the md5 by the host."""
        from pymongo import MongoClient

        with MongoClient(url, serverSelectionTimeoutMS=20000) as client:
            coll = client.get_default_database()[TABLE]
            sizes = {d["_id"]: d["n"] for d in coll.aggregate([{"$project": {"n": {"$strLenBytes": "$payload"}}}])}
            return {int(d["_id"]): (int(sizes[d["_id"]]), hashlib.md5(d["payload"].encode()).hexdigest())
                    for d in coll.find({}, {"payload": 1})}


def server_rows(engine: str, url: str) -> Rows | str:
    """The table as the server holds it, read by the engine's own client; the reason when it could not be read."""
    return Held.of(engine).rows(url)


def config(engine: str, leg: Leg, out: Path) -> str:
    """The run's config: `wide_rows` in full mode to Parquet under `out`, with the leg's `source.tuning` line, if it has one."""
    tuning = f"  tuning:\n    {leg.tuning}\n" if leg.tuning else ""
    return (f"source:\n  type: {engine}\n  url_env: RIVET_MEMORY_URL{Engine.of(engine).tls_yaml}\n"
            f"{tuning}"
            f"exports:\n  - name: {TABLE}\n    table: {TABLE}\n    mode: full\n    format: parquet\n"
            f"    destination: {{type: local, path: {out}/}}\n")


def delivery_sql(engine: str) -> str:
    """The DuckDB select of `(id, byte length, md5)` over the delivered relation `{parts}`, in the engine's column shape."""
    key, body = Held.of(engine).delivered
    return f"SELECT CAST({key} AS BIGINT), octet_length(CAST({body} AS BLOB)), md5({body}) FROM {{parts}}"


def delivered(engine: str, out: Path) -> Rows | str:
    """The rows of the parts the run's manifests declare, read by DuckDB; the reason when it read none."""
    from .upgrade import _declared

    got = _declared(out, delivery_sql(engine))
    return {int(i): (int(n), str(h)) for i, n, h in got} if got else "no declared part"


def message(engine: str, leg: str, what: str) -> str:
    """The whole line of a finding: stable across runs, so the ledger of accepted reds can hold it; the numbers go in the detail."""
    return f"{SCEN}[{engine}/{leg}]: {what}"


def grade(engine: str, peak: int | None) -> list[str]:
    """What the peak RSS (bytes) breaks of the engine's bound: no measurement, or a peak over it."""
    return over_ceiling({TABLE: peak}, bound_mib(engine))


def _leg(led: Ledger, engine: str, url: str, leg: Leg, want: Rows) -> None:
    """One run of one leg: the delivery compared with the source, the peak graded against the engine's bound."""
    from .perf import _timed

    root = Path(tempfile.mkdtemp(prefix="rivet-oracle-wide-"))
    try:
        (root / "c.yaml").write_text(config(engine, leg, root / "output"))
        s = _timed(rivet_bin(), root, {"RIVET_MEMORY_URL": url, **_ENV}, "run", "-c", "c.yaml")
        got = delivered(engine, root / "output") if s.ok else s.why
        shown = f"peak {s.rss // MIB} MiB with {leg.tuning or 'no tuning'} ({batch_rows()} rows a batch), bound {bound_mib(engine)} MiB"
        if not s.ok:
            led.failed(engine, "-", SCEN, leg.name, message(engine, leg.name, "the run failed"), s.why)
        elif isinstance(got, str) or (why := rows_differ(want, got)):
            led.failed(engine, "-", SCEN, leg.name, message(engine, leg.name, "the delivered rows differ from the source"),
                       got if isinstance(got, str) else why)
        elif grade(engine, s.rss):
            led.failed(engine, "-", SCEN, leg.name, message(engine, leg.name, OVER), shown)
        else:
            led.passed(engine, "-", SCEN, leg.name, message(engine, leg.name, f"{shown}, {ROWS} rows equal the source"), shown)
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
    for leg in LEGS:
        _leg(led, engine, url, leg, want)


def verify_memory_within_budget(led: Ledger, engines: tuple[str, ...] = ENGINES) -> None:
    """`wide_rows` on every engine: delivered whole, its peak RSS within the documented bound with no tuning and with a BUDGET_MB budget."""
    led.phase(f"Memory within budget (1 MiB rows, no tuning and a {BUDGET_MB} MB budget, peak RSS per engine)")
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
    assert row_bytes() == 1 << 20 and batch_rows() == 1, (row_bytes(), batch_rows())
    for engine in ENGINES:
        bound = bound_mib(engine)
        assert bound == RSS_CEILING_MIB[engine]["batch"] + COPIES, f"{engine}: the bound adds the rows a batch holds to the ceiling"
        assert not grade(engine, bound * MIB), f"{engine}: a peak at its bound holds"
        assert grade(engine, bound * MIB + 1) and grade(engine, 1 << 40), f"{engine}: a peak over its bound fails"
        assert grade(engine, None) and grade(engine, 0), f"{engine}: a run that gave no measurement fails"
        plain, budget = (config(engine, leg, Path("/o")) for leg in LEGS)
        assert f"type: {engine}" in plain and "tuning:" not in plain
        assert budget.count("tuning:") == 1 and f"    batch_size_memory_mb: {BUDGET_MB}\n" in budget
    assert BUDGET_MB > default_budget(), "the budget is past rivet's own default, so a batch held up to it is seen"
    assert message("mysql", "budget", "x") == "memory_within_budget[mysql/budget]: x"
    assert delivery_sql("postgres") == "SELECT CAST(id AS BIGINT), octet_length(CAST(payload AS BLOB)), md5(payload) FROM {parts}"
    assert delivery_sql("mongo").count("document") == 2 and "_id" in delivery_sql("mongo")
    print(f"memory_within_budget self-test: ok ({ROWS} rows of {row_bytes()} bytes, budget {BUDGET_MB} MB)")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        raise SystemExit(0)
    _led = Ledger()
    verify_memory_within_budget(_led, tuple(sys.argv[1:]) or ENGINES)
    raise SystemExit(_led.report())
