"""`memory_within_budget`: a run over rows of 1 MiB stays inside the memory a budget names, on every engine.

The canonical seed holds `wide_rows` (200 rows of 1 MiB each, in the engine's large text or binary type). The
cell reads the table back through the server's own client (a per-row length and md5) and refuses a stand that
holds anything else, runs the built binary from a config that sets `source.tuning.batch_size_memory_mb: BUDGET_MB`
(`max_batch_memory_mb` for MongoDB, the only budget key it honors)
under `/usr/bin/time`, and compares the peak resident set with the engine's batch ceiling of
`guarantees.RSS_CEILING_MIB`. The delivered parts are read back by DuckDB, never by rivet's own counters.

One stage alone: `python -m dev.release_oracle.memory_within_budget`; `--self-test` grades the graders.
"""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import sys
import tempfile
from functools import lru_cache
from pathlib import Path

from .core import Ledger, SkipCause, rivet_bin, run_lanes
from .guarantees import _ENV, ENGINES, MIB, RSS_CEILING_MIB, over_ceiling

__all__ = ["verify_memory_within_budget"]

SCEN = "memory_within_budget"
TABLE = "wide_rows"
ROWS = 200
BLOCK_TAIL = "abcdefghijklmnopqrstuvwx"
REPEATS = 32768
BUDGET_MB = 32
OVER = "peak RSS above the engine's batch ceiling"
BUDGET_KEY = {"mongo": "max_batch_memory_mb"}
COLUMNS = {"mongo": ("_id", "json_extract_string(document, '$.payload')")}
_ROW = re.compile(r"^(\d+) (\d+) ([0-9a-f]{32})$")
Rows = dict[int, tuple[int, str]]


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


def config(engine: str, out: Path) -> str:
    """The run's config: `wide_rows` in full mode to Parquet under `out`, with `source.tuning.<budget key>: BUDGET_MB`, the key the engine honors (`BUDGET_KEY`)."""
    tls = "\n  tls: {accept_invalid_certs: true}" if engine == "mssql" else ""
    return (f"source:\n  type: {engine}\n  url_env: RIVET_MEMORY_URL{tls}\n"
            f"  tuning:\n    {BUDGET_KEY.get(engine, 'batch_size_memory_mb')}: {BUDGET_MB}\n"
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


def message(engine: str, what: str) -> str:
    """The whole line of a finding: stable across runs, so the ledger of accepted reds can hold it; the numbers go in the detail."""
    return f"{SCEN}[{engine}]: {what}"


def grade(engine: str, peak: int | None) -> list[str]:
    """What the peak RSS (bytes) breaks of the engine's batch ceiling: no measurement, or a peak over it."""
    return over_ceiling({TABLE: peak}, RSS_CEILING_MIB["batch"][engine])


def _cell(led: Ledger, engine: str) -> None:
    """One engine: the seed read back, the run measured, the delivery compared with the source, the peak graded."""
    from .perf import _timed

    var = f"RIVET_ORACLE_{engine.upper()}_URL"
    if not os.environ.get(var):
        led.skipped(engine, "-", SCEN, TABLE, message(engine, f"no {var}"), "no url", cause=SkipCause.ENV)
        return
    url, want = os.environ[var], expected()
    held = server_rows(engine, url)
    if isinstance(held, str) or (why := rows_differ(want, held)):
        led.failed(engine, "-", SCEN, TABLE, message(engine, f"the stand does not hold the seed's {TABLE}"),
                   held if isinstance(held, str) else why)
        return
    root = Path(tempfile.mkdtemp(prefix="rivet-oracle-wide-"))
    try:
        (root / "c.yaml").write_text(config(engine, root / "output"))
        s = _timed(rivet_bin(), root, {"RIVET_MEMORY_URL": url, **_ENV}, "run", "-c", "c.yaml")
        got = delivered(engine, root / "output") if s.ok else s.why
        shown = f"peak {s.rss // MIB} MiB at a {BUDGET_MB} MB budget, ceiling {RSS_CEILING_MIB['batch'][engine]} MiB"
        if not s.ok:
            led.failed(engine, "-", SCEN, TABLE, message(engine, "the run failed"), s.why)
        elif isinstance(got, str) or (why := rows_differ(want, got)):
            led.failed(engine, "-", SCEN, TABLE, message(engine, "the delivered rows differ from the source"),
                       got if isinstance(got, str) else why)
        elif grade(engine, s.rss):
            led.failed(engine, "-", SCEN, TABLE, message(engine, OVER), shown)
        else:
            led.passed(engine, "-", SCEN, TABLE, message(engine, f"{shown}, {ROWS} rows equal the source"), shown)
    finally:
        shutil.rmtree(root, ignore_errors=True)


def verify_memory_within_budget(led: Ledger, engines: tuple[str, ...] = ENGINES) -> None:
    """`wide_rows` on every engine: delivered whole, and under the engine's batch ceiling at a BUDGET_MB budget."""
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
    for engine in ENGINES:
        ceiling = RSS_CEILING_MIB["batch"][engine]
        assert not grade(engine, ceiling * MIB), f"{engine}: a peak at its ceiling holds"
        assert grade(engine, ceiling * MIB + 1) and grade(engine, 1 << 30), f"{engine}: a peak over its ceiling fails"
        assert grade(engine, None) and grade(engine, 0), f"{engine}: a run that gave no measurement fails"
        key = BUDGET_KEY.get(engine, "batch_size_memory_mb")
        assert f"    {key}: {BUDGET_MB}\n" in config(engine, Path("/o")) and f"type: {engine}" in config(engine, Path("/o"))
    _delivery_reads_every_shape(want)
    assert message("mysql", "x") == "memory_within_budget[mysql]: x"
    print(f"memory_within_budget self-test: ok ({ROWS} rows of {1 << 20} bytes, budget {BUDGET_MB} MB)")


def _delivery_reads_every_shape(want: Rows) -> None:
    """`delivery_sql` reads the id, byte length and md5 of a text column, a binary column and a Mongo JSON document alike."""
    import duckdb

    i = 3
    text = payload(i).decode()
    shapes = {"postgres": "SELECT 3::BIGINT AS id, $1::VARCHAR AS payload", "oracle": "SELECT 3::DECIMAL(10,0) AS id, $1::BLOB AS payload",
              "mongo": "SELECT '3' AS _id, json_object('_id', 3, 'payload', $1::VARCHAR)::JSON AS document"}
    for engine, sql in shapes.items():
        with duckdb.connect() as con:
            con.execute(f"CREATE TABLE t AS {sql}", [text])
            got = {int(a): (int(b), str(c)) for a, b, c in con.execute(delivery_sql(engine).format(parts="t")).fetchall()}
        assert got == {i: want[i]}, f"{engine}: the delivered shape reads back as {got}"


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        raise SystemExit(0)
    _led = Ledger()
    verify_memory_within_budget(_led, tuple(sys.argv[1:]) or ENGINES)
    raise SystemExit(_led.report())
