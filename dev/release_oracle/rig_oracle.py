"""The live suite's default oracle: one DuckDB session grades one run's declared output.

Every `rivet run|load|compact --config`, `rivet apply <config.yaml | plan.json>` and reaped
`Rig::spawn_args_env` child a live test starts through the `Rig` or a shared `run_rivet*`
helper reaches it; a hand-built spawn of the binary is not graded (counted by
tests/offline/rig_oracle_ratchet.rs). An exception in here fails the test as an oracle
error, never a SKIP.

tests/common/verify.rs only gathers facts from the config file — engine, source URL, table
or query, the export's own filter, the manifests the run wrote, the state DB — and hands
them here as JSON on stdin; a cloud destination (MinIO, fake-gcs or real GCS, Azurite) is
pulled whole through the store's own API first, a multi-table capture is graded one table
per sub-prefix, and destination placeholders are resolved independently. Parts are read as
parquet (never a hive path's value in place of the file's column) or CSV (as text). This module owns every check: it ATTACHes the source and
rivet's state DB READ_ONLY through `duck.Oracle`, reads only the parts the Success
manifests declare, and grades per column

  * TYPE: the delivered type is not narrower than the source's catalog type (the type
    ledger's delivery is required where a ledger row exists; a known_defect row may
    deliver only its declared `today_delivery`; a `columns:` override its declared type),
  * VALUES: every row, as a multiset, through `value_diff.canon` (full precision; a text
    column with no ledger canon is compared as its exact text),
  * COUNT(*), COUNT(col) and COUNT(DISTINCT col), source vs delivered,
  * rivet's counters for THIS run: manifest `row_count`, `export_metrics.total_rows`
    (success rows), `file_log.row_count` of the declared parts vs the rows they hold.

Per mode (values and counts): a snapshot run (full, chunked, keyset) is its own new
Success manifests against the whole source (no new manifest over a non-empty source is a
failure; a `--resume` run is graded the same way, against the source as it is now, and one
that skipped a finished export by the newest delivery standing in its destination; a
`time_window` run owes the source rows since the UTC midnight its window opens); a
delta run (incremental, keyset-incremental, Mongo resume) is every Success manifest in the
destination, latest version per key, against every source row past the cursor where this
stream's previous graded run ended (the oracle's own record; rivet's `cursor_low` and
`cursor_high` never bound it); a CDC run is the latest after-image per key (by `__pos`,
`__seq`; snapshot leg first, deletes removed) against the source's current rows: all of
them when a snapshot leg exists or `initial: snapshot` is declared, else every row changed
between source images the oracle took before the stream's previous successful run and
before this one, plus the keys the stream touched. A stream's first successful run is graded
from its ANCHOR (recorded before a run while the stream's slot or checkpoint did not exist
yet: that run's own image, all of SQL Server's capture instance; a PostgreSQL slot found
existing adds the keys its pending changes name); a stream anchored before any run the
oracle saw is `partial`, never a plain pass; a keyless CDC relation is a SKIP. MongoDB is
read through pymongo: `_id` and the whole `document`, both sides in canonical extended JSON (an
int64 counts as its integer: a relaxed `document` cannot tell it from an int32). Oracle is read through python-oracledb (DuckDB has
no scanner), so its TYPE check sees text and grades a NUMBER from its catalog type. The CDC
checkpoint of PostgreSQL, MySQL and SQL Server is graded against the server's own position by
`cdc_position` (not behind this run's events, not ahead of the server, the engine's own
acknowledgement); Oracle's and Mongo's is not.
"""

from __future__ import annotations

from contextlib import ExitStack
import abc
import contextlib
import dataclasses
import datetime as dt
import functools
import itertools
import json
import os
import re
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable

from ..pytools import registry
from ..pytools.engines import on_a_server
from ..pytools.per_engine import PerEngine
from ..pytools.warehouses import PerWarehouse
from . import type_edges
from . import type_legs
from . import cdc_position
from .cdc_position import position_findings
from .engines import SOURCES, SQL_SOURCES

META = ("__op", "__pos", "__seq")

INT_BITS = {
    "TINYINT": (8, True), "SMALLINT": (16, True), "INTEGER": (32, True), "BIGINT": (64, True),
    "HUGEINT": (128, True), "UTINYINT": (8, False), "USMALLINT": (16, False),
    "UINTEGER": (32, False), "UBIGINT": (64, False), "UHUGEINT": (128, False),
}
INT_DIGITS = {8: 3, 16: 5, 32: 10, 64: 20, 128: 39}
#: (native source type, delivered DuckDB type) -> dated reason: a pair the scanner's reading would misgrade, or a documented landing no parity ledger row can carry.
NATIVE_FITS = {
    ("YEAR", "SMALLINT"): "2026-11-11: MySQL YEAR is 1901..2155, the scanner reads it wider",
    ("BINARY_FLOAT", "FLOAT"): "2026-11-11: the Oracle BINARY_FLOAT ledger row delivers Float32, which DuckDB reads as FLOAT",
    ("VECTOR", "VARCHAR"): "2026-11-11: an Oracle VECTOR is serialised to text on the server (docs/reference/oracle.md); no CDC parity row builds one",
}
#: The ledger's `render.canon` names this module grades; any other fails loudly.
CANONS = ("number", "timestamp", "float32", "float64", "interval", "round_micros", "tagged_number")
#: The prefix a `tagged_number` server render puts before the text of a value whose base type is a number.
NUMBER_TAG = "\x1f"
#: Oracle catalog types whose python-oracledb value is a number (read as exact text, compared by value).
ORACLE_NUMERIC = ("NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE")
TS_RANK = {
    "DATE": 0, "TIMESTAMP_S": 1, "TIMESTAMP_MS": 2, "TIMESTAMP": 3,
    "TIMESTAMP WITH TIME ZONE": 3, "TIMESTAMP_NS": 4,
}


def _decimal(t: str) -> tuple[int, int] | None:
    """(precision, scale) of a DuckDB `DECIMAL(p,s)`, else `None`."""
    if not (t.startswith("DECIMAL(") and t.endswith(")")):
        return None
    p, s = t[8:-1].split(",")
    return int(p), int(s)


def type_loss(src: str, dst: str) -> str | None:
    """Why delivering a DuckDB-typed source column as `dst` narrows it, or `None` when the mapping is faithful (text keeps every digit)."""
    if src == dst or dst == "VARCHAR":
        return None
    if src == "VARCHAR":
        return None if dst == "JSON" else "text delivered as a non-text type"
    if src == "TIMESTAMP WITH TIME ZONE" and dst in TS_RANK:
        return "a zoned timestamp delivered naive"
    if src in INT_BITS:
        bits, signed = INT_BITS[src]
        if dst in INT_BITS:
            b2, s2 = INT_BITS[dst]
            fits = b2 >= bits if signed == s2 else (s2 and b2 > bits)
            return None if fits else "a narrower integer"
        d = _decimal(dst)
        if d:
            return None if d[0] - d[1] >= INT_DIGITS[bits] else "too few integer digits"
        if (dst == "DOUBLE" and bits <= 32) or (dst == "FLOAT" and bits <= 16):
            return None
        return "an integer delivered in a type that cannot hold every value"
    d = _decimal(src)
    if d:
        p, s = d
        d2 = _decimal(dst)
        if d2:
            return None if d2[1] >= s and d2[0] - d2[1] >= p - s else "fewer digits"
        if dst in INT_BITS:
            return None if s == 0 and p < INT_DIGITS[INT_BITS[dst][0]] else "fractional or too-wide digits"
        if (dst == "DOUBLE" and p <= 15) or (dst == "FLOAT" and p <= 6):
            return None
        return "a decimal delivered in a type that cannot hold every value"
    if src == "FLOAT":
        return None if dst == "DOUBLE" else "a float delivered as a non-float"
    if src == "DOUBLE":
        return "a double delivered as a narrower type"
    if src in TS_RANK:
        if dst not in TS_RANK:
            return "a temporal delivered as a non-temporal"
        return None if TS_RANK[dst] >= TS_RANK[src] else "coarser temporal precision"
    if src.startswith("TIME"):
        return None if dst.startswith("TIME") else "a time of day delivered as a non-time"
    return None


def type_family(t: str) -> str:
    """The kind of value a DuckDB type holds: exact numbers, floats, text, wall-clock or instant timestamps, dates, times; any other type is its own family."""
    if t in INT_BITS or _decimal(t):
        return "exact number"
    if t in ("FLOAT", "DOUBLE"):
        return "float"
    if t in ("VARCHAR", "JSON"):
        return "text"
    if t == "TIMESTAMP WITH TIME ZONE":
        return "instant"
    if t in TS_RANK:
        return "date" if t == "DATE" else "wall-clock timestamp"
    return "time" if t.startswith("TIME") else t


def unpinned_loss(src: str, dst: str) -> str | None:
    """Why a column no ledger row pins may not land as `dst`: it narrows (`type_loss`) or changes kind (a decimal as a double, a boolean as an integer, anything as text); a decimal past DuckDB's 38 digits and an instant delivered as a nanosecond part are only ever read as exact text (Decimal256, zoned Timestamp(ns); docs/reference/config.md)."""
    if (why := type_loss(src, dst)) is not None or src == dst:
        return why
    if dst == "VARCHAR" and (d := _decimal(src)) and d[0] > 38:
        return None
    if (src, dst) == ("TIMESTAMP WITH TIME ZONE", "VARCHAR"):
        return None
    fs, fd = type_family(src), type_family(dst)
    return None if fs == fd else f"a {fs} delivered as a {fd}, and no ledger row pins the column"


#: A declared source type that is text in the source itself (not text only because the oracle projected it).
TEXT_NATIVE = re.compile(r"^(N?VARCHAR2?|N?CHAR|N?TEXT|CITEXT|N?CLOB|(TINY|MEDIUM|LONG)TEXT|STRING|NAME|BPCHAR)\b")


def catalog_duck(native: str | None) -> str | None:
    """The DuckDB type a numeric the oracle reads as text declares in its catalog (`None` for any other): `DECIMAL(p,s)`, unbounded as a 1000-digit sentinel."""
    m = re.fullmatch(r"(?:NUMERIC|DECIMAL|NUMBER)(?:\((\d+)(?:,(-?\d+))?\))?(?: UNSIGNED)?", native or "")
    if not m:
        return {"BINARY_DOUBLE": "DOUBLE", "BINARY_FLOAT": "FLOAT"}.get(native or "")
    if m.group(1) is None:
        return "DECIMAL(1000,500)"
    return f"DECIMAL({m.group(1)},{max(int(m.group(2) or 0), 0)})"


def override_duck(declared: str) -> str | None:
    """The DuckDB type a parquet column of a `columns:` override type (crates/rivet-core/src/types/override_type.rs) reads as; `None` when the oracle has no exact mapping."""
    t = " ".join(declared.lower().split())
    m = re.fullmatch(r"(?:decimal|numeric)\((\d+), ?(\d+)\)", t)
    if m:
        p, sc = int(m.group(1)), int(m.group(2))
        return f"DECIMAL({p},{sc})" if p <= 38 else "VARCHAR"
    for names, duck in (
        (("bool", "boolean"), "BOOLEAN"), (("int2", "smallint", "int16"), "SMALLINT"),
        (("int4", "int", "integer", "int32"), "INTEGER"), (("int8", "bigint", "int64"), "BIGINT"),
        (("float4", "real", "float32"), "FLOAT"), (("float8", "double", "double precision", "float64"), "DOUBLE"),
        (("text", "varchar", "string", "char", "bpchar", "name"), "VARCHAR"),
        (("binary", "bytea", "blob", "varbinary"), "BLOB"), (("date",), "DATE"), (("json", "jsonb"), "JSON"),
        (("uuid",), "UUID"), (("timestamp", "timestamp without time zone"), "TIMESTAMP"), (("timestamp_ns",), "TIMESTAMP_NS"),
        (("timestamp_tz", "timestamptz", "timestamp with time zone", "timestamp_utc"), "TIMESTAMP WITH TIME ZONE"),
        (("timestamp_tz_ns", "timestamptz_ns"), "VARCHAR"),
    ):
        if t in names:
            return duck
    return None


def norm_native(t: str | bytes) -> str:
    """A declared source type in the ledger's spelling: upper case, single spaces, PostgreSQL's long names and MySQL's `geomcollection` spelled as the ledger does (MySQL's catalog answers bytes)."""
    t = t.decode() if isinstance(t, bytes) else t
    t = " ".join(t.upper().split()).replace(", ", ",")
    t = re.sub(r"^TIMESTAMP(\(\d+\))? WITHOUT TIME ZONE", r"TIMESTAMP\1", t)
    t = re.sub(r"^TIMESTAMP(\(\d+\))? WITH TIME ZONE", r"TIMESTAMPTZ\1", t)
    t = re.sub(r"^TIME(\(\d+\))? WITHOUT TIME ZONE", r"TIME\1", t)
    t = re.sub(r"^TIME(\(\d+\))? WITH TIME ZONE", r"TIMETZ\1", t)
    t = re.sub(r"^(DATETIME2|DATETIMEOFFSET|TIME)\(7\)$", r"\1", t)
    t = re.sub(r"^CHARACTER VARYING", "VARCHAR", t)
    t = re.sub(r"^GEOMCOLLECTION$", "GEOMETRYCOLLECTION", t)
    return re.sub(r"^CHARACTER\b", "CHAR", t)


def arrow_to_duck(delivery: str, text_forms: set[str]) -> str | None:
    """The DuckDB type a parquet column of the ledger's `delivery` reads as; `None` when the ledger names no Arrow type DuckDB maps one way."""
    if delivery == "arrow.json":
        return "JSON"
    if delivery in text_forms:
        return "VARCHAR"
    fixed = {
        "Int8": "TINYINT", "Int16": "SMALLINT", "Int32": "INTEGER", "Int64": "BIGINT",
        "UInt8": "UTINYINT", "UInt16": "USMALLINT", "UInt32": "UINTEGER", "UInt64": "UBIGINT",
        "Float32": "FLOAT", "Float64": "DOUBLE", "Boolean": "BOOLEAN", "Utf8": "VARCHAR",
        "LargeUtf8": "VARCHAR", "Binary": "BLOB", "LargeBinary": "BLOB", "Date32": "DATE",
        "Time64(µs)": "TIME", "Time64(ns)": "VARCHAR", "Timestamp(µs)": "TIMESTAMP", "Timestamp(ns)": "TIMESTAMP_NS",
        "Timestamp(ms)": "TIMESTAMP_MS", "Timestamp(s)": "TIMESTAMP_S", "arrow.uuid": "UUID",
    }
    if delivery in fixed:
        return fixed[delivery]
    if re.fullmatch(r'Timestamp\(ns, ".+"\)', delivery):
        return "VARCHAR"
    if re.fullmatch(r'Timestamp\((s|ms|µs), ".+"\)', delivery):
        return "TIMESTAMP WITH TIME ZONE"
    m = re.fullmatch(r"Decimal128\((\d+), (\d+)\)", delivery)
    if m:
        return f"DECIMAL({m.group(1)},{m.group(2)})"
    m = re.fullmatch(r"List\((.+)\)", delivery)
    inner = arrow_to_duck(m.group(1), text_forms) if m else None
    return f"{inner}[]" if inner else None


@functools.cache
def _ledger_doc() -> dict:
    """The parsed type ledger (`docs/type-capability-matrix.yaml`)."""
    from .core import ROOT, read_yaml

    return read_yaml(ROOT / "docs" / "type-capability-matrix.yaml")


def server_text(engine: str) -> str | None:
    """The engine's own server-side text of `{c}` as its ledger `renders.server_text` spells it, none where the ledger declares none."""
    return (((_ledger_doc().get("engines") or {}).get(engine) or {}).get("renders") or {}).get("server_text", {}).get("server")


def pg_text() -> str:
    """PostgreSQL's own output-function text of `{c}` as the ledger's `server_text` render spells it (`::text` would add an inet's netmask)."""
    return _ledger_doc()["engines"]["postgres"]["renders"]["server_text"]["server"]


def ledger(engine: str, mode: str) -> tuple[dict, set[str]]:
    """The type ledger's rows for `engine` x `mode` keyed by normalized native type, and its TEXT form names; the change stream's rows are those whose `cdc:` verdict is `exact`."""
    doc = _ledger_doc()
    forms = set(doc.get("forms") or {})
    eng = (doc.get("engines") or {}).get(engine) or {}
    rows, by_delivery = [r for r in eng.get("rows") or [] if not isinstance(r, dict) or r.get("delivery")], eng.get("renders") or {}
    if mode == "cdc":
        rows = [r for r in rows if not isinstance(r, dict) or type_edges.row_cdc(r).kind == type_edges.EXACT]
    ch_keys = {"type": "clickhouse", "today": "today_clickhouse", "defect": "clickhouse_defect", "defect_samples": "clickhouse_defect_samples"}
    rows = [{**r, "render": {**by_delivery.get(r.get("delivery"), {}), **(r.get("render") or {})},
             **{ch_keys[k]: v for k, v in type_legs.leg(engine, r, "clickhouse").items()}} if isinstance(r, dict) else r for r in rows]
    out = {norm_native(r["native_type"]): r for r in rows if isinstance(r, dict) and r.get("native_type")}
    out.update({re.sub(r" (NOT )?NULL$", "", k): r for k, r in list(out.items()) if re.search(r" (NOT )?NULL$", k)})
    for n, r in out.items():
        for render in (r.get("render") or {}, r.get("today_render") or {}):
            if render.get("canon") not in (None, *CANONS):
                raise ValueError(f"type ledger {engine}/{mode} {n}: unknown render.canon {render['canon']!r}")
    return out, forms


def pos_order(engine: str) -> str:
    """A text expression over `__pos` whose lexical order is the engine's change order."""
    return registry.spelled("position_key").get(engine, "__pos")


def _qi(c: str) -> str:
    """A quoted identifier."""
    return '"' + c.replace('"', '""') + '"'


def _lit(s: str) -> str:
    """A single-quoted SQL literal."""
    return "'" + s.replace("'", "''") + "'"


def _plist(files: list[str]) -> str:
    """A DuckDB list literal of file paths."""
    return "[" + ", ".join(_lit(f) for f in files) + "]"


def _load(root: str, name: str) -> dict:
    """One manifest, parsed."""
    with open(os.path.join(root, name)) as f:
        return json.load(f)


def declared_parts(root: str, manifests: list[str]) -> list[str]:
    """Paths of the committed parts the named Success manifests under `root` declare."""
    from .scenarios import success_part_names

    out = set()
    for name in manifests:
        base = os.path.dirname(os.path.join(root, name))
        for part in success_part_names(_load(root, name)):
            p = part if os.path.isabs(part) else os.path.join(base, part)
            if os.path.isfile(p):
                out.add(p)
    return sorted(out)


def pairs(spec: dict) -> dict:
    """`(key, value)` integer pairs, sorted, over the parts the Success manifests under `dir` declare: every manifest copy, or the newest run's alone (`latest`); a value `column.field` is a field of a JSON column."""
    import duckdb
    import glob

    root = spec["dir"]
    names = [os.path.basename(m) for m in sorted(glob.glob(os.path.join(root, "manifest-*.json")))]
    if not names and os.path.isfile(os.path.join(root, "manifest.json")):
        names = ["manifest.json"]
    if spec.get("latest") and names:
        names = in_run_order(root, names)[-1:]
    files = declared_parts(root, names)
    if not files:
        return {"pairs": []}
    column, _, field = spec["value"].partition(".")
    value = f"json_extract_string({_qi(column)}, '$.{field}')" if field else _qi(column)
    sql = (
        f"SELECT CAST({_qi(spec['key'])} AS BIGINT), CAST({value} AS BIGINT) "
        f"FROM read_parquet({_plist(files)}) ORDER BY 1, 2"
    )
    with duckdb.connect() as con:
        return {"pairs": [[int(a), int(b)] for a, b in con.execute(sql).fetchall()]}


def table_pairs(spec: dict) -> dict:
    """`(key, value)` integer pairs, sorted, of the Iceberg table at `dir`, its deletion vectors applied; `s3` signs in to the store of an `s3://` one."""
    import duckdb

    sql = (
        f"SELECT CAST({_qi(spec['key'])} AS BIGINT), CAST({_qi(spec['value'])} AS BIGINT) "
        "FROM iceberg_scan(?) ORDER BY 1, 2"
    )
    with duckdb.connect() as con:
        con.execute("INSTALL iceberg; LOAD iceberg")
        if s3 := spec.get("s3"):
            con.execute("INSTALL httpfs; LOAD httpfs")
            con.execute(
                f"CREATE SECRET (TYPE s3, KEY_ID {_lit(s3['key_id'])}, SECRET {_lit(s3['secret'])}, "
                f"ENDPOINT {_lit(s3['endpoint'])}, USE_SSL false, URL_STYLE 'path')"
            )
        return {"pairs": [[int(a), int(b)] for a, b in con.execute(sql, [spec["dir"]]).fetchall()]}


def table_texts(spec: dict) -> dict:
    """`(key, text)` of every row of the Iceberg table at `dir`, sorted by key; a NULL stays one."""
    import duckdb

    sql = f"SELECT CAST({_qi(spec['key'])} AS BIGINT), {_qi(spec['value'])} FROM iceberg_scan(?) ORDER BY 1"
    with duckdb.connect() as con:
        con.execute("INSTALL iceberg; LOAD iceberg")
        rows = con.execute(sql, [spec["dir"]]).fetchall()
    assert all(text is None or isinstance(text, str) for _, text in rows), f"not text: {rows[:3]}"
    return {"texts": [[int(key), text] for key, text in rows]}


def table_types(spec: dict) -> dict:
    """The column types of the Iceberg table at `dir`, and how many rows it and the Parquet files at `dir` do not share."""
    import duckdb

    table, files = "iceberg_scan($dir)", "read_parquet($dir || '/*.parquet')"
    both = "SELECT count(*) FROM ((FROM {}) EXCEPT ALL (FROM {}))"
    with duckdb.connect() as con:
        con.execute("INSTALL iceberg; LOAD iceberg")
        at = {"dir": spec["dir"]}
        types = con.execute(f"DESCRIBE FROM {table}", at).fetchall()
        apart = [con.execute(both.format(a, b), at).fetchone()[0] for a, b in ((table, files), (files, table))]
    return {"types": {name: kind for name, kind, *_ in types}, "apart": sum(apart)}


def in_run_order(root: str, manifests: list[str]) -> list[str]:
    """The named manifests ordered by when their run finished."""
    return sorted(manifests, key=lambda n: (str(_load(root, n).get("finished_at") or ""), n))


def superseded(others: list[dict], snap_dir: str, snapshots: list[str]) -> list[dict]:
    """The stream's other destinations without what finished before the newest snapshot `snap_dir` holds: that snapshot delivers the whole table again."""
    since = max((str(_load(snap_dir, n).get("finished_at") or "") for n in snapshots), default="")

    def later(root: str, manifests: list[str]) -> list[str]:
        return [n for n in manifests if str(_load(root, n).get("finished_at") or "") >= since]

    return [{**d, "manifests": later(d["dir"], d["manifests"]), "snapshot_manifests": later(d["snapshot_dir"], d["snapshot_manifests"])} for d in others]


def manifest_facts(root: str, manifests: list[str]) -> tuple[list[str], int]:
    """(run ids, summed `row_count`) of the named Success manifests under `root`."""
    ids, rows = [], 0
    for name in manifests:
        doc = _load(root, name)
        if doc.get("run_id"):
            ids.append(doc["run_id"])
        rows += int(doc.get("row_count") or 0)
    return ids, rows


def _render(row: dict) -> dict:
    """The render that grades what rivet delivers today: `today_render` beside a known_defect, else `render`."""
    return (row.get("today_render") if row.get("known_defect") else None) or row.get("render") or {}


def _pg_projection(table: str, native: dict, renders: dict, enum_arrays: frozenset = frozenset()) -> str:
    """A server-side SELECT rendering each column the ledger renders server-side, and every numeric, with PostgreSQL's own text (the scanner reads a wide one as DOUBLE, and a NaN has no DECIMAL); an array of a user enum is cast to text[] (the scanner returns its literal)."""
    cols = []
    for name, nat in native.items():
        q = _qi(name)
        expr = renders.get(nat) or (pg_text() if nat == "NUMERIC[]" or re.fullmatch(r"NUMERIC(\(.*\))?", nat) else "{c}::text[]" if name in enum_arrays else "{c}")
        cols.append(f"{expr.replace('{c}', q)} AS {q}")
    return f"postgres_query('pg', {_lit('SELECT ' + ', '.join(cols) + ' FROM ' + table)})"


def oracle_ds_iso(td: "dt.timedelta") -> str:
    """An INTERVAL DAY TO SECOND (python-oracledb's timedelta) as ISO text with Oracle's own day field, every part carrying the sign."""
    import decimal

    total = td // dt.timedelta(microseconds=1)
    days, rest = divmod(abs(total), 86_400_000_000)
    sign = "-" if total < 0 else ""
    secs = format((decimal.Decimal(rest).scaleb(-6)).normalize(), "f") if rest else "0"
    return f"P{sign}{days}DT{sign}{secs}S"


def json_text(v: object) -> str:
    """A python-oracledb JSON value as JSON text, every Decimal number written with its exact digits (never through a float)."""
    import decimal

    if isinstance(v, dict):
        return "{" + ",".join(f"{json.dumps(str(k))}:{json_text(x)}" for k, x in v.items()) + "}"
    if isinstance(v, (list, tuple)):
        return "[" + ",".join(json_text(x) for x in v) + "]"
    if isinstance(v, decimal.Decimal):
        return str(v)
    try:
        return json.dumps(v)
    except TypeError:
        return json.dumps(str(v))


def _bound(c: str, op: str, bound: object, native: object) -> str:
    """`c <op> bound`; a column the catalog declares numeric (an Oracle NUMBER, a MySQL DECIMAL read as text) compares by value, not as text."""
    if (str(native or "").startswith("NUMBER") or catalog_duck(str(native or ""))) and re.fullmatch(r"-?\d+(\.\d+)?", str(bound)):
        return f"TRY_CAST({c} AS DECIMAL(38, 10)) {op} {bound}"
    return f"{c} {op} {_lit(str(bound))}"


def _oracle_register(ora, url: str, sql: str, json_cols: frozenset = frozenset(), zoned: frozenset = frozenset()) -> dict:
    """Rows of an Oracle SELECT (read by python-oracledb) registered as `ora_src`; NUMBER as exact text, INTERVAL YEAR TO MONTH as ISO text, VECTOR as a list, a JSON column as JSON text. Returns `{column: "NUMBER"}` for the NUMBER columns."""
    import array
    import decimal

    import pyarrow as pa

    from .value_diff import oracle_batches

    numeric: dict = {}

    def cell(name: str, v: object) -> object:
        if isinstance(v, decimal.Decimal):
            numeric[name] = "NUMBER"
            return str(v)
        if type(v).__name__ == "IntervalYM":
            return f"P{v.years}Y{v.months}M"
        if isinstance(v, dt.timedelta):
            return oracle_ds_iso(v)
        if isinstance(v, array.array):
            return list(v)
        if name in zoned and isinstance(v, dt.datetime):
            return v.replace(tzinfo=dt.timezone.utc)
        as_json = v is not None and (name in json_cols or isinstance(v, dict))
        return json_text(v) if as_json else v

    def text(c: list) -> pa.Array:
        return pa.array([None if v is None else (v.hex() if isinstance(v, bytes) else str(v)) for v in c])

    def column(c: list) -> pa.Array:
        try:
            return pa.array(c)
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            return text(c)

    def whole(chunks: list) -> pa.ChunkedArray:
        typed = {a.type for a in chunks if not pa.types.is_null(a.type)}
        if len(typed) > 1:
            return pa.chunked_array([column([v for a in chunks for v in a.to_pylist()])])
        target = next(iter(typed), pa.string())
        return pa.chunked_array([a if a.type == target else a.cast(target) for a in chunks], target)

    with oracle_batches(url, sql) as (names, batches):
        chunks: list = [[] for _ in names]
        for batch in batches:
            for n, c, col in zip(names, chunks, zip(*batch)):
                c.append(column([cell(n, v) for v in col]))
    columns = {n: whole(c) if c else pa.chunked_array([], pa.string()) for n, c in zip(names, chunks)}
    ora.db.register("ora_src", pa.table(columns))
    return numeric


def _mysql_selectable(ora, db: str, leaf: str, cols: list[str]) -> set[str]:
    """The columns of `db.leaf` the oracle's account may SELECT: information_schema lists a column on ANY privilege, an UPDATE-only one included."""
    def reads(names: list[str]) -> bool:
        sql = f"SELECT {', '.join(f'`{c}`' for c in names)} FROM `{db}`.`{leaf}` LIMIT 0"
        try:
            ora.rows("SELECT * FROM mysql_query('my', " + _lit(sql) + ")")
        except Exception as e:  # noqa: BLE001
            if "denied" not in str(e):
                raise
            return False
        return True

    return set(cols) if not cols or reads(cols) else {c for c in cols if reads([c])}


ZERO_DATE_SQL = "'^[0-9]{4}-(00-|[0-9]{2}-00)'"


def _mysql_scanner_text_decimal(native: str) -> bool:
    """A DECIMAL the DuckDB MySQL scanner misreads from a query result (it drops one digit of an unsigned or scale 0 precision) or cannot hold (over 38 digits), so the oracle reads its text."""
    m = re.match(r"DECIMAL\((\d+)(?:,(\d+))?\)( UNSIGNED)?", native)
    return bool(m) and (int(m.group(1)) > 38 or not int(m.group(2) or 0) or bool(m.group(3)))


def _mysql_zero_dated(ora, db: str, leaf: str, native: dict) -> list[str]:
    """The date, datetime and timestamp columns of `db.leaf` that hold a zero or partial date, which the DuckDB scanner cannot parse."""
    temporal = [c for c, n in native.items() if n.startswith(("DATE", "TIMESTAMP"))]
    if not temporal:
        return []
    sums = ", ".join(f"COALESCE(SUM(CAST(`{c}` AS CHAR) REGEXP {ZERO_DATE_SQL}), 0)" for c in temporal)
    row = ora.rows("SELECT * FROM mysql_query('my', " + _lit(f"SELECT {sums} FROM `{db}`.`{leaf}`") + ")")[0]
    return [c for c, n in zip(temporal, row) if int(n) > 0]


def plain_projection(query: str) -> tuple[str, list[str]] | None:
    """`(table, columns)` of a query that only names columns of one table, `None` for any other query: the table path then supplies the catalog types."""
    m = re.fullmatch(r"\s*select\s+((?:`?\w+`?\s*,\s*)*`?\w+`?)\s+from\s+`?(\w+)`?\s*;?\s*", query, re.I)
    return (m.group(2), [c.strip().strip("`") for c in m.group(1).split(",")]) if m else None


#: One identifier as `rivet init` writes it: bare, or in the quotes of its engine.
_NAME = r'(?:"[^"]+"|\[[^\]]+\]|`[^`]+`|\w+)'


def named_table(query: str) -> tuple[str, list[str]] | None:
    """`(table, columns)`, unquoted, of a query that only names columns of one table in the quotes of any engine, `None` for any other query."""
    m = re.fullmatch(rf"\s*select\s+({_NAME}(?:\s*,\s*{_NAME})*)\s+from\s+({_NAME}(?:\.{_NAME})?)\s*;?\s*", query, re.I)
    bare = lambda text: [n.strip('"[]`') for n in re.findall(_NAME, text)]  # noqa: E731
    return (".".join(bare(m.group(2))), bare(m.group(1))) if m else None


def projected_key(ora, spec: dict, renders: dict) -> list[str]:
    """The primary key of the one table the spec's query names columns of, when the query names the whole key; empty for any other query."""
    named = named_table(spec.get("query") or "") if Side.of(spec["engine"]).names_key else None
    if not named:
        return []
    key = _source(ora, {**spec, "table": named[0], "query": None}, renders)[1]
    return key if set(key) <= set(named[1]) else []


#: The Latin letter each Cyrillic look-alike lands as in BigQuery (the fold of crates/rivet-core/src/types/ident.rs, written again on purpose).
LOOKALIKES = str.maketrans("\u0430\u0435\u043e\u0440\u0441\u0443\u0445\u0456\u0458\u0455\u0501\u04bb\u0410\u0412\u0415\u041a\u041c\u041d\u041e\u0420\u0421\u0422\u0425\u0406\u0408\u0405", "aeopcyxijsdhABEKMHOPCTXIJS")


def landed_names(cols: list[str], held: set[str]) -> dict[str, str]:
    """`{source column: its Latin name}` for each look-alike column the warehouse table holds under the Latin name and not under its own."""
    latin = {c: c.translate(LOOKALIKES) for c in cols}
    return {c: n for c, n in latin.items() if n != c and c not in held and n in held and n not in cols}


#: MySQL result field type codes the DuckDB scanner reads as one naive TIMESTAMP, whichever the column is: code -> catalog name.
MYSQL_TEMPORAL = {7: "TIMESTAMP", 12: "DATETIME"}


def mysql_query_native(url: str, query: str) -> dict:
    """`{column: declared type in the ledger's spelling}` of a MySQL query's TIMESTAMP and DATETIME columns, from the query's result metadata; the scanner cannot tell the two apart."""
    from .value_diff import mysql_describe

    return {n: MYSQL_TEMPORAL[code] + (f"({fsp})" if fsp else "") for n, code, fsp, _ in mysql_describe(url, query) if code in MYSQL_TEMPORAL}


#: The MySQL field type code of TINYINT.
MYSQL_TINY = 1


def mysql_tinyint1_unsigned(native: dict, described: list) -> dict:
    """`native` with each `TINYINT UNSIGNED` column whose result metadata is one digit wide named `TINYINT(1) UNSIGNED`: the catalog and the scanner drop that width, the wire keeps it and rivet reads it as a Boolean."""
    one = {n for n, code, _, length in described if code == MYSQL_TINY and length == 1}
    return {c: "TINYINT(1) UNSIGNED" if t == "TINYINT UNSIGNED" and c in one else t for c, t in native.items()}


#: SQL Server renders of a column declared `text`, which deliver the server's own text where the ledger's render of the native type would not.
MSSQL_TEXT_RENDER = {"DATETIME": "CONVERT(varchar(23), {c}, 121)"}
#: The types whose every digit a `text` or nanosecond declaration delivers; the ledger's own render cuts them to the delivered microsecond.
MSSQL_FINE_RENDER = {
    "DATETIME2": "CONVERT(varchar(max), {c}, 121)",
    "DATETIMEOFFSET": "CONVERT(varchar(max), CAST(SWITCHOFFSET({c}, '+00:00') AS DATETIME2(7)), 121)",
}
#: SQL Server types whose declared type carries a fractional-second scale the oracle reads from the catalog (scale 7 is the ledger's bare spelling).
MSSQL_SCALED_TYPES = ("datetime2", "datetimeoffset", "time")


def mssql_server_cast_text(native: str) -> bool:
    """Whether a SQL Server text type is read through the server's own NVARCHAR cast: CHAR/NCHAR keep their padding, a code-page type is decoded by the server and not handed to DuckDB as raw bytes."""
    return native.startswith(("CHAR(", "NCHAR(", "VARCHAR(", "TEXT(")) or native == "VARCHAR"


def _mssql_column_renders(native: dict, renders: dict, overrides: dict) -> dict:
    """`{column: server-side render}` of the columns the ledger renders, a column declared `text` over a native type of MSSQL_TEXT_RENDER read as the server's own text, and one declared `text` or at nanoseconds over a type of MSSQL_FINE_RENDER with every digit."""
    declared = {c.upper(): override_duck(t or "") for c, t in overrides.items()}

    def render(c: str, n: str) -> str | None:
        """The render of column `c` of native type `n` under its declaration."""
        duck = declared.get(c.upper())
        exact = MSSQL_TEXT_RENDER.get(n) if duck == "VARCHAR" else None
        return exact or (MSSQL_FINE_RENDER.get(n) if duck in ("VARCHAR", "TIMESTAMP_NS") else None) or renders.get(n)

    return {c: r for c, n in native.items() if (r := render(c, n))}


def _mssql_query_projection(query: str, native: dict, col_renders: dict) -> tuple[str, dict] | None:
    """(the query with each column of `col_renders` projected through its render, those columns' declared types), or `None` when no column of the result needs one: the scanner reads a datetime2(7) at microseconds."""
    drawn = {c: n for c, n in native.items() if c in col_renders}
    if not drawn:
        return None
    name = lambda c: "[" + c.replace("]", "]]") + "]"  # noqa: E731
    cols = ", ".join(col_renders[c].replace("{c}", name(c)) + f" AS {name(c)}" if c in drawn else name(c) for c in native)
    return f"SELECT {cols} FROM ({query.rstrip().rstrip(';')}) AS rivet_q", drawn


def told_apart(names: list[str]) -> list[str]:
    """`names` as DuckDB reads them from a file: a name held before, in any case, gets `_1`, `_2` and so on."""
    seen: dict[str, int] = {}
    out = []
    for name in names:
        n = seen[name.lower()] = seen.get(name.lower(), -1) + 1
        out.append(f"{name}_{n}" if n else name)
    return out


def mssql_batch(query: str) -> str | None:
    """`query` without its last semicolon when it is no single SELECT: a procedure call or several statements, of which the scanner reads none or one result."""
    query = query.strip().rstrip(";")
    return query if re.match(r"exec(ute)?\b", query, re.I) or ";" in query else None


def _mssql_batch_source(ora, batch: str) -> str | None:
    """A read of every result set of `batch`, which the server gathers in one table of the columns it describes; `None` when it describes none."""
    described = f"SELECT name, system_type_name FROM sys.dm_exec_describe_first_result_set(N{_lit(batch)}, NULL, 0) WHERE name IS NOT NULL ORDER BY column_ordinal"
    cols = ora.rows(f"SELECT * FROM mssql_scan('ms', {_lit(described)})")
    if not cols:
        return None
    held = ", ".join(f"[{n.replace(']', ']]')}] {t}" for n, t in cols)
    return f"SET NOCOUNT ON; DECLARE @held TABLE ({held}); INSERT @held EXEC (N{_lit(batch)}); SELECT * FROM @held"


def _mssql_query_native(ora, query: str) -> dict:
    """The declared type of each named column of a SQL Server query result, in the ledger's spelling."""
    described = (
        f"SELECT name, system_type_name FROM sys.dm_exec_describe_first_result_set(N{_lit(query.rstrip().rstrip(';'))}, NULL, 0) "
        "WHERE name IS NOT NULL ORDER BY column_ordinal"
    )
    return {n: norm_native(t) for n, t in ora.rows(f"SELECT * FROM mssql_scan('ms', {_lit(described)})")}


def oracle_declared_sql(owner: str, leaf: str) -> str:
    """The catalog query answering each column's declared Oracle type in the ledger's spelling; a NUMBER keeps a negative scale, which is a different type."""
    return (
        "SELECT column_name, CASE WHEN data_type = 'NUMBER' AND data_precision IS NOT NULL THEN "
        "'NUMBER(' || data_precision || CASE WHEN data_scale <> 0 THEN ',' || data_scale ELSE '' END || ')' "
        "WHEN data_type = 'NUMBER' AND data_scale = 0 THEN 'NUMBER(38)' "
        "ELSE data_type END AS t FROM all_tab_cols "
        f"WHERE {owner} AND table_name = {_lit(leaf.upper())} AND hidden_column = 'NO'"
    )


class Side(PerEngine):
    """What the grader asks of one source engine.

    `config` holds the scanner settings that make its read faithful, `dotted` says that a dot in a table's name ends
    its schema, `names_key` that a query naming columns of one table takes the table's key, and `scanned` that DuckDB
    reads it, so the ledger's DuckDB render applies to its side. `typed` says that its columns have declared types to
    grade, `exact` names the columns compared as exact text and `fine` the native types a warehouse may hold as a
    count of nanoseconds. `unheld` and `found` are what a begin image says of a
    stream that holds no anchor yet, and of one found holding an anchor no seen run recorded.
    """

    config: dict[str, object] = {}
    dotted = True
    names_key = False
    scanned = True
    typed = True
    exact: frozenset[str] = frozenset()
    fine: frozenset[str] = frozenset()
    unheld = "begin"
    found: str | None = None

    @abc.abstractmethod
    def read(self, ora, spec: dict, renders: dict, schema: str | None, leaf: str, table: str, query: str | None, only: list[str]) -> tuple[str, list[str], dict]:
        """(source relation, primary key columns, declared type per column) of `schema`.`leaf` or of `query`."""

    def attach(self, spec: dict) -> dict:
        """The `duck.Oracle` keywords that attach the spec's source; none for an engine its own client reads."""
        from .value_diff import source_attach

        return source_attach(self.engine, spec["url"])[0]

    def told_apart(self, query: str, parts: list[str]) -> str:
        """`query` as its scanner takes it when two columns of `parts` share a name."""
        return query

    def projection(self, query: str) -> tuple[str, list[str]] | None:
        """`(table, columns)` of a query read as that table, `None` for a query read as it stands."""
        return None

    def server_renders(self, rows: dict, forms: set[str]) -> dict[str, str]:
        """The `server:` renders its reader applies to a text form."""
        return {}

    def image_columns(self, ora) -> list[str]:
        """The columns a change line's image holds, in order."""
        return [c for c, _ in _columns(ora, "source_rows")]

    def captured(self, spec: dict, key: list[str]) -> str | None:
        """What a stream has captured, where that is not the base table."""
        return None

    def anchor_held(self, ora, slot: str | None, checkpoint: str | None) -> bool | None:
        """Whether the stream holds its anchor before this run; `None` when nothing names one."""
        return os.path.isfile(checkpoint) if checkpoint else None

    def bits(self, native: dict) -> frozenset[str]:
        """The columns read as the bytes of an unsigned integer."""
        return frozenset()

    def numbers(self, native: dict, loaded: bool = False) -> frozenset[str]:
        """The columns read as numeric text; of a `loaded` table only those the source's own client read so."""
        return frozenset() if loaded else frozenset(c for c, n in native.items() if catalog_duck(n))

    def canons(self, native: dict, overrides: dict) -> dict[str, str]:
        """The canons its reader needs beside the ledger's."""
        return {}

    def verbatim(self, native_type: str) -> bool:
        """Whether a column of `native_type` that is no text column is compared as its exact text."""
        return False

    def pair(self, ora, src: str, dst: str | None, were: str | None) -> tuple[str, str | None]:
        """The two sides of a delivered run as they are compared."""
        return src, dst

    def loaded(self, ora, src: str, types: dict, partial: list[str]) -> str:
        """The source side of a warehouse comparison."""
        return src

    def id_typed(self, delivered: list[str], columns: Callable[[str], list[str]]) -> list[str]:
        """Those of `delivered` whose `columns` name the type of each row's key beside it."""
        return []


class PostgresSide(Side):
    """PostgreSQL; the binary COPY of the scanner would drop char(n) padding."""

    engine = "postgres"
    config = {"pg_use_text_protocol": True}
    names_key = True
    found = "slot"

    def read(self, ora, spec: dict, renders: dict, schema: str | None, leaf: str, table: str, query: str | None, only: list[str]) -> tuple[str, list[str], dict]:
        """Through `postgres_query`, each column by its ledger render."""
        native: dict = {}
        if query:
            return f"postgres_query('pg', {_lit(query)})", [], native
        reg = _lit(table)
        key = [r[0] for r in ora.rows(
            "SELECT * FROM postgres_query('pg', " + _lit(
                "SELECT a.attname::pg_catalog.text FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid "
                f"AND a.attnum = ANY(i.indkey) WHERE i.indrelid = {reg}::pg_catalog.regclass AND i.indisprimary"
            ) + ")"
        )]
        native = {c: norm_native(t) for c, t in ora.rows(
            "SELECT * FROM postgres_query('pg', " + _lit(
                "SELECT a.attname::pg_catalog.text, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
                f"WHERE a.attrelid = {reg}::pg_catalog.regclass AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum"
            ) + ")"
        )}
        enum_arrays = frozenset(r[0] for r in ora.rows(
            "SELECT * FROM postgres_query('pg', " + _lit(
                "SELECT a.attname::pg_catalog.text FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid JOIN pg_type e ON e.oid = t.typelem "
                f"WHERE a.attrelid = {reg}::pg_catalog.regclass AND a.attnum > 0 AND NOT a.attisdropped AND t.typcategory = 'A' AND e.typtype = 'e'"
            ) + ")"
        ))
        return _pg_projection(table, native, renders, enum_arrays), key, native

    def told_apart(self, query: str, parts: list[str]) -> str:
        """With the names DuckDB gives the columns of the parts: the scanner takes no result with a name twice."""
        import pyarrow.parquet as pq

        names = pq.read_schema(parts[0]).names
        told = told_apart(names)
        return query if told == names else f"SELECT * FROM ({query.strip().rstrip(';')}) AS told({', '.join(_qi(n) for n in told)})"

    def attach(self, spec: dict) -> dict:
        """The URL with the text settings of the session in its `options`."""
        from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

        from .value_diff import source_attach

        url = spec["url"]
        # The config's own `options` (a search_path) is kept; the scanner's text settings are appended to it.
        styles = "-c DateStyle=ISO,MDY -c IntervalStyle=postgres -c TimeZone=UTC -c bytea_output=hex"
        if "://" not in url:
            # A libpq keyword/value string takes the settings as one more pair.
            return source_attach(self.engine, f"{url} options='{styles}'")[0]
        parts = urlsplit(url)
        q = dict(parse_qsl(parts.query))
        q["options"] = f"{q['options']} {styles}" if q.get("options") else styles
        url = urlunsplit(parts._replace(query=urlencode(q, quote_via=lambda s, *_: quote(s, safe=""))))
        return source_attach(self.engine, url)[0]

    def anchor_held(self, ora, slot: str | None, checkpoint: str | None) -> bool | None:
        """The slot is the anchor."""
        return slot_exists(ora, slot) if slot else None

    def verbatim(self, native_type: str) -> bool:
        """JSON keeps its text."""
        return native_type == "JSON"


class MySqlSide(Side):
    """MySQL; the scanner would read TINYINT(1) as BOOLEAN and its session zone moves TIMESTAMPs."""

    engine = "mysql"
    config = {"mysql_tinyint1_as_boolean": False, "mysql_session_time_zone": "+00:00"}

    def read(self, ora, spec: dict, renders: dict, schema: str | None, leaf: str, table: str, query: str | None, only: list[str]) -> tuple[str, list[str], dict]:
        """The attached table, or a query where a column needs a render, a cast or a name."""
        native: dict = {}
        db = spec["database"]
        if query:
            return f"mysql_query('my', {_lit(query)})", [], mysql_query_native(spec["url"], query)
        key = [r[0] for r in ora.rows(
            "SELECT * FROM mysql_query('my', " + _lit(
                "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = "
                f"{_lit(schema or db)} AND TABLE_NAME = {_lit(leaf)} AND CONSTRAINT_NAME = 'PRIMARY' "
                "ORDER BY ORDINAL_POSITION"
            ) + ")"
        )]
        native = {c: "BOOLEAN" if norm_native(t) == "TINYINT(1)" else norm_native(t) for c, t in ora.rows(
            "SELECT * FROM mysql_query('my', " + _lit(
                f"SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {_lit(schema or db)} "
                f"AND TABLE_NAME = {_lit(leaf)} AND EXTRA NOT LIKE '%INVISIBLE%'"
            ) + ")"
        )}
        selectable = _mysql_selectable(ora, schema or db, leaf, list(native))
        partial = len(selectable) < len(native)
        native = {c: n for c, n in native.items() if c in selectable}
        if "TINYINT UNSIGNED" in native.values():
            from .value_diff import mysql_describe

            tiny = [c for c, n in native.items() if n == "TINYINT UNSIGNED"]
            native = mysql_tinyint1_unsigned(native, mysql_describe(spec["url"], f"SELECT {', '.join(f'`{c}`' for c in tiny)} FROM `{schema or db}`.`{leaf}`"))
        text_decimal = {c for c, n in native.items() if _mysql_scanner_text_decimal(n)}
        invisible = ora.rows(
            "SELECT * FROM mysql_query('my', " + _lit(
                f"SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {_lit(schema or db)} "
                f"AND TABLE_NAME = {_lit(leaf)} AND EXTRA LIKE '%INVISIBLE%'"
            ) + ")"
        )
        if only:
            by_lower = {c.lower(): c for c in native}
            native = {by_lower[c.lower()]: native[by_lower[c.lower()]] for c in only if c.lower() in by_lower}
            key = key if set(key) <= set(native) else []
        zero = _mysql_zero_dated(ora, schema or db, leaf, native)
        served = {c: renders[f"server:{n}"] for c, n in native.items() if f"server:{n}" in renders}
        twins = ora.rows(
            "SELECT * FROM mysql_query('my', " + _lit(
                f"SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE LOWER(SCHEMA_NAME) = {_lit((schema or db).lower())}"
            ) + ")"
        )
        by_scanner = len(twins) == 1
        if not native or (by_scanner and not text_decimal and not invisible and not partial and not zero and not only and not served):
            return f"my.{schema or db}.{leaf}", key, native
        cols = ", ".join(
            served[c].replace("{c}", f"`{c}`") + f" AS `{c}`" if c in served
            else f"CAST(`{c}` AS CHAR) AS `{c}`" if c in text_decimal
            else f"IF(CAST(`{c}` AS CHAR) REGEXP {ZERO_DATE_SQL}, NULL, `{c}`) AS `{c}`" if c in zero
            else f"`{c}`"
            for c in native
        )
        return f"mysql_query('my', {_lit(f'SELECT {cols} FROM `{schema or db}`.`{leaf}`')})", key, native

    def projection(self, query: str) -> tuple[str, list[str]] | None:
        """A plain projection is read as the table, whose catalog types the columns."""
        return plain_projection(query)

    def server_renders(self, rows: dict, forms: set[str]) -> dict[str, str]:
        """Each text form's own render, which the reader puts on the column."""
        return {f"server:{n}": _render(r)["server"] for n, r in rows.items() if r.get("delivery") in forms and _render(r).get("server")}

    def bits(self, native: dict) -> frozenset[str]:
        """BIT(n)."""
        return frozenset(c for c, n in native.items() if n.startswith("BIT"))


class SqlServerSide(Side):
    """SQL Server; a stream without a checkpoint reads its whole capture instance."""

    engine = "mssql"
    names_key = True
    fine = frozenset(MSSQL_FINE_RENDER)
    unheld = "owe_all"

    def read(self, ora, spec: dict, renders: dict, schema: str | None, leaf: str, table: str, query: str | None, only: list[str]) -> tuple[str, list[str], dict]:
        """The attached table, or a scan where a column needs a render or is hidden from the login."""
        native: dict = {}
        if query:
            if (batch := mssql_batch(query)) and (gathered := _mssql_batch_source(ora, batch)):
                return f"mssql_scan('ms', {_lit(gathered)})", [], native
            q_native = _mssql_query_native(ora, query)
            if projected := _mssql_query_projection(query, q_native, _mssql_column_renders(q_native, renders, spec.get("overrides") or {})):
                return f"mssql_scan('ms', {_lit(projected[0])})", [], projected[1]
            return f"mssql_scan('ms', {_lit(query)})", [], native
        sch = schema or ora.rows(f"SELECT * FROM mssql_scan('ms', {_lit(f'SELECT OBJECT_SCHEMA_NAME(OBJECT_ID({_lit(leaf)})) AS s')})")[0][0] or "dbo"
        oid = f"OBJECT_ID({_lit(sch + '.' + leaf)})"
        if spec.get("capture_instance"):
            # A CDC export captures the relation its capture instance names, as rivet resolves it.
            hit = ora.rows(
                "SELECT * FROM mssql_scan('ms', " + _lit(
                    "SELECT OBJECT_SCHEMA_NAME(ct.source_object_id) AS sch, OBJECT_NAME(ct.source_object_id) AS tbl, "
                    "ct.source_object_id AS oid FROM cdc.change_tables ct WHERE ct.capture_instance = "
                    f"N{_lit(spec['capture_instance'])}"
                ) + ")"
            )
            if hit and hit[0][0] is None and spec.get("owner_url"):
                # The login may not see the table's definition: the stand's own login names it.
                ora.db.sql(f"DETACH ms; ATTACH {_lit(self.attach({**spec, 'url': spec['owner_url']})['mssql'])} AS ms (TYPE mssql, READ_ONLY)")
                return _source(ora, {**spec, "owner_url": None}, renders)
            if hit and hit[0][0] is None:
                raise Unreachable(f"capture instance `{spec['capture_instance']}`: its source table was dropped, the change table remains")
            if hit:
                sch, leaf, oid = hit[0][0], hit[0][1], str(hit[0][2])
        key = [r[0] for r in ora.rows(
            "SELECT * FROM mssql_scan('ms', " + _lit(
                "SELECT c.name FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id = i.object_id "
                "AND ic.index_id = i.index_id JOIN sys.columns c ON c.object_id = ic.object_id AND "
                f"c.column_id = ic.column_id WHERE i.is_primary_key = 1 AND i.object_id = {oid} "
                "ORDER BY ic.key_ordinal"
            ) + ")"
        )]
        native = {c: norm_native(t) for c, t in ora.rows(
            "SELECT * FROM mssql_scan('ms', " + _lit(
                "SELECT COLUMN_NAME, UPPER(DATA_TYPE) + CASE WHEN DATA_TYPE IN ('decimal', 'numeric') THEN "
                "'(' + CAST(NUMERIC_PRECISION AS varchar) + ',' + CAST(NUMERIC_SCALE AS varchar) + ')' "
                f"WHEN DATA_TYPE IN ({', '.join(_lit(t) for t in MSSQL_SCALED_TYPES)}) THEN '(' + CAST(DATETIME_PRECISION AS varchar) + ')' "
                "WHEN CHARACTER_MAXIMUM_LENGTH > 0 AND DATA_TYPE <> 'hierarchyid' THEN '(' + CAST(CHARACTER_MAXIMUM_LENGTH AS varchar) + ')' "
                "ELSE '' END FROM INFORMATION_SCHEMA.COLUMNS "
                f"WHERE TABLE_SCHEMA = {_lit(sch)} AND TABLE_NAME = {_lit(leaf)}"
            ) + ")"
        )}
        readable = {r[0] for r in ora.rows(
            "SELECT * FROM mssql_scan('ms', " + _lit(
                f"SELECT c.name FROM sys.columns c WHERE c.object_id = {oid} AND HAS_PERMS_BY_NAME("
                "QUOTENAME(OBJECT_SCHEMA_NAME(c.object_id)) + '.' + QUOTENAME(OBJECT_NAME(c.object_id)), "
                "'OBJECT', 'SELECT', c.name, 'COLUMN') = 1"
            ) + ")"
        )}
        partial = bool(readable) and any(c not in readable for c in native)
        native = {c: n for c, n in native.items() if c in readable} if partial else native
        renders = {**{n: "CAST({c} AS NVARCHAR(MAX))" for n in native.values() if mssql_server_cast_text(n)}, **renders}
        col_renders = _mssql_column_renders(native, renders, spec.get("overrides") or {})
        if not partial and not col_renders:
            return f"ms.{sch}.{leaf}", key, native
        cols = ", ".join(col_renders.get(c, "{c}").replace("{c}", f"[{c}]") + f" AS [{c}]" for c in native)
        return f"mssql_scan('ms', {_lit(f'SELECT {cols} FROM [{sch}].[{leaf}]')})", key, native

    def captured(self, spec: dict, key: list[str]) -> str | None:
        """The change table, read per key."""
        return _mssql_captured(spec, key) if key else None


class OracleSide(Side):
    """Oracle, read by its own client, which renders the values itself."""

    engine = "oracle"
    scanned = False

    def read(self, ora, spec: dict, renders: dict, schema: str | None, leaf: str, table: str, query: str | None, only: list[str]) -> tuple[str, list[str], dict]:
        """The rows its client read, registered as `ora_src`."""
        from .value_diff import oracle_rows, oracle_table_select

        owner = f"owner = {_lit(schema.upper())}" if schema else "owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
        declared = {} if query else {r["COLUMN_NAME"]: norm_native(r["T"]) for r in oracle_rows(spec["url"], oracle_declared_sql(owner, leaf))}
        if not query and not declared:
            raise LookupError(f"table {table} does not exist (no column in all_tab_columns)")
        overrides = spec.get("overrides") or {}
        exact_ns = exact_digit_columns(overrides, {c.upper() for c, t in declared.items() if t.startswith("TIMESTAMP")})
        micro = micro_digit_columns(overrides, declared)
        by_col = {c: ORACLE_FF6_TRUNCATED if c in micro else None if c in exact_ns else renders.get(f"source:{n}") for c, n in declared.items()}
        sql = query.rstrip().rstrip(";") if query else oracle_table_select(spec["url"], table, {c: e for c, e in by_col.items() if e})
        zoned: frozenset = frozenset()
        if query:
            from .value_diff import oracle_describe

            cols = oracle_describe(spec["url"], sql)
            exact_ns = exact_digit_columns(overrides, {n.upper() for n, _, stamp in cols if stamp})
            zoned = frozenset(n for n, z, _ in cols if z and n.upper() not in exact_ns)
            if exact_ns or zoned:
                proj = [
                    f"TO_CHAR(\"{n}\", 'SYYYY-MM-DD HH24:MI:SS.FF9') AS \"{n}\"" if n.upper() in exact_ns
                    else f"\"{n}\" AT TIME ZONE '+00:00' AS \"{n}\"" if n in zoned else f'"{n}"'
                    for n, _, _ in cols
                ]
                sql = f"SELECT {', '.join(proj)} FROM ({sql})"
        native = {c: "NUMBER (by value)" for c in _oracle_register(ora, spec["url"], sql, frozenset(c for c, t in declared.items() if t == "JSON" and not by_col.get(c)), zoned)}
        native.update(declared)
        rel = "ora_src"
        key = [r["COLUMN_NAME"] for r in oracle_rows(
            spec["url"],
            "SELECT cc.column_name FROM all_constraints c JOIN all_cons_columns cc "
            "ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name "
            f"WHERE c.constraint_type = 'P' AND c.{owner} AND c.table_name = {_lit(leaf.upper())} "
            "ORDER BY cc.position",
        )]
        return rel, key, native

    def attach(self, spec: dict) -> dict:
        """No scanner."""
        return {}

    def numbers(self, native: dict, loaded: bool = False) -> frozenset[str]:
        """Every number, which the client reads as exact text."""
        return frozenset(c for c, n in native.items() if n.startswith(ORACLE_NUMERIC))

    def canons(self, native: dict, overrides: dict) -> dict[str, str]:
        """A column cut to microseconds is a timestamp."""
        return dict.fromkeys(micro_digit_columns(overrides, native), "timestamp")


class MongoSide(Side):
    """MongoDB, read by its own client; `document` is compared as its exact text (`mongo_form`)."""

    engine = "mongo"
    dotted = False
    typed = False
    exact = frozenset({"document"})

    def read(self, ora, spec: dict, renders: dict, schema: str | None, leaf: str, table: str, query: str | None, only: list[str]) -> tuple[str, list[str], dict]:
        """The collection's documents."""
        from .value_diff import mongo_source

        if not spec["database"]:
            raise Unreachable(f"the mongodb URL names no database, so the collection `{leaf}` cannot be read")
        typed = bool(spec.get("id_types"))
        rel = mongo_source(ora, spec["url"], spec["database"], leaf, spec.get("columns_from") == "grants", typed=typed)
        return rel, ["_id", "_id_type"] if typed else ["_id"], {}

    def attach(self, spec: dict) -> dict:
        """No scanner."""
        return {}

    def image_columns(self, ora) -> list[str]:
        """The two columns of a change row."""
        return ["_id", "document"]

    def pair(self, ora, src: str, dst: str | None, were: str | None) -> tuple[str, str | None]:
        """The delivered documents beside the source's, as they are or as they were."""
        from .value_diff import mongo_delivered, mongo_either

        if not dst:
            return src, dst
        dst = mongo_delivered(ora, src, dst)
        return mongo_either(src, were, dst) if were else src, dst

    def id_typed(self, delivered: list[str], columns: Callable[[str], list[str]]) -> list[str]:
        """Those a stream over `_id` values of several BSON types wrote."""
        return [d for d in delivered if "_id_type" in columns(d)]

    def loaded(self, ora, src: str, types: dict, partial: list[str]) -> str:
        """The documents where the warehouse holds them as a string, else the keys alone."""
        from .value_diff import mongo_delivered

        if types.get("document") in ("String", "Nullable(String)"):
            ora.db.sql(f"CREATE OR REPLACE TEMP TABLE wh AS SELECT * FROM {mongo_delivered(ora, 'source_rows', 'wh')}")
            return src
        partial.append("Mongo: `document` is graded in ClickHouse only, elsewhere only `_id`")
        return f"(SELECT * EXCLUDE (document) FROM {src})"


def _source(ora, spec: dict, renders: dict) -> tuple[str, list[str], dict]:
    """(source relation, primary key columns, declared type per column in the ledger's spelling) for the spec's engine."""
    side, table, query = Side.of(spec["engine"]), spec.get("table") or "", spec.get("query")
    whole = re.fullmatch(r"\s*select\s+\*\s+from\s+([\w.]+)(\s+order\s+by\s+[\w\s,.]+)?\s*;?\s*", query or "", re.I)
    only: list[str] = []
    if whole and spec["engine"] in SQL_SOURCES:
        table, query = whole.group(1), None
    elif proj := side.projection(query or ""):
        table, query, only = proj[0], None, proj[1]
    schema, leaf = table.split(".", 1) if "." in table and side.dotted else (None, table)
    return side.read(ora, spec, renders, schema, leaf, table, query, only)


class Unreachable(Exception):
    """The source relation cannot be read for a stated reason: a named SKIP, never a pass."""


class KeyAbsent(Exception):
    """A key column the source holds is no column of what the run delivered: a finding about the delivery, never an oracle crash."""


def require_key(ora, rel: str, key: list[str], what: str) -> None:
    """Raise `KeyAbsent` when a `key` column is missing from `rel`, before any fold or join over the key reads it."""
    have = {c.lower(): c for c, _ in _columns(ora, rel)}
    gone = [k for k in key if k.lower() not in have]
    if gone:
        shown = ", ".join(c for c in have.values() if not c.startswith("__"))
        raise KeyAbsent(f"KEY: key column(s) {', '.join(f'`{k}`' for k in gone)} of the source are absent from {what} (columns delivered: {shown or 'none'}): its rows cannot be folded per key")


#: Engine messages that say the relation is not there (yet), the only source error a CDC stream may precede.
ABSENT = ("does not exist", "not found", "invalid object name", "doesn't exist", "cross-database references are not implemented")


def absent(e: Exception) -> bool:
    """Whether `e` says the source relation does not exist."""
    return any(k in str(e).lower() for k in ABSENT)


def _attach(spec: dict) -> dict:
    """The `duck.Oracle` keywords that attach the spec's source."""
    return Side.of(spec["engine"]).attach(spec)


def duck_type(t: str) -> str:
    """A DuckDB type as the oracle grades it: a scanner's engine-labelled native text type (`MSSQL_VARCHAR(20)`) is `VARCHAR`, every other type is itself."""
    m = re.fullmatch(r"[A-Z0-9]+_([A-Z0-9]+)(?:\(\w+\))?", t)
    return "VARCHAR" if m and TEXT_NATIVE.match(m[1]) else t


def _columns(ora, rel: str) -> list[tuple[str, str]]:
    """(name, DuckDB type) of every column of `rel`."""
    return [(r[0], duck_type(str(r[1]))) for r in ora.rows(f"DESCRIBE SELECT * FROM {rel}")]


def range_window(col: str, ranges: list) -> str:
    """The predicate that keeps rows whose `col` lies in one of the inclusive integer `ranges`, by value whether the source reads the column as a number or as text (an Oracle NUMBER)."""
    return " OR ".join(f"CAST({_qi(col)} AS DECIMAL(38,9)) BETWEEN {int(lo)} AND {int(hi)}" for lo, hi in ranges)


def window_clause(ora, rel: str, spec: dict) -> str:
    """The `WHERE` that keeps the rows of `rel` a `time_window` run owes, those at or after the UTC midnight its window opens; none of a column of plain numbers, which holds no time; empty for any other mode."""
    w = spec.get("window")
    if not w:
        return ""
    opens = dt.datetime.fromisoformat(w["since"]).replace(tzinfo=dt.timezone.utc)
    if w["unix"]:
        return f" WHERE CAST({_qi(w['column'])} AS DECIMAL(38,9)) >= {int(opens.timestamp())}"
    if _is_num(dict(_columns(ora, rel)).get(w["column"], "")):
        return " WHERE false"
    return f" WHERE CAST({_qi(w['column'])} AS TIMESTAMP) >= TIMESTAMP '{w['since']} 00:00:00'"


def standing_delivery(root: str, manifests: list[str]) -> list[str]:
    """The newest of the Success `manifests` in each directory under `root`: the delivery a `--resume` that skipped a finished export left standing."""
    return sorted({os.path.dirname(n): n for n in in_run_order(root, manifests)}.values())


def _is_num(t: str) -> bool:
    """Whether a DuckDB type is numeric."""
    return t in INT_BITS or t.startswith("DECIMAL") or t in ("FLOAT", "DOUBLE")


def _proj(col: str, st: str, dt: str, own: str) -> str:
    """How one side (`own` is its type) projects a column: temporal/interval values, text-vs-number, decimal-vs-float and same-typed float pairs (-0.0 keeps its sign) as full-precision text, a TIMESTAMP_NS as epoch nanoseconds (DuckDB cannot render int64-min as text), the rest native."""
    if own == "TIMESTAMP_NS":
        return f"epoch_ns({_qi(col)})"
    temporal = any(k in st or k in dt for k in ("TIME", "INTERVAL"))
    mixed = (st == "VARCHAR") != (dt == "VARCHAR") and (_is_num(st) or _is_num(dt))
    floats = st == dt and st in ("FLOAT", "DOUBLE")
    decimal_vs_float = {st[:7], dt[:7]} in ({"DECIMAL", "DOUBLE"}, {"DECIMAL", "FLOAT"})
    return f"CAST({_qi(col)} AS VARCHAR)" if temporal or mixed or floats or decimal_vs_float else _qi(col)


def key_match(ora, left: str, la: str, right: str, ra: str, key: list[str]) -> str:
    """`la.k = ra.k` per key column: by value when either side is numeric (an Oracle NUMBER reaches DuckDB as text from the source and as DECIMAL(38,9) from BigQuery), else as text. Each side is one text of its own column, so DuckDB joins by hash and not row by row."""
    lt, rt = dict(_columns(ora, left)), dict(_columns(ora, right))

    def by_value(c: str) -> str:
        return f"coalesce(CAST(TRY_CAST({c} AS DECIMAL(38,9)) AS VARCHAR), CAST({c} AS VARCHAR))"

    def one(k: str) -> str:
        a, b = f"{la}.{_qi(k)}", f"{ra}.{_qi(k)}"
        if not (_is_num(lt.get(k, "")) or _is_num(rt.get(k, ""))):
            return f"CAST({a} AS VARCHAR) = CAST({b} AS VARCHAR)"
        return f"{by_value(a)} = {by_value(b)}"

    return " AND ".join(one(k) for k in key)


def _numtext(v: object) -> object:
    """A numeric text as an exact Decimal (so `1.50` and `1.5` are one value); anything else unchanged."""
    import decimal

    if isinstance(v, str):
        try:
            return decimal.Decimal(v.strip())
        except decimal.InvalidOperation:
            return v
    return v


def _tagged_number(v: object) -> object:
    """A value the server render tagged numeric (NUMBER_TAG) as its plain decimal text, no exponent and no trailing fraction zero; any other value unchanged."""
    import decimal

    if not (isinstance(v, str) and v.startswith(NUMBER_TAG)):
        return v
    t = format(decimal.Decimal(v[len(NUMBER_TAG):].strip()), "f")
    t = t.rstrip("0").rstrip(".") if "." in t else t
    return "0" if t == "-0" else t


def compare(
    ora,
    src: str,
    dst: str | None,
    bits: frozenset = frozenset(),
    numbers: frozenset = frozenset(),
    defects: dict | None = None,
    duck: dict | None = None,
    canons: dict | None = None,
    duck_source: bool = True,
    verbatim: frozenset = frozenset(),
    key: list | None = None,
    text_dest: frozenset = frozenset(),
    ns_counts: frozenset = frozenset(),
) -> dict:
    """Column pairing, per-column counts and the canon multiset difference between `src` and `dst`. `bits`: MySQL BIT(n) columns (bytes as an unsigned integer); `numbers`: source columns read as numeric text; `defects`: known_defect column -> its `defect_samples`, the only source values that may differ (per `key` row when one is known); `duck`: the ledger's DuckDB render per column, applied alike to both sides; `canons`: the ledger's canon per column; `verbatim`: text columns compared as their exact text, never through a canon; `text_dest`: columns a `columns:` override delivers as text, whose delivered side the source's DuckDB render never rewrites; `ns_counts`: columns a warehouse holds as an INT64 count of nanoseconds since the epoch."""
    import decimal
    import struct

    from .value_diff import _secs, canon, nanos_instant

    defects, duck, canons = defects or {}, duck or {}, canons or {}
    scols = _columns(ora, src)
    dcols = [c for c in _columns(ora, dst) if c[0] not in META] if dst else []
    exact, folded = dict(dcols), {n.lower(): (n, t) for n, t in dcols}
    pairs, missing = [], []
    for name, st in scols:
        hit = (name, exact[name]) if name in exact else folded.get(name.lower())
        if hit:
            pairs.append((name, st, hit[0], hit[1]))
        else:
            missing.append(name)

    def proj(col: str, key: str, st: str, dt: str, own: str, side: str) -> str:
        r = duck.get(key) if (side == "d" and key not in text_dest) or (side == "s" and duck_source) else None
        return r.replace("{c}", _qi(col)) if r and r != "arrow" else _proj(col, st, dt, own)

    sp = ", ".join(f"{proj(s, s, st, dt, st, "s")} AS c{i}" for i, (s, st, _, dt) in enumerate(pairs)) or "1 AS c0"
    dp = ", ".join(f"{proj(d, s, st, dt, dt, "d")} AS c{i}" for i, (s, st, d, dt) in enumerate(pairs)) or "1 AS c0"
    ora.db.sql(f"CREATE OR REPLACE TEMP TABLE s AS SELECT {sp} FROM {src}")
    if dst:
        ora.db.sql(f"CREATE OR REPLACE TEMP TABLE d AS SELECT {dp} FROM {dst}")
    else:
        ora.db.sql("CREATE OR REPLACE TEMP TABLE d AS SELECT * FROM s LIMIT 0")
    agg = "".join(f", count(c{i}), count(DISTINCT c{i})" for i in range(len(pairs)))

    def stats(t: str) -> tuple[int, list[list[int]]]:
        r = ora.rows(f"SELECT count(*){agg} FROM {t}")[0]
        return r[0], [[r[1 + 2 * i], r[2 + 2 * i]] for i in range(len(pairs))]

    out = {"pairs": pairs, "missing": missing, "dst_cols": dcols}
    out["src_count"], out["src_stats"] = stats("s")
    out["dst_count"], out["dst_stats"] = stats("d")
    # A number's text compares by value only when the SOURCE is a number ('02134' text is not 2134); a `tagged_number` column only where the render tagged the value.
    numeric = {i for i, (s, st, _, dt) in enumerate(pairs) if _is_num(st) or s in numbers}
    exact = {i for i, (s, st, _, dt) in enumerate(pairs) if s in verbatim and st == dt == "VARCHAR"}
    bit = {i for i, p in enumerate(pairs) if p[0] in bits or (p[1] == "BLOB" and p[3] in INT_BITS)}
    nanos = {i for i, (_, st, _, dt) in enumerate(pairs) if "TIMESTAMP_NS" in (st, dt)}
    counts = {i for i, (s, _, _, dt) in enumerate(pairs) if s in ns_counts and dt == "BIGINT"}
    how = {i: canons[p[0]] for i, p in enumerate(pairs) if p[0] in canons}

    def cell(i: int, v: object) -> object:
        if v is None:
            return None
        if how.get(i) == "round_micros":
            c = canon(v)
            if isinstance(c, tuple) and c[0] == "ts":
                return ("ts", _secs(decimal.Decimal(c[1]).quantize(decimal.Decimal("0.000001"), decimal.ROUND_HALF_UP)))
            return c
        if how.get(i) == "seconds":
            c = canon(v)
            if isinstance(c, list):
                return [("num", e[3]) if isinstance(e, tuple) and e[0] == "dur" and e[1] == e[2] == 0 else e for e in c]
            if isinstance(c, tuple) and c[0] == "dur" and c[1] == c[2] == 0:
                return ("num", c[3])
            return canon(_numtext(v))
        if how.get(i) == "float32":
            return struct.unpack("f", struct.pack("f", float(v)))[0]
        if i in bit and isinstance(v, (bytes, bytearray)):
            return int.from_bytes(v, "big")
        if i in nanos and (isinstance(v, int) or (isinstance(v, str) and v.lstrip("-").isdigit())):
            return ("ts", _secs(decimal.Decimal(v).scaleb(-9)))
        if i in counts and str(v).lstrip("-").isdigit():
            return nanos_instant(int(v))
        return _numtext(v) if i in numeric or how.get(i) in ("number", "float64") else v

    def text(i: int, v: object) -> str:
        if i in exact:
            return json.dumps(v)
        if how.get(i) == "tagged_number":
            return json.dumps(_tagged_number(v), default=str)
        return json.dumps(canon(cell(i, v)), default=str, sort_keys=True)

    # A column with defect samples is graded on its own; the row multiset is over every other column.
    split = {i for i, p in enumerate(pairs) if defects.get(p[0])}
    keep = [i for i in range(len(pairs)) if i not in split]
    cols = ", ".join(f"c{i}" for i in keep) or "1"
    try:
        rs = ora.rows(f"SELECT {cols} FROM s EXCEPT ALL SELECT {cols} FROM d")
        rd = ora.rows(f"SELECT {cols} FROM d EXCEPT ALL SELECT {cols} FROM s")
    except Exception:  # noqa: BLE001 — incomparable native types: every row goes through canon
        rs, rd = ora.rows(f"SELECT {cols} FROM s"), ora.rows(f"SELECT {cols} FROM d")

    def rowkey(r: tuple) -> str:
        return "[" + ", ".join(text(i, v) for i, v in zip(keep, r)) + "]"

    cs, cd = Counter(map(rowkey, rs)), Counter(map(rowkey, rd))
    only_s, only_d = cs - cd, cd - cs
    diff = []
    if only_s or only_d:
        col = lambda rows, j: Counter(text(keep[j], r[j]) for r in rows)  # noqa: E731
        diff = [pairs[keep[j]][0] for j in range(len(keep)) if col(rs, j) != col(rd, j)]
    kidx = [j for k in key or [] for j, p in enumerate(pairs) if p[0] == k]
    for i in sorted(split):
        name = pairs[i][0]
        samples = {text(i, x) for x in defects[name]}
        if key and len(kidx) == len(key):
            # Per row: a cell may differ only where the source holds a declared sample.
            on = " AND ".join(f"CAST(s.c{j} AS VARCHAR) IS NOT DISTINCT FROM CAST(d.c{j} AS VARCHAR)" for j in kidx)
            both = [(text(i, a), text(i, b)) for a, b in ora.rows(f"SELECT s.c{i}, d.c{i} FROM s JOIN d ON {on}")]
            lost = Counter(a for a, b in both if a != b and a not in samples)
        else:
            sv = Counter(text(i, r[0]) for r in ora.rows(f"SELECT c{i} FROM s"))
            dv = Counter(text(i, r[0]) for r in ora.rows(f"SELECT c{i} FROM d"))
            lost = Counter({k: n for k, n in (sv - dv).items() if k not in samples})
            # Without a key, each excused sample may account for one delivered value the source lacks, no more.
            spare = sum((dv - sv).values()) - sum(n for k, n in (sv - dv).items() if k in samples)
            if spare > 0:
                lost[f"{spare} delivered value(s) no declared sample explains"] += spare
        if lost:
            diff.append(name)
            only_s = only_s + lost
    out["diff_columns"] = diff
    out["only_src"], out["only_dst"] = sum(only_s.values()), sum(only_d.values())
    out["only_src_sample"] = [s[:600] for s in sorted(only_s)[:5]]
    out["only_dst_sample"] = [s[:600] for s in sorted(only_d)[:5]]
    return out


def grade_findings(
    f: dict,
    rows: dict,
    text_forms: set[str],
    native: dict,
    check_types: bool,
    overrides: dict | None = None,
    collapse: frozenset = frozenset(),
    null_class: frozenset = frozenset(),
    unpinned_strict: bool = True,
) -> list[str]:
    """Every disagreement in the findings `f`, one line each; empty means the run is sound. A column with a ledger row is graded against the row's delivery (a `known_defect` row may deliver its `today_delivery` instead, nothing else); one without is graded as not narrower than its catalog type and, unless `unpinned_strict` is off (a warehouse maps types by its own rules), of the same kind; a `columns:` override against the type it declares (`None`: not graded here)."""
    bad = []
    overrides = overrides or {}
    if f.get("dst_cols"):
        bad += [f"TYPE: source column `{m}` is absent from the delivered parquet" for m in f["missing"]]
    for col, st, _, dt in f.get("pairs", []) if check_types else []:
        nat = native.get(col)
        row = rows.get(nat) if nat else None
        if col in overrides:
            want = override_duck(overrides[col]) if overrides[col] else None
            if want is not None and want != dt:
                bad.append(f"TYPE: `{col}`: the `columns:` override declares {overrides[col]} ({want}), delivered {dt}")
            continue
        if (nat, dt) in NATIVE_FITS:
            continue
        if row and row.get("known_defect"):
            today = {arrow_to_duck(row.get(k), text_forms) for k in ("delivery", "today_delivery") if row.get(k)}
            if dt not in today:
                bad.append(f"TYPE: `{col}` ({nat}): its known_defect excuses only {sorted(t for t in today if t)}, delivered {dt}")
            continue
        want = arrow_to_duck(row["delivery"], text_forms) if row else None
        # A source the oracle reads as text (a wide numeric) is graded from its catalog type; other text is graded only when the catalog says text.
        src_t = (catalog_duck(nat) or (st if nat and TEXT_NATIVE.match(nat) else None)) if st == "VARCHAR" else st
        if want is not None and want != dt:
            bad.append(f"TYPE: `{col}` ({nat}): the type ledger delivers {row['delivery']} ({want}), delivered {dt}")
        elif want is None and src_t and (why := (unpinned_loss if unpinned_strict else type_loss)(src_t, dt)) is not None:
            unknown = "" if nat else "; the column has no declared source type, the oracle graded the scanner's reading of the query result"
            bad.append(f"TYPE: `{col}` source {src_t} delivered as {dt}: {why}{unknown}")
    if "src_count" in f:
        if f["src_count"] != f["dst_count"]:
            bad.append(f"COUNT(*): source {f['src_count']}, delivered {f['dst_count']}")
        for (col, *_), a, b in zip(f["pairs"], f["src_stats"], f["dst_stats"]):
            if col in null_class:  # a declared NULL-class defect (a NULL array loads as [])
                continue
            if a[0] != b[0]:
                bad.append(f"COUNT(`{col}`) (non-null): source {a[0]}, delivered {b[0]}")
            if a[1] != b[1] and col not in collapse:
                bad.append(f"COUNT(DISTINCT `{col}`): source {a[1]}, delivered {b[1]}")
        if f["only_src"] or f["only_dst"]:
            bad.append(
                f"VALUES: {f['only_src']} source row(s) not delivered, {f['only_dst']} delivered row(s) not in the "
                f"source; differing column(s) {f.get('diff_columns')} of {[p[0] for p in f['pairs']]}; "
                f"source-only {f['only_src_sample']}; "
                f"delivered-only {f['only_dst_sample']}"
            )
    parts, declared = f.get("part_rows", 0), f.get("manifest_rows", 0)
    if declared != parts:
        bad.append(f"COUNTER: this run's Success manifests declare {declared} rows, their parts hold {parts}")
    if "metrics_runs" in f:
        if f["metrics_runs"] == 0:
            bad.append("COUNTER: export_metrics has no success row for this run")
        elif f["metrics_rows"] != f.get("stream_rows", parts):
            bad.append(f"COUNTER: export_metrics.total_rows {f['metrics_rows']}, this run's declared parts hold {f.get('stream_rows', parts)}")
        if f["file_log_parts"] != f["declared_parts"]:
            bad.append(f"COUNTER: file_log records {f['file_log_parts']} of this run's {f['declared_parts']} declared part(s)")
        elif f["file_log_rows"] != parts:
            bad.append(f"COUNTER: file_log.row_count of the declared parts sums to {f['file_log_rows']}, they hold {parts}")
    return bad


#: The failure classes a test's `oracle_known_defect` may name: a predicate over one failure line.
KNOWN_DEFECT_CLASSES = {
    "delivered-only rows": lambda line: bool(re.match(r"VALUES: 0 source row\(s\) not delivered, [1-9]", line)) or bool(
        (m := re.match(r"COUNT\(.*: source (\d+), delivered (\d+)$", line)) and int(m.group(2)) > int(m.group(1))
    ),
    "undelivered rows": lambda line: bool(re.match(r"VALUES: [1-9]\d* source row\(s\) not delivered, 0 ", line)) or bool(
        (m := re.match(r"COUNT\(.*: source (\d+), delivered (\d+)$", line)) and int(m.group(2)) < int(m.group(1))
    ),
}


def known_defect_covers(cls: str, failures: list[str]) -> bool:
    """Whether every failure line is of the named known-defect class (an unknown class is a harness error)."""
    if cls not in KNOWN_DEFECT_CLASSES:
        raise ValueError(f"unknown known-defect class {cls!r}; one of {sorted(KNOWN_DEFECT_CLASSES)}")
    return bool(failures) and all(KNOWN_DEFECT_CLASSES[cls](f) for f in failures)


def _text_form_mismatches(parts: list[str], row_of: dict, forms: set[str], overrides: dict | None = None) -> list[str]:
    """A column the ledger delivers as a TEXT form must carry that form in its `rivet.text_form` field metadata; a `columns:` override is graded against its declared type instead."""
    import pyarrow.parquet as pq

    if not parts:
        return []
    schema = pq.read_schema(parts[0])
    bad = []
    for col, r in row_of.items():
        if r.get("known_defect") or r.get("delivery") not in forms or col not in schema.names or col in (overrides or {}):
            continue
        got = (schema.field(col).metadata or {}).get(b"rivet.text_form", b"").decode()
        if got != r["delivery"]:
            bad.append(f"TYPE: `{col}`: the ledger delivers text form {r['delivery']}, the part labels it {got or 'nothing'}")
    return bad


def _state_table(ora, spec: dict, name: str) -> str:
    """`st.<schema>.<name>` for the table rivet itself reads: `name` resolved through the state connection's search_path (a least-privilege role keeps its own schema), never the first of every schema holding a table of that name (a test's leftover schema, a `rivet_state_backup_v*` copy); asked of the state DB alone, since `duckdb_tables()` would enumerate every attached catalog (mongoc opened ~800 connections doing so)."""
    if not on_a_server(str(spec.get("state") or "")):
        return f"st.{name}"
    rows = ora.rows(
        "SELECT * FROM postgres_query('st', "
        + _lit("SELECT n.nspname::pg_catalog.text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
               f"WHERE c.oid = to_regclass({_lit(name)})")
        + ")"
    )
    return f"st.{rows[0][0]}.{name}" if rows else f"st.{name}"


def stream_parts(stream: dict, run_ids: list[str]) -> list[str]:
    """Every part a multi-table capture's run declared, across all its tables' destinations (and their `snapshot/` legs)."""
    out = []
    for d in stream["dirs"]:
        for root in (d, os.path.join(d, "snapshot")):
            names = [n for n in (os.listdir(root) if os.path.isdir(root) else []) if n.startswith("manifest-") and n.endswith(".json")]
            out += declared_parts(root, [n for n in names if _load(root, n).get("run_id") in run_ids])
    return out


def _counters(ora, spec: dict, new_parts: list[str], run_ids: list[str]) -> dict:
    """rivet's own ledger for this run: export_metrics success rows and the file_log rows of the declared parts (one table of a multi-table capture: its ledger names are `<table>/<part>`, its metrics row counts the whole stream)."""
    if not (spec.get("state") and run_ids):
        return {}
    ids = ", ".join(_lit(r) for r in run_ids)
    stream = spec.get("stream")
    # A capture's own parts are ledgered as `<table>/<part>`; its baseline (snapshot) parts under their own unique names.
    ledger = (lambda p: os.path.basename(p) if "snapshot" in p.split(os.sep) else f"{stream['table']}/{os.path.basename(p)}") if stream else os.path.basename
    names = "[" + ", ".join(_lit(ledger(p)) for p in new_parts) + "]::VARCHAR[]"
    match = "file_name" if stream else "regexp_extract(file_name, '[^/]+$')"
    runs, rows = ora.rows(
        f"SELECT count(*), coalesce(sum(total_rows), 0) FROM {_state_table(ora, spec, 'export_metrics')} "
        f"WHERE run_id IN ({ids}) AND status = 'success'"
    )[0]
    fl_parts, fl_rows = ora.rows(
        f"SELECT count(DISTINCT {match}), coalesce(sum(row_count), 0) "
        f"FROM {_state_table(ora, spec, 'file_log')} WHERE run_id IN ({ids}) "
        f"AND list_contains({names}, {match})"
    )[0]
    out = {"metrics_runs": runs, "metrics_rows": rows, "file_log_parts": fl_parts,
           "file_log_rows": fl_rows, "declared_parts": len(new_parts)}
    if stream:
        every = stream_parts(stream, run_ids)
        out["stream_rows"] = ora.scalar(f"SELECT count(*) FROM {_parts(ora, every, spec.get('format') or 'parquet')}") if every else 0
    return out


def _duck_blind(t) -> bool:
    """A parquet type DuckDB 1.5.5 reads short: Decimal256 (as DOUBLE), Time64(ns) and a zoned Timestamp(ns) (both at microseconds)."""
    import pyarrow as pa

    return (
        pa.types.is_decimal256(t)
        or (pa.types.is_time64(t) and t.unit == "ns")
        or (pa.types.is_timestamp(t) and t.unit == "ns" and t.tz is not None)
    )


def exact_text(table):
    """`table` with every column DuckDB would read short cast by pyarrow to its exact text."""
    import pyarrow as pa

    for i, f in enumerate(table.schema):
        if _duck_blind(f.type):
            table = table.set_column(i, f.name, table[f.name].cast(pa.string()))
    return table


def _parts(ora, files: list[str], fmt: str = "parquet") -> str:
    """A relation over the delivered `files`: parquet as written (never a hive path's value in place of the file's column; a column DuckDB reads short read by pyarrow as exact text), CSV as the text of its own header and cells (`""` is an empty string, an empty cell NULL)."""
    import pyarrow.parquet as pq

    if fmt == "csv":
        return (f"read_csv({_plist(files)}, header = true, all_varchar = true, delim = ',', quote = '\"', "
                "escape = '\"', allow_quoted_nulls = false, union_by_name = true)")
    if not any(_duck_blind(f.type) for f in pq.read_schema(files[0])):
        return f"read_parquet({_plist(files)}, union_by_name = true, hive_partitioning = false)"
    import pyarrow as pa

    table = exact_text(pa.concat_tables([pq.read_table(f) for f in files], promote_options="default"))
    view = f"parts_{next(_VIEWS)}"
    ora.db.register(view, table)
    return view


_VIEWS = itertools.count()


def _ndjson(ora, files: list[str], engine: str) -> str:
    """The change lines a `rivet cdc` run printed: each image's positions named by the CDC row's columns (Mongo `_id`, `document`; else the source's, in order) as their JSON text, with `__op`, `__pos`, `__seq`."""
    cols = Side.of(engine).image_columns(ora)
    img = "CASE WHEN json_extract_string(json, '$.op') = 'delete' THEN 'before' ELSE 'after' END"
    sel = ", ".join(f"json_extract_string(json, '$.' || {img} || '[{i}]') AS {_qi(c)}" for i, c in enumerate(cols))
    return (f"(SELECT {sel}, json_extract_string(json, '$.op') AS __op, CAST(json_extract(json, '$.pos') AS VARCHAR) AS __pos, "
            f"CAST(json_extract(json, '$.seq') AS BIGINT) AS __seq FROM read_ndjson_objects({_plist(files)}))")

#: The directory label rivet gives a partition_by bucket of NULL values.
HIVE_NULL = "__HIVE_DEFAULT_PARTITION__"


def csv_text(cols: list[tuple[str, str]]) -> str:
    """A projection of typed source columns to the text rivet's CSV writer documents for them (true/false, lower-case hex, hyphenated UUID); every other column as it is, compared by value."""
    def one(c: str, t: str) -> str:
        q = _qi(c)
        expr = {"BOOLEAN": f"CASE WHEN {q} THEN 'true' WHEN NOT {q} THEN 'false' END",
                "BLOB": f"lower(hex({q}))", "UUID": f"CAST({q} AS VARCHAR)"}.get(t, q)
        return f"{expr} AS {q}"

    return ", ".join(one(c, t) for c, t in cols) or "1"


def misfiled(ora, parts: list[str], col: str) -> list[str]:
    """A partition_by part whose `<col>=<label>` directory does not label its rows' values (the label is a prefix of the value's text; the NULL bucket holds NULLs only)."""
    label = f"regexp_extract(filename, {_lit('/' + re.escape(col) + '=([^/]+)/')}, 1)"
    n = ora.scalar(
        f"SELECT count(*) FROM (SELECT CAST({_qi(col)} AS VARCHAR) AS v, {label} AS b FROM "
        f"read_parquet({_plist(parts)}, filename = true, hive_partitioning = false, union_by_name = true)) "
        f"WHERE b = '' OR CASE WHEN b = {_lit(HIVE_NULL)} THEN v IS NOT NULL ELSE v IS NULL OR NOT starts_with(v, b) END"
    )
    return [f"PARTITION: {n} row(s) sit under a `{col}=` directory whose label does not match their value"] if n else []


def _meta_leg(ora, files: list[str], engine: str, snapshot: bool, fmt: str = "parquet") -> str:
    """One SELECT over `files` carrying `__op`, `__pos`, `__seq` and the change order `__ord` (a snapshot leg sorts first)."""
    rel = _ndjson(ora, files, engine) if fmt == "ndjson" else _parts(ora, files, fmt)
    have = {c for c, _ in _columns(ora, rel)}
    add = [] if "__op" in have else ["'snapshot' AS __op"]
    add += [] if "__pos" in have else ["'' AS __pos"]
    add += [] if "__seq" in have else ["-1::BIGINT AS __seq"]
    add.append("'' AS __ord" if snapshot else f"{pos_order(engine)} AS __ord")
    return f"SELECT *, {', '.join(add)} FROM {rel}"


def fill_text(value: object) -> str:
    """A manifest's `filled_columns` value as SQL: its text, or bytes from their hex."""
    if value == "null":
        return "NULL"
    if isinstance(value, dict) and "text" in value:
        return _lit(value["text"])
    if isinstance(value, dict) and "hex" in value:
        return f"unhex({_lit(value['hex'])})"
    raise Unreachable(f"a `filled_columns` value this grade cannot spell: {value!r}")


def renames_since(root: str, graded: list[str], snapshots: list[str]) -> dict[str, dict]:
    """The names the columns of each delivered part have now, by the names its file holds: every rename a manifest of `graded` (oldest first) states after the part was written; `snapshots` are older than all of them."""
    from .scenarios import success_part_names

    steps: list[tuple[str, str]] = []
    written: dict[str, int] = {p: 0 for p in snapshots}
    for name in graded:
        doc = _load(root, name)
        own = doc.get("renamed_columns") or []
        for i, part in enumerate(success_part_names(doc)):
            path = part if os.path.isabs(part) else os.path.join(os.path.dirname(os.path.join(root, name)), part)
            written[path] = len(steps) + sum((r.get("parts_before") or 0) <= i for r in own)
        steps += [(r["from"], r["to"]) for r in own]
    now: dict[str, dict] = {}
    for path, first in written.items():
        names: dict[str, str] = {}
        for old, new in steps[first:]:
            origin = next((o for o, n in names.items() if n == old), None)
            if origin is not None or old not in names:  # else the file's own `old` has left the name to a newer column
                names[origin or old] = new
        now[path] = {o: n for o, n in names.items() if o != n}
    return now


def older_legs(files: list[str], fills: dict, renamed: dict, types: dict, read) -> list[str]:
    """`read` over parquet `files`, each column under the name `renamed` says it has now, a part without a column of `fills` given the value its manifest states for the rows older than that column, as its type in `types`."""
    import pyarrow.parquet as pq

    alike: dict = {}
    for f in files:
        held = pq.read_schema(f).names
        names = {o: n for o, n in renamed.get(f, {}).items() if o in held}
        now = {names.get(c, c) for c in held}
        alike.setdefault((tuple(names.items()), tuple(c for c in fills if c not in now)), []).append(f)
    legs = []
    for (names, lacking), group in alike.items():
        given = "".join(f", CAST({fill_text(fills[c])} AS {types[c]}) AS {_qi(c)}" for c in lacking)
        spelled = f" RENAME ({', '.join(f'{_qi(o)} AS {_qi(n)}' for o, n in names)})" if names else ""
        leg = read(group)
        legs.append(f"SELECT *{spelled}{given} FROM ({leg})" if names or lacking else leg)
    return legs


def told_changes(ora, root: str, graded: list[str], parts: list[str], snaps: list[str]) -> tuple[dict, dict, dict] | None:
    """`(fills, renamed, types)` for [`older_legs`] as the manifests of `graded` state them, or None where they state no fill and no rename."""
    fills = {c["column"]: c["value"] for m in graded for c in _load(root, m).get("filled_columns") or []}
    renamed = renames_since(root, graded, snaps)
    if not fills and not any(renamed.values()):
        return None
    latest = [p for p in parts + snaps if not renamed[p]]
    types = dict(_columns(ora, "source_rows"))
    for older in (p for p in snaps + parts if renamed[p]):
        types |= {renamed[older].get(c, c): t for c, t in _columns(ora, _parts(ora, [older]))}
    types |= dict(_columns(ora, _parts(ora, latest))) if latest else {}
    return {c: v for c, v in fills.items() if c in types}, renamed, types


def _image(rel: str) -> str:
    """`rel` with every column as text: the form a source image is kept in."""
    return f"(SELECT CAST(COLUMNS(*) AS VARCHAR) FROM {rel})"


def write_image(ora, rel: str, path: str) -> None:
    """Write `rel` as a source image at `path` (a temp file renamed, so a reader never sees half of it)."""
    tmp = path + ".tmp.parquet"
    ora.db.sql(f"COPY {_image(rel)} TO {_lit(tmp)} (FORMAT parquet)")
    os.replace(tmp, path)
    if os.path.exists(path + ".missing"):
        os.remove(path + ".missing")


def changes_between(ora, base: str | None, upper: str | None, key: list[str], first_owes_all: bool = False) -> str | None:
    """The key texts of the rows changed between the source images `base` and `upper`; `None` when either image is unknown (with `first_owes_all`, a missing `base` owes every row of `upper`)."""
    b, u = image_state(base), image_state(upper)
    b = b or ("absent" if first_owes_all else None)
    if not (b and u):
        return None
    if u == "absent":
        return f"(SELECT {', '.join(f'NULL::VARCHAR AS {_qi(k)}' for k in key)} LIMIT 0)"
    return changed_keys(ora, base if b == "image" else None, f"read_parquet({_lit(upper)})", key)


def image_state(path: str | None) -> str | None:
    """`image` when `path` holds a source image, `absent` when the table did not exist when it was taken, else `None`."""
    if path and os.path.isfile(path):
        return "image"
    if path and os.path.isfile(path + ".missing"):
        return "absent"
    return None


def changed_keys(ora, image: str | None, cur: str, key: list[str]) -> str:
    """The key texts of the rows of `cur` (a relation or a later image) inserted or changed since the source image at `image` (over the columns both hold); every row when `image` is `None` (no table then)."""
    kl = ", ".join(_qi(k) for k in key)
    if image is None:
        return f"(SELECT {kl} FROM {_image(cur)})"
    old = f"read_parquet({_lit(image)})"
    have = {c for c, _ in _columns(ora, old)}
    common = ", ".join(_qi(c) for c, _ in _columns(ora, cur) if c in have)
    return f"(SELECT {kl} FROM (SELECT {common} FROM {_image(cur)} EXCEPT SELECT {common} FROM {old}))"


def delta_window(spec: dict, out_dir: str, graded: list[str]) -> tuple[dict, str | None]:
    """(this stream's delta record, the exclusive lower cursor bound for `out_dir`): where the stream's previous graded run ended when this destination was first graded; `None` for a stream with no graded run (every row is owed)."""
    path = spec.get("cursor_record")
    record = {"high": None, "col": None, "dest": {}}
    if path and os.path.isfile(path):
        with open(path) as f:
            record = json.load(f)
    low, col = record["dest"].setdefault(out_dir, [record["high"], record["col"]])
    if spec.get("consumed"):
        # The load deletes what it staged (`cleanup_source`): a run's own parts are all that remain, so it owes what came after the previous graded run.
        low, col = record["high"], record["col"]
    # A bound on another cursor column says nothing about this one (a column switch needs a state reset).
    latest = [w for w in ((_load(out_dir, n).get("source") or {}).get("extraction") or {} for n in graded) if w.get("cursor_column")]
    return record, low if not latest or latest[-1]["cursor_column"] == col else None


def save_delta_window(spec: dict, record: dict, graded: list[str]) -> None:
    """Record the cursor_high of this destination's latest graded manifest as where the stream's next run starts."""
    path = spec.get("cursor_record")
    for name in reversed(in_run_order(spec["out_dir"], graded)):
        w = (_load(spec["out_dir"], name).get("source") or {}).get("extraction") or {}
        if w.get("cursor_column") and w.get("cursor_high") is not None:
            record.update(high=str(w["cursor_high"]), col=w["cursor_column"])
            break
    if path:
        with open(path, "w") as f:
            json.dump(record, f)


def _mssql_captured(spec: dict, key: list[str]) -> str:
    """SQL Server's own change table, per key its latest captured LSN: a run owes what the capture job had harvested before it opened, not what the base table holds."""
    schema, leaf = (spec.get("table") or "").split(".", 1) if "." in (spec.get("table") or "") else ("dbo", spec.get("table") or "")
    ci = spec.get("capture_instance") or f"{schema}_{leaf}"
    keys = ", ".join(f"[{k}]" for k in key)
    sql = f"SELECT {keys}, CONVERT(varchar(max), MAX(__$start_lsn), 2) AS __lsn FROM cdc.[{ci}_CT] GROUP BY {keys}"
    return f"mssql_scan('ms', {_lit(sql)})"


def take_image(spec: dict) -> dict:
    """Write the source image a CDC export without a snapshot leg is graded from: the captured table as it stands before a run opens its stream (and, when `spec["anchor"]` is set, the stream's anchor)."""
    from .duck import Oracle

    path = spec["image"]
    _, _, renders, config = _prep(spec["engine"], True)
    with Oracle(config=config, **_attach(spec)) as ora:
        try:
            src, key, _ = _source(ora, spec, renders)
            src = Side.of(spec["engine"]).captured(spec, key) or src
            ora.db.sql(f"CREATE OR REPLACE TEMP TABLE source_rows AS SELECT * FROM {src}")
        except Exception as e:  # noqa: BLE001 — the captured table may not exist yet; every later row is then new
            if not absent(e):
                raise
            _mark_absent(path)
            return {"image": "absent", "anchor": record_anchor(ora, spec, path, [])}
        write_image(ora, "source_rows", path)
        return {"image": "image", "anchor": record_anchor(ora, spec, path, key)}


def _clear_image(base: str) -> None:
    """Remove the image at `base` in either form (parquet, or the absent-table marker)."""
    for p in (base, base + ".missing"):
        if os.path.exists(p):
            os.remove(p)


def _mark_absent(base: str) -> None:
    """Record at `base` that the table did not exist (nothing was there to owe)."""
    _clear_image(base)
    open(base + ".missing", "w").close()


def anchor_action(engine: str, held: bool | None, recorded: bool) -> str | None:
    """What the begin image says about the stream's anchor: `begin` (this run anchors at its open), `owe_all` (SQL Server reads its whole capture instance), `slot` (an existing PostgreSQL slot: this image plus the keys it holds), or `None` (keep what is recorded, or nothing is knowable)."""
    if held is None:
        return None
    if not held:
        return Side.of(engine).unheld
    if recorded:
        return None
    return Side.of(engine).found


def record_anchor(ora, spec: dict, begin: str, key: list[str]) -> str | None:
    """Record the stream's anchor at `spec["anchor"]` per `anchor_action`: held is whether the slot (PostgreSQL) or the checkpoint file exists before this run."""
    import shutil

    anchor, keys = spec.get("anchor"), spec.get("anchor_keys")
    if not anchor:
        return None
    engine, slot, ckpt = spec["engine"], spec.get("slot"), spec.get("checkpoint")
    held = Side.of(engine).anchor_held(ora, slot, ckpt)
    act = anchor_action(engine, held, image_state(anchor) is not None)
    if act is None:
        return None
    pending = None
    if act == "slot" and key and keys:
        try:
            pending = slot_keys(ora, slot, spec.get("table") or "", key)
        except Exception as e:  # noqa: BLE001 — a process holding the slot hides its pending changes: the anchor stays unknown
            if "is active for PID" not in str(e):
                raise
            return None
    if keys and os.path.exists(keys):
        os.remove(keys)
    if act == "owe_all" or image_state(begin) == "absent":
        _mark_absent(anchor)
    else:
        _clear_image(anchor)
        shutil.copyfile(begin, anchor)
    if pending is not None:
        write_keys(pending, key, keys)
    return act


def slot_exists(ora, slot: str) -> bool:
    """Whether PostgreSQL holds the replication slot `slot`."""
    sql = f"SELECT count(*) FROM pg_replication_slots WHERE slot_name = {_lit(slot)}"
    return bool(ora.scalar(f"SELECT * FROM postgres_query('pg', {_lit(sql)})"))


def slot_keys(ora, slot: str, table: str, key: list[str]) -> list[tuple[str, ...]]:
    """The key texts of `table`'s rows the slot holds changes for, from the server's own `test_decoding` text, peeked through a temporary copy whatever the slot's plugin (never consumed)."""
    sql = f"SELECT n.nspname::pg_catalog.text, c.relname::pg_catalog.text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = {_lit(table)}::pg_catalog.regclass"
    rel = ora.rows(f"SELECT * FROM postgres_query('pg', {_lit(sql)})")[0]
    copy = f"pg_copy_logical_replication_slot({_lit(slot)}, 'rivet_peek_' || md5(random()::text || clock_timestamp()::text), true, 'test_decoding')"
    peek = f"SELECT p.data FROM {copy} c, LATERAL pg_logical_slot_peek_changes(c.slot_name, NULL, NULL) p"
    return test_decoding_keys([r[0] for r in peek_rows(ora, f"SELECT * FROM postgres_query('pg', {_lit(peek)})")], tuple(rel), key)


PEEK_RACE = "could not map file"


def peek_rows(ora, sql: str, tries: int = 8, pause: float = 0.25) -> list:
    """`ora.rows(sql)` of a slot peek, retried while a concurrent DDL leaves the decoder unable to map a relation file."""
    for i in range(tries):
        try:
            return ora.rows(sql)
        except Exception as e:  # noqa: BLE001
            if PEEK_RACE not in str(e) or i + 1 == tries:
                raise
            time.sleep(pause)
    raise AssertionError("unreachable")


_TD_IDENT = r'"(?:[^"]|"")*"|[^\s".:\[]+'
_TD_ROW = re.compile(rf"^table ({_TD_IDENT})\.({_TD_IDENT}): (?:INSERT|UPDATE|DELETE): (.*)$", re.S)
_TD_COL = re.compile(rf"(old-key:|new-tuple:)|({_TD_IDENT})\[[^\]]*(?:\[\])*\]:('(?:[^']|'')*'|\S+)")


def _td_unquote(s: str, q: str) -> str:
    """A `test_decoding` identifier (`"`) or literal (`'`) as its text."""
    return s[1:-1].replace(q + q, q) if s.startswith(q) else s


def test_decoding_keys(lines: list[str], rel: tuple[str, str], key: list[str]) -> list[tuple[str, ...]]:
    """Every key (as text) `test_decoding` change lines name for relation `(schema, name)`: an UPDATE's old key and new tuple both."""
    out: set[tuple[str, ...]] = set()
    for line in lines:
        m = _TD_ROW.match(line)
        if not m or (_td_unquote(m.group(1), '"'), _td_unquote(m.group(2), '"')) != rel:
            continue
        groups: list[dict] = [{}]
        for t in _TD_COL.finditer(m.group(3)):
            if t.group(1):
                groups.append({})
            else:
                groups[-1][_td_unquote(t.group(2), '"')] = t.group(3)
        for g in groups:
            vals = [g.get(k) for k in key]
            if all(v is not None and v != "null" for v in vals):
                out.add(tuple(_td_unquote(v, "'") for v in vals))
    return sorted(out)


def write_keys(keys: list[tuple[str, ...]], cols: list[str], path: str) -> None:
    """Write key texts as a parquet of VARCHAR `cols` (a temp file renamed)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    tmp = path + ".tmp.parquet"
    pq.write_table(pa.table({c: pa.array([k[i] for k in keys], pa.string()) for i, c in enumerate(cols)}), tmp)
    os.replace(tmp, path)


def _value_findings(
    ora, engine: str, fmt: str, native: dict, rows: dict, src: str, dst: str | None, key: list[str], partial: list[str],
    overrides: dict | None = None, were: str | None = None,
) -> tuple[dict, dict, frozenset]:
    """The value leg every graded delivery shares (`were`: the MongoDB documents as they were before they changed under the run): (`compare`'s findings of `src` against `dst`, the type-ledger row per column, the columns a known defect collapses to BOOLEAN); what it could not cover is appended to `partial`."""
    side = Side.of(engine)
    src, dst = side.pair(ora, src, dst, were)
    bits, numbers = side.bits(native), side.numbers(native)
    row_of = {c: rows[n] for c, n in native.items() if n in rows}
    defects = {c: [x.strip("'") for x in r.get("defect_samples") or []] for c, r in row_of.items() if r.get("known_defect")}
    # Oracle: its source leg is the client-side `source` render; a DuckDB render (strftime: astronomical years) would grade a different calendar.
    # A CSV holds text: no DuckDB render applies to it; the source is rendered as the CSV writer documents its text.
    duck = {} if not side.scanned or fmt in ("csv", "ndjson") else {c: _render(r)["duck"] for c, r in row_of.items() if _render(r).get("duck")}
    canons = {c: _render(r)["canon"] for c, r in row_of.items() if _render(r).get("canon")}
    canons.update(side.canons(native, overrides or {}))
    verbatim = frozenset(
        c for c, n in native.items()
        if side.verbatim(n) or (TEXT_NATIVE.match(n) and c not in duck and c not in canons and c not in numbers)
    ) | side.exact
    if fmt in ("csv", "ndjson"):
        src = f"(SELECT {csv_text(_columns(ora, 'source_rows'))} FROM {src})"
    text_dest = frozenset(c for c, t in (overrides or {}).items() if override_duck(t or "") == "VARCHAR")
    f = compare(ora, src, dst, bits, numbers, defects, duck, canons, side.scanned, verbatim, key, text_dest)
    delivered = {d: t for _, _, d, t in f.get("pairs", [])}
    collapse = frozenset(c for c in defects if defects[c] and delivered.get(c) == "BOOLEAN")
    return f, row_of, collapse


def stdout_ledger(ora, spec: dict, printed: int) -> list[str]:
    """A stdout run writes no manifest and no part: its whole ledger is the one `export_metrics` success row it recorded since it began, which must count the rows it printed."""
    if not spec.get("state"):
        return []
    got = [r[0] for r in ora.rows(
        f"SELECT total_rows FROM {_state_table(ora, spec, 'export_metrics')} WHERE export_name = {_lit(spec['export'])} "
        f"AND status = 'success' AND CAST(run_at AS TIMESTAMPTZ) >= CAST({_lit(spec['since'])} AS TIMESTAMPTZ)"
    )]
    return [] if got == [printed] else [
        f"COUNTER: export_metrics records total_rows {got} in the success row(s) of this run, its stdout holds {printed} row(s)"]


def grade_stdout(spec: dict) -> dict:
    """Grade one `destination: stdout` run: the bytes it printed (kept by the harness at `spec["stdout"]`) against the whole source, and its `export_metrics` row against the rows they hold."""
    from .duck import Oracle

    partial: list[str] = []
    engine, fmt, printed = spec["engine"], spec.get("format") or "parquet", spec["stdout"]
    rows, forms, renders, config = _prep(engine, False)
    kw = {"state": spec["state"]} if spec.get("state") else {}
    with Oracle(config=config, **kw, **_attach(spec)) as ora:
        ora.db.sql("SET TimeZone = 'UTC'")
        src, key, native = _source(ora, spec, renders)
        ora.db.sql(f"CREATE OR REPLACE TEMP TABLE source_rows AS SELECT * FROM {src}{window_clause(ora, src, spec)}")
        key = spec.get("key") or key
        # No byte at all is a run that printed nothing: graded as an empty delivery, never as an unreadable file.
        dst = _parts(ora, [printed], fmt) if os.path.getsize(printed) else None
        n = ora.scalar(f"SELECT count(*) FROM {dst}") if dst else 0
        f, row_of, collapse = _value_findings(ora, engine, fmt, native, rows, "source_rows", dst, key, partial, spec.get("overrides"))
        extra = _text_form_mismatches([printed], row_of, forms, spec.get("overrides")) if dst and fmt == "parquet" else []
        extra += stdout_ledger(ora, spec, n)
    failures = grade_findings(f, rows, forms, native, Side.of(engine).typed and fmt == "parquet", spec.get("overrides") or {}, collapse)
    facts = {k: v for k, v in f.items() if k not in ("pairs", "dst_cols", "src_stats", "dst_stats")}
    out = {"failures": failures + extra, "notes": ["stdout: no manifest or part exists to compare"], "facts": facts, "key": key}
    if partial:
        out["partial"] = "; ".join(partial)
    return out


def grade(spec: dict) -> dict:
    """Grade one run: `{failures, notes, facts}` (plus `partial`: what a PASS did not cover)."""
    from .duck import Oracle
    from .value_diff import mongo_source

    notes: list[str] = []
    extra: list[str] = []
    partial: list[str] = []
    engine, cdc, cumulative = spec["engine"], spec["mode"] == "cdc", spec.get("cumulative", False)
    fmt = spec.get("format") or "parquet"
    out_dir, snap_dir = spec["out_dir"], spec["snapshot_dir"]
    low = None
    applied = (spec.get("plan_applied") or []) if spec.get("nothing_new") and not cumulative else []
    if applied:
        # A sealed plan replayed after an exit-0 apply of it owes nothing new: the delivery of that apply must still stand.
        spec = {**spec, "manifests": applied, "new_manifests": applied, "nothing_new": False}
        notes.append(f"a replay of a sealed plan that an earlier apply delivered to exit 0: nothing new owed; graded that apply's {len(applied)} manifest(s)")
    elif standing := standing_delivery(out_dir, spec.get("standing") or []):
        spec = {**spec, "manifests": standing, "new_manifests": standing, "nothing_new": False}
        notes.append(f"a `--resume` skipped an export a prior run completed: graded the {len(standing)} manifest(s) that run left")
    graded = in_run_order(out_dir, spec["manifests"])
    snaps = declared_parts(snap_dir, spec["snapshot_manifests"])
    others = superseded(spec.get("stream_dirs") or [], snap_dir, spec["snapshot_manifests"])
    snaps += [p for d in others for p in declared_parts(d["snapshot_dir"], d["snapshot_manifests"])]
    new_parts = declared_parts(out_dir, spec["new_manifests"]) + declared_parts(snap_dir, spec["new_snapshot_manifests"])
    run_ids, manifest_rows = manifest_facts(out_dir, spec["new_manifests"])
    ids, rows = manifest_facts(snap_dir, spec["new_snapshot_manifests"])
    run_ids, manifest_rows = run_ids + ids, manifest_rows + rows
    rows, forms, renders, config = _prep(engine, cdc)
    kw = {"state": spec["state"]} if spec.get("state") else {}
    with Oracle(config=config, **kw, **_attach(spec)) as ora:
        ora.db.sql("SET TimeZone = 'UTC'")
        changes = declared_parts(out_dir, graded) + [p for d in others for p in declared_parts(d["dir"], d["manifests"])] if cdc else []
        if fmt == "ndjson":
            # `rivet cdc` without `--output` prints its changes: every line this stream printed, kept by the harness.
            changes = [spec["ndjson"]] if os.path.isfile(spec["ndjson"]) and os.path.getsize(spec["ndjson"]) else []
        elif typed := Side.of(engine).id_typed(changes + snaps, lambda p: [c for c, _ in _columns(ora, _parts(ora, [p], fmt))]):
            # A stream over `_id` values of several BSON types names the type in every row and keys on both; only a new baseline adds the
            # column, and it delivers again what the files without it hold.
            spec = {**spec, "id_types": True}
            changes, snaps = [p for p in changes if p in typed], [p for p in snaps if p in typed]
        try:
            if fmt == "parquet" and not cdc and spec.get("query") and (held_parts := declared_parts(out_dir, graded)):
                spec = {**spec, "query": Side.of(spec["engine"]).told_apart(spec["query"], held_parts)}
            src, key, native = _source(ora, spec, renders)
            # One read of the source: each later DESCRIBE or scan would open fresh scanner connections (mongoc opened ~2k per test).
            held = without(ora, src, spec.get("retyped") or [])
            ora.db.sql(f"CREATE OR REPLACE TEMP TABLE source_rows AS SELECT {held} FROM {src}{window_clause(ora, src, spec)}")
        except Exception as e:  # noqa: BLE001 — a CDC pin run can precede the table it captures
            if not (cdc and not changes and not snaps and absent(e)):
                raise
            raise Unreachable(f"CDC: an empty stream over a table the source cannot read yet ({str(e)[:120]})") from e
        src = "source_rows"
        key = spec.get("key") or key
        if spec.get("retyped"):
            extra += one_typed(spec["retyped"], declared_parts(out_dir, graded) + snaps + [
                p for d in others for p in declared_parts(d["dir"], d["manifests"])])
            partial.append(f"column(s) {spec['retyped']} changed between runs of this export: every other column is graded")
        dst: str | None = None
        if cdc:
            if not key:
                raise Unreachable("CDC on a relation with no primary key (and no census key): its values cannot be folded per row")
            if fmt == "parquet" and (told := told_changes(ora, out_dir, graded, changes, snaps)):
                legs = older_legs(changes, *told, lambda ps: _meta_leg(ora, ps, engine, False))
                legs += older_legs(snaps, *told, lambda ps: _meta_leg(ora, ps, engine, True))
            else:
                legs = [_meta_leg(ora, changes, engine, False, fmt)] if changes else []
                legs += [_meta_leg(ora, snaps, engine, True, fmt)] if snaps else []
            kl = ", ".join(_qi(k) for k in key)
            fresh = changes if fmt == "ndjson" else declared_parts(out_dir, spec["new_manifests"])
            if fresh:
                ora.db.sql("CREATE OR REPLACE TEMP TABLE ev_new AS " + _meta_leg(ora, fresh, engine, False, fmt))
            extra += position_findings(ora, spec, "ev_new" if fresh else None, pos_order(engine), partial)
            if legs:
                ora.db.sql("CREATE OR REPLACE TEMP TABLE ev AS " + " UNION ALL BY NAME ".join(f"({x})" for x in legs))
                require_key(ora, "ev", key, "the change stream")
                ora.db.sql(
                    "CREATE OR REPLACE TEMP TABLE dst AS SELECT * EXCLUDE (__op, __pos, __seq, __ord, __rn) FROM "
                    f"(SELECT *, row_number() OVER (PARTITION BY {kl} ORDER BY __ord DESC, __seq DESC) AS __rn FROM ev) "
                    "WHERE __rn = 1 AND __op <> 'delete'"
                )
                dst = "dst"
            # A stream owes the whole source when it delivered a snapshot leg, or declares one and this is its first run.
            if not snaps and not (spec.get("snapshot") and not image_state(spec.get("base"))):
                as_text = ", ".join(f"CAST({_qi(k)} AS VARCHAR) AS {_qi(k)}" for k in key)
                touched = [f"SELECT DISTINCT {as_text} FROM ev"] if legs else []
                # Without a baseline the stream must hold every row changed between its previous successful run's start (else its anchor) and this run's.
                changed = changes_between(ora, spec.get("base"), spec.get("upper"), key)
                if changed is None and not image_state(spec.get("base")):
                    changed = changes_between(ora, spec.get("anchor"), spec.get("upper"), key)
                    if changed and os.path.isfile(spec.get("anchor_keys") or ""):
                        touched.append(f"SELECT {kl} FROM read_parquet({_lit(spec['anchor_keys'])})")
                if changed:
                    touched.append(f"SELECT {kl} FROM {changed}")
                elif legs:
                    partial.append("the stream's first graded run (no source image before an earlier run): only the keys it touched are graded")
                else:
                    raise Unreachable("CDC: the stream's first run delivered nothing, and no earlier source image says what it owed")
                on = " AND ".join(f"CAST(s.{_qi(k)} AS VARCHAR) = e.{_qi(k)}" for k in key)
                src = f"(SELECT s.* FROM {src} s SEMI JOIN ({' UNION '.join(touched)}) e ON {on})"
                notes.append(f"no snapshot leg: graded the keys the stream touched{' and every row changed since its previous run' if changed else ''}")
        else:
            if cumulative:
                record, low = delta_window(spec, out_dir, graded)
                windows = [(_load(out_dir, n).get("source") or {}).get("extraction") or {} for n in in_run_order(out_dir, graded)]
                windows = [w for w in windows if w.get("cursor_column") and w.get("cursor_high") is not None]
                if low is not None:
                    # The cursor this destination's runs read by now (a mode switch may change it), else the recorded one.
                    col = windows[-1]["cursor_column"] if windows else record["col"]
                    c = spec["cursor_expr"] if col == "_rivet_coalesced_cursor" and spec.get("cursor_expr") else _qi(col)
                    ora.db.sql(f"CREATE OR REPLACE TEMP TABLE got AS SELECT *, 0 AS __mseq FROM {src} LIMIT 0")
                    # A row at or below the bound is owed only if delivered anyway: matched by key (a cursor's text differs per reader), else by cursor.
                    ident = f"concat_ws(chr(31), {', '.join(f'CAST({_qi(k)} AS VARCHAR)' for k in key)})" if key else f"CAST({c} AS VARCHAR)"
                    src = (f"(SELECT * FROM {src} WHERE ({c} IS NOT NULL AND {_bound(c, '>', low, native.get(col))}) "
                           f"OR {ident} IN (SELECT {ident} FROM got))")
                if spec.get("settle") and windows:
                    # `settle:` holds young rows back: what lies below rivet's cursor_high is graded, and the row it stopped at must be a young one.
                    w = windows[-1]
                    c = spec["cursor_expr"] if w["cursor_column"] == "_rivet_coalesced_cursor" and spec.get("cursor_expr") else _qi(w["cursor_column"])
                    delivered = _bound(c, "<=", w["cursor_high"], native.get(w["cursor_column"]))
                    low_edge = _bound(c, ">", w["cursor_low"], native.get(w["cursor_column"])) if w.get("cursor_low") is not None else "TRUE"
                    this_run = f"{delivered} AND {low_edge}" if spec["new_manifests"] else "FALSE"
                    extra += settle_findings(ora, src, c, _qi(spec["settle"]["column"]) if spec["settle"].get("column") else c, delivered, this_run, spec)
                    src = f"(SELECT * FROM {src} WHERE {delivered})"
            told = told_changes(ora, out_dir, graded, declared_parts(out_dir, graded), []) if fmt == "parquet" and cumulative else None
            legs = []
            for i, ps in enumerate(declared_parts(out_dir, [m]) for m in graded):
                def read(files: list[str], run: int = i) -> str:
                    return f"SELECT *, {run} AS __mseq FROM {_parts(ora, files, fmt)}"
                legs += older_legs(ps, *told, read) if told else [read(ps)] if ps else []
            if legs:
                ora.db.sql("CREATE OR REPLACE TEMP TABLE got AS " + " UNION ALL BY NAME ".join(f"({x})" for x in legs))
                if key and (cumulative or spec.get("replay")):
                    require_key(ora, "got", key, "the delivered parts")
                if cumulative and key:
                    kl = ", ".join(_qi(k) for k in key)
                    extra += duplicate_deliveries(ora, "got", key, graded)
                    # A delta cannot express a delete: a key an EARLIER run delivered (graded then) that the source no longer holds is not owed.
                    fresh = [i for i, m in enumerate(graded) if m in spec["new_manifests"]] or [-1]
                    on = " AND ".join(f"CAST(s.{_qi(k)} AS VARCHAR) = CAST(g.{_qi(k)} AS VARCHAR)" for k in key)
                    dst = (f"(SELECT * EXCLUDE (__mseq, __rn) FROM (SELECT *, row_number() OVER "
                           f"(PARTITION BY {kl} ORDER BY __mseq DESC) AS __rn FROM got) g WHERE __rn = 1 AND "
                           f"(__mseq IN ({', '.join(map(str, fresh))}) OR EXISTS (SELECT 1 FROM source_rows s WHERE {on})))")
                else:
                    dst = "(SELECT * EXCLUDE (__mseq) FROM got)"
        rc = spec.get("range_column")
        if spec.get("replay") and rc and rc in {c for c, _ in _columns(ora, "source_rows")}:
            src = f"(SELECT * FROM {src} WHERE {range_window(rc, spec['ranges'])})"
        elif spec.get("replay") and not cumulative and dst and key:
            # A sealed plan's ranges were computed when it was planned; the source may have moved since. A `--resume` plans the
            # keys the source holds now (crates/rivet-pipeline/src/pipeline/chunked `replan_resumed_run`, keyset `plan_unread_tail`): a plain run's grade.
            kl = ", ".join(_qi(k) for k in key)
            on = " AND ".join(f"CAST(s.{_qi(k)} AS VARCHAR) = CAST(e.{_qi(k)} AS VARCHAR)" for k in key)
            src = f"(SELECT s.* FROM {src} s SEMI JOIN (SELECT DISTINCT {kl} FROM got) e ON {on})"
            partial.append("a sealed plan replays the chunk ranges it was planned with: the delivered rows are graded, completeness against the live source is not")
        were = mongo_source(ora, spec["url"], spec["database"], spec["documents_were"], name="mongo_rows_were") if spec.get("documents_were") else None
        f, row_of, collapse = _value_findings(ora, engine, fmt, native, rows, src, dst, key, partial, spec.get("overrides"), were)
        if spec.get("nothing_new") and not cumulative:
            if f["src_count"] == 0:
                notes.append("the source holds no row, and the run declared none")
            else:
                extra.append(f"DELIVERY: the run exited 0 and wrote no new Success manifest while the source holds {f['src_count']} row(s)")
        first = (_load(out_dir, graded[0]).get("source") or {}).get("extraction") or {} if graded and cumulative and not cdc else {}
        if first.get("cursor_low") is not None and f["only_src"] and low is None:
            extra.append(f"DELTA: the first run in this destination resumed from cursor_low {first['cursor_low']!r}, a cursor no graded run of this stream ended at")
        if cumulative and not cdc:
            save_delta_window(spec, record, graded)
        f["text_form"] = _text_form_mismatches(new_parts, row_of, forms, spec.get("overrides")) if fmt == "parquet" else []
        if spec.get("partition_by") and new_parts:
            extra += misfiled(ora, new_parts, spec["partition_by"])
        part_rows = ora.scalar(f"SELECT count(*) FROM {_parts(ora, new_parts, fmt)}") if new_parts else 0
        f.update(part_rows=part_rows, manifest_rows=manifest_rows, **_counters(ora, spec, new_parts, run_ids))
        if spec.get("ledger_unrecorded") and f.get("metrics_runs") == 0:
            for k in ("metrics_runs", "metrics_rows", "file_log_parts", "file_log_rows", "declared_parts", "stream_rows"):
                f.pop(k, None)
            partial.append(spec["ledger_unrecorded"])
    failures = grade_findings(f, rows, forms, native, Side.of(engine).typed and fmt == "parquet", spec.get("overrides") or {}, collapse)
    failures += (f.get("text_form") or []) + extra
    facts = {k: v for k, v in f.items() if k not in ("pairs", "dst_cols", "src_stats", "dst_stats")}
    if applied:
        facts["replay_graded_by_earlier_apply"] = applied
    out = {"failures": failures, "notes": notes, "facts": facts, "key": key}
    if partial:
        out["partial"] = "; ".join(partial)
    return out


def without(ora, rel: str, columns: list[str]) -> str:
    """The select list of `rel` with `columns` left out, in any case."""
    lost = {c.lower() for c in columns}
    gone = [_qi(c) for c, _ in _columns(ora, rel) if c.lower() in lost] if lost else []
    return f"* EXCLUDE ({', '.join(gone)})" if gone else "*"


def one_typed(columns: list[str], parts: list[str]) -> list[str]:
    """A finding per column of `columns` that `parts` all hold under one type of file and source, or none holds: a column declared retyped that never changed."""
    import pyarrow.parquet as pq

    held = {c.lower(): set() for c in columns}
    for part in parts:
        fields = {f.name.lower(): f for f in pq.read_schema(part)}
        for name, types in held.items():
            field = fields.get(name)
            native = ((field.metadata if field else None) or {}).get(b"rivet.native_type", b"").decode()
            types.add(f"{field.type} {native}".strip() if field else "no such column")
    return [f"RETYPED: `{c}` is declared retyped, the parts hold {sorted(types) or 'no such column'}" for c, types in held.items() if len(types) < 2]


def _retyped_self_test() -> None:
    """A retyped column is left out of the source in any case, and one the parts hold under one type is a finding."""
    import tempfile

    with _Mem() as ora, tempfile.TemporaryDirectory() as d:
        parts = []
        import pyarrow as pa
        import pyarrow.parquet as pq

        for i, value in enumerate(("'AB'::BLOB", "'AB'")):
            parts.append(os.path.join(d, f"{i}.parquet"))
            ora.db.sql(f"COPY (SELECT 1 AS id, {value} AS \"W\") TO '{parts[-1]}' (FORMAT parquet)")
        both = _parts(ora, [parts[0]])
        assert without(ora, both, ["w"]) == '* EXCLUDE ("W")' and without(ora, both, ["x"]) == without(ora, both, []) == "*"
        assert one_typed(["w"], parts) == []
        told = [os.path.join(d, f"told-{native}.parquet") for native in ("interval", "text")]
        for path in told:
            native = os.path.basename(path)[5:-8].encode()
            pq.write_table(pa.table([["x"]], schema=pa.schema([pa.field("w", pa.string(), metadata={"rivet.native_type": native})])), path)
        assert one_typed(["w"], told) == [] and len(one_typed(["w"], told[:1] * 2)) == 1
        assert [f.split(",")[0] for f in one_typed(["w", "id", "gone"], parts)] == [
            "RETYPED: `id` is declared retyped", "RETYPED: `gone` is declared retyped"]
        assert len(one_typed(["w"], parts[:1])) == 1
        later = os.path.join(d, "later.parquet")
        pq.write_table(pa.table({"new": [1]}), later)
        assert one_typed(["new"], [parts[0], later]) == [] and len(one_typed(["new"], [later])) == 1


def _superseded_self_test() -> None:
    """A snapshot in this destination replaces what an earlier destination of the stream finished before it; what finished later, and every delivery when this one holds no snapshot, still counts."""
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        for name, at in (("before", "2026-11-10T00:01:00Z"), ("here", "2026-11-10T00:02:00Z"), ("after", "2026-11-10T00:03:00Z")):
            with open(os.path.join(d, name), "w") as fh:
                json.dump({"finished_at": at}, fh)
        other = [{"dir": d, "manifests": ["before", "after"], "snapshot_dir": d, "snapshot_manifests": ["before"]}]
        assert superseded(other, d, ["here"]) == [{"dir": d, "manifests": ["after"], "snapshot_dir": d, "snapshot_manifests": []}]
        assert superseded(other, d, []) == other


def settle_findings(ora, rel: str, cursor: str, column: str, delivered: str, this_run: str, spec: dict) -> list[str]:
    """What a `settle:` run got wrong about its window: a row past `delivered` that was old enough when the run began and has no young row at or before it, or a row `this_run` delivered that is young even now."""
    aged_since = f"CAST({_lit(spec['since'])} AS TIMESTAMPTZ) - to_seconds({int(spec['settle']['after_secs'])})"
    held = ora.scalar(
        f"WITH held_back AS (SELECT {cursor} AS c, coalesce(CAST({column} AS TIMESTAMPTZ) < {aged_since}, TRUE) AS aged "
        f"FROM {rel} WHERE {cursor} IS NOT NULL AND NOT ({delivered})) "
        "SELECT count(*) FROM held_back h WHERE aged AND NOT EXISTS (SELECT 1 FROM held_back y WHERE NOT y.aged AND y.c <= h.c)"
    )
    early = ora.scalar(f"SELECT count(*) FROM {rel} WHERE {this_run} AND CAST({column} AS TIMESTAMPTZ) > now() - to_seconds({int(spec['settle']['after_secs'])})")
    out = [f"SETTLE: {held} row(s) older than the window, with no young row before them, were held back"] if held else []
    return out + ([f"SETTLE: {early} row(s) younger than the window were delivered"] if early else [])


def duplicate_deliveries(ora, rel: str, key: list[str], graded: list[str]) -> list[str]:
    """One finding per key a single manifest of `rel` (rows tagged `__mseq`, the index into `graded`) delivered more than once."""
    kl = ", ".join(_qi(k) for k in key)
    shown = ", ".join(f"coalesce(CAST({_qi(k)} AS VARCHAR), 'NULL')" for k in key)
    rows = ora.rows(
        f"SELECT __mseq, concat_ws(', ', {shown}), count(*) FROM {rel} GROUP BY __mseq, {kl} HAVING count(*) > 1 ORDER BY 1, 2 LIMIT 5"
    )
    return [f"DELIVERY: manifest `{graded[m]}` delivered key ({k}) {n} times in one run" for m, k, n in rows]


def _prep(engine: str, cdc: bool) -> tuple[dict, set[str], dict, dict]:
    """(ledger rows, TEXT forms, source-side renders, DuckDB config) for one session over `engine`."""
    rows, forms = ledger(engine, "cdc" if cdc else "batch")
    as_text = server_text(engine)
    renders = {
        n: _render(r).get("server")
        or (as_text if r.get("delivery") in forms or r.get("delivery") == "server_text" or r.get("refuses") else None)
        for n, r in rows.items()
    }
    renders = {n: e for n, e in renders.items() if e}
    renders.update({f"source:{n}": _render(r)["source"] for n, r in rows.items() if _render(r).get("source")})
    renders.update(Side.of(engine).server_renders(rows, forms))
    # Two threads: every live test runs this, and a scanner opens a connection per thread.
    return rows, forms, renders, {"threads": 2, **Side.of(engine).config}


#: Columns a warehouse load adds beside the source's.
WAREHOUSE_META = ("__is_deleted", "__op", "__pos", "__seq", "_rivet_")


def _clickhouse(load: dict, password: str, sql: str) -> str:
    """A DuckDB relation over ClickHouse's own answer to `sql`, fetched as Parquet over HTTP."""
    from urllib.parse import quote, urlsplit

    u = urlsplit(load.get("url") or "http://127.0.0.1:8123")
    auth = f"user={quote(str(load.get('user') or 'default'))}&password={quote(password)}"
    return f"read_parquet('{u.scheme}://{u.netloc}/?{auth}&query={quote(sql + ' FORMAT Parquet')}')"


def bq_table_types(ora, fq: str) -> list[str]:
    """The BigQuery `table_type` of `project.dataset.table` (a VIEW is no storage-API table); empty when the table or its dataset does not exist."""
    proj, ds, leaf = fq.split(".")
    sql = f"SELECT table_type FROM `{proj}.{ds}`.INFORMATION_SCHEMA.TABLES WHERE table_name = '{leaf}'"
    try:
        return [r[0] for r in ora.rows(f"SELECT * FROM bigquery_query('bq', {_lit(sql)})")]
    except Exception as e:  # noqa: BLE001
        if "Not found: Dataset" in str(e):
            return []
        raise


def absent_table(target: str, fq: str, n_src: int, notes: list[str], detail: str = "", unfinished: bool = False) -> dict:
    """The verdict on a warehouse table that does not exist: a pass when the export's prefix holds manifests and none is Success (`unfinished`: nothing was owed yet), a FAIL while the source holds rows (ClickHouse: always), else a named skip."""
    if unfinished:
        return {"failures": [], "notes": [*notes, "no run under the export's prefix is Success: the load owes no table, and there is none"]}
    if n_src or Target.of(target).owes_empty:
        return {"failures": [f"WAREHOUSE {target} `{fq}`: the table does not exist while the source holds {n_src} row(s){detail}"], "notes": notes}
    return {"skip": f"`{fq}` does not exist and the source holds no row: nothing to compare", "notes": notes}


def recipe_load(n: int) -> dict:
    """The verdict on the load of a `cdc.backfill` recipe: its CDC export's stream carries its rows into the table they share, so the invocation records one load of that table at most."""
    if n > 1:
        return {"failures": [f"WAREHOUSE: the invocation recorded {n} loads of one table: the backfill recipe was loaded beside its stream"], "notes": []}
    return {"failures": [], "notes": ["a `cdc.backfill` recipe is no load target: only its stream's load is recorded"]}


@dataclasses.dataclass(frozen=True)
class Loaded:
    """What a warehouse is asked about: the session, the spec and its `load` block, the recorded table, and the source side it is graded against."""

    ora: object
    spec: dict
    load: dict
    fq: str
    leaf: str
    n_src: int
    notes: list[str]
    rows: dict
    native: dict


@dataclasses.dataclass(frozen=True)
class Landed:
    """What a load left: the table's relation, its column types where the store's own catalog gave them, and an uncompacted buffer beside it (`base`: the table itself exists)."""

    rel: str
    types: dict = dataclasses.field(default_factory=dict)
    buffered: bool = False
    base: bool = True
    buffer_rel: str = ""


class Target(PerWarehouse):
    """What the grader asks of one warehouse.

    `owes_empty` says that a load of no row still leaves a table, `ledgered` that the ledger's CDC rows name the type
    a column lands as, and `counts_ns` that a nanosecond timestamp lands as its count.
    """

    owes_empty = False
    ledgered = False
    counts_ns = False

    def session(self, oracle, load: dict):
        """The `duck.Oracle` class with what reaches it filled in."""
        return oracle

    def unreachable(self, error: Exception) -> str | None:
        """The named skip of a session that found no credential."""
        return None

    @abc.abstractmethod
    def recorded(self, load: dict, leaf: str) -> str:
        """The predicate on `load_run.target_table` that names this export's table."""

    @abc.abstractmethod
    def landed(self, of: Loaded) -> Landed | dict:
        """The table a load left, or the verdict when there is none to compare."""

    def renamed(self, cols: list[str], held: set[str]) -> dict[str, str]:
        """Each source column it holds under another name."""
        return {}

    def typed_pairs(self, ora, fq: str, pairs: list[tuple]) -> list[tuple]:
        """The compared column pairs, each delivered type as the store's own catalog has it."""
        return pairs


class BigQueryTarget(Target):
    """BigQuery."""

    engine = "bigquery"
    counts_ns = True

    def session(self, oracle, load: dict):
        """Its project and dataset."""
        return functools.partial(oracle, bigquery=True, bq_project=str(load.get("project") or ""), bq_dataset=str(load.get("dataset") or ""))

    def unreachable(self, error: Exception) -> str | None:
        """No application default credentials."""
        if any(k in str(error).lower() for k in ("credential", "permission", "unauthenticated", "default credentials")):
            return f"BigQuery unreachable ({str(error)[:160]}): set BIGQUERY_TEST_PROJECT, RIVET_TEST_GCS_BUCKET and gcloud ADC"
        return None

    def recorded(self, load: dict, leaf: str) -> str:
        """`<project>.<dataset>.<table>`."""
        return f"ends_with(target_table, {_lit('.'.join(('', str(load.get('dataset')), leaf)))})"

    def landed(self, of: Loaded) -> Landed | dict:
        """The table through the Storage API, or a view through a query job."""
        ora, load, fq, leaf, n_src, notes = of.ora, of.load, of.fq, of.leaf, of.n_src, of.notes
        ds = str(load.get("dataset"))
        # One catalog listing (seconds); a BigQuery query job costs ~10 s, a storage read ~2 s and reads tables only.
        tables = {r[0] for r in ora.rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'bq'")}
        if leaf not in tables and not bq_table_types(ora, fq):
            return absent_table(self.engine, fq, n_src, notes)
        rel = f"bq.{ds}.{leaf}" if leaf in tables else f"bigquery_query('bq', {_lit(f'SELECT * FROM `{fq}`')})"
        base, buffered = True, f"{leaf}__changes" in tables
        buffer_rel = f"bq.{ds}.{leaf}__changes"
        if buffered:
            # `<table>__changes` beside a VIEW is the changelog+view layout (the view is the current state);
            # beside a base TABLE (or no base yet) it is base_buffer's uncompacted buffer.
            kind = bq_table_types(ora, fq)
            buffered = kind != ["VIEW"]
            base = bool(kind)
            if buffered and not base:
                return {"skip": f"`{fq}__changes` holds a base_buffer buffer beside no base table: a base dropped from under the stream cannot be told from rows never loaded"}
            if not buffered:
                rel = f"bigquery_query('bq', {_lit(f'SELECT * FROM `{fq}`')})"  # a view has no storage-API read
        return Landed(rel, buffered=buffered, base=base, buffer_rel=buffer_rel)

    def renamed(self, cols: list[str], held: set[str]) -> dict[str, str]:
        """A look-alike letter lands as its Latin one."""
        return landed_names(cols, held)

    def typed_pairs(self, ora, fq: str, pairs: list[tuple]) -> list[tuple]:
        """A zoned column read as TIMESTAMP is asked of the catalog."""
        if not any(st == "TIMESTAMP WITH TIME ZONE" and dt == "TIMESTAMP" for _, st, _, dt in pairs):
            return pairs
        # DuckDB's BigQuery reader types TIMESTAMP and DATETIME alike; BigQuery's own catalog tells them apart.
        proj, ds_, tbl = fq.split(".")
        sql = f"SELECT column_name, data_type FROM `{proj}.{ds_}`.INFORMATION_SCHEMA.COLUMNS WHERE table_name = '{tbl}'"
        try:
            info = ora.rows(f"SELECT * FROM bigquery_query('bq', {_lit(sql)})")
        except Exception:  # noqa: BLE001 — one retry: a BigQuery query job can time out transiently
            info = ora.rows(f"SELECT * FROM bigquery_query('bq', {_lit(sql)})")
        zoned = {n for n, t in info if t == "TIMESTAMP"}
        return [(s_, st, d, "TIMESTAMP WITH TIME ZONE" if d in zoned and dt == "TIMESTAMP" else dt) for s_, st, d, dt in pairs]


class SnowflakeTarget(Target):
    """Snowflake."""

    engine = "snowflake"

    def session(self, oracle, load: dict):
        """Its account and key."""
        return functools.partial(oracle, snowflake={k: load.get(k) for k in ("account", "user", "private_key_path", "database", "warehouse")})

    def recorded(self, load: dict, leaf: str) -> str:
        """`<database>.<schema>.<table>`."""
        return f"ends_with(target_table, {_lit('.'.join(('', str(load.get('schema')), leaf)))})"

    def landed(self, of: Loaded) -> Landed | dict:
        """The table or view, every column under the source's own spelling."""
        ora, spec, fq, leaf, n_src, notes = of.ora, of.spec, of.fq, of.leaf, of.n_src, of.notes
        sf_db, sf_schema = fq.split(".")[:2]
        sql = (f"SELECT table_name, table_type FROM {sf_db}.INFORMATION_SCHEMA.TABLES "
               f"WHERE table_schema = {_lit(sf_schema.upper())} AND table_name IN ({_lit(leaf.upper())}, {_lit(leaf.upper() + '__CHANGES')}, {_lit(leaf.upper() + '__CHANGES__MERGING')})")
        kinds = dict(ora.rows(f"SELECT * FROM {ora.snowflake(sql)}"))
        if leaf.upper() not in kinds:
            return absent_table(self.engine, fq, n_src, notes, f" (the schema holds {sorted(kinds)})")
        # Snowflake folds an unquoted name to upper case; each column is read under the source's own spelling.
        spelled = {c.upper(): c for c, _ in _columns(ora, "source_rows")}

        def sf_relation(name: str) -> str:
            """The Snowflake table `name` of this schema, every column renamed to the source's spelling."""
            catalog = (f"SELECT column_name FROM {sf_db}.INFORMATION_SCHEMA.COLUMNS WHERE table_schema = "
                       f"{_lit(sf_schema.upper())} AND table_name = {_lit(name.upper())} ORDER BY ordinal_position")
            cols = [r[0] for r in ora.rows(f"SELECT * FROM {ora.snowflake(catalog)}")]
            named = ", ".join(f"{_qi(c)} AS {_qi(spelled.get(c, c.lower()))}" for c in cols)
            return f"(SELECT {named} FROM {ora.snowflake(f'SELECT * FROM {sf_db}.{sf_schema}.{name}')})"

        rel = sf_relation(leaf)
        # `<table>__changes` beside a VIEW is the changelog+view layout; beside a base TABLE it is base_buffer's uncompacted buffer.
        buffered = leaf.upper() + "__CHANGES" in kinds and kinds[leaf.upper()] != "VIEW"
        buffer_rel = sf_relation(f"{leaf}__changes") if buffered else ""
        if spec.get("verb") == "compact" and leaf.upper() + "__CHANGES__MERGING" in kinds:
            return {"failures": [f"WAREHOUSE snowflake `{fq}`: `rivet compact` exited 0 and left `{leaf}__changes__merging` behind"], "notes": notes}
        return Landed(rel, buffered=buffered, buffer_rel=buffer_rel)


class ClickHouseTarget(Target):
    """ClickHouse."""

    engine = "clickhouse"
    owes_empty = True
    ledgered = True

    def recorded(self, load: dict, leaf: str) -> str:
        """`<database>.<table>`."""
        return f"ends_with(target_table, {_lit('.'.join((load.get('database') or 'default', leaf)))})"

    def landed(self, of: Loaded) -> Landed | dict:
        """The table over HTTP, with each type DuckDB cannot read from Parquet sent as text."""
        ora, spec, load, fq, leaf, n_src, notes = of.ora, of.spec, of.load, of.fq, of.leaf, of.n_src, of.notes
        db = str(load.get("database") or "default")
        password = spec.get("password") or ""
        if load.get("ca_file"):
            ora.db.sql(f"SET ca_cert_file = {_lit(str(load['ca_file']))}")
        cols = ora.rows(f"SELECT * FROM {_clickhouse(load, password, f'SELECT name, type FROM system.columns WHERE database = {_lit(db)} AND table = {_lit(leaf)}')}")
        wh_types = {n: t for n, t in cols}
        # ClickHouse ships a binary String as invalid UTF-8; read it as the hex the source canon uses.
        blobs = [c for c, t in _columns(ora, "source_rows") if t == "BLOB" and "String" in wh_types.get(c, "")]
        wide = {c for c, t in wh_types.items() if (m := re.search(r"Decimal\((\d+)", t)) and int(m.group(1)) > 38}
        wide |= {c for c, t in wh_types.items() if (m := re.search(r"DateTime64\((\d+)", t)) and int(m.group(1)) > 6}
        blob_lists = [c for c, n in of.native.items() if (of.rows.get(n) or {}).get("delivery") == "List(Binary)" and "String" in wh_types.get(c, "")]
        uuid_lists = [c for c, t in wh_types.items() if t.startswith("Array(") and "UUID" in t]
        uuid_scalars = [c for c, t in wh_types.items() if not t.startswith("Array(") and "UUID" in t]
        sel = ", ".join(
            f"hex(`{c}`) AS `{c}`" if c in blobs else f"arrayMap(x -> hex(x), `{c}`) AS `{c}`" if c in blob_lists
            else f"arrayMap(x -> toString(x), `{c}`) AS `{c}`" if c in uuid_lists else f"toString(`{c}`) AS `{c}`" if c in uuid_scalars
            else f"toString(`{c}`) AS `{c}`" if c in wide else f"`{c}`" for c in wh_types
        )
        rel = _clickhouse(load, password, f"SELECT {sel} FROM `{db}`.`{leaf}`")
        if blobs or blob_lists or uuid_lists or uuid_scalars:
            unhexed = [f"unhex(CAST({_qi(c)} AS VARCHAR)) AS {_qi(c)}" for c in blobs]
            unhexed += [f"list_transform({_qi(c)}, x -> unhex(x)) AS {_qi(c)}" for c in blob_lists]
            unhexed += [f"list_transform({_qi(c)}, x -> CAST(x AS UUID)) AS {_qi(c)}" for c in uuid_lists]
            unhexed += [f"CAST({_qi(c)} AS UUID) AS {_qi(c)}" for c in uuid_scalars]
            rel = f"(SELECT * REPLACE ({', '.join(unhexed)}) FROM {rel})"
        if not wh_types:
            return absent_table(self.engine, fq, n_src, notes, f" (ClickHouse database `{db}`)", bool(spec.get("unfinished")))
        return Landed(rel, wh_types)


class IcebergTarget(Target):
    """Iceberg."""

    engine = "iceberg"

    def recorded(self, load: dict, leaf: str) -> str:
        """The table's URL."""
        return "contains(target_table, '://')"

    def landed(self, of: Loaded) -> Landed | dict:
        """The table on a local disk."""
        ora, fq, n_src, notes = of.ora, of.fq, of.n_src, of.notes
        if not fq.startswith("file://"):
            return {"skip": f"`{fq}` is no local table: the rig oracle reads Iceberg tables on a local disk"}
        at = fq.removeprefix("file://")
        if not os.path.isfile(os.path.join(at, "metadata", "version-hint.text")):
            return absent_table(self.engine, fq, n_src, notes)
        ora.db.sql("INSTALL iceberg; LOAD iceberg")
        return Landed(f"iceberg_scan({_lit(at)})")


def load_run_filter(spec: dict) -> str:
    """This export's `load_run` rows: rivet keys them by the table it loads (the source table, else the export
    name, a schema dot folded to `_`) and by `<dataset>.<table>`, never by the export name."""
    load = spec["load"]
    leaf = str(spec.get("table") or spec["export"]).replace(".", "_")
    return f"export_name = {_lit(leaf)} AND {Target.of(str(load.get('target'))).recorded(load, leaf)}"


LAST_ZONE_LESS_RELEASE = (0, 32, 2)


@functools.lru_cache(maxsize=None)
def release_version(binary: str) -> tuple[int, ...]:
    """The version triple a pinned release binary names in `--version`; a binary that names none is an error."""
    p = subprocess.run([binary, "--version"], capture_output=True, text=True, timeout=60)
    m = re.search(r"\b(\d+)\.(\d+)\.(\d+)\b", p.stdout)
    if p.returncode or not m:
        raise ValueError(f"`{binary} --version` names no version: {(p.stdout or p.stderr).strip()!r}")
    return tuple(int(x) for x in m.groups())


def zone_less(t: str) -> str:
    """`t` as a release before the UTC change created the column: `DateTime64(p)` for `DateTime64(p, 'UTC')`."""
    return re.sub(r"DateTime64\((\d+), 'UTC'\)", r"DateTime64(\1)", t)


def created_zone_less(spec: dict) -> bool:
    """True when a release at or before LAST_ZONE_LESS_RELEASE, named by the cell as having loaded this export, may have created the table."""
    return any(release_version(b) <= LAST_ZONE_LESS_RELEASE for b in spec.get("released_by") or [])


def clickhouse_type_findings(ch_of: dict, row_of: dict, wh_types: dict, native: dict, key: list[str], legacy: bool, overrides: dict) -> list[str]:
    """One line per column whose ClickHouse type is none the ledger allows; a naive timestamp may be zone-less only when `legacy`; a `columns:` override column is not the ledger's."""
    bad: list[str] = []
    for col, r in ch_of.items():
        want, got = r.get("clickhouse"), wh_types.get(col)
        if not want or got is None or col in overrides:
            continue
        marked = r.get("clickhouse_defect") or r.get("known_defect") or row_of.get(col, {}).get("known_defect")
        allowed = {want, r.get("today_clickhouse")} if marked else {want}
        delivery = str(r.get("delivery") or "")
        if legacy and delivery.startswith("Timestamp(") and '"UTC"' not in delivery:
            allowed |= {zone_less(w) for w in allowed if w}
        if not any(got == w or (col in key and w == f"Nullable({got})") for w in allowed if w):
            bad.append(f"TYPE: `{col}` ({native[col]}): the ledger loads ClickHouse {sorted(w for w in allowed if w)}, the table has {got}")
    return bad


def grade_load(spec: dict) -> dict:
    """Grade the warehouse table a `rivet load` (or `compact`) left: its live rows against the source, per column like a run."""
    from .duck import Oracle

    engine, cdc = spec["engine"], spec["mode"] == "cdc"
    load = spec["load"]
    target = str(load.get("target"))
    store = Target.every().get(target)
    if store is None:
        return {"skip": f"load target `{target}`: the rig oracle grades clickhouse, bigquery, snowflake and iceberg"}
    rows, forms, renders, config = _prep(engine, cdc)
    kw = {"state": spec["state"]} if spec.get("state") else {}
    notes: list[str] = []
    partial: list[str] = []
    with ExitStack() as held:
        try:
            ora = held.enter_context(store.session(Oracle, load)(config=config, **kw, **_attach(spec)))
        except Exception as e:  # noqa: BLE001 — an absent warehouse credential is a named skip, never a pass
            if why := store.unreachable(e):
                return {"skip": why}
            raise
        ora.db.sql("SET TimeZone = 'UTC'")
        mine = load_run_filter(spec)
        if spec.get("recipe"):
            return recipe_load(ora.scalar(
                f"SELECT count(*) FROM {_state_table(ora, spec, 'load_run')} WHERE {mine} "
                f"AND CAST(finished_at AS TIMESTAMPTZ) >= CAST({_lit(spec['since'])} AS TIMESTAMPTZ)"
            ))
        loaded = ora.rows(
            f"SELECT target_table FROM {_state_table(ora, spec, 'load_run')} "
            f"WHERE {mine} AND status = 'success' ORDER BY finished_at DESC LIMIT 1"
        )
        if not loaded:
            return {"failures": [f"WAREHOUSE: no successful load_run row for export `{spec['export']}` ({mine})"], "notes": notes}
        fq = loaded[0][0]
        leaf = fq.split(".")[-1]

        def held(spec: dict) -> tuple[list[str], dict]:
            """Read the source once into `source_rows`; its key and native types."""
            src, key, native = _source(ora, spec, renders)
            ora.db.sql(f"CREATE OR REPLACE TEMP TABLE source_rows AS SELECT * FROM {src}{window_clause(ora, src, spec)}")
            return key, native

        key, native = held(spec)
        key = spec.get("key") or key or projected_key(ora, spec, renders)
        src = "source_rows"
        n_src = ora.scalar("SELECT count(*) FROM source_rows")
        found = store.landed(Loaded(ora, spec, load, fq, leaf, n_src, notes, rows, native))
        if isinstance(found, dict):
            return found
        rel, wh_types, buffered, base, buffer_rel = found.rel, found.types, found.buffered, found.base, found.buffer_rel
        if buffered and spec.get("verb") == "compact":
            return {"failures": [f"WAREHOUSE {target} `{fq}`: `rivet compact` exited 0 and left `{leaf}__changes` behind"], "notes": notes}
        if buffered and not key:
            return {"skip": f"`{fq}__changes` holds an uncompacted buffer and the relation names no key to fold it into the base by"}
        try:
            if buffered:
                # base ∪ buffer, folded per key below the way `rivet compact` merges them: a buffer row beats the base.
                legs = ([f"(SELECT *, 0 AS _rivet_src FROM {rel})"] if base else []) + [f"(SELECT *, 1 AS _rivet_src FROM {buffer_rel})"]
                ora.db.sql(f"CREATE OR REPLACE TEMP TABLE wh_all AS {' UNION ALL BY NAME '.join(legs)}")
                partial.append("base_buffer before `rivet compact`: graded base ∪ buffer folded per key, not the merge compact performs")
            else:
                ora.db.sql(f"CREATE OR REPLACE TEMP TABLE wh_all AS SELECT * FROM {rel}")
        except Exception as e:  # noqa: BLE001 — a table that requires a partition filter is read with an all-partitions one
            if not_text(e):
                return {"failures": [f"WAREHOUSE {target} `{fq}`: VALUES: a text column holds bytes that are no text ({str(e)[:160]})"], "notes": notes}
            m = re.search(r"filter over column\(s\) '([^']+)'", str(e))
            if storage_schema_lags(e) and not buffered:
                # The Storage API still serves the schema before an ALTER; a query job reads the table as it is now.
                ora.db.sql(f"CREATE OR REPLACE TEMP TABLE wh_all AS SELECT * FROM bigquery_query('bq', {_lit(f'SELECT * FROM `{fq}`')})")
                m = None
            elif not m or buffered:
                raise
            if m:
                c = m.group(1)
                sql = f"SELECT * FROM `{fq}` WHERE `{c}` IS NULL OR `{c}` >= TIMESTAMP('0001-01-01')"
                ora.db.sql(f"CREATE OR REPLACE TEMP TABLE wh_all AS SELECT * FROM bigquery_query('bq', {_lit(sql)})")
        have = [c for c, _ in _columns(ora, "wh_all")]
        if Side.of(engine).id_typed(["wh_all"], lambda _: have):
            key, native = held({**spec, "id_types": True})
        for name, latin in store.renamed([c for c, _ in _columns(ora, "source_rows")], set(have)).items():
            ora.db.sql(f"ALTER TABLE source_rows RENAME COLUMN {_qi(name)} TO {_qi(latin)}")
            native = {latin if c == name else c: t for c, t in native.items()}
            key = [latin if k == name else k for k in key]
            notes.append(f"`{name}` is graded under the Latin name it lands as, `{latin}`")
        keep = ", ".join(_qi(c) for c in have if not c.startswith(WAREHOUSE_META)) or "1"
        if key and (("__pos" in have or "_rivet_src" in have) or (spec.get("delta") and not cdc)):
            require_key(ora, "wh_all", key, "the warehouse table")
        if ("__pos" in have or "_rivet_src" in have) and key:
            # A change log (or base ∪ buffer): its live state is the latest image per key, deletes removed.
            kl = ", ".join(_qi(k) for k in key)
            seq = ", __seq DESC" if "__seq" in have else ""
            # A buffer row beats the base, and a change beats a snapshot row (NULL `__pos`), as rivet's own current-state view orders them.
            order = ", ".join(([ "_rivet_src DESC"] if "_rivet_src" in have else [])
                              + ([f"__pos IS NOT NULL DESC, {pos_order(engine)} DESC"] if "__pos" in have else [])) + seq
            gone = " AND NOT coalesce(__is_deleted, false)" if "__is_deleted" in have else ""
            live_op = " AND coalesce(__op, '') <> 'delete'" if "__op" in have else ""
            latest = f"(SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY {kl} ORDER BY {order}) AS __rn FROM wh_all) WHERE __rn = 1)"
            folded = f"(SELECT * FROM {latest} WHERE true{live_op}{gone})"
            ora.db.sql(f"CREATE OR REPLACE TEMP TABLE wh AS SELECT {keep} FROM {folded}")
            notes.append("change-log layout: graded at the latest image per key")
        else:
            latest = "wh_all"
            live = "WHERE NOT __is_deleted" if "__is_deleted" in have else ""
            ora.db.sql(f"CREATE OR REPLACE TEMP TABLE wh AS SELECT {keep} FROM wh_all {live}")
        if spec.get("delta") and not cdc and key:
            # A delta load cannot express a delete: a key the source no longer holds stays in the warehouse by design.
            on = key_match(ora, "source_rows", "s", "wh", "w", key)
            stale = ora.scalar(f"SELECT count(*) FROM wh w WHERE NOT EXISTS (SELECT 1 FROM source_rows s WHERE {on})")
            if stale:
                ora.db.sql(f"DELETE FROM wh w WHERE NOT EXISTS (SELECT 1 FROM source_rows s WHERE {on})")
                notes.append(f"{stale} warehouse key(s) the source no longer holds stay: a delta load cannot express a delete")
        if (cdc or "__pos" in have) and key:
            on = key_match(ora, "source_rows", "s", "wh_all", "w", key)
            if not spec.get("snapshot"):
                # The rows the load must hold: every row changed between the stream's first and latest successful runs, plus the keys it holds.
                kl = ", ".join(_qi(k) for k in key)
                as_text = ", ".join(f"CAST({_qi(k)} AS VARCHAR) AS {_qi(k)}" for k in key)
                held = [f"SELECT DISTINCT {as_text} FROM wh_all"]
                state = changes_between(ora, spec.get("base"), spec.get("upper"), key)
                if state:
                    held.append(f"SELECT {kl} FROM {state}")
                    if os.path.isfile(spec.get("anchor_keys") or ""):
                        held.append(f"SELECT {kl} FROM read_parquet({_lit(spec['anchor_keys'])})")
                else:
                    partial.append("CDC load without a snapshot leg and no source images of its stream: only the keys the warehouse holds are graded")
                ek = key_match(ora, "source_rows", "s", "wh_all", "e", key)
                src = f"(SELECT s.* FROM {src} s SEMI JOIN ({' UNION '.join(held)}) e ON {ek})"
                notes.append(f"no snapshot leg: graded the keys the warehouse holds{' and every row the stream owed' if state else ''}")
            if "__is_deleted" in have:
                gone = ora.scalar(f"SELECT count(*) FROM source_rows s SEMI JOIN (SELECT * FROM {latest} WHERE __is_deleted) w ON {on}")
                if gone:
                    notes.append(f"{gone} key(s) flagged __is_deleted still exist in the source")
        side = Side.of(engine)
        bits, numbers = side.bits(native), side.numbers(native, loaded=True)
        row_of = {c: rows[n] for c, n in native.items() if n in rows}
        # The ledger names the ClickHouse load on its cdc rows only; a batch load lands in the same types.
        ch_rows = ledger(engine, "cdc")[0] if store.ledgered else {}
        ch_of = {c: ch_rows[n] for c, n in native.items() if n in ch_rows}
        defects = {
            c: [None if x.upper() == "NULL" else x.strip("'") for x in (r.get("defect_samples") or [])]
            for c, r in row_of.items() if r.get("known_defect")
        }
        defects.update({
            c: [None if x.upper() == "NULL" else x.strip("'") for x in (r.get("clickhouse_defect_samples") or [])]
            for c, r in ch_of.items() if r.get("clickhouse_defect")
        })
        canons = {c: _render(r)["canon"] for c, r in row_of.items() if _render(r).get("canon")}
        # A TIME the ledger loads into ClickHouse as Decimal seconds is compared in seconds.
        canons.update({c: "seconds" for c, r in ch_of.items()
                       if str(r.get("clickhouse", "")).startswith(("Decimal", "Nullable(Decimal", "Array(Nullable(Decimal")) and native[c].startswith("TIME")})
        duck = {} if not side.scanned else {c: _render(r)["duck"] for c, r in row_of.items() if _render(r).get("duck")}
        verbatim = frozenset(
            c for c, n in native.items()
            if side.verbatim(n) or (TEXT_NATIVE.match(n) and c not in duck and c not in canons and c not in numbers)
        ) | side.exact
        src = side.loaded(ora, src, wh_types, partial)
        ns_counts = frozenset(c for c, n in native.items() if store.counts_ns and n in side.fine)
        f = compare(ora, src, "wh", bits, numbers, defects, duck, canons, side.scanned, verbatim, key, ns_counts=ns_counts)
        f["pairs"] = store.typed_pairs(ora, fq, f["pairs"])
        delivered = {d: t for _, _, d, t in f.get("pairs", [])}
        collapse = frozenset(c for c in defects if defects[c] and delivered.get(c) == "BOOLEAN")
    # The ClickHouse type the ledger names is graded below; the not-narrower rule covers the rest.
    ledgered = frozenset(c for c, r in ch_of.items() if r.get("clickhouse"))
    null_class = frozenset(c for c, xs in defects.items() if None in xs)
    bad = grade_findings(f, {}, forms, native, side.typed, dict.fromkeys([*(spec.get("overrides") or {}), *ledgered]),
                         collapse=collapse, null_class=null_class, unpinned_strict=False)
    bad += clickhouse_type_findings(ch_of, row_of, wh_types, native, key, created_zone_less(spec), spec.get("overrides") or {}) if store.ledgered else []
    bad += [f"WAREHOUSE: {n}" for n in notes if "still exist" in n]
    out = {"failures": [f"WAREHOUSE {target} `{fq}`: {b}" for b in bad], "notes": notes,
           "facts": {k: v for k, v in f.items() if k not in ("pairs", "dst_cols", "src_stats", "dst_stats")}}
    if partial:
        out["partial"] = "; ".join(partial)
    return out


def storage_schema_lags(e: BaseException) -> bool:
    """True when a Storage API read session names a column the table gained after the session's schema snapshot."""
    return "read session" in str(e) and "do not exist in the table schema" in str(e)


def not_text(e: BaseException) -> bool:
    """True when DuckDB read a text column of the warehouse table that holds bytes no UTF-8 text has."""
    return "Invalid unicode" in str(e) or "Invalid string encoding" in str(e)


def transient(e: BaseException) -> bool:
    """True for a failure that says nothing about the data: a deadlock victim or a dropped transport."""
    from .duck import transient as transport_down

    return "deadlock" in str(e) or transport_down(e)


def _peek_self_test() -> None:
    """A slot peek that meets the server's transient decoding error is read again; any other server error surfaces."""
    from unittest import mock

    import duckdb

    from . import duck

    mapped = duckdb.Error('Failed to prepare COPY "COPY (SELECT "data" FROM (SELECT data FROM pg_logical_slot_peek_changes(\'s\', NULL, NULL)) AS q) '
                          'TO STDOUT (FORMAT "binary");": ERROR:  could not map filenumber "base/16384/492910" to relation OID\n')
    missing = duckdb.Error('Failed to prepare COPY "...": ERROR:  replication slot "s" does not exist\n')

    class Db:
        def __init__(self, script: list) -> None:
            self.script, self.asked = script, 0

        def sql(self, _q: str):
            step = self.script[min(self.asked, len(self.script) - 1)]
            self.asked += 1

            class Rel:
                def fetchall(_s):
                    if isinstance(step, BaseException):
                        raise step
                    return step

            return Rel()

        def close(self) -> None:
            pass

    def peek(script: list) -> tuple[list, int]:
        with duck.Oracle() as ora, mock.patch.dict(duck.retry.__kwdefaults__, {"sleep": lambda _s: None}):
            ora.db = Db(script)
            return slot_keys(ora, "s", "public.t", ["id"]), ora.db.asked

    row = [("table public.t: INSERT: id[bigint]:1",)]
    keys, asked = peek([[("public", "t")], mapped, row])
    assert keys == [("1",)] and asked == 3, "a peek that met the catalog race is read again and answers"
    try:
        peek([[("public", "t")], mapped])
    except duck.OracleUnavailable as e:
        assert "filenumber" in str(e), e
    else:
        raise AssertionError("a decoding error on every try must end as OracleUnavailable, never an empty slot")
    try:
        peek([[("public", "t")], missing])
    except duckdb.Error as e:
        assert not isinstance(e, duck.OracleUnavailable) and "does not exist" in str(e), e
    else:
        raise AssertionError("a missing slot must surface as itself")


ORACLE_FF6_TRUNCATED = "SUBSTR(TO_CHAR({c}, 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF9'), 1, 27)"
NANO_TIMESTAMP = re.compile(r"TIMESTAMP\([789]\)")


def micro_digit_columns(overrides: dict, declared: dict) -> set[str]:
    """The columns of `declared` (name to native type) over TIMESTAMP(7..9) that a `timestamp` override delivers at microseconds, graded as lossy by declaration: the source is read at FF6, the digits past it cut."""
    by_upper = {c.upper(): t for c, t in overrides.items()}
    return {c for c, n in declared.items() if override_duck(by_upper.get(c.upper()) or "") == "TIMESTAMP" and NANO_TIMESTAMP.fullmatch(n)}


def exact_digit_columns(overrides: dict, stamps: set[str]) -> set[str]:
    """The columns whose source is read with every fractional digit: a nanosecond override, or a text override over a timestamp column of `stamps` (upper-case names)."""
    return {
        c.upper()
        for c, t in overrides.items()
        if (duck := override_duck(t or "")) == "TIMESTAMP_NS" or (duck == "VARCHAR" and c.upper() in stamps)
    }


def _self_test() -> None:
    types = {"T9": "TIMESTAMP(9)", "T7": "TIMESTAMP(7)", "T6": "TIMESTAMP(6)", "Z9": "TIMESTAMP(9) WITH TIME ZONE", "N": "NUMBER"}
    assert micro_digit_columns({"t9": "timestamp", "T7": " Timestamp ", "T6": "timestamp", "Z9": "timestamp", "N": "timestamp"}, types) == {"T9", "T7"}, "only a `timestamp` over TIMESTAMP(7..9) is read at FF6"
    assert not micro_digit_columns({"T9": "timestamp_ns", "T7": "text", "Z9": "timestamp_tz_ns", "T8": "date"}, types), "a nanosecond, text or date declaration keeps its own read"
    stamps = {"T9", "Z9"}
    assert exact_digit_columns({"T9": "text", "N": "text", "X": "timestamp_ns"}, stamps) == {"T9", "X"}
    for spelling in ("string", "varchar", "char", "bpchar", " text", "TEXT ", "timestamptz_ns", "timestamp_tz_ns", "Timestamp_NS"):
        assert exact_digit_columns({"z9": spelling}, stamps) == {"Z9"}, f"`{spelling}` over a timestamp is read with every digit"
    assert not exact_digit_columns({"T9": "timestamp", "N": "text", "Z9": "timestamp_tz"}, stamps), "a microsecond declaration and a number as text keep the ledger's source render"
    assert not exact_digit_columns({"T9": "text"}, set()), "a column that is no timestamp keeps the ledger's source render"
    assert _bound('"ID"', "<=", "10", "NUMBER (by value)") == 'TRY_CAST("ID" AS DECIMAL(38, 10)) <= 10'
    assert _bound('"K"', ">", "10", "VARCHAR2") == """"K" > '10'""", "a text cursor compares as text"
    bq = {"target": "bigquery", "project": "p", "dataset": "d"}
    sf = {"target": "snowflake", "database": "DB", "schema": "S"}
    assert load_run_filter({"export": "users", "table": "public.users_pg", "load": sf}) == \
        "export_name = 'public_users_pg' AND ends_with(target_table, '.S.public_users_pg')"
    from .duck import snowflake_secret

    made = snowflake_secret({"account": "a", "user": "u", "private_key_file": "/k'.p8"}, "DB", "WH")
    assert "AUTH_TYPE 'key_pair'" in made and "PRIVATE_KEY '/k''.p8'" in made and "DATABASE 'DB'" in made, made
    try:
        snowflake_secret({"account": "a", "user": "u", "password": "x"}, "DB", "WH")
    except RuntimeError as e:
        assert "key-pair" in str(e), e
    else:
        raise AssertionError("a password login must be refused by name, not sent")
    assert load_run_filter({"export": "users", "table": "public.users_pg", "load": bq}) == \
        "export_name = 'public_users_pg' AND ends_with(target_table, '.d.public_users_pg')"
    assert "'q'" in load_run_filter({"export": "q", "table": None, "load": bq}), "a query export is keyed by its name"
    assert "'db.t'" in load_run_filter({"export": "x", "table": "t", "load": {"target": "clickhouse", "database": "db"}})
    assert load_run_filter({"export": "x", "table": "s.t", "load": {"target": "iceberg"}}) == "export_name = 's_t' AND contains(target_table, '://')"
    assert transient(RuntimeError("PerformWork() - CURL error [35]=SSL connect error"))
    assert transient(RuntimeError("PerformWork() - CURL error [28]=Timeout was reached"))
    assert transient(RuntimeError("Transaction (Process ID 61) was deadlocked ... chosen as the deadlock victim"))
    assert transient(RuntimeError("BigQuery Authentication Failed\n\nUnderlying authentication error:\n  PerformWork() - CURL error [28]=Timeout was reached"))
    assert not transient(RuntimeError("BigQuery Authentication Failed\n\nNo usable authentication credentials were found."))
    assert storage_schema_lags(RuntimeError("Binder Error: Error while creating read session: Permanent error, with a last "
                                            "message of request failed: The following selected fields do not exist in the table schema: w"))
    assert not storage_schema_lags(RuntimeError("Binder Error: Referenced column \"w\" not found"))
    assert not_text(RuntimeError("Invalid Input Error: Invalid unicode (byte sequence mismatch) detected in segment statistics update"))
    assert not_text(RuntimeError('Invalid Input Error: Invalid string encoding found in Parquet file "x"')) and not not_text(RuntimeError("Invalid Input Error: x"))
    assert not transient(RuntimeError("CURL error [22]=HTTP response code said error"))
    cancelled = RuntimeError("Binder Error: Error while creating read session: Permanent error, with a last message of CANCELLED")
    assert transient(cancelled) and not storage_schema_lags(cancelled), "a dropped BigQuery read session is transport"
    assert not transient(RuntimeError("Binder Error: Error while creating read session: Permanent error, with a last "
                                      "message of request failed: The following selected fields do not exist in the table schema: w"))
    assert not transient(RuntimeError('Binder Error: Referenced column "CANCELLED" not found'))
    import duckdb

    from . import duck

    cancelled = duckdb.BinderException("Error while creating read session: Permanent error, with a last message of CANCELLED")
    calls, slept = [], []

    def dropped():
        calls.append(1)
        raise cancelled

    try:
        duck.retry(dropped, sleep=slept.append)
    except duck.OracleUnavailable as e:
        assert "CANCELLED" in str(e), e
    else:
        raise AssertionError("a read session dropped on every try must end as OracleUnavailable")
    assert len(calls) == duck.READ_TRIES and len(slept) == duck.READ_TRIES - 1, (calls, slept)
    calls.clear()

    def dropped_once():
        calls.append(1)
        if len(calls) == 1:
            raise cancelled
        return "rows"

    assert duck.retry(dropped_once, sleep=slept.append) == "rows" and len(calls) == 2, calls
    token = duckdb.BinderException('Query execution failed: Error in non-idempotent operation: {\n  "error": "internal_failure"\n}')
    calls.clear()

    def token_once():
        calls.append(1)
        if len(calls) == 1:
            raise token
        return "rows"

    assert duck.retry(token_once, sleep=slept.append) == "rows" and len(calls) == 2, \
        "a 5xx from the oracle's token service is its transport: the read is tried again"
    now = iter([0.0, 176.0])
    calls.clear()
    try:
        duck.retry(dropped, clock=lambda: next(now), sleep=slept.append)
    except duck.OracleUnavailable:
        assert len(calls) == 1, "past the budget the oracle must give up, not wait for another try"
    noauth = duckdb.InvalidInputException("BigQuery Authentication Failed\n\nNo usable authentication credentials were found.")
    calls.clear()

    def noauth_once():
        calls.append(1)
        if len(calls) == 1:
            raise noauth
        return "attached"

    assert duck.retry(noauth_once, sleep=slept.append, retryable=duck.attach_transient) == "attached" and len(calls) == 2, \
        "an ATTACH that once fails to find the credentials the other cells found is tried again"
    try:
        duck.retry(lambda: (_ for _ in ()).throw(noauth), sleep=slept.append)
    except duckdb.InvalidInputException:
        pass
    else:
        raise AssertionError("a read keeps treating absent credentials as an error")
    from unittest import mock

    attaches = []

    def flaky_sql(stmt):
        if stmt.startswith("ATTACH"):
            attaches.append(stmt)
            if len(attaches) == 1:
                raise noauth

    with mock.patch.object(duck.duckdb, "connect", return_value=mock.Mock(sql=flaky_sql)), mock.patch.object(duck.time, "sleep"):
        with duck.Oracle(bigquery=True, bq_project="p", bq_dataset="d"):
            pass
    assert len(attaches) == 2, "the BigQuery ATTACH itself is the read that is tried again"
    wrong = duckdb.BinderException('Referenced column "w" not found')
    try:
        duck.retry(lambda: (_ for _ in ()).throw(wrong), sleep=slept.append)
    except duckdb.BinderException:
        pass
    else:
        raise AssertionError("a wrong-data error must surface as itself, never as an infrastructure verdict")

    _peek_self_test()
    assert not transient(RuntimeError("CURL error [356]=x")), "a code must match whole"
    assert not transient(RuntimeError("Binder Error: Referenced column \"id\" not found"))
    assert type_loss("INTEGER", "BIGINT") is None
    assert type_loss("BIGINT", "INTEGER")
    assert type_loss("UBIGINT", "BIGINT")
    assert type_loss("UINTEGER", "BIGINT") is None
    assert type_loss("DECIMAL(38,10)", "DOUBLE")
    assert type_loss("DECIMAL(10,2)", "DECIMAL(12,2)") is None
    assert type_loss("DECIMAL(10,4)", "DECIMAL(10,2)")
    assert type_loss("TIMESTAMP", "DATE")
    assert type_loss("TIMESTAMP_NS", "TIMESTAMP")
    assert type_loss("TIMESTAMP WITH TIME ZONE", "TIMESTAMP"), "a zoned timestamp delivered naive is a loss"
    assert type_loss("VARCHAR", "BIGINT"), "text delivered as a number is a loss ('02134' is not 2134)"
    assert type_loss("VARCHAR", "JSON") is None
    assert type_loss("DOUBLE", "FLOAT")
    assert type_loss("BLOB", "VARCHAR") is None
    f = {
        "missing": ["gone"], "dst_cols": [["id", "INTEGER"]], "pairs": [["id", "BIGINT", "id", "INTEGER"]],
        "src_count": 3, "dst_count": 2, "src_stats": [[3, 3]], "dst_stats": [[2, 1]],
        "only_src": 1, "only_dst": 0, "only_src_sample": [], "only_dst_sample": [],
        "part_rows": 2, "manifest_rows": 2, "metrics_runs": 1, "metrics_rows": 5, "file_log_rows": 2,
        "file_log_parts": 1, "declared_parts": 1,
    }
    bad = "\n".join(grade_findings(f, {}, set(), {}, True))
    for cls in ("column `gone`", "TYPE: `id`", "COUNT(*)", "COUNT(`id`)", "COUNT(DISTINCT `id`)", "VALUES",
                "export_metrics.total_rows 5"):
        assert cls in bad, f"{cls} missing from {bad}"
    clean = {**f, "missing": [], "pairs": [["id", "BIGINT", "id", "BIGINT"]], "src_count": 2,
             "src_stats": [[2, 2]], "dst_stats": [[2, 2]], "only_src": 0, "metrics_rows": 2}
    assert not grade_findings(clean, {}, set(), {}, True), grade_findings(clean, {}, set(), {}, True)
    assert grade_findings({**clean, "file_log_rows": 3}, {}, set(), {}, True), "a wrong file_log is a finding"
    assert grade_findings({**clean, "file_log_parts": 0}, {}, set(), {}, True), "a declared part file_log lacks is a finding"
    assert _numtext("1.50") == _numtext("1.5000"), "a numeric text compares by value"
    assert grade_findings({**clean, "manifest_rows": 3}, {}, set(), {}, True), "a wrong manifest row_count is a finding"
    led = {**clean, "pairs": [["n", "DOUBLE", "n", "DOUBLE"]]}
    rows = {"NUMERIC": {"delivery": "decimal_plain"}, "BIGINT": {"delivery": "Int64", "known_defect": "x", "today_delivery": "Int32"}}
    assert any("type ledger delivers decimal_plain" in b for b in grade_findings(led, rows, {"decimal_plain"}, {"n": "NUMERIC"}, True))
    xfail = {**clean, "pairs": [["b", "BIGINT", "b", "INTEGER"]]}
    assert not grade_findings(xfail, rows, set(), {"b": "BIGINT"}, True), "a known_defect excuses its today_delivery"
    assert grade_findings({**xfail, "pairs": [["b", "BIGINT", "b", "SMALLINT"]]}, rows, set(), {"b": "BIGINT"}, True), \
        "a known_defect excuses only its declared type, never a third one"
    one = lambda st, dt, nat, **kw: grade_findings({**clean, "pairs": [["c", st, "c", dt]]}, {}, set(), {"c": nat}, True, **kw)  # noqa: E731
    assert one("DECIMAL(20,2)", "DOUBLE", "NUMERIC(20,2)", overrides={"c": "decimal(20,2)"}), "a `columns:` override is graded against its type"
    assert not one("DECIMAL(20,2)", "DECIMAL(20,2)", "NUMERIC(20,2)", overrides={"c": "decimal(20, 2)"})
    assert not one("DECIMAL(20,2)", "DOUBLE", "NUMERIC(20,2)", overrides={"c": None}), "a load names its overrides, not their parquet types"
    import tempfile

    import pyarrow as pa
    import pyarrow.parquet as pq

    with tempfile.TemporaryDirectory() as tmp:
        part = os.path.join(tmp, "p.parquet")
        pq.write_table(pa.table({"c": pa.array([1], pa.int64())}), part)
        ledger = {"c": {"delivery": "decimal_plain"}}
        assert _text_form_mismatches([part], ledger, {"decimal_plain"}), "a ledger text form the part does not label is a finding"
        assert not _text_form_mismatches([part], ledger, {"decimal_plain"}, {"c": "int64"}), "a `columns:` override is graded against its declared type, not the ledger text form"
    assert one("VARCHAR", "DOUBLE", "NUMERIC(50,2)"), "a numeric read as text is graded from its catalog type"
    assert one("VARCHAR", "DOUBLE", "NUMBER"), "an unbounded NUMBER delivered as a double is a loss"
    assert one("VARCHAR", "BIGINT", "VARCHAR(10)"), "a text column delivered as a number is a loss"
    assert not one("VARCHAR", "TIMESTAMP", "DATETIME2"), "a temporal the oracle renders as text is the ledger's to grade"
    assert one("TIMESTAMP WITH TIME ZONE", "TIMESTAMP", "TIMESTAMPTZ(3)")
    for st, to, nat in (("DECIMAL(14,2)", "DOUBLE", "DECIMAL(14,2)"), ("DECIMAL(12,2)", "VARCHAR", "NUMERIC(12,2)"), ("BOOLEAN", "BIGINT", "BOOL"),
                        ("TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "DATETIME"), ("UUID", "BLOB", "UUID"), ("INTEGER", "DOUBLE", "INT")):
        assert one(st, to, nat), f"{st} delivered as {to} with no ledger row is a finding"
        assert bool(one(st, to, nat, unpinned_strict=False)) == bool(type_loss(st, to)), f"{st} as {to}: the warehouse leg grades by its own mapping"
    assert not one("DECIMAL(14,2)", "DECIMAL(14,2)", "DECIMAL(14,2)") and not one("INTEGER", "BIGINT", "INT"), "an exact or wider same-kind delivery is not a finding"
    assert not one("VARCHAR", "VARCHAR", "NUMERIC(40,20)") and not one("VARCHAR", "VARCHAR", "DECIMAL(65,0)"), "a decimal past 38 digits is read as exact text"
    assert one("VARCHAR", "VARCHAR", "NUMERIC(12,2)") and one("DECIMAL(12,2)", "VARCHAR", "NUMERIC(12,2)"), "a decimal DuckDB holds is not delivered as text"
    assert not one("DOUBLE[]", "VARCHAR", "VECTOR"), "an Oracle VECTOR is delivered as text"
    assert plain_projection("SELECT `id`, `created_at` FROM `t`\n") == ("t", ["id", "created_at"]), "an init-generated column query reads through its table"
    assert plain_projection("SELECT id FROM t;") == ("t", ["id"])
    assert not any(plain_projection(q) for q in ("SELECT id + 1 FROM t", "SELECT id FROM t WHERE id > 1", "SELECT a.id FROM t a", "SELECT id FROM t JOIN u ON 1", "SELECT * FROM t")), "any other query keeps no catalog types"
    from . import value_diff

    q_spec = {"engine": "mysql", "url": "mysql://u:p@h:3306/db", "database": "db", "table": "", "query": "SELECT id, created_at_dt AS created_at, created_at_ts AS created_at_tz FROM t ORDER BY id"}
    assert plain_projection(q_spec["query"]) is None, "an aliased query is not a plain projection"
    real_describe = getattr(value_diff, "mysql_describe", None)
    value_diff.mysql_describe = lambda url, sql: [("id", 8, 0, 20), ("created_at", 12, 6, 26), ("created_at_tz", 7, 6, 26)]
    try:
        q_native = _source(None, q_spec, {})[2]
    finally:
        value_diff.mysql_describe = real_describe
    assert q_native == {"created_at": "DATETIME(6)", "created_at_tz": "TIMESTAMP(6)"}, f"a MySQL query's temporal columns carry the type of its result metadata: {q_native}"
    assert mysql_tinyint1_unsigned({"a": "TINYINT UNSIGNED", "b": "TINYINT UNSIGNED", "c": "TINYINT", "d": "INT UNSIGNED"}, [("a", 1, 0, 1), ("b", 1, 0, 3), ("c", 1, 0, 1), ("d", 3, 0, 1)]) == {"a": "TINYINT(1) UNSIGNED", "b": "TINYINT UNSIGNED", "c": "TINYINT", "d": "INT UNSIGNED"}, "only an unsigned tinyint the wire reports one digit wide is the ledger's TINYINT(1) UNSIGNED"
    my_batch = globals()["ledger"]("mysql", "batch")[0]
    pin = lambda nat: grade_findings({**clean, "pairs": [["c", "TIMESTAMP", "c", "TIMESTAMP WITH TIME ZONE"]]}, my_batch, set(), {"c": nat} if nat else {}, True)  # noqa: E731
    assert not pin(q_native["created_at_tz"]), "a query's TIMESTAMP column is graded by its ledger row, not as the scanner's naive reading"
    assert pin(None) and "no declared source type" in pin(None)[0], "a column with no declared type says the oracle graded the scanner's reading"
    assert pin("DATETIME(6)"), "a DATETIME delivered as an instant is still a finding"
    seen: dict = {}
    ora_fake = type("O", (), {"db": type("D", (), {"register": staticmethod(lambda n, t: seen.update({n: t}))})()})()
    names = ["Z", "N", "I", "M", "E", "T", "W", "L"]
    first = [(dt.datetime(2024, 2, 29, 1), dt.datetime(2024, 2, 29, 1), None, 1, None, dt.datetime(2024, 3, 1, 1), 1, [1])]
    second = [(dt.datetime(2024, 3, 1, 1), dt.datetime(2024, 3, 1, 1), 5, "x", None, "x", 2.5, [2.5])]

    @contextlib.contextmanager
    def two_batches(url, sql):
        yield names, iter([first, second])

    real_batches, value_diff.oracle_batches = value_diff.oracle_batches, two_batches
    try:
        _oracle_register(ora_fake, "", "", zoned=frozenset({"Z"}))
    finally:
        value_diff.oracle_batches = real_batches
    tys = {f.name: str(f.type) for f in seen["ora_src"].schema}
    assert tys == {"Z": "timestamp[us, tz=UTC]", "N": "timestamp[us]", "I": "int64", "M": "string", "E": "string", "T": "string", "W": "double", "L": "list<item: double>"}, f"batches are one column each, a null batch takes the type of the others, a width difference widens: {tys}"
    got = seen["ora_src"]
    assert got.column("M").to_pylist() == ["1", "x"] and got.column("I").to_pylist() == [None, 5], "a column of mixed python types is text across batches"
    assert got.column("T").to_pylist() == ["2024-03-01 01:00:00", "x"], "incompatible batches are text as str() writes it, not as a cast of the first batch"
    assert got.column("W").to_pylist() == [1.0, 2.5] and got.column("L").to_pylist() == [[1.0], [2.5]], "batches that differ only by number width widen as one pa.array did"
    assert one("DOUBLE[]", "VARCHAR", "VARRAY"), "a list with no pin delivered as text is a finding"
    class Described:
        """A DuckDB stand-in whose DESCRIBE answers the scanner's engine-labelled type names."""

        def rows(self, sql):
            return [("k", "MSSQL_VARCHAR(20)"), ("n", "MSSQL_NVARCHAR(8)"), ("t", "TIMESTAMP_NS"), ("d", "DECIMAL(12,2)")]

    described = dict(_columns(Described(), "ms.dbo.t"))
    assert described == {"k": "VARCHAR", "n": "VARCHAR", "t": "TIMESTAMP_NS", "d": "DECIMAL(12,2)"}, "a native text alias is read as its family"
    assert not one(described["k"], "VARCHAR", "VARCHAR(20)") and not one(described["n"], "VARCHAR", "NVARCHAR(8)"), "a collated text key delivered as text is sound"
    assert one(described["k"], "BIGINT", "VARCHAR(20)"), "a labelled text delivered as a number is still a loss"
    assert one(described["d"], "VARCHAR", "DECIMAL(12,2)"), "a decimal delivered as text is still a finding"
    my_rows = globals()["ledger"]("mysql", "batch")[0]
    assert my_rows.get("TIMESTAMP(6)") is not None and my_rows.get("TIMESTAMP(6)") is my_rows.get("TIMESTAMP(6) NULL"), "a catalog TIMESTAMP(6) finds the row declared with its nullability"
    class Flaky:
        """A DuckDB stand-in whose first `fail` calls raise `err`."""

        def __init__(self, fail, err):
            self.fail, self.err, self.calls = fail, err, 0

        def rows(self, sql):
            self.calls += 1
            if self.calls <= self.fail:
                raise RuntimeError(self.err)
            return [("table public.t: INSERT: id[bigint]:1",)]

    race = 'ERROR:  could not map filenumber "base/16384/492910" to relation OID'
    flaky = Flaky(3, race)
    assert peek_rows(flaky, "q", pause=0) == [("table public.t: INSERT: id[bigint]:1",)] and flaky.calls == 4, "a peek that raced DDL is retried"
    old_pg = Flaky(1, 'ERROR:  could not map filenode "base/16384/492910" to relation OID')
    assert peek_rows(old_pg, "q", pause=0) and old_pg.calls == 2, "the pre-16 wording is the same race"
    stuck = Flaky(99, race)
    try:
        peek_rows(stuck, "q", tries=4, pause=0)
    except RuntimeError:
        assert stuck.calls == 4, "a race that never clears is raised after the last try"
    else:
        raise AssertionError("a peek that keeps failing must raise, never read as no changes")
    other = Flaky(1, "ERROR:  replication slot is active for PID 7")
    try:
        peek_rows(other, "q", pause=0)
    except RuntimeError:
        assert other.calls == 1, "only the DDL race is retried"
    else:
        raise AssertionError("another error is raised at once")
    phantom = ["COUNT(*): source 1, delivered 2", "COUNT(`id`) (non-null): source 1, delivered 2",
               "VALUES: 0 source row(s) not delivered, 1 delivered row(s) not in the source; differing column(s) []"]
    assert known_defect_covers("delivered-only rows", phantom)
    assert not known_defect_covers("delivered-only rows", [*phantom, "COUNT(*): source 2, delivered 1"]), "a lost row is another class"
    assert not known_defect_covers("delivered-only rows", [*phantom, "TYPE: `v` source BIGINT delivered as INTEGER: x"])
    assert not known_defect_covers("delivered-only rows", ["VALUES: 1 source row(s) not delivered, 1 delivered row(s) not in the source"])
    assert not known_defect_covers("delivered-only rows", []), "no disagreement is not the defect"
    lost = ["COUNT(*): source 4, delivered 2", "COUNT(DISTINCT `id`): source 4, delivered 2",
            "VALUES: 2 source row(s) not delivered, 0 delivered row(s) not in the source; differing column(s) []"]
    assert known_defect_covers("undelivered rows", lost)
    assert not known_defect_covers("undelivered rows", phantom), "a phantom row is another class"
    assert not known_defect_covers("undelivered rows", ["VALUES: 2 source row(s) not delivered, 1 delivered row(s) not in the source"])
    assert not known_defect_covers("undelivered rows", []), "no disagreement is not the defect"
    nulled = {**xfail, "dst_stats": [[1, 1]]}
    assert any("COUNT(`b`)" in b for b in grade_findings(nulled, rows, set(), {"b": "BIGINT"}, True)), \
        "a known_defect column whose non-null count drops is still reported"
    collapsed = {**xfail, "dst_stats": [[2, 1]]}
    assert not grade_findings(collapsed, rows, set(), {"b": "BIGINT"}, True, collapse=frozenset({"b"}))
    assert grade_findings(collapsed, rows, set(), {"b": "BIGINT"}, True), "DISTINCT relaxes only for a collapse column"
    assert norm_native("timestamp(6) without time zone[]") == "TIMESTAMP(6)[]"
    assert norm_native("character varying(50)") == "VARCHAR(50)"
    assert norm_native("time with time zone") == "TIMETZ" and norm_native("time(3) without time zone") == "TIME(3)"
    assert unpinned_loss("TIMESTAMP WITH TIME ZONE", "VARCHAR") is None and unpinned_loss("TIMESTAMP", "VARCHAR") is not None
    assert norm_native("DATETIME2(7)") == "DATETIME2" and norm_native("DATETIMEOFFSET(7)") == "DATETIMEOFFSET"
    assert norm_native("DATETIME2(6)") == "DATETIME2(6)" and norm_native("DATETIME2(3)") == "DATETIME2(3)"
    assert norm_native("time(7)") == "TIME" and norm_native("time(3)") == "TIME(3)", "a SQL Server TIME keeps its scale below 7"
    assert arrow_to_duck('Timestamp(µs, "UTC")', set()) == "TIMESTAMP WITH TIME ZONE"
    assert arrow_to_duck('Timestamp(ns, "UTC")', set()) == "VARCHAR", "a zoned nanosecond part is read as exact text"
    assert arrow_to_duck("Time64(ns)", set()) == "VARCHAR", "a nanosecond time part is read as exact text"
    assert arrow_to_duck("List(Decimal128(18, 2))", set()) == "DECIMAL(18,2)[]"
    from .value_diff import canon

    one_day = dt.timedelta(days=1, hours=2, minutes=3, seconds=4, microseconds=5)
    assert oracle_ds_iso(one_day) == "P1DT7384.000005S", oracle_ds_iso(one_day)
    assert canon(oracle_ds_iso(one_day)) == canon("P1DT2H3M4.000005S"), "Oracle's day is its own field"
    assert canon(oracle_ds_iso(-dt.timedelta(days=1, hours=2))) == canon("P-1DT-2H"), "the sign rides every part"
    assert canon(oracle_ds_iso(dt.timedelta(0))) == canon("PT0S")
    assert canon(oracle_ds_iso(one_day)) != canon("PT93784.000005S"), "a day is not folded into seconds"
    _ns_self_test()
    _anchor_self_test()
    _superseded_self_test()
    _position_self_test()
    _compare_self_test()
    _layout_self_test()
    _ndjson_self_test()
    _stdout_self_test()
    _mongo_document_self_test()
    _range_window_self_test()
    _window_clause_self_test()
    _settle_self_test()
    _standing_delivery_self_test()
    _zone_less_self_test()
    _absent_table_self_test()
    _folded_duplicate_self_test()
    _key_absent_self_test()
    _mssql_query_projection_self_test()
    _projected_key_self_test()
    _landed_names_self_test()
    _mysql_server_render_self_test()
    _mssql_scaled_native_self_test()
    _oracle_declared_scale_self_test()
    _mssql_server_cast_text_self_test()
    _pg_server_text_datum_self_test()
    _mssql_variant_tagged_number_self_test()
    _mysql_text_decimal_self_test()
    _mysql_source_text_decimal_self_test()
    _numeric_cursor_bound_self_test()
    _retyped_self_test()
    print("rig_oracle self-test ok")


def _fake_session():
    """A `duck.Oracle` stand-in class: in-memory DuckDB with a rivet state DB holding `Session.loads` and an empty warehouse catalog."""

    class Session(_Mem):
        """In-memory DuckDB with a rivet state DB holding `loads`."""

        def __init__(self, **_kw) -> None:
            super().__init__()
            self.db.sql("ATTACH ':memory:' AS st")
            self.db.sql("CREATE TABLE st.load_run (export_name VARCHAR, target_table VARCHAR, status VARCHAR, rows_loaded BIGINT, finished_at VARCHAR)")
            for row in Session.loads:
                self.db.sql("INSERT INTO st.load_run VALUES (?, ?, ?, ?, ?)", params=row)

        def rows(self, sql: str) -> list:
            """Every row of `sql`; a BigQuery query answers `Session.types`."""
            return [(t,) for t in Session.types] if "bigquery_query(" in sql else super().rows(sql)

        def snowflake(self, _sql: str) -> str:
            """An empty Snowflake `INFORMATION_SCHEMA` answer."""
            return "(SELECT NULL::VARCHAR AS a, NULL::VARCHAR AS b WHERE false)"

        loads: list = []
        types: list = []

    return Session


def _fake_source(n: int):
    """A `_source` stand-in over `n` rows keyed by `id`."""
    rel = "(SELECT * FROM range(1, " + str(n + 1) + ") v(id))" if n else "(SELECT NULL::BIGINT AS id WHERE false)"
    return lambda *_a, **_k: (rel, ["id"], {"id": "BIGINT"})


def _absent_table_self_test() -> None:
    """A warehouse table absent while the source holds rows is a FAIL on every warehouse, whatever `load_run` says; an empty source on BigQuery and Snowflake is a named skip."""
    from unittest import mock

    from . import duck

    Session = _fake_session()

    def empty_catalog(*_a, **_k) -> str:
        """An empty ClickHouse `system.columns` answer."""
        return "(SELECT NULL::VARCHAR AS name, NULL::VARCHAR AS type WHERE false)"

    cases = (({"target": "bigquery", "project": "p", "dataset": "d"}, "p.d.public_t"),
             ({"target": "snowflake", "database": "DB", "schema": "S", "account": "a", "user": "u"}, "DB.S.public_t"),
             ({"target": "clickhouse", "database": "db"}, "db.public_t"))
    targets = {load["target"]: load for load, _ in cases}
    leaf = {load["target"]: table for load, table in cases}

    def graded_load(target: str, n_src: int, loads: list, types: list | None = None) -> dict:
        Session.loads, Session.types = loads, types or []
        spec = {"engine": "postgres", "mode": "batch", "state": "", "url": "postgresql://x/y", "export": "t", "table": "public.t", "load": targets[target]}
        with mock.patch.object(duck, "Oracle", Session), mock.patch(f"{__name__}._source", _fake_source(n_src)), mock.patch(f"{__name__}._clickhouse", empty_catalog):
            return grade_load(spec)

    def zero(t: str) -> list:
        """One success `load_run` row that loaded nothing."""
        return [("public_t", leaf[t], "success", 0, "2026-11-10T00:00:00Z")]

    def earlier(t: str) -> list:
        """That row, after an earlier invocation that loaded rows."""
        return zero(t) + [("public_t", leaf[t], "success", 5, "2026-11-09T00:00:00Z")]

    for t in targets:
        for loads in (zero(t), earlier(t)):
            v = graded_load(t, 3, loads)
            assert "skip" not in v and any("does not exist" in x and "3 row(s)" in x for x in v.get("failures", [])), \
                f"{t}: a table absent while the source holds rows is a FAIL, whatever load_run says: {v}"
    for t in ("bigquery", "snowflake"):
        assert "skip" in graded_load(t, 0, zero(t)), f"{t}: an empty source and no table has nothing to compare"
    assert graded_load("clickhouse", 0, zero("clickhouse")).get("failures"), "clickhouse keeps failing an absent table"
    try:
        graded_load("bigquery", 3, zero("bigquery"), ["VIEW"])
    except Exception as e:  # noqa: BLE001
        assert "bigquery_query" in str(e), f"a BigQuery view is read through a query job, not called absent: {e}"
    else:
        raise AssertionError("a BigQuery view must reach its read, which the stand-in cannot serve")
    unfinished = absent_table("clickhouse", "d.t", 40, [], "", True)
    assert not unfinished["failures"] and "none" in unfinished["notes"][0], "a prefix that holds manifests and no Success one owes no table"
    assert not recipe_load(1)["failures"] and recipe_load(2)["failures"], "a recipe loaded beside its stream is a FAIL"


def _projected_key_self_test() -> None:
    """A query that only names columns of one table takes the table's key when it names the whole key; any other query takes none."""
    from unittest import mock

    pg, ms = 'SELECT "id", "part", "v" FROM "t"', "SELECT [id], [part], [v]\nFROM [dbo].[t]\n"
    assert named_table(pg) == ("t", ["id", "part", "v"]) and named_table(ms) == ("dbo.t", ["id", "part", "v"])
    asked: list[str] = []

    def source(_ora, spec: dict, _renders: dict) -> tuple[str, list[str], dict]:
        """The composite key of the table asked for."""
        asked.append(spec["table"])
        return "src", ["id", "part"], {}

    with mock.patch(f"{__name__}._source", source):
        assert told_apart(["id", "v", "V", "v"]) == ["id", "v", "V_1", "v_2"]
        assert [mssql_batch(q) for q in ("EXEC p 1;", "SELECT 1 AS a; SELECT 2 AS a", "SELECT 1 AS a;", "WITH x AS (SELECT 1 AS a) SELECT a FROM x")] == ["EXEC p 1", "SELECT 1 AS a; SELECT 2 AS a", None, None]
        keyed = [projected_key(None, {"engine": e, "query": q, "table": None}, {}) for e, q in (("postgres", pg), ("mssql", ms))]
        assert keyed == [["id", "part"]] * 2 and asked == ["t", "dbo.t"], f"the table's key: {keyed} of {asked}"
        for q in ('SELECT "id", "v" FROM "t"', pg + " WHERE id > 1", 'SELECT "id" AS "part", "id" FROM "t"', 'SELECT "id", "part" FROM "t", "u"',
                  'SELECT max("id"), "part" FROM "t"', 'SELECT DISTINCT "id", "part" FROM "t"', "", None):
            assert projected_key(None, {"engine": "postgres", "query": q, "table": None}, {}) == [], f"no key for {q!r}"


def _landed_names_self_test() -> None:
    """Only a look-alike column the warehouse holds under its Latin name, and the source does not also have, is graded under that name."""
    odd = "\u0441omment"
    assert landed_names(["id", odd], {"id", "comment"}) == {odd: "comment"}
    for cols, held in ((["id", odd], {"id", odd}), (["id", odd], {"id"}), (["id", odd, "comment"], {"id", "comment"}), (["id", "comment"], {"id", "comment"})):
        assert landed_names(cols, held) == {}, f"no rename for {cols} landed as {held}"


def _mssql_query_projection_self_test() -> None:
    """A SQL Server query whose result holds a ledger-rendered type is read through the server's render; one that does not is read as it is; a DATETIME declared `text` is read as the server's own text."""
    renders = {"DATETIME2": "CONVERT(varchar(max), {c}, 121)", "DATETIME": "CONVERT(varchar(max), CAST({c} AS DATETIME2(7)), 121)"}
    native = {"id": "INT", "t2": "DATETIME2", "o]k": "INT"}
    sql, drawn = _mssql_query_projection("SELECT id, t2 FROM t;", native, _mssql_column_renders(native, renders, {}))
    assert sql == "SELECT [id], CONVERT(varchar(max), [t2], 121) AS [t2], [o]]k] FROM (SELECT id, t2 FROM t) AS rivet_q", sql
    assert drawn == {"t2": "DATETIME2"}, drawn
    assert _mssql_query_projection("SELECT id FROM t", {"id": "INT"}, _mssql_column_renders({"id": "INT"}, renders, {})) is None, "no rendered column leaves the query as written"
    dt = {"v": "DATETIME", "w": "DATETIME"}
    got = _mssql_column_renders(dt, renders, {"V": "text", "w": "timestamp"})
    assert got == {"v": MSSQL_TEXT_RENDER["DATETIME"], "w": renders["DATETIME"]}, f"only the column declared text is read as the server's text: {got}"
    cut = {"DATETIME2": "cut2({c})", "DATETIMEOFFSET": "cuto({c})"}
    fine = {"a": "DATETIME2", "b": "DATETIME2", "c": "DATETIME2", "d": "DATETIMEOFFSET", "e": "DATETIMEOFFSET"}
    got = _mssql_column_renders(fine, cut, {"b": "timestamp", "C": "timestamp_ns", "d": "timestamp_tz_ns"})
    want = {"a": cut["DATETIME2"], "b": cut["DATETIME2"], "c": MSSQL_FINE_RENDER["DATETIME2"], "d": MSSQL_FINE_RENDER["DATETIMEOFFSET"], "e": cut["DATETIMEOFFSET"]}
    assert got == want, f"only a nanosecond or text declaration is read with every digit: {got}"


def _mssql_scaled_native_self_test() -> None:
    """Every SQL Server ledger row declared with a fractional-second scale is a type the catalog read spells with its scale, so no scaled column reads as the bare row."""
    for mode in ("batch", "cdc"):
        rows, _ = ledger("mssql", mode)
        scaled = {n for n in rows if re.fullmatch(r"(SMALL)?(TIME|DATETIME\w*)\(\d\)", n)}
        assert scaled, f"the mssql {mode} ledger has no scaled temporal row"
        bare = {n for n in scaled if n.split("(")[0].lower() not in MSSQL_SCALED_TYPES}
        assert not bare, f"mssql {mode} ledger rows the catalog read does not spell with a scale: {sorted(bare)}"


def _mssql_server_cast_text_self_test() -> None:
    """Every SQL Server code-page text type is read through the server's cast, a Unicode or binary type is not."""
    cast = {"CHAR(8)", "NCHAR(8)", "VARCHAR(20)", "VARCHAR", "TEXT(2147483647)"}
    plain = {"NVARCHAR(20)", "NVARCHAR", "NTEXT(1073741823)", "VARBINARY(4)", "INT", "XML"}
    assert {n for n in cast | plain if mssql_server_cast_text(n)} == cast, "a code-page text type must be decoded by the server, not read as raw bytes"


def _oracle_declared_scale_self_test() -> None:
    """A NUMBER declared with a negative scale is spelled with it (NUMBER(5,-2) is no NUMBER(5)), a positive one as before, a zero one bare."""
    import sqlite3
    from contextlib import closing

    cols = (("A", "NUMBER", 5, -2), ("B", "NUMBER", 10, 2), ("C", "NUMBER", 18, 0), ("D", "NUMBER", "NULL", 0), ("E", "VARCHAR2", "NULL", "NULL"))
    rows = ", ".join(f"('U', 'T', '{c}', '{t}', {p}, {s}, 'NO')" for c, t, p, s in cols)
    catalog = f"WITH all_tab_cols(owner, table_name, column_name, data_type, data_precision, data_scale, hidden_column) AS (VALUES {rows}) "
    with closing(sqlite3.connect(":memory:")) as db:
        got = dict(db.execute(catalog + oracle_declared_sql("owner = 'U'", "t")).fetchall())
    assert got == {"A": "NUMBER(5,-2)", "B": "NUMBER(10,2)", "C": "NUMBER(18)", "D": "NUMBER(38)", "E": "VARCHAR2"}, got


def _mssql_variant_tagged_number_self_test() -> None:
    """A SQL_VARIANT compares by value only where its base type is a number: a varchar '007' delivered as '7' is a difference, a float in any spelling is not."""
    rows, _ = ledger("mssql", "batch")
    render = _render(rows["SQL_VARIANT"])
    canons = {"v": render["canon"]}
    assert render["server"].count(f"NCHAR({ord(NUMBER_TAG)}) + FORMAT(") == 2, "the float and real branches carry the number tag"

    def diff(src: str, dst: str) -> tuple[int, int]:
        with _Mem() as ora:
            f = compare(ora, f"(SELECT {_lit(src)}::VARCHAR AS v)", f"(SELECT {_lit(dst)}::VARCHAR AS v)", canons=canons)
            return f["only_src"], f["only_dst"]

    for text, delivered in (("007", "7"), ("1e2", "100"), ("7", "7.0")):
        assert diff(text, delivered) == (1, 1), f"varchar variant {text!r} delivered as {delivered!r} must be a difference"
    for number, delivered in (("1E+2", "100"), ("0.1", "0.1"), ("1.7976931348623157E+308", "17976931348623157" + "0" * 292), ("1E-07", "0.0000001")):
        assert diff(NUMBER_TAG + number, delivered) == (0, 0), f"float variant {number!r} delivered as {delivered!r} is the same value"
    assert diff(NUMBER_TAG + "0.5", "0.25") == (1, 1), "a different float is a difference"
    assert diff("abc", "abc") == (0, 0)


def _pg_server_text_datum_self_test() -> None:
    """The PostgreSQL server-text render answers NULL for a NULL datum only: a composite ROW(NULL,NULL) is non-null, so `IS NOT NULL` (row-wise) must not decide it."""
    rows, _ = ledger("postgres", "batch")
    served = {n: _render(r)["server"] for n, r in rows.items() if r.get("delivery") == "server_text"}
    assert served and all("num_nonnulls({c})" in e and "IS NOT NULL" not in e for e in served.values()), served
    assert pg_text() in served.values(), "the fallback text is the ledger's"


def _mysql_server_render_self_test() -> None:
    """No MySQL server-side render pads with LPAD, which cuts a value longer than its width (an 838-hour TIME lost a digit)."""
    rows, _ = ledger("mysql", "batch")
    served = {n: _render(r)["server"] for n, r in rows.items() if _render(r).get("server")}
    assert served and not [n for n, e in served.items() if "LPAD(" in e.upper()], served


def _mysql_text_decimal_self_test() -> None:
    """A signed scale 0, an unsigned or a wide DECIMAL is read as text; a signed scaled one keeps the scanner's DECIMAL."""
    text = ("DECIMAL(1,0)", "DECIMAL(10,0)", "DECIMAL(38,0)", "DECIMAL(10,2) UNSIGNED", "DECIMAL(39,0)", "DECIMAL(65,30)", "DECIMAL(10)")
    assert all(_mysql_scanner_text_decimal(n) for n in text), text
    assert not any(_mysql_scanner_text_decimal(n) for n in ("DECIMAL(10,2)", "DECIMAL(38,30)", "DOUBLE", "BIGINT UNSIGNED"))


def _mysql_source_text_decimal_self_test() -> None:
    """A MySQL table whose only scanner-misread decimal is narrow (a scale 0 or an unsigned one) is read through a CHAR cast, never as the bare relation; a signed scaled one is read bare, unless a second database differs from it only in letter case."""

    class Catalog:
        """A MySQL catalog answering the queries `_source` makes for one table of two columns."""

        def __init__(self, amount: str, databases: tuple[str, ...] = ("d",)) -> None:
            self.amount, self.databases = amount, databases

        def rows(self, sql: str) -> list:
            """The catalog's answer to one `mysql_query` the source builder issues."""
            if "KEY_COLUMN_USAGE" in sql:
                return [("id",)]
            if "COLUMN_TYPE" in sql:
                return [("id", b"int"), ("amount", self.amount.encode())]
            if "LIMIT 0" in sql:
                return []
            if "INVISIBLE" in sql:
                return []
            if "SCHEMATA" in sql:
                return [(d,) for d in self.databases]
            raise AssertionError(sql)

    spec = {"engine": "mysql", "url": "mysql://u@h:1/d", "database": "d", "table": "d.t"}
    for narrow in ("decimal(10,0)", "decimal(10,2) unsigned"):
        src, _key, _native = _source(Catalog(narrow), spec, {})
        assert "CAST(`amount` AS CHAR) AS `amount`" in src and not src.startswith("my."), (narrow, src)
        assert "CAST(`id` AS CHAR)" not in src, (narrow, src)
    src, _key, _native = _source(Catalog("decimal(10,2)"), spec, {})
    assert src == "my.d.t", src
    src, _key, _native = _source(Catalog("decimal(10,2)", ("d", "D")), spec, {})
    assert src.startswith("mysql_query(") and "FROM `d`.`t`" in src, src


def _numeric_cursor_bound_self_test() -> None:
    """A cursor the oracle reads as text but the catalog declares numeric (a MySQL scale 0 or unsigned DECIMAL) is windowed by value, not as text."""
    import duckdb

    with duckdb.connect() as con:
        con.sql("CREATE TABLE t AS SELECT * FROM (VALUES ('5'), ('10'), ('100')) v(c)")
        for native in ("DECIMAL(10,0)", "DECIMAL(10,2) UNSIGNED", "DECIMAL(65,30)", "NUMBER(10)", "NUMBER", "BINARY_DOUBLE"):
            got = sorted(int(r[0]) for r in con.sql(f"SELECT c FROM t WHERE {_bound('c', '>', 5, native)}").fetchall())
            assert got == [10, 100], (native, got)
            kept = sorted(int(r[0]) for r in con.sql(f"SELECT c FROM t WHERE {_bound('c', '<=', 10, native)}").fetchall())
            assert kept == [5, 10], (native, kept)
    assert _bound("c", ">", "5", "VARCHAR(10)") == "c > '5'" and _bound("c", ">", "5", None) == "c > '5'", "a text cursor compares as text"


def _folded_duplicate_self_test() -> None:
    """A key delivered twice in one run of a cumulative export is a finding naming the key and the manifest; one delivered by two runs is an update."""
    import tempfile
    from unittest import mock

    import pyarrow as pa
    import pyarrow.parquet as pq

    from . import duck

    Session = _fake_session()

    def delivered(root: str, runs: list[list[list[int]]]) -> list[str]:
        names = []
        for i, parts in enumerate(runs):
            files = []
            for j, ids in enumerate(parts):
                pq.write_table(pa.table({"id": pa.array(ids, pa.int64())}), os.path.join(root, f"r{i}-{j}.parquet"))
                files.append({"path": f"r{i}-{j}.parquet"})
            doc = {"status": "success", "run_id": f"run{i}", "finished_at": f"2026-11-10T00:0{i}:00Z", "row_count": sum(map(len, parts)), "parts": files,
                   "source": {"extraction": {"cursor_column": "id", "cursor_high": str(max(map(max, parts)))}}}
            with open(os.path.join(root, f"manifest-{i}.json"), "w") as fh:
                json.dump(doc, fh)
            names.append(f"manifest-{i}.json")
        return names

    def graded_run(runs: list[list[list[int]]], n_src: int = 3) -> dict:
        with tempfile.TemporaryDirectory() as d:
            names = delivered(d, runs)
            spec = {"engine": "postgres", "mode": "batch", "cumulative": True, "url": "postgresql://x/y", "table": "public.t", "out_dir": d,
                    "snapshot_dir": os.path.join(d, "snapshot"), "manifests": names, "new_manifests": names[-1:], "snapshot_manifests": [], "new_snapshot_manifests": []}
            with mock.patch.object(duck, "Oracle", Session), mock.patch(f"{__name__}._source", _fake_source(n_src)):
                return grade(spec)

    clean = graded_run([[[1, 2, 3]]])
    assert not clean["failures"], f"a run delivering each key once is sound: {clean['failures']}"
    twice = graded_run([[[1, 2, 3], [3]]])
    assert any("manifest-0.json" in x and "(3)" in x and "2 times" in x for x in twice["failures"]), \
        f"a key delivered twice in one run is a finding naming the key and the manifest: {twice['failures']}"
    reload = graded_run([[[1, 2]], [[2, 3]]])
    assert not reload["failures"], f"a key an earlier run delivered and a later run delivers again is an update, not a duplicate: {reload['failures']}"


def _key_absent_self_test() -> None:
    """A CDC stream and a cumulative export that deliver no column of the source's key are a finding naming the key, never an oracle crash; a stream that carries it is graded."""
    import tempfile
    from unittest import mock

    import pyarrow as pa
    import pyarrow.parquet as pq

    from . import duck

    Session = _fake_session()

    def delivered(root: str, sub: str, cols: dict, cdc: bool) -> tuple[str, list[str]]:
        d = os.path.join(root, sub)
        os.makedirs(d)
        pq.write_table(pa.table(cols), os.path.join(d, "p.parquet"))
        name = "manifest-0.json"
        with open(os.path.join(d, name), "w") as fh:
            json.dump({"status": "success", "run_id": "r0", "finished_at": "2026-11-24T00:00:00Z", "row_count": 3, "parts": [{"path": "p.parquet"}],
                       "source": {"extraction": {"cursor_column": "id", "cursor_high": "3"}}}, fh)
        return d, [name]

    def graded(cols: dict, cdc: bool) -> dict:
        with tempfile.TemporaryDirectory() as root:
            out, names = delivered(root, "out", cols, cdc)
            snap, snames = delivered(root, "snapshot", cols, cdc) if cdc else (os.path.join(root, "snapshot"), [])
            spec = {"engine": "postgres", "mode": "cdc" if cdc else "batch", "cumulative": not cdc, "url": "postgresql://x/y", "table": "public.t", "key": [],
                    "out_dir": out, "snapshot_dir": snap, "manifests": [] if cdc else names, "new_manifests": [] if cdc else names,
                    "snapshot_manifests": snames, "new_snapshot_manifests": snames, "snapshot": cdc}
            with mock.patch.object(duck, "Oracle", Session), mock.patch(f"{__name__}._source", _fake_source(3)):
                return verdict_of(grade, spec)

    for cdc in (True, False):
        said = graded({"name": ["a", "b", "c"]}, cdc).get("failures") or []
        assert len(said) == 1 and said[0].startswith("KEY: key column(s) `id`") and "columns delivered: name" in said[0], \
            f"{'cdc' if cdc else 'batch'}: a delivery without the source's key column is one finding naming the column: {said}"
    Session.loads, Session.types = [("public_t", "db.public_t", "success", 3, "2026-11-24T00:00:00Z")], []

    def warehouse(sql: str, *_a, **_k) -> str:
        """A ClickHouse answer: a catalog of `name`, `__pos` or the change log itself, with no `id` column."""
        return "(SELECT 'name' AS name, 'String' AS type UNION ALL SELECT '__pos', 'String')" if "system.columns" in sql else "(SELECT 'a' AS name, 'p1' AS __pos)"

    spec = {"engine": "postgres", "mode": "batch", "state": "", "url": "postgresql://x/y", "export": "t", "table": "public.t", "load": {"target": "clickhouse", "database": "db"}}
    with mock.patch.object(duck, "Oracle", Session), mock.patch(f"{__name__}._source", _fake_source(3)), mock.patch(f"{__name__}._clickhouse", lambda _l, _p, sql: warehouse(sql)):
        said = verdict_of(grade_load, spec).get("failures") or []
    assert len(said) == 1 and said[0].startswith("KEY: key column(s) `id`") and "the warehouse table" in said[0], f"a change log without the key column is one finding: {said}"
    kept = graded({"id": pa.array([1, 2, 3], pa.int64()), "name": ["a", "b", "c"]}, True)
    assert not any(x.startswith("KEY:") for x in kept.get("failures", [])), f"a stream that carries the key is graded as before: {kept}"
    assert verdict_of(lambda _s: (_ for _ in ()).throw(Unreachable("x")), {}) == {"skip": "x"}, "an unreachable source stays a named skip"
    try:
        verdict_of(lambda _s: 1 / 0, {})
    except ZeroDivisionError:
        pass
    else:
        raise AssertionError("a real crash stays a crash, never a verdict")


def _zone_less_self_test() -> None:
    """A zone-less naive timestamp is accepted only on a table a pinned release at or before the UTC change loaded, and never for a zoned one."""
    import tempfile

    utc = "Nullable(DateTime64(6, 'UTC'))"

    def row(delivery: str, lands: str) -> dict:
        """A ledger row that names the type a column has in ClickHouse."""
        return {"delivery": delivery, ClickHouseTarget.engine: lands}

    naive, zoned = row("Timestamp(µs)", utc), row('Timestamp(µs, "UTC")', utc)
    ch_of, native = {"n": naive, "z": zoned}, {"n": "DATETIME(6)", "z": "TIMESTAMPTZ"}

    def findings(types: dict, legacy: bool) -> list[str]:
        return clickhouse_type_findings(ch_of, {}, types, native, ["id"], legacy, {})

    old = {"n": "Nullable(DateTime64(6))", "z": utc}
    assert zone_less(utc) == "Nullable(DateTime64(6))" and zone_less("Int64") == "Int64"
    assert findings({"n": utc, "z": utc}, False) == [] and findings({"n": utc, "z": utc}, True) == []
    assert findings(old, True) == [], "a naive timestamp a release created stays zone-less"
    tree = findings(old, False)
    assert len(tree) == 1 and "`n`" in tree[0] and "TYPE" in tree[0], f"a zone-less type on a table this tree created is a finding: {tree}"
    assert len(findings({"n": utc, "z": "Nullable(DateTime64(6))"}, True)) == 1, "a zoned column never loses its zone, legacy or not"
    number = {"VER": row("decimal_plain", "Nullable(String)"), "ID": row("Int64", "Nullable(Int64)")}
    kinds = {"VER": "NUMBER", "ID": "NUMBER(10)"}
    declared = clickhouse_type_findings(number, {}, {"VER": "Nullable(Int64)", "ID": "Nullable(Int64)"}, kinds, [], False, {"VER": "int64"})
    assert declared == [], f"a column the export declares under `columns:` is not graded against the ledger's type: {declared}"
    bare = clickhouse_type_findings(number, {}, {"VER": "Nullable(Int64)", "ID": "Nullable(Int64)"}, kinds, [], False, {})
    assert len(bare) == 1 and "`VER`" in bare[0], f"an undeclared NUMBER column that lands as Int64 is still a finding: {bare}"
    other = clickhouse_type_findings(number, {}, {"VER": "Nullable(Int64)", "ID": "Nullable(String)"}, kinds, [], False, {"VER": "int64"})
    assert len(other) == 1 and "`ID`" in other[0], f"an override on one column excuses no other column: {other}"
    with tempfile.TemporaryDirectory() as d:
        def binary(version: str) -> str:
            path = os.path.join(d, f"rivet-{version}")
            with open(path, "w") as f:
                f.write(f"#!/bin/sh\necho 'rivet {version}'\n")
            os.chmod(path, 0o755)
            return path

        assert created_zone_less({"released_by": [binary("0.32.2")]})
        assert created_zone_less({"released_by": [binary("0.31.0"), binary("0.33.0")]})
        assert not created_zone_less({"released_by": [binary("0.32.3")]}), "a release that already creates the zone is no excuse"
        assert not created_zone_less({}) and not created_zone_less({"released_by": []}), "no release named: this tree created the table"
        mute = os.path.join(d, "mute")
        with open(mute, "w") as f:
            f.write("#!/bin/sh\necho nothing\n")
        os.chmod(mute, 0o755)
        try:
            created_zone_less({"released_by": [mute]})
        except ValueError:
            pass
        else:
            raise AssertionError("a binary that names no version must be an error, not a verdict")


def _mongo_document_self_test() -> None:
    """A MongoDB document is graded whole: every value, BSON type and key order rivet's relaxed and canonical forms show passes, any other delivery is a difference."""
    import datetime

    from bson import Binary, Code, Decimal128, MaxKey, MinKey, ObjectId, Regex, Timestamp, json_util
    from bson.datetime_ms import DatetimeMS
    from bson.int64 import Int64

    from .value_diff import mongo_delivered, mongo_either, mongo_form, mongo_id_text, mongo_table

    oid = ObjectId("65f000000000000000000001")
    whole = {"z": 1, "a": Int64(2**40), "d": 1.0, "nan": float("nan"), "dec": Decimal128("1.10"), "b": Binary(b"\x00\xff", 5), "n": None,
             "t": datetime.datetime(2024, 1, 2, 3, 4, 5, 678000, datetime.timezone.utc), "far": DatetimeMS(2**55), "old": DatetimeMS(-1),
             "ts": Timestamp(7, 1), "re": Regex("^x", "i"), "max": MaxKey(), "in": {"y": [1, "1", {"x": True}]},
             "as": [{"$numberLong": "5"}, {"$numberLong": "5", "extra": "x"}, {"$date": "no"}, {"$numberDouble": "?"}]}
    source = [{"_id": 1, "v": "a"}, {"_id": Int64(2)}, {"_id": "zzz"}, {"_id": oid}, {"_id": 3.5}, {"_id": "7", **whole}]

    def delivered(mode) -> list[tuple[str, str]]:
        options = json_util.JSONOptions(json_mode=mode)
        return [(mongo_id_text(d["_id"]), json_util.dumps(d, json_options=options)) for d in source]

    def diff(rows: list[tuple[str, str]], docs: list[dict] = source) -> tuple[int, int]:
        with _Mem() as ora:
            ora.db.register("held", mongo_table([d["_id"] for d in docs], [mongo_form(d) for d in docs]))
            ora.db.register("parts", mongo_table([i for i, _ in rows], [d for _, d in rows]))
            f = compare(ora, "held", mongo_delivered(ora, "held", "parts"), key=["_id"], verbatim=Side.of("mongo").exact)
            assert not f["missing"], f
            return f["only_src"], f["only_dst"]

    good = delivered(json_util.JSONMode.RELAXED)
    assert diff(good) == diff(delivered(json_util.JSONMode.CANONICAL)) == (0, 0), diff(good)
    assert diff(good[:1], source[:1]) == (0, 0), "a collection of integer `_id`s"
    assert diff(good[:-1]) == (1, 0), "a document not delivered"
    for was, now in (('"_id": "7"', '"_id": 7'), ('"z": 1,', '"z": 1.0,'), ('"z": 1,', '"z": "1",'), ('"d": 1.0', '"d": 1'), ("1.10", "1.1"),
                     ('"n": null, ', ""), (".678Z", ".677Z"), ('{"y": [1, "1"', '{"y": ["1", 1'), ('"z": 1, ', ""), ("36028797018963968", "36028797018963967"),
                     (', "extra": "x"', ""), ('"$date": "no"', '"$date": "on"')):
        row = (good[-1][0], good[-1][1].replace(was, now, 1))
        assert row != good[-1], f"no `{was}` in {good[-1]}"
        assert diff(good[:-1] + [row]) == (1, 1), f"`{was}` delivered as `{now}` is a difference"
    assert diff(good[:2] + [("zzy", good[2][1])] + good[3:]) == (1, 1), "an `_id` column that does not show the document's `_id`"
    from .value_diff import mongo_id_type

    ids = [1, 1.5, Decimal128("1"), "1", True, oid, Binary(b"1"), None, {"a": 1}, whole["t"], DatetimeMS(-1), Timestamp(7, 1), Regex("^x"), MinKey(), MaxKey(), Code("f")]
    want = ["number"] * 3 + ["string", "bool", "objectId", "binData", "null", "object", "date", "date", "timestamp", "regex", "minKey", "maxKey", "other"]
    assert [mongo_id_type(v) for v in ids] == want
    pair = ([1, "1"], [mongo_form({"_id": 1}), mongo_form({"_id": "1"})])
    with _Mem() as ora:
        ora.db.register("held", mongo_table(*pair, True))
        for swap, differ in ((False, 0), (True, 2)):
            ora.db.register("parts", mongo_table(pair[0][:: -1 if swap else 1], pair[1], True))
            f = compare(ora, "held", mongo_delivered(ora, "held", "parts"), key=["_id", "_id_type"], verbatim=Side.of("mongo").exact)
            assert (f["only_src"], f["only_dst"]) == (differ, differ), f"the type named beside `_id` is the document's: {f}"
    with _Mem() as ora:
        for name, v in (("now", "b"), ("were", "a")):
            ora.db.register(name, mongo_table([1, 2, 3], [mongo_form({"_id": i, "v": v}) for i in (1, 2, 3)]))
        for third, differ in (("b", 0), ("c", 1)):
            shown = ", ".join(f"({i}, '{{\"_id\": {i}, \"v\": \"{v}\"}}')" for i, v in ((1, "a"), (2, "b"), (3, third)))
            got = mongo_delivered(ora, "now", f'(SELECT * FROM (VALUES {shown}) v("_id", "document"))')
            f = compare(ora, mongo_either("now", "were", got), got, key=["_id"], verbatim=Side.of("mongo").exact)
            assert (f["only_src"], f["only_dst"]) == (differ, differ), f"a document as it was or as it is, no third state: {f}"


def _range_window_self_test() -> None:
    """A sealed plan's chunk ranges select source rows by value for a numeric and a text key, and a mongodb URL without a database is a named skip."""
    ranges = [[1, 2], [3, 4], [5, 5]]
    with _Mem() as ora:
        ora.db.sql("CREATE TABLE num AS SELECT * FROM (VALUES (1::BIGINT), (2), (3), (5), (6)) v(\"ID\")")
        ora.db.sql("CREATE TABLE txt AS SELECT CAST(\"ID\" AS VARCHAR) AS \"ID\" FROM num")
        for rel in ("num", "txt"):
            window = range_window("ID", ranges)
            assert ora.rows(f"SELECT count(*) FROM (SELECT * FROM {rel} WHERE {window})") == [(4,)], f"{rel}: the ranges keep ids 1,2,3,5"
            assert _columns(ora, f"(SELECT * FROM {rel} WHERE {window})"), f"{rel}: the windowed relation describes"
    try:
        _source(None, {"engine": "mongo", "url": "mongodb://h:1/", "database": "", "table": "c"}, {})
    except Unreachable as e:
        assert "no database" in str(e), e
    else:
        raise AssertionError("a mongodb URL with no database must be a named skip, never a driver traceback")


def _window_clause_self_test() -> None:
    """A time window keeps its opening midnight and drops the instant before it, for every form a source reads the column in."""
    w = {"column": "t", "since": "2026-03-07", "unix": False}
    with _Mem() as ora:
        assert window_clause(ora, "t", {}) == "" and window_clause(ora, "t", {"window": None}) == "", "another mode owes the whole source"
        ora.db.sql("SET TimeZone = 'UTC'")
        for kind in ("TIMESTAMP", "TIMESTAMPTZ", "VARCHAR"):
            rel = f"(SELECT CAST(x AS {kind}) AS t FROM (VALUES ('2026-03-06 23:59:59.999999'), ('2026-03-07 00:00:00'), ('2026-03-09 01:00:00'), (NULL)) v(x))"
            assert ora.scalar(f"SELECT count(*) FROM {rel}{window_clause(ora, rel, {'window': w})}") == 2, kind
        days = "(SELECT CAST(x AS DATE) AS t FROM (VALUES ('2026-03-06'), ('2026-03-07')) v(x))"
        assert ora.scalar(f"SELECT count(*) FROM {days}{window_clause(ora, days, {'window': w})}") == 1, "DATE"
        for kind in ("BIGINT", "VARCHAR"):
            rel = f"(SELECT CAST(x AS {kind}) AS t FROM (VALUES (1772841599), (1772841600)) v(x))"
            assert ora.scalar(f"SELECT count(*) FROM {rel}{window_clause(ora, rel, {'window': {**w, 'unix': True}})}") == 1, f"unix {kind}"


def _settle_self_test() -> None:
    """An aged row held back is a finding unless a young row lies at or before it; so is a delivered row that is young even now, but only this run's."""
    spec = {"since": dt.datetime.now(dt.timezone.utc).isoformat(), "settle": {"after_secs": 3600}}

    def said(ages: str, delivered: str, this_run: str) -> list[str]:
        rel = f"(SELECT id, now() - to_minutes(age) AS t FROM (VALUES {ages}) v(id, age))"
        return settle_findings(ora, rel, '"id"', '"t"', delivered, this_run, spec)

    with _Mem() as ora:
        ora.db.sql("SET TimeZone = 'UTC'")
        assert said("(1, 120), (2, 5), (3, 120)", "id <= 1", "id <= 1") == [], "a young row holds back what follows it"
        for ages in ("(1, 120), (2, 120), (3, 5)", "(1, 120), (2, NULL), (3, 5)"):
            held = said(ages, "id <= 1", "id <= 1")
            assert len(held) == 1 and "1 row(s) older" in held[0], (ages, held)
        early = said("(1, 120), (2, 5)", "id <= 2", "id <= 2")
        assert len(early) == 1 and "1 row(s) younger" in early[0], early
        assert said("(1, 5), (2, 120)", "id <= 2", "id > 1 AND id <= 2") == [], "a row an earlier run delivered may have changed since"


def _standing_delivery_self_test() -> None:
    """The newest manifest of each directory stands: an older run's copy beside it does not, another partition's does."""
    import tempfile

    with tempfile.TemporaryDirectory() as root:
        for name, at in (("d=1/manifest-b.json", "2026-01-01"), ("d=1/manifest-a.json", "2026-01-02"), ("d=2/manifest-c.json", "2026-01-01")):
            os.makedirs(os.path.dirname(os.path.join(root, name)), exist_ok=True)
            with open(os.path.join(root, name), "w") as f:
                json.dump({"finished_at": at}, f)
        names = ["d=1/manifest-a.json", "d=1/manifest-b.json", "d=2/manifest-c.json"]
        assert standing_delivery(root, names) == ["d=1/manifest-a.json", "d=2/manifest-c.json"], standing_delivery(root, names)
    assert standing_delivery("/nowhere", []) == [], "a destination with no delivery has none standing"


class _Mem:
    """An in-memory DuckDB session with the `duck.Oracle` calls `compare` uses."""

    def __init__(self) -> None:
        import duckdb

        self.db = duckdb.connect()

    def rows(self, sql: str) -> list:
        """Every row of `sql`."""
        return self.db.sql(sql).fetchall()

    def scalar(self, sql: str) -> object:
        """The first cell of `sql`."""
        return self.rows(sql)[0][0]

    def __enter__(self) -> "_Mem":
        return self

    def __exit__(self, *_exc) -> None:
        self.db.close()


def _stdout_self_test() -> None:
    """A stdout run's ledger is the success row it recorded since it began: an older row, a failed one, a wrong count or a second row is a finding."""
    with _Mem() as ora:
        ora.db.sql("ATTACH ':memory:' AS st")
        ora.db.sql("CREATE TABLE st.export_metrics (export_name VARCHAR, run_at VARCHAR, total_rows BIGINT, status VARCHAR)")
        ora.db.sql("INSERT INTO st.export_metrics VALUES ('e', '2026-10-07T01:00:00.5+00:00', 50, 'success'), "
                   "('e', '2026-10-07T02:00:00.123456+00:00', 7, 'failed'), ('other', '2026-10-07T02:00:00+00:00', 50, 'success')")
        spec = {"state": "state.db", "export": "e", "since": "2026-10-07T01:00:00Z"}
        assert stdout_ledger(ora, spec, 50) == [], stdout_ledger(ora, spec, 50)
        assert stdout_ledger(ora, {**spec, "state": None}, 3) == [], "no state DB is the caller's PARTIAL, not a finding here"
        assert "total_rows [50]" in stdout_ledger(ora, spec, 49)[0] and "holds 49 row(s)" in stdout_ledger(ora, spec, 49)[0]
        assert "total_rows []" in stdout_ledger(ora, {**spec, "since": "2026-10-07T01:00:01Z"}, 50)[0], "a row from before this run is not its ledger"
        ora.db.sql("INSERT INTO st.export_metrics VALUES ('e', '2026-10-07T03:00:00+00:00', 50, 'success')")
        assert "total_rows [50, 50]" in stdout_ledger(ora, spec, 50)[0], "one run records one success row"


def _ndjson_self_test() -> None:
    """A `rivet cdc` NDJSON line reads back by the source's column names: a delete's key from its before image, its position as text."""
    import tempfile

    with _Mem() as ora:
        ora.db.sql("CREATE TABLE source_rows (id BIGINT, v VARCHAR)")
        path = os.path.join(tempfile.mkdtemp(prefix="rig-ndjson-"), "e.jsonl")
        with open(path, "w") as f:
            f.write('{"op":"insert","table":"t","before":null,"after":[1,"a"],"pos":{"lsn":"0/10"},"seq":0}\n'
                    '{"op":"delete","table":"t","before":[2,null],"after":null,"pos":{"lsn":"0/20"},"seq":1}\n')
        got = ora.rows(f"SELECT id, v, __op, json_extract_string(__pos, '$.lsn'), __seq FROM {_ndjson(ora, [path], 'postgres')} ORDER BY __seq")
        assert got == [("1", "a", "insert", "0/10", 0), ("2", None, "delete", "0/20", 1)], got
        assert [c for c, _ in _columns(ora, _ndjson(ora, [path], "mongo"))][:2] == ["_id", "document"]


def _compare_self_test() -> None:
    """`compare` and the anchor image, end to end over in-memory relations."""
    import tempfile

    def diff(src: str, dst: str, **kw) -> tuple[int, int]:
        with _Mem() as ora:
            ora.db.sql(f"CREATE TABLE a AS {src}")
            ora.db.sql(f"CREATE TABLE b AS {dst}")
            f = compare(ora, "a", "b", **kw)
            return f["only_src"], f["only_dst"]

    render = {"t": "strftime({c}, '%Y-%m-%d %H:%M:%S.%f')"}
    stamp = "SELECT 1 AS id, TIMESTAMP '2024-02-29 13:14:15.5' AS t"
    assert diff(stamp, "SELECT 1 AS id, '2024-02-29 13:14:15.500000'::VARCHAR AS t", duck=render, text_dest=frozenset({"t"})) == (0, 0)
    j = "SELECT 1 AS id, {!r}::VARCHAR AS j"
    assert diff(j.format('{"x": 3.141592653589793238462}'), j.format('{"x":3.141592653589793}')) == (1, 1), \
        "a JSON number rounded through a double is a difference"
    assert diff(j.format('{"a":1,"a":2}'), j.format('{"a":2}')) == (1, 1), "a collapsed duplicate JSON key is a difference"
    assert diff(j.format('{"b": 1, "a": [1, 2.50]}'), j.format('{"a":[1,2.5],"b":1}')) == (0, 0), "key order and number spelling are not"
    t = "SELECT {!r}::VARCHAR AS t"
    for a, b in ((" 2035-08-07 09:08:07 ", "2035-08-07T09:08:07Z"), ("1:02:03", "001:02:03"), ('  {"a":1}', '{"a":1}'), ("PT", "PT0S")):
        assert diff(t.format(a), t.format(b), verbatim=frozenset({"t"})) == (1, 1), f"text {a!r} delivered as {b!r} is a difference"
    assert diff(t.format("1:2:3.4.5"), t.format("PT1..S")) == (1, 1), "malformed interval text compares as text, never raises"
    assert diff("SELECT '02134'::VARCHAR AS z", "SELECT 2134::BIGINT AS z") == (1, 1), "text '02134' is not the number 2134"
    assert diff("SELECT 2134::BIGINT AS z", "SELECT '2134'::VARCHAR AS z") == (0, 0), "a number delivered as its text is the same value"
    assert diff("SELECT -0.0::DOUBLE AS f", "SELECT 0.0::DOUBLE AS f") == (1, 1), "a lost float sign is a difference"
    assert diff("SELECT 1234567890123456.78::DECIMAL(20,2) AS m", "SELECT 1234567890123456.78::DOUBLE AS m") == (1, 1), \
        "a decimal delivered through a double loses its cents"
    assert diff("SELECT 0.10::DECIMAL(10,2) AS m", "SELECT 0.1::DOUBLE AS m") == (0, 0)
    seventh, held = "SELECT 1 AS id, '2026-06-23 10:00:00.1234567' AS t", "SELECT 1 AS id, {}::BIGINT AS t"
    for ns, want in (("1782208800123456700", (0, 0)), ("1782208800123456600", (1, 1)), ("1782208800123456", (1, 1)), ("NULL", (1, 1))):
        assert diff(seventh, held.format(ns), ns_counts=frozenset({"t"})) == want, f"INT64 nanoseconds {ns} beside a datetime2(7)"
    assert diff(seventh, held.format("1782208800123456700")) == (1, 1), "a count of a column the ledger does not deliver in nanoseconds is a number"
    flags = "SELECT * FROM (VALUES (1, {}), (2, {}), (3, {})) v(id, b)"
    assert diff(flags.format(1, 0, 5), flags.format(0, 1, 1), defects={"b": ["5"]}, key=["id"]) == (2, 0), \
        "a swap between rows is not excused by a sample on a third row"
    assert diff(flags.format(1, 0, 5), flags.format(1, 0, 1), defects={"b": ["5"]}, key=["id"]) == (0, 0), "a declared sample may differ"
    assert diff(flags.format(1, 0, 5), flags.format(1, 7, 1), defects={"b": ["5"]}) != (0, 0), \
        "without a key, a delivered value no sample explains is still a difference"

    with _Mem() as ora:
        ora.db.sql("CREATE TABLE s AS SELECT '1' AS \"ID\", '7' AS k")
        ora.db.sql("CREATE TABLE w AS SELECT 1::DECIMAL(38,9) AS \"ID\", '7' AS k UNION ALL SELECT 2, '7'")
        held = f"SELECT count(*) FROM w WHERE EXISTS (SELECT 1 FROM s WHERE {key_match(ora, 's', 's', 'w', 'w', ['ID', 'k'])})"
        assert ora.scalar(held) == 1, "a NUMBER key read from BigQuery as DECIMAL(38,9) is the source's key, by value"
    with _Mem() as ora:
        ora.db.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) v(id, v)")
        with tempfile.TemporaryDirectory() as d:
            img = os.path.join(d, "anchor.parquet")
            write_image(ora, "t", img)
            assert image_state(img) == "image" and image_state(os.path.join(d, "none.parquet")) is None
            assert changes_between(ora, None, img, ["id"]) is None, "a first run with no earlier image owes nothing knowable"
            rec = os.path.join(d, "cursor.json")
            a, b = os.path.join(d, "a"), os.path.join(d, "b")
            for out, high in ((a, "40"), (b, "50")):
                os.makedirs(out)
                with open(os.path.join(out, "m.json"), "w") as fh:
                    json.dump({"source": {"extraction": {"cursor_column": "id", "cursor_low": "999", "cursor_high": high}}}, fh)
            spec = {"cursor_record": rec, "out_dir": a}
            record, low = delta_window(spec, a, ["m.json"])
            assert low is None, "a stream's first destination owes every row, whatever cursor_low rivet wrote"
            save_delta_window(spec, record, ["m.json"])
            assert delta_window({**spec, "out_dir": b}, b, ["m.json"])[1] == "40", "a later destination starts where the stream's last graded run ended"
            assert delta_window(spec, a, ["m.json"])[1] is None, "a destination keeps the bound it was first graded with"
            owed = changes_between(ora, None, img, ["id"], first_owes_all=True)
            assert sorted(r[0] for r in ora.rows(f"SELECT id FROM {owed}")) == ["1", "2", "3"], "an engine anchored server-side owes all"
            ora.db.sql("UPDATE t SET v = 'B' WHERE id = 2; INSERT INTO t VALUES (4, 'd'); DELETE FROM t WHERE id = 3")
            got = sorted(r[0] for r in ora.rows(f"SELECT id FROM {changed_keys(ora, img, 't', ['id'])}"))
            assert got == ["2", "4"], f"rows changed since the anchor are the inserted and updated ones, got {got}"
            ora.db.sql("ALTER TABLE t ADD COLUMN w INTEGER")
            got = sorted(r[0] for r in ora.rows(f"SELECT id FROM {changed_keys(ora, img, 't', ['id'])}"))
            assert got == ["2", "4"], f"an added column alone changes no row, got {got}"
            assert sorted(r[0] for r in ora.rows(f"SELECT id FROM {changed_keys(ora, None, 't', ['id'])}")) == ["1", "2", "4"], \
                "with no table at the anchor every row is new"


def _anchor_self_test() -> None:
    """Where a stream anchors, and the keys a PostgreSQL slot's pending changes name."""
    import tempfile

    begins = [e for e in SOURCES if anchor_action(e, False, True) == "begin"]
    assert begins == [e for e in SOURCES if e != "mssql"], f"no slot/checkpoint yet, so the run anchors at its open: {begins}"
    assert anchor_action("mssql", False, False) == "owe_all", "SQL Server with no checkpoint reads its whole capture instance"
    assert anchor_action("postgres", True, False) == "slot", "a slot found existing anchored before this run"
    assert anchor_action("postgres", True, True) is None and anchor_action("mysql", True, True) is None, "a recorded anchor is kept"
    assert anchor_action("mysql", True, False) is None, "a checkpoint no seen run wrote: the anchor is unknowable"
    assert anchor_action("mssql", None, False) is None, "no slot or checkpoint configured: nothing to say"
    lines = [
        "BEGIN 1",
        "table public.t: INSERT: id[bigint]:1 \"Order\"[text]:'a'' id[bigint]:9' v[integer]:1",
        "table public.t: UPDATE: old-key: id[bigint]:2 new-tuple: id[bigint]:3 \"Order\"[text]:null v[integer[]]:'{1}'",
        "table public.t: DELETE: id[bigint]:4",
        "table public.t: DELETE: (no-tuple-data)",
        "table public.other: INSERT: id[bigint]:5",
        "table \"S\".\"T x\": INSERT: \"K\"[text]:'it''s' n[int]:6",
        "COMMIT 1",
    ]
    assert test_decoding_keys(lines, ("public", "t"), ["id"]) == [("1",), ("2",), ("3",), ("4",)], \
        "every key a change names, an UPDATE's old and new; never a token inside a quoted value or another table's"
    assert test_decoding_keys(lines, ("S", "T x"), ["K", "n"]) == [("it's", "6")], "quoted identifiers and literals are unquoted"
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "k.parquet")
        write_keys([("1",), ("2",)], ["id"], p)
        with _Mem() as ora:
            assert ora.rows(f"SELECT id FROM read_parquet({_lit(p)}) ORDER BY id") == [("1",), ("2",)]


class _ServerMem(_Mem):
    """`_Mem` whose scanner calls answer from `answers` (keyed by a fragment of the scanner's SQL)."""

    def __init__(self, answers: dict[str, list]) -> None:
        super().__init__()
        self.answers = answers

    def rows(self, sql: str) -> list:
        """The canned answer whose key the SQL contains, else the real DuckDB result."""
        for frag, rows in self.answers.items():
            if frag in sql:
                return rows
        return super().rows(sql)


def _position_self_test() -> None:
    """The checkpoint is graded against the server: behind this run's events, ahead of the head, the engine's own refusals, a missing file."""
    import tempfile
    from unittest import mock

    def grade_at(engine: str, ckpt: dict | None, events: dict | None, answers: dict, **spec) -> tuple[list[str], list[str]]:
        """(findings, partial) of `position_findings` over a checkpoint file holding `ckpt` and one delivered event at `events`."""
        with tempfile.TemporaryDirectory() as d, _ServerMem(answers) as ora:
            path = os.path.join(d, "ck.json")
            if ckpt is not None:
                with open(path, "w") as f:
                    json.dump(ckpt, f)
            if events is not None:
                ora.db.sql(f"CREATE TABLE ev_new AS SELECT {pos_order(engine)} AS __ord FROM (SELECT {_lit(json.dumps(events))} AS __pos)")
            partial: list[str] = []
            with mock.patch.object(cdc_position, "mysql_binary_logs", lambda _url: logs):
                return position_findings(ora, {"engine": engine, "checkpoint": path, "url": "u", **spec}, "ev_new" if events is not None else None, pos_order(engine), partial), partial

    pg = {"pg_current_wal_insert_lsn": [("0/5000000",)], "pg_replication_slots": [("0/4000000",)]}
    ck = {"lsn": "0/4000000", "confirmed_first": True}
    assert grade_at("postgres", ck, {"lsn": "0/3000000"}, pg, slot="s") == ([], [])
    assert grade_at("postgres", ck, None, pg, slot="s") == ([], []), "an idle drained run owes no event"
    found, _ = grade_at("postgres", {**ck, "lsn": "0/2000000"}, {"lsn": "0/3000000"}, pg, slot="s")
    assert len(found) == 2 and "behind an event" in found[0] and "confirmed_flush_lsn" in found[1], found
    found, _ = grade_at("postgres", {**ck, "lsn": "0/6000000"}, {"lsn": "0/3000000"}, pg, slot="s")
    assert len(found) == 1 and "ahead of the server" in found[0], found
    found, part = grade_at("postgres", {"lsn": "0/2000000"}, None, pg, slot="s")
    assert found == [] and "confirmed_first" in part[0], "an unmarked checkpoint is a named partial, not a finding"
    assert grade_at("postgres", None, {"lsn": "0/3000000"}, pg, slot="s")[0][0].startswith("CHECKPOINT: the run delivered events but"), "no file after events"
    assert grade_at("postgres", None, None, pg, slot="s") == ([], []), "no file and no events owes nothing"
    assert position_findings(None, {"engine": "oracle", "checkpoint": "x"}, None, "", []) == [], "an engine without a reader is not graded"

    logs = [("binlog.000001", 500), ("binlog.000002", 300)]
    my: dict = {}
    at = lambda f, p: {"file": f, "pos": p}  # noqa: E731
    assert grade_at("mysql", at("binlog.000002", 200), at("binlog.000002", 150), my) == ([], [])
    assert "behind an event" in grade_at("mysql", at("binlog.000001", 400), at("binlog.000002", 150), my)[0][0]
    found, _ = grade_at("mysql", at("binlog.000002", 400), at("binlog.000002", 150), my)
    assert any("ahead of the server" in f for f in found) and any("past the end" in f for f in found), found
    found, _ = grade_at("mysql", at("binlog.000003", 4), None, my)
    assert any("does not hold" in f for f in found) and any("ahead of the server" in f for f in found), found
    logs = [("binlog.000009", 100), ("binlog.000010", 4)]
    assert grade_at("mysql", at("binlog.000010", 4), None, my) == ([], []), "file ordinals compare as numbers"

    ms = {"fn_cdc_get_max_lsn": [("0000002a0000010c0003",)], "max(start_lsn)": [(None,)]}
    assert grade_at("mssql", {"lsn": "0000002a0000010c0003"}, {"lsn": "0000002a000000f00001"}, ms) == ([], [])
    assert "ahead of the server" in grade_at("mssql", {"lsn": "0000002a0000010c0004"}, None, ms)[0][0]
    assert "behind an event" in grade_at("mssql", {"lsn": "0000002a000000e00001"}, {"lsn": "0000002a000000f00001"}, ms)[0][0]
    young = {**ms, "max(start_lsn)": [("0000002a0000020c0001",)]}
    assert grade_at("mssql", {"lsn": "0000002a0000020c0000"}, None, young) == ([], []), "an anchor below a young instance's start is above the max LSN and fine"
    assert "ahead of the server" in grade_at("mssql", {"lsn": "0000002a0000020c0002"}, None, young)[0][0]


def _layout_self_test() -> None:
    """The delivered layouts the oracle reads: CSV text, sub-prefix manifests, hive buckets, absence, numeric text."""
    import tempfile

    import pyarrow as pa
    import pyarrow.parquet as pq

    assert absent(Exception('relation "t" does not exist')) and absent(Exception("cross-database references are not implemented"))
    assert not absent(Exception('Conversion Error: Could not convert string "NaN" to DECIMAL(18,2)')), "a read error is an oracle error, never absence"
    assert "format(''%s'', \"n\")" in _pg_projection("t", {"n": "NUMERIC(18,2)"}, {}), "a bounded NUMERIC is read as text: NaN has no DECIMAL"
    assert '"e"::text[] AS "e"' in _pg_projection("t", {"e": "status[]", "n": "TEXT[]"}, {}, frozenset({"e"})), "an array of a user enum is read as text[]"
    assert '"n"::text[]' not in _pg_projection("t", {"e": "status[]", "n": "TEXT[]"}, {}, frozenset({"e"})), "another array keeps its own read"
    with tempfile.TemporaryDirectory() as d:
        with _Mem() as ora:
            ora.db.sql("CREATE TABLE src AS SELECT * FROM (VALUES (1, true, '\\x0A\\xFF'::BLOB, '', NULL::VARCHAR, 1.50::DECIMAL(10,2), 'a,\"b'), "
                       "(2, false, ''::BLOB, 'x', 'y', 2.00, 'z')) v(id, b, bin, e, n, m, q)")
            csv = os.path.join(d, "p.csv")
            with open(csv, "w") as fh:
                fh.write('id,b,bin,e,n,m,q\n1,true,0aff,"",,1.50,"a,""b"\n2,false,"",x,y,2.00,z\n')
            ora.db.sql(f"CREATE TABLE got AS SELECT * FROM {_parts(ora, [csv], 'csv')}")
            src = f"(SELECT {csv_text(_columns(ora, 'src'))} FROM src)"
            f = compare(ora, src, "got", numbers=frozenset({"m"}), verbatim=frozenset({"e", "n", "q"}))
            assert (f["only_src"], f["only_dst"], f["missing"]) == (0, 0, []), f"rivet's documented CSV text is the source: {f}"
            with open(csv, "w") as fh:
                fh.write('id,b,bin,e,n,m\n1,true,0aff,,,1.50\n2,false,"",x,y,2.00\n')
            ora.db.sql(f"CREATE OR REPLACE TABLE got AS SELECT * FROM {_parts(ora, [csv], 'csv')}")
            f = compare(ora, src, "got", numbers=frozenset({"m"}), verbatim=frozenset({"e", "n", "q"}))
            assert f["missing"] == ["q"] and f["only_src"] == 1, f"a dropped column and an empty string written as NULL are differences: {f}"

            for day, v in (("2024-01-01", "2024-01-01 10:00:00"), ("2024-01-02", "2024-01-03 00:00:00"), (HIVE_NULL, None)):
                os.makedirs(os.path.join(d, f"c={day}", "exp"))
                pq.write_table(pa.table({"c": pa.array([v], pa.string())}), os.path.join(d, f"c={day}", "exp", "part.parquet"))
                with open(os.path.join(d, f"c={day}", "exp", "manifest-r.json"), "w") as fh:
                    json.dump({"status": "success", "run_id": "r", "parts": [{"path": "part.parquet"}]}, fh)
            names = [f"c={day}/exp/manifest-r.json" for day in ("2024-01-01", "2024-01-02", HIVE_NULL)]
            parts = declared_parts(d, names)
            assert len(parts) == 3, f"a manifest in a sub-prefix declares parts beside itself: {parts}"
            assert misfiled(ora, parts, "c") == ["PARTITION: 1 row(s) sit under a `c=` directory whose label does not match their value"], \
                "a row under the wrong day's directory is a finding; the NULL bucket holding NULL is not"
            assert stream_parts({"dirs": [os.path.join(d, "c=2024-01-01", "exp")]}, ["r"]) and not stream_parts({"dirs": [d]}, ["r"])


def _ns_self_test() -> None:
    """A 9th fractional digit survives the read where DuckDB alone would drop it."""
    import tempfile

    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    from .value_diff import canon

    def written(ns: int) -> str:
        f = tempfile.NamedTemporaryFile(suffix=".parquet", delete=False).name
        pq.write_table(pa.table({
            "t": pa.array([45_296_123_456_789 + ns], pa.time64("ns")),
            "z": pa.array([1_700_000_000_123_456_789 + ns], pa.timestamp("ns", tz="UTC")),
        }), f)
        return f

    full, cut = written(0), written(-789)
    via_duck = lambda f: duckdb.sql(f"SELECT t::VARCHAR, z::VARCHAR FROM '{f}'").fetchall()  # noqa: E731
    assert via_duck(full) == via_duck(cut), "DuckDB alone reads both shapes at microseconds"
    ours = lambda f: [canon(v) for v in exact_text(pq.read_table(f)).to_pylist()[0].values()]  # noqa: E731
    assert ours(full) != ours(cut), "the oracle must see the 9th digit a delivery truncated"
    assert ours(full) == [("dur", 0, 0, "45296.123456789"), ("ts", "1700000000.123456789")], ours(full)


def verdict_of(run, spec: dict) -> dict:
    """The JSON verdict of `run(spec)`: a named skip for an unreachable source, a finding for an absent key column, a transient read re-run."""
    for attempt in range(3):
        try:
            verdict = run(spec)
            break
        except Unreachable as e:
            verdict = {"skip": str(e)}
            break
        except KeyAbsent as e:
            verdict = {"failures": [str(e)], "notes": [], "facts": {}, "key": []}
            break
        except Exception as e:  # noqa: BLE001 — every read is idempotent, so a transient one is re-run
            if attempt == 2 or not transient(e):
                raise
            time.sleep(2 * (attempt + 1))
    if verdict.get("failures") and spec.get("known_defect"):
        verdict["known_defect"] = known_defect_covers(spec["known_defect"], verdict["failures"])
    return verdict


if __name__ == "__main__":
    if sys.argv[1:] in (["grade"], ["grade-load"], ["grade-stdout"], ["image"], ["pairs"], ["table_pairs"], ["table_texts"], ["table_types"]):
        from . import duck
        from .stand_health import UNAVAILABLE_EXIT

        spec = json.load(sys.stdin)
        run = {"grade": grade, "grade-load": grade_load, "grade-stdout": grade_stdout, "image": take_image, "pairs": pairs, "table_pairs": table_pairs, "table_texts": table_texts, "table_types": table_types}[sys.argv[1]]
        try:
            sys.stdout.write(json.dumps(verdict_of(run, spec), default=str))
        except duck.OracleUnavailable as e:
            print(f"OracleUnavailable: {e}", file=sys.stderr)
            sys.exit(UNAVAILABLE_EXIT)
    else:
        _self_test()
