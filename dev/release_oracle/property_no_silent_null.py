"""No silent NULL: every non-NULL source value is delivered equal or refused with a code (owner rule 2026-11-08).

The grid is read from the product: engines from `SourceType`, modes from `ExportMode`, formats from
`FormatType`, override targets from `parse_type_str`, source columns from docs/type-capability-matrix.yaml.
Each cell seeds non-NULL edge values and a NULL row, runs `rivet check` and `rivet run`, and a second
reader (DuckDB) grades the delivered parts, never rivet's own counters.
"""

from __future__ import annotations

import concurrent.futures as cf
import dataclasses
import functools
import hashlib
import json
import math
import os
import re
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from datetime import time as dtime
from uuid import UUID
from zoneinfo import ZoneInfo
from decimal import ROUND_HALF_DOWN, Context, Decimal, InvalidOperation, localcontext
from pathlib import Path

import yaml

from dev.pytools import registry
from dev.pytools.engine_keys import source_keys
from dev.pytools.engines import Engine
from dev.pytools.per_engine import PerEngine

from . import cdc, core, engines
from . import type_edges as te
from .core import Ledger, SkipCause, read_yaml
from .sentinels import warned_counts

ROOT = Path(__file__).resolve().parents[2]
LEDGER = ROOT / "docs" / "type-capability-matrix.yaml"
SCENARIO = "no_silent_null"
TABLE = "pm_no_silent_null_t"
ONE_PER_TABLE = ("LONG", "LONG RAW")
TS_NATIVE = registry.spelled("plain_stamp")
RUN_TIMEOUT = 120
MODE_SHAPES = {"full": {}, "incremental": {"cursor_column": "id"}, "chunked": {"chunk_column": "id", "chunk_size": 6},
               "time_window": {"time_column": "nsn_ts", "days_window": 3650}}
WORKERS = 6
CODE = re.compile(r"\[(RIVET_[A-Z0-9_]+)\]")
NULLED, WRONG, SPLIT, UNCODED, IGNORED, EMPTY, CRASH, UNGRADED = (
    "SILENT_NULL", "WRONG_VALUE", "CHECK_RUN_SPLIT", "UNCODED_STOP", "OVERRIDE_IGNORED", "NO_OUTPUT", "CRASH", "UNGRADED_CONFIG")
TYPE_REFUSALS = ("RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED",)
ERRORS_DOC = ROOT / "docs" / "reference" / "errors.md"
PROBE_UNREACHED = re.compile(r"type report for '[^']*' failed: .*(?:refused|timed out|timeout|unreachable)", re.I)
STAND_REFUSALS = ("RIVET_SOURCE_CONNECT_FAILED", "RIVET_SOURCE_RUNTIME_UNAVAILABLE", "RIVET_SOURCE_STATEMENT_TIMEOUT")
STAND_TRIES = 5
RECHECKS = 2
LEASE_REFUSAL = "RIVET_STATE_RUN_IN_PROGRESS"
MISSING_SEED = "RIVET_SOURCE_TABLE_NOT_FOUND"
CELL_STATE = {"RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}
DELIVERED, REFUSED, DECLARED = "delivered", "refused", "declared_lossy"
HIDDEN, SHAPE = "HIDDEN_COLUMN_DELIVERED", "LEG_SHAPE_DIFFERS"
CDC_DIFFERS = "CDC_VERDICT_DIFFERS"
BLIND = "INTEGRITY_BLIND"
COLUMNS, PARTS = "COLUMN_SET_DIFFERS", "PART_SET_DIFFERS"
FAIL_CLASSES = (NULLED, WRONG, SPLIT, UNCODED, IGNORED, EMPTY, CRASH, UNGRADED, HIDDEN, SHAPE, COLUMNS, PARTS, BLIND, CDC_DIFFERS)
NOT_GRADED = "NOT_GRADED"


def _enum_variants(path: str, name: str) -> list[str]:
    """The variant names of `pub enum <name>` or `pub(crate) enum <name>` in a product source file, snake_cased."""
    text = (ROOT / path).read_text()
    m = re.search(r"pub(?:\(crate\))? enum %s \{(.*?)\n\}" % name, text, re.S)
    if not m:
        raise AssertionError(f"{path}: enum {name} not found: the grid cannot be read from the product")
    body = re.sub(r"///[^\n]*|//[^\n]*", "", m.group(1))
    out = [re.sub(r"(?<!^)(?=[A-Z])", "_", v).lower() for v in re.findall(r"^\s+([A-Z]\w*)\s*[,({]?", body, re.M)]
    if not out:
        raise AssertionError(f"{path}: enum {name} has no variants")
    return out


def override_targets() -> list[str]:
    """One spelling per type `parse_type_str` accepts (the first of each match arm), plus decimal precisions."""
    text = (ROOT / "crates/rivet-core/src/types/override_type.rs").read_text()
    fn = text.split("pub fn parse_type_str", 1)[1].split("fn parse_decimal_params", 1)[0]
    arms = re.findall(r'^\s+((?:"[a-z0-9_ ]+"\s*\|?\s*)+)=>', fn, re.M)
    names = [re.findall(r'"([a-z0-9_ ]+)"', a)[0] for a in arms]
    if len(names) < 15 or "float4" not in names or "decimal(" not in fn:
        raise AssertionError(f"override_type.rs: parsed {names}: the override grid cannot be read from the product")
    return [*names, "decimal(9,2)", "decimal(18,4)", "decimal(38,10)", "decimal(60,10)", *negative_scale_targets(text)]


def negative_scale_targets(text: str) -> list[str]:
    """`decimal(p,-s)` targets, one per Arrow decimal width, when `parse_decimal_params` parses the scale as a signed integer."""
    m = re.search(r"let scale: (\w+) =", text.split("fn parse_decimal_params", 1)[1])
    if not m:
        raise AssertionError("override_type.rs: parse_decimal_params has no `let scale: <type>`: the scale axis cannot be read")
    return ["decimal(18,-2)", "decimal(60,-2)"] if m.group(1).startswith("i") else []


def rivet_types() -> list[str]:
    """The `RivetType` variants of the product; each needs a value family in RIVET_TYPE_FAMILY or the grid refuses to build."""
    found = _enum_variants("crates/rivet-core/src/types/rivet_type.rs", "RivetType")
    if set(found) != set(RIVET_TYPE_FAMILY):
        raise AssertionError(f"RivetType variants {sorted(set(found) ^ set(RIVET_TYPE_FAMILY))} have no sample family: add them to RIVET_TYPE_FAMILY")
    return found


def axes() -> dict:
    """Engines, modes, formats and override targets, as the product declares them."""
    return {
        "engines": list(source_keys()),
        "modes": _enum_variants("crates/rivet-config/src/config/export.rs", "ExportMode"),
        "formats": _enum_variants("crates/rivet-config/src/config/format.rs", "FormatType"),
        "targets": ["none", *override_targets()],
        "rivet_types": rivet_types(),
    }


def ledger_rows(engine: str) -> list[dict]:
    """The native-type rows of one engine in the type capability ledger."""
    return read_yaml(LEDGER)["engines"][engine]["rows"]


@dataclass(frozen=True)
class Col:
    name: str
    native: str
    delivery: str
    family: str
    lits: tuple[str, ...]
    edges: tuple = ()
    refuses: object = None
    cdc: object = None
    table: str = TABLE
    cdc_delete: str = ""


FLOAT4_NATIVE = registry.spelled("float4")
FLOAT8_NATIVE = registry.spelled("float8")


def family(native: str, delivery: str, engine: str = "") -> str:
    """The value family a source column belongs to: what its values can be compared as."""
    n = native.upper()
    if re.fullmatch(r"(TINY|SMALL|MEDIUM|BIG)?INT(EGER)?( UNSIGNED)?|YEAR|OID|NUMBER\(\d+\)", n):
        return "int"
    if re.fullmatch(r"(N|VAR|NVAR)?CHAR2?\(.*\)|N?TEXT|(NVAR|VAR)CHAR2?(\(.*\))?", n):
        return "text"
    if re.fullmatch(r"(DECIMAL|NUMERIC|NUMBER)\(\d+,\s*\d+\)|MONEY|SMALLMONEY|NUMBER|NUMERIC|DECIMAL", n):
        return "decimal"
    if delivery == "Float32" or re.fullmatch(FLOAT4_NATIVE.get(engine, "(?!)"), n):
        return "float4"
    if delivery == "Float64" or re.fullmatch(FLOAT8_NATIVE.get(engine, "(?!)"), n):
        return "float8"
    if n in ("BOOLEAN", "BIT") or delivery == "Boolean":
        return "bool"
    return "other"


TEMPORAL = re.compile(r"(DATE|TIMESTAMPTZ|TIMESTAMP|DATETIME2|DATETIME|SMALLDATETIME|DATETIMEOFFSET|TIMETZ|TIME)(\(\d\))?( WITH(OUT)? (LOCAL )?TIME ZONE)?( NULL)?")


ZERO_DATE_LIT = re.compile(r"'(0000-00-00|\d{4}-00-\d\d|\d{4}-\d\d-00)( [0-9:.]+)?'")
ALTER_TABLE = re.compile(r"\bALTER\s+TABLE\b", re.I)


def is_zero_date_null(engine: str, lit: str, verdict: str) -> bool:
    """Whether a NULLED value is a MySQL zero or partial date, which rivet writes as NULL by design under a counted WARN."""
    return verdict == NULLED and Grid.of(engine).zero_dates and bool(ZERO_DATE_LIT.fullmatch(lit.strip()))


def server_text_graded(engine: str, delivery: str) -> bool:
    """Whether a column of this engine and delivery is graded against the source's own text of its value, not the seed literal."""
    return Grid.of(engine).text_graded and delivery == "server_text"


def cell_text_graded(engine: str, col: Col, target: str) -> bool:
    """Whether a cell is graded as `server_text_graded` says: not a decimal declared over a number, whose trailing zeros are the decimal's own scale."""
    return server_text_graded(engine, col.delivery) and not (col.family == "decimal" and target.startswith("decimal("))


def server_text_of(url: str, table: str, column: str, n_rows: int) -> list[str | None] | None:
    """The source's own output text of each seeded value by id (PostgreSQL `format('%s')`, with NULL read through `num_nonnulls`, so a composite ROW(NULL,NULL) is its text and an inet keeps its host form); None when unreadable."""
    p = cdc._psql(url, "-Atc", f"SELECT id, num_nonnulls({column}) = 0, format('%s', {column}) FROM {table} ORDER BY id")
    rows = [line.split("|", 2) for line in p.out.splitlines() if line.strip()] if p.ok else []
    if len(rows) != n_rows or any(len(r) != 3 for r in rows):
        return None
    return [None if r[1] == "t" else r[2] for r in rows]


def server_text_verdict(exp: str | None, got, csv: bool) -> str:
    """OK, WRONG or NULLED for one delivered cell against the source's own text of its value."""
    if exp is None:
        return "OK" if got is None or (csv and got == "") else WRONG
    if got is None:
        return NULLED
    return "OK" if got == exp else WRONG


def zero_date_unwarned(zeros: int, warned: int) -> str:
    """The failure text when the zero dates delivered as NULL are not the number the run's WARN counted, else empty."""
    return f"{zeros} zero or partial dates delivered as NULL, the run's WARN counted {warned}" if zeros and zeros != warned else ""
MYSQL_LAX = "SET SESSION sql_mode = ''; "
ORACLE_SESSION_ZONE = "Europe/Brussels"
ORACLE_ZONE = f"ALTER SESSION SET TIME_ZONE = '{ORACLE_SESSION_ZONE}'; "


RIVET_TYPE_FAMILY = {
    "bool": "bool", "int16": "int", "int32": "int", "int64": "int", "u_int64": "int", "float32": "float4", "float64": "float8",
    "decimal": "decimal", "date": "other", "time": "other", "timestamp": "other", "string": "text", "text": "text",
    "binary": "other", "json": "other", "uuid": "other", "enum": "other", "interval": "other", "list": "other", "plain_list": "other", "unsupported": "other",
}


def row_cols(engine: str, i: int, r: dict) -> Col:
    """The seed column of ledger row `i`: its samples and the edges every stage delivers (a column that refuses holds every edge)."""
    fam, delivery, whole = family(r["native_type"], r.get("delivery", ""), engine), r.get("delivery", ""), te.row_verdict(r)
    edges = te.edges_of(r)
    if (cut := next((e.lit for e in edges if e.cdc is not None and e.cdc.kind == te.REFUSE), None)) is not None:
        raise ValueError(f"row {r['native_type']}: edge {cut} refuses on the change stream; the CDC grid grades a refusal per column, `cdc: refuse:CODE` on the row")
    lits = list(dict.fromkeys([*r["sample"], *(e.lit for e in edges if whole or (not e.solo and e.x.kind in (te.EXACT, te.NULL)))]))
    by_lit = {e.lit: e for e in edges}
    return Col(f"c{i:02d}", r["native_type"], delivery, fam, tuple(lits), tuple(by_lit.get(x, te.Edge(x)) for x in lits), whole, te.row_cdc(r) if delivery else None, cdc_delete=te.row_cdc_delete(r) if delivery else "")


def columns(engine: str) -> list[Col]:
    """The seed columns of the override grid: the column of every ledger row that names a delivery; a LONG or LONG RAW column beyond the first sits in a table of its own."""
    out = [row_cols(engine, i, r) for i, r in enumerate(ledger_rows(engine)) if r.get("delivery")]
    held = 0
    for k, c in enumerate(out):
        if c.native in ONE_PER_TABLE:
            out[k] = dataclasses.replace(c, table=TABLE if held == 0 else f"{TABLE}_{held}")
            held += 1
    return out


def row_inserts(engine: str, cols: list[Col], table: str = TABLE, offset: int = 0) -> tuple[list[str], int]:
    """INSERTs of one row per value index, then an all-NULL row, with ids shifted by `offset`."""
    rows = max(len(c.lits) for c in cols)
    ts = Grid.of(engine).timestamp
    names = "id, " + ", ".join(c.name for c in cols) + ", nsn_ts"
    ins = []
    for i in range(rows):
        vals = [c.lits[i] if i < len(c.lits) else "NULL" for c in cols]
        ins.append(f"INSERT INTO {table} ({names}) VALUES ({offset + i + 1}, {', '.join(vals)}, {ts})")
    ins.append(f"INSERT INTO {table} ({names}) VALUES ({offset + rows + 1}, {', '.join('NULL' for _ in cols)}, {ts})")
    return ins, rows + 1


def seed_sql(engine: str, cols: list[Col], table: str = TABLE) -> tuple[list[str], int]:
    """Statements that (re)create the seed table: one row per value index, then an all-NULL row."""
    ddl = f"CREATE TABLE {table} (id {Grid.of(engine).id_type} NOT NULL PRIMARY KEY, " + ", ".join(f"{c.name} {c.native}" for c in cols) + f", nsn_ts {TS_NATIVE[engine]})"
    ins, n = row_inserts(engine, cols, table)
    return [f"DROP TABLE IF EXISTS {table}", ddl, *ins], n


def mysql_text(statement: str) -> str:
    """`statement` led by an empty sql_mode when it names a zero date or alters a table, which the stand's strict mode refuses."""
    return (MYSQL_LAX if ZERO_DATE_LIT.search(statement) or ALTER_TABLE.search(statement) else "") + statement


def sql(engine: str, url: str, statement: str) -> core.Proc:
    """One source statement of this matrix, in the session the engine's rows need."""
    return engines.sql(engine, url, Grid.of(engine).in_session(statement))


def seed(engine: str, url: str) -> tuple[list[Col], dict[str, int]]:
    """Create the seed tables on the stand and the row count of each; raises when the server refuses a statement."""
    cols = columns(engine)
    for s in ledger_setup(engine):
        sql(engine, url, s)
    rows: dict[str, int] = {}
    for table in dict.fromkeys(c.table for c in cols):
        stmts, rows[table] = seed_sql(engine, [c for c in cols if c.table == table], table)
        for st in stmts:
            p = sql(engine, url, st + ";")
            if not p.ok:
                raise RuntimeError(f"{engine} seed refused `{st[:160]}`: exit {p.returncode}: {p.out.strip()[:300]}")
    return cols, rows


def ledger_setup(engine: str) -> list[str]:
    """Engine-level DDL the ledger rows need before the table (types they name)."""
    return list(read_yaml(LEDGER)["engines"][engine].get("setup", []))


_NUM = re.compile(r"[+-]?\d+(\.\d+)?([eE][+-]?\d+)?")
_STR = re.compile(r"N?'((?:[^']|'')*)'")
_STR_MYSQL = re.compile(r"'((?:[^'\\]|\\.|'')*)'", re.S)
_MYSQL_ESC = {"0": "\0", "n": "\n", "r": "\r", "t": "\t", "b": "\b", "Z": "\x1a"}
_TS_FUNC = re.compile(r"(?:TO_DATE|TO_TIMESTAMP_TZ|TO_TIMESTAMP)\('([^']*)'\s*,\s*'[^']*'\)|(?:DATE|TIMESTAMP) '([^']*)'", re.I)
_HEX = re.compile(r"0x([0-9A-Fa-f]*)|(?:UNHEX|HEXTORAW)\('([0-9A-Fa-f]*)'\)|x'([0-9A-Fa-f]*)'", re.I)
_PG_HEX = re.compile(r"'\\x([0-9A-Fa-f]*)'(?:::bytea)?")
_BITS = re.compile(r"b'([01]+)'")
_PG_BITS = re.compile(r"b'([01]*)'", re.I)
_CAST = re.compile(r"('(?:[^']|'')*')::[a-z_]+")
_BIT_NATIVE = re.compile(r"BIT(?:\((\d+)\))?", re.I)
_HEX_PAIRS = re.compile(r"(?:[0-9A-Fa-f]{2})*")


SRID_BYTES = 4
_SPATIAL_LIT = re.compile(r"ST_GeomFromText\('(?:[^']|'')*'\)", re.I)


class Grid(PerEngine):
    """How one engine's values are seeded, read back as Python values and compared.

    `text_graded` says that a `server_text` column is graded against the server's own text and `zero_dates` that a
    zero or partial date lands as NULL under a WARN. `slack` is what a temporal type rounds by, `string` the
    engine's string literal and `home` the schema prefix of the seed table.
    """

    text_graded = False
    zero_dates = False
    timestamp = "'2026-11-01 00:00:00'"
    id_type = "INT"
    home = ""
    slack: dict[str, timedelta] = {}
    string = _STR

    @property
    def stand(self) -> str:
        """The stand database the grid seeds."""
        return registry.database_url(self.engine)

    def in_session(self, statement: str) -> str:
        """`statement` led by the session settings it needs."""
        return statement

    def own_literal(self, text: str, written: str) -> object:
        """The value of a literal only this engine spells, `text` reduced from what was `written`; `...` for any other."""
        return ...

    def unescaped(self, body: str) -> str:
        """The body of a string literal with its escapes resolved."""
        return body

    def session_zone(self, native: str) -> str | None:
        """The zone a zoneless literal of the type is read in, where the session gives it one."""
        return None

    def bit_bytes(self, native: str, exp: object) -> bytes | None:
        """The bytes a bit column of the type holds for the integer `exp`; None for any other type."""
        return None

    def as_array(self, lit: str, native: str) -> tuple[str, str] | None:
        """The array literal and array type a value of the type stands for; None for any other type."""
        return None


class PostgresGrid(Grid):
    """PostgreSQL."""

    engine = "postgres"
    text_graded = True

    def own_literal(self, text: str, written: str) -> object:
        """A bit string as its digits, a hex bytea, and the string under a cast."""
        if m := _PG_BITS.fullmatch(text):
            return m.group(1)
        if m := _PG_HEX.fullmatch(text):
            return bytes.fromhex(m.group(1))
        return parse_lit(self.engine, m.group(1)) if (m := _CAST.fullmatch(text)) else ...

    def as_array(self, lit: str, native: str) -> tuple[str, str] | None:
        """An array, or a vector as one."""
        return pg_vector_array(lit, native) or ((lit, native) if native.endswith("[]") else None)


class MySqlGrid(Grid):
    """MySQL."""

    engine = "mysql"
    zero_dates = True
    string = _STR_MYSQL

    def in_session(self, statement: str) -> str:
        """An empty sql_mode where the strict one refuses."""
        return mysql_text(statement)

    def own_literal(self, text: str, written: str) -> object:
        """A geometry as the server's own bytes."""
        return server_geometry(text) if _SPATIAL_LIT.fullmatch(text) else ...

    def unescaped(self, body: str) -> str:
        """Backslash escapes."""
        return re.sub(r"\\(.)", lambda e: _MYSQL_ESC.get(e.group(1), e.group(1)), body, flags=re.S)

    def bit_bytes(self, native: str, exp: object) -> bytes | None:
        """BIT(M), big-endian."""
        return _bit_bytes(native, exp)


class SqlServerGrid(Grid):
    """SQL Server."""

    engine = "mssql"
    home = "dbo."
    slack = {"DATETIME": timedelta(milliseconds=4), "SMALLDATETIME": timedelta(seconds=30)}


class OracleGrid(Grid):
    """Oracle, in a fixed session zone."""

    engine = "oracle"
    timestamp = "TIMESTAMP '2026-11-01 00:00:00'"
    id_type = "NUMBER(9)"

    @property
    def stand(self) -> str:
        """The batch user's database."""
        return registry.url_of(registry.stand_entries()[self.engine])

    def in_session(self, statement: str) -> str:
        """The zone the grader reads in."""
        return ORACLE_ZONE + statement

    def own_literal(self, text: str, written: str) -> object:
        """Empty strings and empty bytes are NULL."""
        return None if text == "''" or written.strip().upper() == "HEXTORAW('')" else ...

    def session_zone(self, native: str) -> str | None:
        """The session's zone for both kinds of zoned timestamp."""
        return ORACLE_SESSION_ZONE if "TIME ZONE" in native.upper() else None


class MongoGrid(Grid):
    """MongoDB."""

    engine = "mongo"


STAND = {e: grid.stand for e, grid in Grid.every().items()}
SPATIAL_STANDS = (STAND["mysql"], "mysql://rivet:rivet@127.0.0.1:3307/rivet")


class Spatial(bytes):
    """The MySQL server's own bytes of a spatial value: a 4-byte SRID, then WKB."""


@functools.cache
def server_geometry(lit: str) -> Spatial:
    """The bytes a MySQL server holds for a spatial literal, read as `HEX(literal)`; raises when no stand answers."""
    for url in SPATIAL_STANDS:
        p = cdc._mysql(url, f"SELECT HEX({lit});")
        last = p.stdout.strip().splitlines()[-1:] if p.ok else []
        if last and re.fullmatch(r"(?:[0-9A-F]{2})+", last[0]):
            return Spatial(bytes.fromhex(last[0]))
    raise RuntimeError(f"no MySQL stand rendered the spatial literal {lit}: it cannot be graded")


def spatial_verdict(exp: Spatial, target: str, got, csv: bool = False) -> str:
    """OK or WRONG for a delivered spatial cell: the lowercase hex of the WKB under no override and under `text`, the server's own bytes under `binary`, JSON text under `json`."""
    if target == "json":
        try:
            json.loads(got.decode("utf-8") if isinstance(got, (bytes, bytearray, memoryview)) else got)
        except (TypeError, ValueError):
            return WRONG
        return "OK"
    if target == "binary":
        raw = got if isinstance(got, (bytes, bytearray, memoryview)) else bytes.fromhex(got) if csv and isinstance(got, str) and _HEX_PAIRS.fullmatch(got) else None
        return "OK" if raw is not None and bytes(raw) == bytes(exp) else WRONG
    text = got.decode("ascii", "replace") if isinstance(got, (bytes, bytearray, memoryview)) else got
    return "OK" if isinstance(text, str) and text == bytes(exp[SRID_BYTES:]).hex() else WRONG


NARROWED_DIGITS = {"timestamp": 6, "timestamp_tz": 6, "timestamp_ns": 9, "timestamp_tz_ns": 9}
_FRACTION = re.compile(r"(\d:\d{2}:\d{2})\.(\d+)")


def _cut_fraction(exp: str, digits: int) -> str:
    """A temporal text with its fraction cut, never rounded, to `digits` digits."""
    return _FRACTION.sub(lambda m: m[1] + (f".{m[2][:digits]}" if digits else ""), exp, count=1)


def honest_narrowing(engine: str, native: str, target: str, lit: str, got) -> bool | None:
    """Whether a changed temporal value is its source value cut to the target precision; None when the native is no temporal type this rule can judge."""
    if not TEMPORAL.fullmatch(native.upper()):
        return None
    exp = parse_lit(engine, lit)
    if not isinstance(exp, str):
        return False
    digits = NARROWED_DIGITS.get(target)
    cuts = [_cut_fraction(exp, k) for k in ([digits] if digits is not None else range(10))]
    if digits is None:
        cuts.append(exp[:10])
    return any(_same_instant(engine, native, c, got) == "OK" for c in cuts)


def excused_by_fidelity(engine: str, wrong: list[tuple[str, object]], fidelity: str, native: str = "", target: str = "none") -> bool:
    """A changed value is declared by the column's fidelity: under lossy only as the source cut to the target precision, so a native this rule cannot judge is never excused; logical_string and unsupported keep the excuse for a native with no bound."""
    if fidelity not in ("lossy", "logical_string", "unsupported") or any(isinstance(parse_lit(engine, l), Spatial) for l, _ in wrong):
        return False
    return all(v if (v := honest_narrowing(engine, native, target, l, g)) is not None else fidelity != "lossy" for l, g in wrong)


def parse_lit(engine: str, lit: str):
    """The Python value of a simple SQL literal: None for NULL, Decimal, bool, str, the server's bytes for a spatial literal; `...` when it cannot be read."""
    s = te.reduce(engine, lit).strip()
    if (own := Grid.of(engine).own_literal(s, lit)) is not ...:
        return own
    if (n := te.numeric_of(s)) is not None:
        return n
    if s.upper() == "NULL":
        return None
    if _NUM.fullmatch(s):
        return Decimal(s)
    if s.upper() in ("TRUE", "FALSE"):
        return s.upper() == "TRUE"
    if m := _BITS.fullmatch(s):
        return Decimal(int(m.group(1), 2))
    if m := _HEX.fullmatch(s):
        return bytes.fromhex(m.group(1) or m.group(2) or m.group(3) or "")
    if m := _TS_FUNC.fullmatch(s):
        return m.group(1) if m.group(1) is not None else m.group(2)
    m = Grid.of(engine).string.fullmatch(s)
    return Grid.of(engine).unescaped(m.group(1).replace("''", "'")) if m else ...


def _bit_bytes(native: str, exp) -> bytes | None:
    """The big-endian bytes a MySQL BIT(M) column holds for the integer `exp`, ceil(M/8) of them; None when `native` is no BIT or `exp` no integer."""
    m = _BIT_NATIVE.fullmatch(native.strip())
    if not m or not isinstance(exp, (Decimal, bool)):
        return None
    width, n = (int(m.group(1) or 1) + 7) // 8, int(exp)
    return n.to_bytes(width, "big") if 0 <= n < 1 << (8 * width) else None


def _same_bit_bytes(exp: bytes, got, csv: bool) -> str:
    """OK or WRONG for the bytes a binary override delivers of a BIT value: exactly the column's bytes, a CSV cell as their lowercase hex."""
    if csv and isinstance(got, str):
        got = bytes.fromhex(got) if _HEX_PAIRS.fullmatch(got) else None
    return "OK" if isinstance(got, (bytes, bytearray, memoryview)) and bytes(got) == exp else WRONG


def _num(v):
    """A Decimal of a delivered scalar, or None when it is no number."""
    if isinstance(v, bool):
        return Decimal(int(v))
    if isinstance(v, (int, Decimal)):
        return Decimal(v)
    if isinstance(v, float):
        return Decimal(repr(v)) if v == v and abs(v) != float("inf") else None
    if isinstance(v, str):
        try:
            return Decimal(v.strip())
        except InvalidOperation:
            return {"true": Decimal(1), "false": Decimal(0)}.get(v.strip().lower())
    return None


def tolerance(src_family: str, target: str, expected: Decimal) -> Decimal:
    """The relative slack a float on either side of the conversion allows: its own rounding, never more."""
    if "float4" in (src_family, _target_family(target)):
        return max(abs(expected) * Decimal(2) ** -23, Decimal(2) ** -149)
    if "float8" in (src_family, _target_family(target)):
        return max(abs(expected) * Decimal(2) ** -51, Decimal(2) ** -1074)
    return Decimal(0)


def _within_slack(src_family: str, target: str, e: Decimal, g: Decimal) -> bool:
    """Whether g is e within the float slack; a text that reads as a huge or non-finite number is a difference, never a crash."""
    with localcontext(Context(traps=[])):
        return abs(g - e) <= tolerance(src_family, target, e)


def _target_family(target: str) -> str:
    """The value family a override target delivers."""
    return {"float4": "float4", "float8": "float8", "bool": "bool", "text": "text"}.get(
        target, "int" if target.startswith("int") else "decimal" if target.startswith("decimal") else "other")


_ZONE = re.compile(r"\s+([A-Za-z]+/[A-Za-z_]+)$")
_ZONED = re.compile(r"\d:\d{2}(?::\d{2}(?:\.\d+)?)?\s*(?:[+-]\d{2}:?\d{2}|UTC|Z|[A-Za-z]+/[A-Za-z_]+)$")
_OFFSET = re.compile(r"\s*(?:(UTC|Z)|([+-]\d{2})(?::?(\d{2}))?)$")


def instant(v):
    """A date, a signed time of day as a timedelta, or a UTC-naive datetime of a temporal value or its text; None when it reads as no instant."""
    if isinstance(v, datetime):
        return v.astimezone(timezone.utc).replace(tzinfo=None) if v.tzinfo else v
    if isinstance(v, (date, timedelta)):
        return v
    if isinstance(v, dtime):
        return timedelta(hours=v.hour, minutes=v.minute, seconds=v.second, microseconds=v.microsecond)
    if not isinstance(v, str):
        return None
    s, zone = v.strip().replace("T", " "), None
    if m := _ZONE.search(s):
        s, zone = s[:m.start()], ZoneInfo(m.group(1))
    elif (m := _OFFSET.search(s)) and ":" in s[:m.start()] and (m.group(1) or len(s[:m.start()]) > 10 or m.group(2)[0] == "+"):
        sign, hh, mm = (1, 0, 0) if m.group(1) else (1 if m.group(2)[0] == "+" else -1, int(m.group(2)[1:]), int(m.group(3) or 0))
        s, zone = s[:m.start()], timezone(sign * timedelta(hours=hh, minutes=mm))
    try:
        if len(s) == 10 and s[4] == "-":
            return date.fromisoformat(s)
        if m := re.fullmatch(r"(-?)(\d+):(\d{2}):(\d{2})(?:\.(\d+))?", s):
            t = timedelta(hours=int(m[2]), minutes=int(m[3]), seconds=int(m[4]), microseconds=int((m[5] or "")[:6].ljust(6, "0")))
            return -t if m[1] else t
        d = datetime.fromisoformat(s)
    except ValueError:
        return None
    return d.replace(tzinfo=zone).astimezone(timezone.utc).replace(tzinfo=None) if zone else d


def _sub_us(v) -> int:
    """The nanoseconds past the microsecond that a temporal text spells; 0 for a value that holds none."""
    if isinstance(v, str) and (m := re.search(r":\d{2}\.(\d+)", v)):
        return int(m[1][6:9].ljust(3, "0")) if len(m[1]) > 6 else 0
    return getattr(v, "nanosecond", 0)


def _same_instant(engine: str, native: str, exp: str, got) -> str:
    """OK, WRONG or PRESENCE for a temporal source value against a delivered instant or its text."""
    if isinstance(got, str) and exp.startswith("0000-") and got.startswith("0001-") and got.endswith(" (BC)"):
        return "OK" if got[4:10] == exp[4:10] else WRONG
    e, g = instant(exp), instant(got)
    if (zone := Grid.of(engine).session_zone(native)) and isinstance(e, datetime) and not _ZONED.search(exp):
        try:
            e = e.replace(tzinfo=ZoneInfo(zone)).astimezone(timezone.utc).replace(tzinfo=None)
        except OverflowError:
            return "PRESENCE"
    if isinstance(e, timedelta) and isinstance(got, (int, float, Decimal)) and not isinstance(got, bool):
        return "OK" if Decimal(e.days * 86400 + e.seconds) + Decimal(e.microseconds) / 10**6 + Decimal(_sub_us(exp)) / 10**9 == Decimal(str(got)) else WRONG
    if e is None or g is None:
        return WRONG if e is None and isinstance(got, (date, dtime, timedelta)) else "PRESENCE"
    if type(e) is date and type(g) is datetime:
        e = datetime.combine(e, dtime())
    if type(g) is date and type(e) is datetime:
        g = datetime.combine(g, dtime())
    if type(e) is not type(g):
        return "PRESENCE"
    slack = Grid.of(engine).slack.get(native.upper())
    if slack is None:
        return "OK" if abs(e - g) < timedelta(microseconds=1) and _sub_us(exp) == _sub_us(got) else WRONG
    return "OK" if abs(e - g) < slack else WRONG


def _same_bytes(exp: bytes, got) -> str:
    """OK, WRONG or PRESENCE for a binary source value; a fixed-width column may pad with zero bytes."""
    if isinstance(got, (bytes, bytearray, memoryview)):
        g = bytes(got)
        return "OK" if g == exp or (g[:len(exp)] == exp and not g[len(exp):].strip(b"\0")) else WRONG
    if isinstance(got, str) and got.strip().lower().removeprefix("\\x").removeprefix("0x").rstrip("0") == exp.hex().rstrip("0"):
        return "OK"
    return "PRESENCE"


def compare_other(engine: str, native: str, exp, target: str, got) -> str:
    """OK, WRONG or PRESENCE for a family-`other` or text source value: as an instant, JSON, UUID, bytes or text."""
    if isinstance(exp, bytes):
        return _same_bytes(exp, got)
    if not isinstance(exp, str):
        return "PRESENCE"
    n = native.upper()
    if TEMPORAL.fullmatch(n) or n.startswith("TIME") or isinstance(got, (date, dtime, timedelta)):
        return _same_instant(engine, native, exp, got)
    if n in ("UUID", "UNIQUEIDENTIFIER") and isinstance(got, bytes) and len(got) == 16:
        return "OK" if str(UUID(bytes=got)) == exp.lower() else WRONG
    if isinstance(got, UUID) or n in ("UUID", "UNIQUEIDENTIFIER"):
        return "OK" if str(got).lower() == exp.lower() else WRONG if isinstance(got, (str, UUID)) else "PRESENCE"
    if n in ("JSON", "JSONB") and isinstance(got, str):
        try:
            return "OK" if json.loads(got) == json.loads(exp) else WRONG
        except ValueError:
            return WRONG
    if isinstance(got, str):
        return "OK" if got.rstrip(" ") == exp.rstrip(" ") else WRONG
    return "PRESENCE"


def _unhex_text(hexed: str) -> str | None:
    """The UTF-8 text a CSV hex rendering of a binary column holds; None when it is no hex of text."""
    try:
        return bytes.fromhex(hexed).decode("utf-8")
    except ValueError:
        return None


def _same_special(exp: float, got) -> str:
    """OK, WRONG or PRESENCE for a NaN, an infinity or a signed zero against a delivered float or its text."""
    if isinstance(got, str):
        t = got.strip().lower().replace("infinity", "inf")
        got = float("nan") if t in ("nan", "+nan", "-nan") else float(t) if t in ("inf", "+inf", "-inf", "-0", "-0.0", "0", "0.0") else got
    if isinstance(got, (int, Decimal)) and not isinstance(got, bool):
        got = float(got)
    if not isinstance(got, float):
        return "PRESENCE"
    if exp != exp:
        return "OK" if got != got else WRONG
    return "OK" if got == exp and math.copysign(1, got) == math.copysign(1, exp) else WRONG


_ARRAY_FN = re.compile(r"ARRAY\[(.*?)\](?:::[A-Za-z_ ]+\[\])?", re.S | re.I)
_ARRAY_TEXT = re.compile(r"'(\{.*\})'(?:::[A-Za-z_ ]+(?:\(\d+(?:,\s*\d+)?\))?\[\])?", re.S)
_ELEM_DELIVERY = {"REAL": "Float32", "FLOAT4": "Float32", "DOUBLE PRECISION": "Float64", "FLOAT8": "Float64", "BOOLEAN": "Boolean"}


def pg_array_elements(lit: str, base: str):
    """The element source literals of a one-dimensional PostgreSQL array literal (`ARRAY[..]` or `'{..}'`); None when it is not one or is multi-dimensional."""
    s = lit.strip()
    if m := _ARRAY_FN.fullmatch(s):
        inner = m.group(1).strip()
        return [] if not inner else te._args(inner)
    if not (m := _ARRAY_TEXT.fullmatch(s)):
        return None
    body, out, i = m.group(1)[1:-1].replace("''", "'"), [], 0
    if not body.strip():
        return []
    bytea = base.upper() == "BYTEA"
    while i <= len(body):
        while i < len(body) and body[i] == " ":
            i += 1
        if i < len(body) and body[i] == "{":
            return None
        if i < len(body) and body[i] == '"':
            j, text = i + 1, ""
            while j < len(body) and body[j] != '"':
                if body[j] == "\\":
                    j += 1
                text += body[j]
                j += 1
            i, null = j + 1, False
        else:
            j = body.find(",", i) if "," in body[i:] else len(body)
            text = body[i:j].strip()
            i, null = j, text.upper() == "NULL"
        out.append("NULL" if null else "'" + text.replace("'", "''") + "'" + ("::bytea" if bytea else ""))
        if i >= len(body):
            break
        i += 1
    return out


def element_got(exp, got, base: str, csv: bool = False):
    """A delivered element in the type its source literal is read as: bytes of a text value decode, text of a binary value encodes, a CSV hex of bytes unhexes."""
    if isinstance(exp, Spatial):
        return got
    if csv and isinstance(got, str) and isinstance(exp, bytes) and (raw := _unhex_text_bytes(got)) is not None:
        return raw
    if isinstance(got, str) and isinstance(exp, bytes):
        return got.encode("utf-8", "surrogateescape")
    if isinstance(got, bytes) and not isinstance(exp, bytes) and base.upper() not in ("UUID", "UNIQUEIDENTIFIER"):
        return got.decode("utf-8", "surrogateescape")
    return got


def _unhex_text_bytes(hexed: str) -> bytes | None:
    """The bytes a hex text spells; None when it is no hex."""
    try:
        return bytes.fromhex(hexed)
    except ValueError:
        return None


def csv_array_cell(got):
    """The elements of a CSV array cell, which is the JSON array text the writer renders; the cell itself when it is no JSON array."""
    if isinstance(got, str):
        try:
            parsed = json.loads(got, parse_int=lambda t: -0.0 if t == "-0" else int(t))
        except ValueError:
            return got
        return parsed if isinstance(parsed, list) else got
    return got


_INTERVAL_UNITS = {"year": (12, 0, 0), "mon": (1, 0, 0), "month": (1, 0, 0), "week": (0, 7, 0), "day": (0, 1, 0),
                   "hour": (0, 0, 3_600_000_000), "min": (0, 0, 60_000_000), "minute": (0, 0, 60_000_000), "sec": (0, 0, 1_000_000), "second": (0, 0, 1_000_000)}
_INTERVAL_ISO = re.compile(r"P(?:(-?\d+)Y)?(?:(-?\d+)M)?(?:(-?\d+)W)?(?:(-?\d+)D)?(?:T(?:(-?\d+)H)?(?:(-?\d+)M)?(?:(-?\d+(?:\.\d+)?)S)?)?", re.I)
_INTERVAL_CLOCK = re.compile(r"([+-]?)(\d+):(\d+):(\d+(?:\.\d+)?)")
_INTERVAL_TERM = re.compile(r"([+-]?\d+(?:\.\d+)?)\s*([a-z]+)", re.I)


def _micros(v: str) -> int:
    """Microseconds of a decimal seconds text."""
    return _round_half_down(Decimal(v) * 1_000_000)


def _round_half_down(x: Decimal) -> int:
    """A decimal rounded to the nearest whole number, a tie toward zero."""
    return int(x.quantize(Decimal(1), rounding=ROUND_HALF_DOWN))


def _unit_key(n: Decimal, unit: tuple[int, int, int]) -> tuple[int, int, int]:
    """A decimal count of one interval unit as (months, days, microseconds): a year rounds half-even to whole months with no carry into days, a month fraction becomes 30-day days, a day fraction becomes microseconds; microseconds round to nearest, a tie toward zero."""
    if unit == (12, 0, 0):
        return int((n * 12).to_integral_value()), 0, 0
    months = n * unit[0]
    whole_months = int(months)
    days = n * unit[1] + (months - whole_months) * 30
    whole_days = int(days)
    return whole_months, whole_days, _round_half_down(n * unit[2] + (days - whole_days) * 86_400_000_000)


def interval_key(text: str) -> tuple[int, int, int] | None:
    """An interval in PostgreSQL's text (`1 day 02:00:00`) or ISO 8601 (`P1DT2H`) as (months, days, microseconds); None when it is neither."""
    t = text.strip()
    if (m := _INTERVAL_ISO.fullmatch(t)) and len(t) > 1 and not t.upper().endswith("T"):
        y, mo, w, d, h, mi, s = (m.group(i) for i in range(1, 8))
        return (12 * int(y or 0) + int(mo or 0), 7 * int(w or 0) + int(d or 0), 3_600_000_000 * int(h or 0) + 60_000_000 * int(mi or 0) + _micros(s or "0"))
    months = days = micros = 0
    rest = t
    if c := re.search(_INTERVAL_CLOCK, rest):
        micros += (-1 if c.group(1) == "-" else 1) * (3_600_000_000 * int(c.group(2)) + 60_000_000 * int(c.group(3)) + _micros(c.group(4)))
        rest = rest[:c.start()] + rest[c.end():]
    terms = _INTERVAL_TERM.findall(rest)
    for n, unit in terms:
        u = unit.lower().rstrip("s")
        if u not in _INTERVAL_UNITS:
            return None
        dm, dd, du = _unit_key(Decimal(n), _INTERVAL_UNITS[u])
        months, days, micros = months + dm, days + dd, micros + du
    return (months, days, micros) if (terms or c) and not _INTERVAL_TERM.sub("", rest).strip() else None


_VECTOR_BASE = {"INT2VECTOR": "SMALLINT", "OIDVECTOR": "OID"}


def pg_vector_array(lit: str, native: str) -> tuple[str, str] | None:
    """The array literal and array type a PostgreSQL vector literal (`'1 2 3'`) stands for; None for any other type."""
    base = _VECTOR_BASE.get(native.upper())
    return ("'{" + ",".join(lit.strip().strip("'").split()) + "}'", f"{base}[]") if base else None


def same_array(engine: str, lit: str, native: str, target: str, got, csv: bool = False) -> str:
    """OK, WRONG, NULLED or PRESENCE for a one-dimensional array: each element against its source literal, never as a whole."""
    base = native[:-2]
    elems = pg_array_elements(lit, base)
    got = csv_array_cell(got) if csv else got
    if elems is None or not isinstance(got, (list, tuple)):
        return "PRESENCE"
    if len(elems) != len(got):
        return WRONG
    fam = family(base, _ELEM_DELIVERY.get(base.upper(), ""), engine)
    seen = set()
    for e, g in zip(elems, got):
        if fam == "bool" and e.lower() in ("'t'", "'f'"):
            e = "TRUE" if e.lower() == "'t'" else "FALSE"
        elif fam in ("int", "decimal", "float4", "float8") and _NUM.fullmatch(e.strip("'")):
            e = e.strip("'")
        exp = parse_lit(engine, e)
        if exp is None:
            seen.add("OK" if g is None else WRONG)
        elif g is None:
            seen.add(NULLED)
        elif base.upper() == "INTERVAL" and isinstance(exp, str) and isinstance(g, str):
            seen.add("OK" if (k := interval_key(exp)) is not None and k == interval_key(g) else WRONG)
        elif exp is ... and fam not in ("float4", "float8"):
            seen.add("PRESENCE")
        else:
            seen.add(compare(engine, e, fam, target, element_got(exp, g, base, csv), False, base))
    return next((v for v in (WRONG, NULLED, "PRESENCE") if v in seen), "OK")


def _blank(exp) -> bool:
    """Whether a source value is the empty string or bytes, or a CHAR the server pads with blanks."""
    return exp == b"" or (isinstance(exp, str) and exp.rstrip(" ") == "")


def compare(engine: str, src_lit: str, src_family: str, target: str, got, csv: bool = False, native: str = "") -> str:
    """OK, PRESENCE (not comparable), NULLED or WRONG for one delivered cell against its source literal."""
    if src_family in ("float4", "float8") and (sp := te.special_float(src_lit)) is not None:
        return NULLED if got is None else _same_special(sp, got)
    exp = parse_lit(engine, src_lit)
    if exp is None:
        return "OK"
    if got is None:
        return NULLED
    if csv and got == "" and not _blank(exp):
        return WRONG
    if isinstance(exp, Spatial) and target in ("none", "binary", "text", "json"):
        return spatial_verdict(exp, target, got, csv)
    if target == "binary" and (bits := Grid.of(engine).bit_bytes(native, exp)) is not None:
        return _same_bit_bytes(bits, got, csv)
    if (array := Grid.of(engine).as_array(src_lit, native)) is not None:
        return same_array(engine, *array, target, got, csv)
    if target == "binary" and csv and isinstance(got, str) and not isinstance(exp, bytes):
        got = _unhex_text(got)
        if got is None:
            return WRONG
    tf = _target_family(target)
    if isinstance(exp, str) and tf in ("int", "float4", "float8", "decimal", "bool"):
        if _NUM.fullmatch(exp.strip()):
            exp = Decimal(exp.strip())
        else:
            return WRONG
    if isinstance(exp, (Decimal, bool)):
        e, g = _num(exp), _num(got)
        if e is None or g is None:
            return "PRESENCE"
        if src_family == "bool" and not isinstance(exp, bool):
            return "OK" if (g != 0) == (e != 0) else WRONG
        if tf == "bool" and not isinstance(exp, bool):
            return "OK" if (g != 0) == (e != 0) and e in (0, 1) else WRONG
        return "OK" if _within_slack(src_family, target, e, g) else WRONG
    if exp is ...:
        return "PRESENCE"
    return compare_other(engine, native, exp, target, got)


def config(engine: str, url_env: str, mode: str, fmt: str, col: str, target: str, out: str, cols: tuple[str, ...] | None = None, table: str = TABLE) -> str:
    """A rivet config for one cell: the seed table, one value column, one override, one mode and one format."""
    fold, documents = Engine.of(engine).stored, Engine.of(engine).documents
    col = fold(col)
    query = f"SELECT id, {col}{', nsn_ts' if mode == 'time_window' else ''} FROM {Grid.of(engine).home}{table}"
    exp = {"name": "nsn", "query": query, "mode": mode, "format": fmt, "destination": {"type": "local", "path": out}}
    if documents:
        exp = {"name": "nsn", "table": table, "mode": "full", "format": fmt, "destination": {"type": "local", "path": out}}
    exp |= {k: fold(v) if isinstance(v, str) else v for k, v in MODE_SHAPES[mode].items()} if not documents else {}
    if target != "none":
        exp["columns"] = {col: target}
    return yaml.safe_dump({"source": {"type": engine, "url_env": url_env}, "exports": [exp]}, sort_keys=False)


def _rivet_bin() -> str:
    """The binary under test: the gate's release build, or the one `RIVET_BIN_OVERRIDE` names."""
    return os.environ.get("RIVET_BIN_OVERRIDE") or str(core.rivet_bin())


def binary_refusal(path: str, version: str, head: str, named: bool) -> str:
    """Why the binary at `path` printing `version` must not be graded, or "": missing, silent, unstamped, or built from another commit than `head` unless the operator named it."""
    if not Path(path).is_file():
        return f"no rivet binary at {path}: build it (cargo build --release) or name one with RIVET_BIN_OVERRIDE"
    m = core._VERSION_STAMP.search(version)
    if not version.strip():
        return f"{path} printed no --version: it does not run"
    if named:
        return ""
    if not m or not head.startswith(m.group(1)):
        return f"{path} reports `{version.strip()}`, not the tree's commit {head[:9]}: a stale or unstamped binary is never graded (RIVET_BIN_OVERRIDE names one on purpose)"
    return ""


def binary_line() -> str:
    """`binary: PATH (VERSION)` of the binary every cell of this matrix runs; exits 2 with the reason when it must not be graded."""
    import subprocess

    path = _rivet_bin()
    try:
        version = core.run([path, "--version"], timeout=30).stdout if Path(path).is_file() else ""
        head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    except OSError as e:
        raise SystemExit(f"cannot run {path}: {e}")
    if why := binary_refusal(path, version, head, bool(os.environ.get("RIVET_BIN_OVERRIDE"))):
        raise SystemExit(why)
    return f"binary: {path} ({version.strip()})"


def read_parts(out: Path, fmt: str, key: str = "id"):
    """(types by column, rows by `key` or a list when key is empty, part count) of what a run delivered, read by pyarrow and DuckDB; None when nothing was delivered."""
    return read_files(sorted(str(p) for p in data_files(out, fmt)), fmt, key)


READER = read_parts


def reader_trusted(reader) -> str:
    """Empty when the reader tells a NULL-for-value canary from a faithful one; else why its verdicts cannot be trusted."""
    col = Col("c00", "INT", "Int32", "int", ("7",))
    with tempfile.TemporaryDirectory() as t:
        for name, body, klass in (("nulled", "id,c00\n1,\n", NULLED), ("faithful", "id,c00\n1,7\n", "")):
            d = Path(t) / name
            d.mkdir()
            (d / "p.csv").write_text(body)
            (d / "manifest.json").write_text('{"status": "success", "parts": ["p.csv"]}')
            r = grade_run("mysql", name, _proc(0), _proc(0), "exact", d, "csv", col, 1, "none", list(col.lits), reader=reader)
            if r.klass != klass:
                return f"the second reader graded the {name} canary as `{r.klass or 'ok'}` {r.detail}"[:300]
    return ""


def data_files(out: Path, fmt: str) -> list[Path]:
    """Every data file under the whole output directory, whatever a manifest says."""
    return sorted(out.rglob(f"*.{'parquet' if fmt == 'parquet' else 'csv'}"))


def part_set_diff(out: Path, fmt: str) -> str:
    """The parts the manifests declare that are missing and the parts on disk no manifest declares; empty when the sets agree."""
    from .scenarios import success_part_names

    docs = sorted(out.rglob("manifest-*.json")) or [m for m in (out / "manifest.json",) if m.is_file()]
    declared = {(d.parent / n).resolve() for d in docs for n in success_part_names(json.loads(d.read_text()))}
    present = {p.resolve() for p in data_files(out, fmt)}
    missing, unlisted = sorted(declared - present), sorted(present - declared)
    return "; ".join(f"{k} {[x.name for x in v][:3]}" for k, v in (("declared but missing", missing), ("present but undeclared", unlisted)) if v)


TEXT_READ = ("TIMESTAMP_NS", "TIME_NS")


def ns_text(ns: int) -> str:
    """A nanosecond count since the epoch as the text DuckDB prints, read without DuckDB's own conversion that refuses the edge of its range."""
    whole, frac = divmod(ns, 10**9)
    return (datetime(1970, 1, 1) + timedelta(seconds=whole)).isoformat(sep=" ") + (f".{frac:09d}".rstrip("0") if frac else "")


def read_files(parts: list[str], fmt: str, key: str = "id"):
    """As `read_parts`, for an explicit list of part files."""
    if not parts:
        return None
    if fmt == "parquet":
        import pyarrow as pa
        import pyarrow.parquet as pq

        return (*read_arrow(pa.concat_tables([pq.read_table(p) for p in parts], promote_options="permissive"), key), len(parts))
    src = f"read_csv({parts!r}, header=true, all_varchar=true, union_by_name=true, quote='\"', escape='\"', allow_quoted_nulls=false, max_line_size=33554432)"
    return (*read_relation(src, {}, key), len(parts))


def read_arrow(tbl, key: str):
    """(types by column, rows by `key`) of an Arrow table, a type DuckDB would narrow read as its text."""
    import pyarrow as pa

    wide = {f.name.lower(): f"DECIMAL({f.type.precision},{f.type.scale})" for f in tbl.schema if pa.types.is_decimal256(f.type)}
    wide.update({f.name.lower(): "TIMESTAMP WITH TIME ZONE" for f in tbl.schema if pa.types.is_timestamp(f.type) and f.type.unit == "ns" and f.type.tz})
    for f in tbl.schema:
        if f.name.lower() in wide:
            tbl = tbl.set_column(tbl.schema.get_field_index(f.name), f.name, tbl.column(f.name).cast(pa.string()))
        elif pa.types.is_timestamp(f.type) and f.type.unit == "ns":
            texts = pa.array([None if v is None else ns_text(v) for v in tbl.column(f.name).cast(pa.int64()).to_pylist()], pa.string())
            tbl = tbl.set_column(tbl.schema.get_field_index(f.name), f.name, texts)
            wide[f.name.lower()] = "TIMESTAMP_NS"
    return read_relation("nsn_parts", wide, key, nsn_parts=tbl)


def read_relation(src: str, wide: dict[str, str], key: str, **views):
    """(types by column, rows by `key`) of what DuckDB reads from `src` over the registered `views`; `wide` names the types already read as text."""
    import duckdb

    with duckdb.connect() as con:
        con.execute("SET TimeZone = 'UTC'")
        for name, tbl in views.items():
            con.register(name, tbl)
        desc = {r[0].lower(): wide.get(r[0].lower(), r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
        sel = ", ".join(f'CAST("{k}" AS VARCHAR{"[]" if t.endswith("[]") else ""}) AS "{k}"' if "TIME ZONE" in t or t in TEXT_READ else f'"{k}"' for k, t in desc.items())
        cur = con.execute(f"SELECT {sel} FROM {src}")
        names = [d[0].lower() for d in cur.description]
        rows = [dict(zip(names, r)) for r in cur.fetchall()]
        return desc, ({int(r[key]): r for r in rows} if key else rows)


DUCK_TYPE = {
    "bool": ("BOOLEAN",), "int2": ("SMALLINT",), "int4": ("INTEGER",), "int8": ("BIGINT",), "float4": ("FLOAT",),
    "float8": ("DOUBLE",), "text": ("VARCHAR",), "binary": ("BLOB",), "date": ("DATE",), "json": ("VARCHAR", "JSON"),
    "uuid": ("UUID", "VARCHAR"), "timestamp": ("TIMESTAMP",), "timestamp_ns": ("TIMESTAMP_NS",),
    "timestamp_tz": ("TIMESTAMP WITH TIME ZONE",), "timestamp_tz_ns": ("TIMESTAMP WITH TIME ZONE", "TIMESTAMP_NS"),
}


def type_ok(target: str, duck: str) -> bool:
    """Whether the delivered DuckDB type is the one the override declares."""
    if target.startswith("decimal("):
        return duck.startswith("DECIMAL") or (duck == "DOUBLE" and int(target[8:].split(",")[0]) > 38)
    return duck in DUCK_TYPE.get(target, (duck,))


@dataclass
class Result:
    cell: str
    verdict: str
    klass: str = ""
    detail: str = ""
    code: str = ""
    fidelity: str = ""


def check_column(stdout: str, col: str) -> dict:
    """The row `rivet check --type-report --json` prints for one column, empty when it prints none."""
    for ln in stdout.splitlines():
        if ln.startswith("{"):
            try:
                for c in json.loads(ln).get("columns", []):
                    if c["column"].lower() == col.lower():
                        return c
            except (ValueError, KeyError):
                continue
    return {}


def fidelity_of(stdout: str, col: str) -> str:
    """The fidelity `rivet check --type-report --json` states for one column."""
    return check_column(stdout, col).get("fidelity", "")


@functools.cache
def value_codes() -> frozenset[str]:
    """The codes only a value decides, read from the registry's own generated section of docs/reference/errors.md; a doc without the section is an error."""
    text = ERRORS_DOC.read_text()
    section = re.search(r"^## Decided by a value\n(.*?)(?=^## |\Z)", text, re.S | re.M)
    codes = frozenset(re.findall(r"^- `(RIVET_[A-Z0-9_]+)`", section[1], re.M)) if section else frozenset()
    if not codes:
        raise RuntimeError(f"{ERRORS_DOC} has no `## Decided by a value` section with codes")
    return codes


def run_names_column(p: core.Proc, col: str) -> bool:
    """Whether the run's refusal text names the column `col` as a whole word, in any case."""
    return re.search(rf"(?<!\w){re.escape(col)}(?!\w)", p.stderr + p.stdout, re.IGNORECASE) is not None


def stand_refused(p: core.Proc) -> bool:
    """Whether the process stopped, or its type probe was skipped, because the stand would not serve it: that says nothing about the cell."""
    return (p.returncode != 0 and (CODE.search(p.stderr + p.stdout) or [None, ""])[1] in STAND_REFUSALS) or bool(PROBE_UNREACHED.search(p.stderr))


def rivet(args: list[str], env: dict, cwd: Path) -> core.Proc:
    """One rivet process; a stand that refused it is asked again a few times before the refusal is kept."""
    for i in range(STAND_TRIES):
        p = core.run([_rivet_bin(), *args], env={**CELL_STATE, **env}, cwd=cwd, timeout=RUN_TIMEOUT)
        if not stand_refused(p):
            break
        time.sleep(1 + 2 * i)
    return p


def grade_stop(cell: str, p: core.Proc, check: core.Proc, col: str = "") -> Result | None:
    """The verdict of a run that stopped non-zero: a coded refusal is fine, a crash, an uncoded stop or a check/run split is not; a value refusal naming column `col` is the run's decision, no split."""
    if p.returncode == 0:
        return None
    code = (CODE.search(p.stderr + p.stdout) or [None, ""])[1]
    if stand_refused(p) or stand_refused(check):
        return Result(cell, REFUSED, NOT_GRADED, f"the stand refused the process {STAND_TRIES} times: exit {p.returncode} [{code or 'check'}]", code)
    if p.returncode in (101, 124, 127) or p.returncode < 0:
        return Result(cell, REFUSED, CRASH, f"exit {p.returncode}: {core.first_error(p.stderr)[:160]}", code)
    if code == LEASE_REFUSAL:
        return Result(cell, REFUSED, UNGRADED, f"another cell of this matrix holds the run lease, so no value was read: exit {p.returncode} [{code}]", code)
    if code.startswith("RIVET_CONFIG_") and code not in TYPE_REFUSALS:
        return Result(cell, REFUSED, UNGRADED, f"the harness's own config was refused before any value was read: exit {p.returncode} [{code}]", code)
    if code == MISSING_SEED:
        return Result(cell, REFUSED, UNGRADED, f"the seed table is not on the stand, so no value was read: exit {p.returncode} [{code}]", code)
    if not code or code.startswith("RIVET_INTERNAL"):
        return Result(cell, REFUSED, UNCODED, f"exit {p.returncode} {code or 'no code'}: {core.first_error(p.stderr)[:160]}", code)
    if check.returncode == 0 and col and code in value_codes() and run_names_column(p, col):
        return Result(cell, REFUSED, "", f"check exit 0, run stopped on a value of `{col}` [{code}]: a value refusal belongs to run", code)
    if check.returncode == 0:
        return Result(cell, REFUSED, SPLIT, f"check exit 0, run exit {p.returncode} [{code}]", code)
    return Result(cell, REFUSED, "", f"check exit {check.returncode} [{(CODE.search(check.stderr + check.stdout) or [None, ''])[1]}]", code)


def grade_run(engine: str, cell: str, p: core.Proc, check: core.Proc, fidelity: str, out: Path, fmt: str, col: Col,
              n_rows: int, target: str, src_lits: list[str], want: frozenset[str] = frozenset(), reader=None,
              expect: list[str | None] | None = None) -> Result:
    """Grade one delivered or refused run against the source rows seeded by native SQL: the second reader over the whole output directory, never rivet's own counters or manifest."""
    stop = grade_stop(cell, p, check, col.name)
    if stop:
        return stop
    try:
        got = (reader or READER)(out, fmt)
        stray = part_set_diff(out, fmt)
    except Exception as e:
        return Result(cell, DELIVERED, NOT_GRADED, f"the second reader failed: {type(e).__name__}: {e}"[:300])
    if stray:
        return Result(cell, DELIVERED, PARTS, stray, fidelity=fidelity)
    if got is None or len(got[1]) != n_rows:
        return Result(cell, DELIVERED, EMPTY, f"exit 0, {0 if got is None else len(got[1])} of {n_rows} rows delivered")
    desc, rows, _ = got
    key = col.name.lower()
    if want and set(desc) != want:
        return Result(cell, DELIVERED, COLUMNS, f"delivered {sorted(desc)}, expected {sorted(want)}", fidelity=fidelity)
    if fmt == "parquet" and target != "none" and not type_ok(target, desc.get(key, "?")):
        return Result(cell, DELIVERED, IGNORED, f"declared {target}, delivered {desc.get(key)}", fidelity=fidelity)
    nulled, wrong, wrong_vals, zeros = [], [], [], 0
    for i in range(1, n_rows + 1):
        lit = src_lits[i - 1] if i - 1 < len(src_lits) else "NULL"
        v = compare(engine, lit, col.family, target, rows[i][key], fmt == "csv", col.native) if expect is None \
            else server_text_verdict(expect[i - 1], rows[i][key], fmt == "csv")
        if is_zero_date_null(engine, lit, v):
            zeros += 1
        elif v == NULLED:
            nulled.append(lit)
        elif v == WRONG:
            wrong.append(f"{lit}->{rows[i][key]!r}")
            wrong_vals.append((lit, rows[i][key]))
    if unwarned := zero_date_unwarned(zeros, warned_counts(p.out).get(key, 0)):
        nulled.append(unwarned)
    if nulled:
        return Result(cell, DELIVERED, NULLED, f"{len(nulled)} non-NULL values delivered as NULL, e.g. {nulled[:3]}", fidelity=fidelity)
    if wrong and expect is None and excused_by_fidelity(engine, wrong_vals, fidelity, col.native, target):
        return Result(cell, DECLARED, "", f"{len(wrong)} values changed under fidelity {fidelity}", fidelity=fidelity)
    if wrong:
        return Result(cell, DELIVERED, WRONG, f"{len(wrong)} values changed under fidelity {fidelity or '?'}, e.g. {wrong[:3]}", fidelity=fidelity)
    return Result(cell, DELIVERED, "", "", fidelity=fidelity)


def recheck(check, cfg: Path, env: dict, d: Path):
    """A check that passed where run refused is repeated; a refusing repeat is the stable verdict, the stand's probe flake is not."""
    for _ in range(RECHECKS):
        again = rivet(["check", "-c", str(cfg), "--type-report", "--json"], env, d)
        if again.returncode != 0 and not stand_refused(again):
            return again
    return check


def format_config(d: Path, fmt: str) -> Path:
    """The config path of one format of a cell, in a directory of its own: the state a run keeps is anchored beside its config and must not carry into the next format."""
    sub = d / fmt
    sub.mkdir(parents=True, exist_ok=True)
    return sub / f"{fmt}.yaml"


def run_unit(engine: str, work: Path, url: str, col: Col, n_rows: int, mode: str, target: str, fmts: list[str]) -> list[Result]:
    """Check then run each format of one (column, override, mode) cell in its own directory."""
    d = work / f"{col.name}-{target.replace('(', '_').replace(')', '').replace(',', '_')}-{mode}"
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    env = {"RIVET_NSN_URL": url}
    out = []
    fid = ""
    for fmt in fmts:
        cell = f"{engine}/{col.native}->{target}/{mode}/{fmt}"
        cfg = format_config(d, fmt)
        cfg.write_text(config(engine, "RIVET_NSN_URL", mode, fmt, col.name, target, str(d / f"out-{fmt}"), table=col.table))
        check = rivet(["check", "-c", str(cfg), "--type-report", "--json"], env, d)
        if stand_refused(check):
            out.append(Result(cell, REFUSED, NOT_GRADED, f"the stand refused the check's type probe {STAND_TRIES} times"))
            continue
        fid = fidelity_of(check.stdout, col.name) or fid
        p = rivet(["run", "-c", str(cfg)], env, d)
        if check.returncode == 0 and p.returncode != 0:
            check = recheck(check, cfg, env, d)
        want = frozenset(["id", col.name.lower(), *(["nsn_ts"] if mode == "time_window" else [])])
        graded_as_text = cell_text_graded(engine, col, target)
        expect = server_text_of(url, col.table, col.name, n_rows) if graded_as_text else None
        if graded_as_text and expect is None:
            out.append(Result(cell, DELIVERED, NOT_GRADED, "the source's own text of the seeded values could not be read"))
            continue
        r = grade_run(engine, cell, p, check, fid, d / f"out-{fmt}", fmt, col, n_rows, target, list(col.lits), want, expect=expect)
        out.append(r)
        if r.klass in (NULLED, WRONG):
            out.append(integrity(cell, rivet(["validate", "-c", str(cfg), "--depth", "source"], env, d), r))
    shutil.rmtree(d, ignore_errors=True)
    return out


def integrity(cell: str, v: core.Proc, harmed: Result) -> Result:
    """The verdict of `rivet validate --depth source` over a run whose values the second reader found changed: anything but exit 3 with the read-back code is an integrity check blind to the harm."""
    if v.returncode != 3 or "RIVET_VERIFY_SOURCE_READBACK" not in CODE.findall(v.stderr + v.stdout):
        return Result(f"{cell}/integrity", DELIVERED, BLIND, f"validate --depth source exit {v.returncode} over a {harmed.klass} cell: {harmed.detail}"[:300])
    return Result(f"{cell}/integrity", REFUSED, "", f"validate exit {v.returncode}", "RIVET_VERIFY_SOURCE_READBACK")


def grid(engine: str, cols: list[Col], tier: str) -> list[tuple[Col, str, str, tuple[str, ...]]]:
    """(column, target, mode, formats) units: the full cross in the full tier; in smoke every pair once plus the whole cross for one column per family."""
    ax = axes()
    fmts, modes = tuple(ax["formats"]), [m for m in ax["modes"] if m in MODE_SHAPES]
    modes = ["full"] if Engine.of(engine).documents else modes
    units: list[tuple[Col, str, str, tuple[str, ...]]] = []
    seen: set[str] = set()
    for c in cols:
        rep = c.family not in seen
        seen.add(c.family)
        for t in ax["targets"]:
            if tier == "full" or rep:
                units += [(c, t, m, fmts if tier == "full" or m == "full" else fmts[:1]) for m in modes]
            else:
                units.append((c, t, "full", fmts[:1]))
    return units


def mongo_seed(url: str) -> int:
    """Create the seed collection from the ledger's Mongo rows: one document per literal index plus a sparse one; returns the document count."""
    from pymongo import MongoClient

    from . import type_matrix as tm

    docs = tm.mongo_grid()[0]
    with MongoClient(url, serverSelectionTimeoutMS=5000) as client:
        coll = client.get_default_database()[TABLE]
        coll.drop()
        coll.insert_many(docs)
        if coll.count_documents({}) != len(docs):
            raise RuntimeError(f"mongo seed refused: {coll.count_documents({})} of {len(docs)} documents")
    return len(docs)


MONGO_COLUMNS = frozenset(["_id", "document"])


def grade_mongo(cell: str, p: core.Proc, check: core.Proc, out: Path, fmt: str, column: str, target: str, n_docs: int, reader=None) -> Result:
    """Grade one Mongo cell: coded refusal, or every document delivered whole in exactly the `_id` and `document` columns and the override honoured."""
    from . import type_matrix as tm

    stop = grade_stop(cell, p, check, column)
    if stop:
        return stop
    try:
        got = (reader or (lambda o, f: READER(o, f, "")))(out, fmt)
        stray = part_set_diff(out, fmt)
    except Exception as e:
        return Result(cell, DELIVERED, NOT_GRADED, f"the second reader failed: {type(e).__name__}: {e}"[:300])
    if stray:
        return Result(cell, DELIVERED, PARTS, stray)
    if got is None or len(got[1]) != n_docs:
        return Result(cell, DELIVERED, EMPTY, f"exit 0, {0 if got is None else len(got[1])} of {n_docs} documents delivered")
    desc, rows, _ = got
    if set(desc) != MONGO_COLUMNS:
        return Result(cell, DELIVERED, COLUMNS, f"delivered {sorted(desc)}, expected {sorted(MONGO_COLUMNS)}")
    if fmt == "parquet" and target != "none" and not type_ok(target, desc.get(column, "?")):
        return Result(cell, DELIVERED, IGNORED, f"declared {target}, delivered {desc.get(column)}")
    bad: list[tuple[str, str]] = []
    for r in rows:
        if r.get("_id") is None:
            bad.append((NULLED, "_id delivered NULL"))
        try:
            doc = json.loads(r["document"]) if isinstance(r.get("document"), str) else None
        except ValueError:
            doc = None
        if doc is None:
            bad.append((NULLED, "document delivered NULL or unreadable"))
            continue
        bad += tm.mongo_grid_verdict(r["document"], int(doc["n"])) if "n" in doc else [(NULLED, "document lost its n")]
    if bad:
        klass = NULLED if any(k == NULLED for k, _ in bad) else WRONG
        return Result(cell, DELIVERED, klass, f"{len(bad)} fields: {[d for _, d in bad][:3]}")
    return Result(cell, DELIVERED, "")


def run_mongo(work: Path, url: str, tier: str) -> list[Result]:
    """Every override target on both Mongo columns, each format: check once, run, grade by the second reader."""
    n = mongo_seed(url)
    ax = axes()
    out: list[Result] = []
    lock = threading.Lock()

    def one(u):
        col, target = u
        d = work / f"{col}-{target.replace('(', '_').replace(')', '').replace(',', '_')}"
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir(parents=True)
        env = {"RIVET_NSN_URL": url}
        c0 = d / "check.yaml"
        c0.write_text(config("mongo", "RIVET_NSN_URL", "full", "parquet", col, target, str(d / "o-check")))
        check = rivet(["check", "-c", str(c0), "--type-report", "--json"], env, d)
        rs = []
        for fmt in ax["formats"]:
            cfg = format_config(d, fmt)
            cfg.write_text(config("mongo", "RIVET_NSN_URL", "full", fmt, col, target, str(d / f"o-{fmt}")))
            p = rivet(["run", "-c", str(cfg)], env, d)
            rs.append(grade_mongo(f"mongo/{col}->{target}/full/{fmt}", p, check, d / f"o-{fmt}", fmt, col, target, n))
        shutil.rmtree(d, ignore_errors=True)
        with lock:
            out.extend(rs)

    with cf.ThreadPoolExecutor(WORKERS) as ex:
        list(ex.map(one, [(c, t) for c in ("_id", "document") for t in ax["targets"]]))
    return out


def run_engine(engine: str, tier: str, work: Path, progress=lambda s: None) -> tuple[list[Result], list[str]]:
    """Seed one engine, run its grid and drop the seed objects; returns the results and the notes on what could not be graded."""
    url = STAND[engine]
    try:
        return _run_engine(engine, tier, work, url, progress)
    finally:
        cleanup(engine, url)


def cleanup(engine: str, url: str) -> None:
    """Drop the matrix's seed table or collection from the stand."""
    if Engine.of(engine).documents:
        cdc._mongosh(url, f"db.{TABLE}.drop()")
    else:
        for table in (TABLE, *(f"{TABLE}_{k}" for k in range(1, len(ONE_PER_TABLE)))):
            sql(engine, url, f"DROP TABLE IF EXISTS {table};")


def _run_engine(engine: str, tier: str, work: Path, url: str, progress) -> tuple[list[Result], list[str]]:
    """The seeded grid of one engine; an untrusted second reader grades nothing."""
    untrusted = reader_trusted(READER)
    if untrusted:
        return [Result(f"{engine}/*", REFUSED, NOT_GRADED, untrusted)], []
    if Engine.of(engine).documents:
        work.mkdir(parents=True, exist_ok=True)
        return run_mongo(work, url, tier), []
    cols, rows = seed(engine, url)
    units = grid(engine, cols, tier)
    results: list[Result] = []
    lock = threading.Lock()
    work.mkdir(parents=True, exist_ok=True)

    def one(u):
        c, t, m, f = u
        rs = run_unit(engine, work, url, c, rows[c.table], m, t, list(f))
        with lock:
            results.extend(rs)
            if len(results) % 100 < len(rs):
                progress(f"{engine}: {len(results)} cells")

    with cf.ThreadPoolExecutor(WORKERS) as ex:
        list(ex.map(one, units))
    return results, []


def pairs_of(results: list[Result]) -> list[str]:
    """The sorted source->override pairs of the cells, with the mode and format cut off."""
    return sorted({re.sub(r"/(full|incremental|chunked|time_window|cdc-[\w@]+)/\w+(/integrity)?$", "", r.cell.partition("/")[2]) for r in results})


def digest(results: list[Result]) -> str:
    """A short stable hash of the failing pairs, so a known-red message changes when a pair opens or closes."""
    return hashlib.sha1("\n".join(pairs_of(results)).encode()).hexdigest()[:8]


def summary(engine: str, results: list[Result]) -> dict[str, list[Result]]:
    """The results grouped by failure class; the empty key holds the cells that passed."""
    out: dict[str, list[Result]] = {k: [] for k in ("", NOT_GRADED, *FAIL_CLASSES)}
    for r in results:
        out.setdefault(r.klass, []).append(r)
    return out


def verdict_line(r: Result) -> str:
    """One `<matrix> <cell> PASS|RED|NOT_GRADED <evidence>` line."""
    state = "NOT_GRADED" if r.klass == NOT_GRADED else "RED" if r.klass else "PASS"
    evidence = " ".join(f"{r.klass or r.verdict}: {r.detail}".split()) if r.klass else f"{r.verdict} {r.code}".strip()
    return f"{SCENARIO} {r.cell.replace(' ', '_')} {state} {evidence[:300]}"


def summary_line(results: list[Result]) -> str:
    """The counts line closing a run: PASS, RED and NOT_GRADED cells."""
    red = sum(1 for r in results if r.klass and r.klass != NOT_GRADED)
    ng = sum(1 for r in results if r.klass == NOT_GRADED)
    return f"{SCENARIO} summary PASS={len(results) - red - ng} RED={red} NOT_GRADED={ng}"


def label(engine: str, tier: str = "", scenario: str = SCENARIO) -> str:
    """The name of one axis run in a ledger row: scenario, engine and, when the run has one, its tier."""
    return f"{scenario}[{engine}]" + (f" {tier}" if tier else "")


def failure_message(engine: str, klass: str, rs: list[Result], scenario: str = SCENARIO, tier: str = "") -> str:
    """The one ledger line of a failure class on one engine at one tier: a tier crosses modes and formats differently, so its pairs and its line differ."""
    return f"{label(engine, tier, scenario)}: {klass} over {len(pairs_of(rs))} source->override pairs #{digest(rs)}"


def known_red_lines(engine: str, results: list[Result], scenario: str = SCENARIO, tier: str = "") -> list[str]:
    """The ledger line of each failure class of one engine's cells: the key a known_red entry carries."""
    return [f"known_red key: {failure_message(engine, k, g, scenario, tier)}" for k, g in summary(engine, results).items() if k and k != NOT_GRADED and g]


def exit_code(results: list[Result]) -> int:
    """A matrix CLI's exit: 1 when any cell is red, 2 when no cell was graded, else 0."""
    if any(r.klass and r.klass != NOT_GRADED for r in results):
        return 1
    return 0 if any(not r.klass for r in results) else 2


def record(led: Ledger, engine: str, results: list[Result], tier: str = "", *, scenario: str = SCENARIO,
           cause: SkipCause = SkipCause.ENV, target: str | None = None, what: str = "cells graded by a second reader") -> None:
    """Write one engine's results to the ledger, the one place every no_silent_null axis does it: a skip for cells not graded, a FAIL row per failure class, and a PASS row only when at least one cell was graded and none failed."""
    groups = summary(engine, results)
    graded = [r for r in results if r.klass != NOT_GRADED]
    counts = {v: sum(r.verdict == v for r in graded) for v in (DELIVERED, REFUSED, DECLARED)}
    name = label(engine, tier, scenario)
    bad = {k: v for k, v in groups.items() if k and k != NOT_GRADED and v}
    if groups[NOT_GRADED] or not results:
        why = groups[NOT_GRADED][0].detail[:200] if results else "the axis returned no cell"
        led.skipped(engine, "-", scenario, "-", f"{name}: {len(groups[NOT_GRADED])} of {len(results)} cells not graded: {why}",
                    cause=cause, target=target or STAND.get(engine, engine))
    for klass, rs in bad.items():
        led.failed(engine, "-", scenario, "-", failure_message(engine, klass, rs, scenario, tier),
                   "\n".join(f"{r.cell}: {r.detail}" for r in sorted(rs, key=lambda r: r.cell)[:60]))
    if not bad and graded:
        led.passed(engine, "-", scenario, "-", f"{name}: {len(graded)} {what}; " + ", ".join(f"{v} {n}" for v, n in counts.items()))


def run_tier(led: Ledger, tier: str, only: str = "") -> None:
    """Run the grid of every engine the stand has up, or of the engine `only`, and record it; engines it cannot reach are skipped as ENV. The modes without a cell shape are named once per tier, beside the first engine."""
    work = Path(os.environ.get("RIVET_ORACLE_WORK") or tempfile.gettempdir()) / "no_silent_null" / tier
    every = [e for e in axes()["engines"] if e in STAND]
    for engine in [only] if only else every:
        t0 = time.time()
        try:
            results, _ = run_engine(engine, tier, work / engine, led.phase)
        except RuntimeError as e:
            led.skipped(engine, "-", SCENARIO, "-", f"{SCENARIO}[{engine}] not graded: {e}", cause=SkipCause.ENV, target=STAND[engine])
            continue
        record(led, engine, results, tier)
        led.ok(f"{engine}: {len(results)} cells in {time.time() - t0:.0f}s")
    for mode in (m for m in axes()["modes"] if m not in MODE_SHAPES and m != "cdc" and only in ("", every[0])):
        led.skipped("-", "-", SCENARIO, "-", f"{SCENARIO}: mode {mode} not graded (no cell shape yet)", cause=SkipCause.REDUCED)


def verify_no_silent_null(led: Ledger) -> None:
    """Per-run tier: every source/override pair once, the whole mode and format cross for one column per value family."""
    run_tier(led, "smoke")


def verify_no_silent_null_full(led: Ledger, engine: str) -> None:
    """Full tier of one engine: every source column x override x mode x format."""
    run_tier(led, "full", engine)


def _proc(rc: int, err: str = "") -> core.Proc:
    """A finished process for the self-test."""
    return core.Proc(["rivet"], rc, "", err, gated=False)


def csv_read_keeps_apostrophes() -> bool:
    """Whether `read_files` hands back a CSV cell with apostrophes beside an empty cell exactly as written."""
    with tempfile.TemporaryDirectory() as d:
        f = Path(d) / "p.csv"
        f.write_text("id,v\n1,'a' 'b' 'c'\n2,\n")
        _, rows, _ = read_files([str(f)], "csv")
    return [rows[1]["v"], rows[2]["v"]] == ["'a' 'b' 'c'", None]


def nanosecond_read_keeps_every_digit() -> bool:
    """Whether `read_files` hands back a nanosecond timestamp (even the one at the edge of DuckDB's range), zoned timestamp and time of day with every digit."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    with tempfile.TemporaryDirectory() as d:
        f = str(Path(d) / "p.parquet")
        pq.write_table(pa.table({"id": pa.array([1], pa.int32()), "t": pa.array([1782208800123456700], pa.timestamp("ns")), "d": pa.array([49530123456700], pa.time64("ns")), "z": pa.array([1782208800123456700], pa.timestamp("ns", tz="UTC")), "m": pa.array([-9223372036854775800], pa.timestamp("ns"))}), f)
        desc, rows, _ = read_files([f], "parquet")
    got = rows[1]
    return got["t"].endswith(".1234567") and got["d"].endswith(".1234567") and "123456700" in got["z"] and desc["z"] == "TIMESTAMP WITH TIME ZONE" \
        and got["m"] == "1677-09-21 00:12:43.1452242" and desc["m"] == "TIMESTAMP_NS"


POINT_ORIGIN = Spatial(bytes(SRID_BYTES) + bytes.fromhex("0101000000") + bytes(16))


def spatial_self_test() -> None:
    """A spatial cell is graded against the server's own bytes: a wrong value is WRONG, a right one OK, in both forms and under `binary`."""
    global server_geometry
    real, server_geometry = server_geometry, lambda lit: POINT_ORIGIN
    try:
        lit, wkb = "ST_GeomFromText('POINT(0 0)')", bytes(POINT_ORIGIN[SRID_BYTES:]).hex()
        assert parse_lit("mysql", lit) == POINT_ORIGIN and parse_lit("mysql", "ST_GeomFromText('POINT(0 0)')") is not ...
        assert compare("mysql", lit, "other", "none", wkb, False, "POINT") == "OK" and compare("mysql", lit, "other", "none", wkb, True, "POINT") == "OK"
        assert compare("mysql", lit, "other", "none", "garbage", True, "POINT") == WRONG and compare("mysql", lit, "other", "none", wkb[:-2] + "01", False, "POINT") == WRONG
        assert compare("mysql", lit, "other", "none", POINT_ORIGIN.hex(), True, "POINT") == WRONG, "the SRID prefix is not part of the delivered hex"
        assert compare("mysql", lit, "other", "none", wkb.encode(), False, "POINT") == "OK" and compare("mysql", lit, "other", "none", wkb[:-2].encode() + b"01", False, "POINT") == WRONG, "a text column read back as bytes is its text"
        assert compare("mysql", lit, "other", "none", "", True, "POINT") == WRONG and compare("mysql", lit, "other", "none", None, False, "POINT") == NULLED
        assert compare("mysql", lit, "other", "binary", bytes(POINT_ORIGIN), False, "POINT") == "OK" and compare("mysql", lit, "other", "binary", POINT_ORIGIN.hex(), True, "POINT") == "OK"
        assert compare("mysql", lit, "other", "binary", bytes(POINT_ORIGIN[SRID_BYTES:]), False, "POINT") == WRONG, "under binary the server's own bytes are the SRID and the WKB"
        assert compare("mysql", lit, "other", "binary", POINT_ORIGIN.hex(), False, "POINT") == WRONG, "a typed binary column holds bytes, not their hex text"
        assert excused_by_fidelity("mysql", [(lit, "x")], "logical_string") is False and excused_by_fidelity("mysql", [("1", "x")], "logical_string") is True and excused_by_fidelity("mysql", [("1", "x")], "exact") is False
        internal = bytes(POINT_ORIGIN).decode("latin-1")
        assert all(compare("mysql", lit, "other", "text", wkb, c, "POINT") == "OK" and compare("mysql", lit, "other", "text", internal, c, "POINT") == WRONG and compare("mysql", lit, "other", "text", wkb[:-2] + "01", c, "POINT") == WRONG and compare("mysql", lit, "other", "text", "garbage", c, "POINT") == WRONG for c in (False, True)), "a text override holds the WKB hex an undeclared column holds, never the server's raw bytes"
        assert compare("mysql", lit, "other", "binary", b"garbage", False, "POINT") == WRONG and compare("mysql", lit, "other", "binary", "garbage", True, "POINT") == WRONG
        gc = Spatial(bytes(SRID_BYTES) + bytes.fromhex("010700000001000000" + "0101000000" + "00" * 16))
        assert spatial_verdict(gc, "json", bytes(gc)) == WRONG, "a json override takes JSON text, never the raw SRID and WKB bytes"
        assert spatial_verdict(gc, "json", '{"type": "GeometryCollection"}') == "OK", "a json override takes JSON text"
    finally:
        server_geometry = real


def narrowing_self_test() -> None:
    """A lossy temporal column excuses the source value cut to the target's precision, and nothing else."""
    ns9, ns7 = "TIMESTAMP '2000-01-01 00:00:00.123456789'", "'2000-01-01 00:00:00.1234567'"
    cut = datetime(2000, 1, 1, 0, 0, 0, 123456)
    for got in (cut, "2000-01-01 00:00:00.123456", "2000-01-01 00:00:00.123456+00"):
        assert excused_by_fidelity("oracle", [(ns9, got)], "lossy", "TIMESTAMP(9)", "timestamp_tz" if isinstance(got, str) else "timestamp"), got
    assert excused_by_fidelity("mssql", [(ns7, cut)], "lossy", "DATETIME2", "timestamp")
    assert not excused_by_fidelity("oracle", [(ns9, datetime(2000, 1, 1, 0, 0, 0, 123457))], "lossy", "TIMESTAMP(9)", "timestamp"), "a rounded value is not a cut one"
    for bad in (cut + timedelta(hours=5), cut.replace(year=1999), datetime(1970, 1, 1), "2000-01-01 05:00:00.123456+00", "garbage", 7):
        assert not excused_by_fidelity("oracle", [(ns9, bad)], "lossy", "TIMESTAMP(9)", "timestamp"), f"a lossy column does not excuse {bad!r}"
        assert not excused_by_fidelity("oracle", [(ns9, bad)], "lossy", "TIMESTAMP(9)", "none"), f"a lossy column with no override does not excuse {bad!r}"
    assert not excused_by_fidelity("oracle", [(ns9, cut)], "exact", "TIMESTAMP(9)", "timestamp")
    t7 = "'12:34:56.1234567'"
    for got in (dtime(12, 34, 56, 123456), timedelta(hours=12, minutes=34, seconds=56, microseconds=123456)):
        assert excused_by_fidelity("mssql", [(t7, got)], "lossy", "TIME", "none"), got
    for got in (dtime(17, 34, 56, 123456), dtime(12, 34, 56, 123457), dtime(0, 0), "garbage", 7):
        assert not excused_by_fidelity("mssql", [(t7, got)], "lossy", "TIME", "none"), f"a lossy TIME does not excuse {got!r}"
    iv = "'{\"1 day\",\"2 hours\"}'"
    assert same_array("postgres", iv, "INTERVAL[]", "none", ["P1D", "PT2H"]) == "OK", "an interval array's ISO elements are its source elements"
    assert same_array("postgres", iv, "INTERVAL[]", "none", ["1 day", "02:00:00"]) == "OK", "the server's own spelling is the same interval"
    assert same_array("postgres", iv, "INTERVAL[]", "none", ["P1D", "PT3H"]) == WRONG, "a changed interval element is a wrong value"
    assert same_array("postgres", iv, "INTERVAL[]", "none", ["P1D", None]) == NULLED, "a nulled interval element is nulled"
    assert interval_key("garbage") is None and interval_key("P") is None and interval_key("1 day ago") is None
    assert interval_key("1 year 2 mons 3 days 04:05:06.5") == interval_key("P1Y2M3DT4H5M6.5S") == (14, 3, 14_706_500_000)
    assert interval_key("1.5 days") == interval_key("1 day 12:00:00") == interval_key("P1DT12H") == (0, 1, 43_200_000_000), "a fractional day carries its half into hours"
    assert interval_key("1.5 months") == interval_key("1 mon 15 days") == (1, 15, 0), "a fractional month carries its half into 30-day days"
    assert interval_key("0.5 years") == interval_key("6 mons") == (6, 0, 0), "a fractional year carries its half into months"
    assert interval_key("1.5 weeks") == interval_key("10 days 12:00:00") == (0, 10, 43_200_000_000)
    assert interval_key("1.5 hours") == interval_key("01:30:00") == (0, 0, 5_400_000_000)
    assert interval_key("-1.5 days") == interval_key("-1 days -12:00:00") == (0, -1, -43_200_000_000)
    for text, key in (("1.7 years", (20, 0, 0)), ("0.1 years", (1, 0, 0)), ("-0.1 years", (-1, 0, 0)), ("1.01 years", (12, 0, 0)), ("0.05 years", (1, 0, 0)), ("0.125 years", (2, 0, 0)), ("1.5 years", (18, 0, 0)),
                      ("0.0000007 seconds", (0, 0, 1)), ("PT0.0000007S", (0, 0, 1)), ("00:00:00.0000007", (0, 0, 1)), ("1 day 00:00:00.0000007", (0, 1, 1)), ("-0.0000007 seconds", (0, 0, -1)), ("0.0000015 seconds", (0, 0, 1)),
                      ("0.25 months", (0, 7, 43_200_000_000)), ("1.75 months", (1, 22, 43_200_000_000)), ("-1.5 months 2.5 days", (-1, -13, 43_200_000_000)),
                      ("1.5 hours 30 minutes", (0, 0, 7_200_000_000)), ("1 day 1.5 hours", (0, 1, 5_400_000_000)), ("1.5 mins", (0, 0, 90_000_000)), ("2.5 weeks -1.5 days", (0, 16, 0))):
        assert interval_key(text) == key, f"{text!r} is {key}, read as {interval_key(text)}"
    frac = "'{\"1.5 days\"}'"
    assert same_array("postgres", frac, "INTERVAL[]", "none", ["P1DT12H"]) == "OK", "a fractional-day source is its ISO hours"
    assert same_array("postgres", frac, "INTERVAL[]", "none", ["P1D"]) == WRONG, "a fractional day cut to its whole day is a wrong value"
    for native in ("INTERVAL", "INTERVAL DAY TO SECOND", "TIMESTAMP[]", "_TIMESTAMP", "VARCHAR(3)", "NUMBER(10,2)"):
        assert not excused_by_fidelity("postgres", [("'1'", "x")], "lossy", native, "none"), f"a lossy {native} has no bound and is not excused"
    assert excused_by_fidelity("postgres", [("'1'", "x")], "logical_string", "INTERVAL", "none"), "logical_string keeps the excuse for a native with no bound"


def server_text_self_test() -> None:
    """The source's text of an all-NULL composite is its text, and only a NULL value is None."""
    sent: list[str] = []

    def psql(url, *a, **k):
        sent.append(a[-1])
        return core.Proc(["psql"], 0, "1|f|(,)\n2|t|\n", "", gated=False)

    real, cdc._psql = cdc._psql, psql
    try:
        got = server_text_of("u", "t", "c", 2)
    finally:
        cdc._psql = real
    assert got == ["(,)", None], got
    number, name = Col("n", "NUMERIC(1000,0)", "server_text", "decimal", ("1",)), Col("m", "MACADDR", "server_text", "other", ("'08:00:2b:01:02:03'",))
    assert not cell_text_graded("postgres", number, "decimal(9,2)"), "1.00 is the number 1 under a declared scale"
    assert all(cell_text_graded("postgres", c, t) for c, t in ((number, "none"), (number, "text"), (name, "text"))), "a text delivery is the server's own text"
    assert "num_nonnulls(c) = 0" in sent[0] and "::text" not in sent[0] and "c IS NULL" not in sent[0], "a composite ROW(NULL,NULL) is a value: `IS NULL` is true for it and `::text` would extend an inet with a host mask"


def self_test() -> None:
    """Grade the grader: axes come from the product, every failure class fires on its exact harm, a delivered value passes."""
    narrowing_self_test()
    server_text_self_test()
    ax = axes()
    assert set(registry.load()["dialects"]) <= set(ax["engines"]), ax["engines"]
    assert all(columns(e) for e in engines.SQL_SOURCES), "every engine's ledger builds its override-grid columns"
    assert {"full", "incremental", "chunked", "cdc"} <= set(ax["modes"]) and set(ax["formats"]) == {"parquet", "csv"}, ax
    assert {"none", "float4", "float8", "int8", "bool", "decimal(38,10)", "text"} <= set(ax["targets"]), ax["targets"]
    assert {"decimal(18,-2)", "decimal(60,-2)"} <= set(ax["targets"]) and negative_scale_targets("fn parse_decimal_params let scale: u8 =") == []
    assert compare("mysql", "-2147483648", "int", "decimal(18,-2)", Decimal("-2147483600")) == WRONG, "a negative scale rounds away digits"
    assert compare("mysql", "-2147483600", "int", "decimal(18,-2)", Decimal("-2147483600")) == "OK"
    assert ZERO_DATE_LIT.fullmatch("'0000-00-00'") and ZERO_DATE_LIT.fullmatch("'2026-00-15 00:00:00'") and not ZERO_DATE_LIT.fullmatch("'2026-11-01 00:00:00'")
    spatial_self_test()
    red = [Result("mysql/a->b/full/parquet", "run", "CHECK_RUN_SPLIT"), Result("mysql/c->d/full/parquet", "ok")]
    assert known_red_lines("mysql", [Result("c", "run", "CHECK_RUN_SPLIT")]), "a cell with no slash must not crash the key"
    assert known_red_lines("mysql", red) == [f"known_red key: {failure_message('mysql', 'CHECK_RUN_SPLIT', red[:1])}"], known_red_lines("mysql", red)
    assert parse_lit("mysql", "NULL") is None and parse_lit("oracle", "''") is None and parse_lit("mysql", "''") == ""
    assert parse_lit("mysql", "-5") == Decimal(-5) and parse_lit("mysql", "'a''b'") == "a'b" and parse_lit("postgres", "TRUE") is True
    assert parse_lit("mysql", "UNHEX('00')") == b"\0" and parse_lit("mysql", "JSON_OBJECT('a',1)") is ...
    assert parse_lit("mysql", "'a\\\\b'") == "a\\b" and parse_lit("mysql", "'l\\nf'") == "l\nf" and parse_lit("mysql", "'n\\0l'") == "n\0l"
    assert parse_lit("postgres", "'a\\b'") == "a\\b" and parse_lit("oracle", "TO_DATE('2024-02-29 13:14:15','YYYY-MM-DD HH24:MI:SS')") == "2024-02-29 13:14:15"
    assert parse_lit("postgres", "'\\x00ff01'::bytea") == b"\x00\xff\x01" and parse_lit("postgres", "'{\"n\":1}'::jsonb") == '{"n":1}' and parse_lit("mysql", "b'101'") == 5
    assert parse_lit("postgres", "B'0101'") == "0101" and parse_lit("postgres", "B''") == "", "a PostgreSQL bit string is its text, a MySQL bit its number"
    sha = "0123456789abcdef0123456789abcdef01234567"
    assert binary_refusal(__file__, f"rivet 0.34.0 ({sha[:9]})", sha, False) == "" and binary_refusal(__file__, "rivet 0.25.0 (abcdef0)", sha, True) == ""
    assert "no rivet binary" in binary_refusal("/nonexistent/rivet", f"rivet ({sha[:9]})", sha, False), "a missing binary is never graded"
    assert "not the tree's commit" in binary_refusal(__file__, "rivet 0.34.0 (abcdef012)", sha, False), "a stale binary is never graded"
    assert "not the tree's commit" in binary_refusal(__file__, "rivet 0.34.0 (unknown)", sha, False) and "does not run" in binary_refusal(__file__, "", sha, True)
    harmed = Result("c", DELIVERED, NULLED, "1 non-NULL value delivered as NULL")
    assert integrity("c", _proc(3, "[RIVET_VERIFY_SOURCE_READBACK]"), harmed).klass == "", "the read-back finding the harm is not blind"
    for blind in (_proc(0), _proc(1, "[RIVET_VERIFY_SOURCE_READBACK]"), _proc(3, "[RIVET_VALIDATE_CHECKSUM]"), _proc(1, "[RIVET_VALIDATE_UNVERIFIED]")):
        assert integrity("c", blind, harmed).klass == BLIND, f"exit {blind.returncode} {blind.stderr} is not the read-back catching the harm"
    sib = {c.native: c for c in columns("mysql")}
    assert {"TIME(1)", "TIME(3)", "TIME(5)"} <= set(sib) and "'12:34:56.5'" in sib["TIME(1)"].lits and "'-00:00:00.5'" not in sib["TIME(1)"].lits, "a refused edge is not seeded into the override grid"
    hostile = next(c for n, c in sib.items() if "\U0001F600" in n)
    assert {parse_lit("mysql", v) for v in hostile.lits} >= {"a\\b", "l\nf", "c\rr", "n\0l", "\U0001F600"}, hostile.lits
    assert "'12abc'" in next(c for c in columns("mysql") if c.native == "TEXT").lits
    for lit, native, want, ok, bad in (("b'10101010'", "BIT(8)", "aa", b"\xaa", b"\xab"), ("b'1'", "BIT(64)", "0000000000000001", b"\0" * 7 + b"\1", b"\1"), ("1", "BIT(1)", "01", b"\1", b"\0")):
        assert compare("mysql", lit, "int", "binary", ok, native=native) == "OK" and compare("mysql", lit, "int", "binary", bad, native=native) == WRONG, (lit, "a BIT under a binary override is compared as its bytes")
        assert compare("mysql", lit, "int", "binary", want, csv=True, native=native) == "OK" and compare("mysql", lit, "int", "binary", want[:-2] + "ff", csv=True, native=native) == WRONG, (lit, "the CSV hex of a BIT is compared as its bytes")
    assert compare("mysql", "b'10101010'", "int", "binary", "zz", csv=True, native="BIT(8)") == WRONG and compare("mysql", "b'10101010'", "int", "binary", 170, native="BIT(8)") == WRONG, "a shape that is no bytes is WRONG, never PRESENCE"
    assert compare("mysql", "b'101'", "int", "int8", Decimal(5), native="BIT(8)") == "OK", "a BIT under an integer override is still a number"
    assert compare("mysql", "NULL", "int", "float4", None) == "OK"
    assert compare("mysql", "7", "int", "float4", None) == NULLED, "a non-NULL value delivered as NULL is the harm of the MySQL int->float override"
    assert compare("mysql", "7", "int", "float4", None, csv=True) == NULLED and compare("mysql", "7", "int", "float4", "", csv=True) == WRONG
    assert compare("mysql", "''", "text", "none", "", csv=True) == "OK" and compare("mysql", "''", "text", "none", None, csv=True) == NULLED
    assert parse_lit("oracle", "EMPTY_BLOB()") == b"", "an Oracle empty LOB is zero-length, never NULL"
    assert parse_lit("oracle", "HEXTORAW('')") is None and parse_lit("mysql", "UNHEX('')") == b"" and parse_lit("mysql", "x''") == b""
    assert compare("oracle", "HEXTORAW('')", "other", "none", None, native="RAW(16)") == "OK", "an Oracle empty RAW is NULL at the source"
    with tempfile.TemporaryDirectory() as fc:
        assert format_config(Path(fc), "parquet").parent != format_config(Path(fc), "csv").parent, "two formats of a cell share the state a run keeps beside its config"
    assert compare("mysql", "7", "int", "float4", 7.0) == "OK" and compare("mysql", "7", "int", "float4", 7.5) == WRONG
    assert compare("mysql", "16777217", "int", "float4", 16777216.0) == "OK", "float4 rounds at 2^24 and no further"
    assert compare("mysql", "16777217", "int", "float4", 16777000.0) == WRONG
    assert compare("mysql", "5", "int", "bool", True) == WRONG and compare("mysql", "1", "int", "bool", True) == "OK"
    assert compare("mysql", "5", "bool", "none", True) == "OK" and compare("mysql", "0", "bool", "none", False) == "OK"
    assert compare("mysql", "'abc'", "text", "int4", 3) == WRONG and compare("mysql", "'abc'", "text", "none", "abc") == "OK"
    assert compare("mysql", "-2147483648", "int", "decimal(9,2)", Decimal("0.00")) == WRONG
    assert compare("mysql", "'b'", "other", "none", "c", native="ENUM('a','b','c')") == WRONG and compare("mysql", "'x,z'", "other", "none", "x,z", native="SET('x','y','z')") == "OK"
    assert compare("mysql", "'\U0001F600'", "other", "none", "?", native="ENUM('a')") == WRONG, "a 4-byte label delivered as `?` is a changed value"
    assert compare("mysql", "'üñíçødé'", "text", "none", "Ã¼Ã±", native="VARCHAR(200)") == WRONG, "non-ASCII text is compared, not only seen"
    assert compare("postgres", "'2019-02-03 08:07:06.554433+05'", "other", "none", datetime(2019, 2, 3, 3, 7, 6, 554433, tzinfo=timezone.utc), native="TIMESTAMPTZ") == "OK"
    assert compare("postgres", "'2019-02-03 08:07:06.554433+05'", "other", "none", "2019-02-03 08:07:06.554433", native="TIMESTAMPTZ") == WRONG, "an offset dropped on the way"
    assert compare("mssql", "'2026-06-23 10:00:00 +05:30'", "other", "none", "2026-06-23 04:30:00+00", native="DATETIMEOFFSET") == "OK"
    assert compare("mysql", "'14:30:00.123456'", "other", "none", dtime(14, 30, 0, 123456), native="TIME(6)") == "OK"
    assert compare("mssql", "'23:59:59.9999999'", "other", "none", dtime(23, 59, 59, 999999), native="TIME(7)") == WRONG, "the 100 ns digit dropped"
    assert compare("mssql", "'12:34:56.1234567'", "other", "none", Decimal("45296.1234567"), native="TIME(7)") == "OK" and compare("mssql", "'12:34:56.1234567'", "other", "none", Decimal("45296.123456"), native="TIME(7)") == WRONG, "a time as decimal seconds keeps its 100 ns digit"
    assert compare("mssql", "'2000-01-01 00:00:00.1234567'", "other", "none", "2000-01-01 00:00:00.123456700", native="DATETIME2") == "OK"
    assert compare("mssql", "'2000-01-01 00:00:00.1234567'", "other", "none", "2000-01-01 00:00:00.123456", native="DATETIME2") == WRONG
    assert compare("mysql", "'-00:00:00.5'", "other", "none", dtime(0, 0, 0, 500000), native="TIME(1)") == WRONG, "a negative time delivered positive"
    assert compare("mysql", "'-00:00:00.5'", "other", "text", "-00:00:00.5", native="TIME(1)") == "OK"
    assert compare("oracle", "TO_DATE('0001-01-01','YYYY-MM-DD')", "other", "none", datetime(1, 1, 1), native="DATE") == "OK"
    assert compare("oracle", "TO_TIMESTAMP_TZ('2024-07-01 10:00:00 Europe/Berlin','YYYY-MM-DD HH24:MI:SS TZR')", "other", "none", "2024-07-01 08:00:00+00", native="TIMESTAMP(6) WITH TIME ZONE") == "OK"
    assert compare("mssql", "'2026-01-15T13:45:30.127'", "other", "none", datetime(2026, 1, 15, 13, 45, 30, 126667), native="DATETIME") == "OK"
    assert compare("postgres", "'2024-03-15'", "other", "none", date(2024, 3, 16), native="DATE") == WRONG
    assert compare("mysql", "'12'", "text", "date", date(2012, 1, 1), native="TEXT") == WRONG, "text delivered as a date it never was"
    assert compare("postgres", '\'{"k": "v", "n": 42}\'', "other", "none", '{"n":42,"k":"v"}', native="JSONB") == "OK"
    assert compare("postgres", "'{\"n\":1}'::jsonb", "other", "none", '{"n":2}', native="JSONB") == WRONG
    assert compare("mssql", "'12345678-1234-1234-1234-123456789012'", "other", "none", UUID("12345678-1234-1234-1234-123456789012"), native="UNIQUEIDENTIFIER") == "OK"
    assert compare("mssql", "0xAB", "other", "none", b"\xab\0\0", native="BINARY(8)") == "OK" and compare("mysql", "0xDEADBEEF", "other", "none", b"\xde\xad", native="VARBINARY(4)") == WRONG
    assert pg_array_elements("'{a,\"b,c\",NULL}'", "text") == ["'a'", "'b,c'", "NULL"] and pg_array_elements("ARRAY[1, NULL]::int[]", "int") == ["1", "NULL"]
    assert pg_array_elements("'{{1,2},{3}}'", "int") is None and pg_array_elements("'{}'", "int") == []
    arr = lambda lit, got, nat="INTEGER[]": compare("postgres", lit, "other", "none", got, native=nat)
    vec = lambda lit, got, csv, nat="INT2VECTOR": compare("postgres", lit, "other", "none", got, csv, nat)
    assert vec("'1 -2 3'", [1, -2, 3], False) == vec("'1 -2 3'", "[1,-2,3]", True) == vec("''", "[]", True) == vec("'0 4294967295'", "[0,4294967295]", True, "OIDVECTOR") == "OK"
    assert vec("'1 2'", [1, 3], False) == vec("'1 2'", "[2,1]", True) == vec("'1 2'", "[1]", True) == vec("''", "[0]", True) == WRONG
    assert compare("postgres", "'12345678-1234-1234-1234-123456789012'", "other", "none", bytes.fromhex("12345678123412341234123456789012"), native="UUID") == "OK"
    assert compare("postgres", "'12345678-1234-1234-1234-123456789012'", "other", "none", bytes.fromhex("78563412123412341234123456789012"), native="UUID") == WRONG
    assert arr("'{1,NULL,3}'", [1, None, 3]) == "OK" and arr("'{1,NULL,3}'", [1, 0, 3]) == WRONG and arr("'{1,NULL,3}'", [1, None]) == WRONG
    assert arr("'{1,2}'", [1, None]) == NULLED and arr("'{1}'", None) == NULLED and arr("'{}'", []) == "OK"
    assert arr("'{a,b}'", [b"a", b"b"], "TEXT[]") == "OK" and arr("'{2020-01-01}'", ["2020-01-01"], "DATE[]") == "OK"
    assert arr("'{1.5,NaN,-Infinity}'", [1.5, "nan", "-inf"], "REAL[]") == "OK" and arr("'{1.5,NaN}'", [1.5, 0.0], "REAL[]") == WRONG
    assert compare("oracle", "-0.000000000000000000000000000000000000001", "decimal", "float4", -1.0000002153053333e-39) == "OK", "a float4 subnormal rounds at its own step"
    assert compare("mysql", "12345.6789", "decimal", "none", "31323334352e36373839") == WRONG, "text read as a number with a 36-million exponent"
    assert compare("mysql", "12345.6789", "decimal", "binary", "31323334352e36373839", csv=True, native="DECIMAL(18,4)") == "OK", "a binary override writes the hex of the value text to CSV"
    assert compare("mysql", "'\u00fc\u00f1a'", "text", "binary", "c3bcc3b161", csv=True, native="VARCHAR(20)") == "OK" and compare("mysql", "'a'", "text", "binary", "62", csv=True, native="VARCHAR(20)") == WRONG
    assert compare("mysql", "'a'", "text", "binary", "zz", csv=True, native="VARCHAR(20)") == WRONG and compare("mysql", "0xAB", "other", "binary", "ab", csv=True, native="VARBINARY(4)") == "OK"
    assert compare("mysql", "1e2000000", "decimal", "none", "2e2000000") == WRONG and compare("mysql", "1e2000000", "decimal", "none", "1e2000000") == "OK"
    assert compare("mysql", "1.5", "float", "float8", "NaN") == WRONG and compare("mysql", "1.5", "float", "float8", "Infinity") == WRONG
    assert tolerance("int", "float4", Decimal(2 ** 24)) == Decimal(2) and tolerance("int", "int8", Decimal(5)) == 0
    syn = {"native_type": "INT", "delivery": "Int32", "cdc": "exact", "sample": ["1"], "edges": ["2", {"v": "3", "x": "refuse:RIVET_X@extract"}, {"v": "4", te.TARGETS[0]: "BOOL_COLLAPSE!form:true"}]}
    grp = row_cols("mysql", 0, syn)
    assert grp.lits == ("1", "2", "4") and grp.edges[2].defect == "BOOL_COLLAPSE", grp
    grp = row_cols("mysql", 1, {**syn, "refuses": "refuse:RIVET_Y@extract"})
    assert grp.lits == ("1", "2", "3", "4") and grp.refuses.code == "RIVET_Y", "a refused row keeps every edge in its one column"
    assert grp.cdc == te.EXACT_V and row_cols("mysql", 2, {**syn, "cdc": "refuse:RIVET_Z"}).cdc.code == "RIVET_Z"
    for bad_row in ({k: v for k, v in syn.items() if k != "cdc"}, {**syn, "edges": [{"v": "2", "cdc": "refuse:RIVET_Z"}]}):
        try:
            row_cols("mysql", 3, bad_row)
            raise SystemExit(f"row {bad_row} became a column")
        except ValueError:
            pass
    assert te.parse_verdict("TRUNC!form:1.5").defect == "TRUNC" and te.parse_verdict("refuse:C", te.LOAD).stage == te.LOAD
    for bad_verdict in ("", "exactly", "refuse:", "refuse:c@extract", "refuse:C@plan", "X1!exact"):
        try:
            te.parse_verdict(bad_verdict)
            raise SystemExit(f"verdict {bad_verdict!r} parsed")
        except ValueError:
            pass
    ok, no_check = _proc(0), _proc(0)
    assert grade_stop("c", ok, no_check) is None
    assert grade_stop("c", _proc(101, "thread panicked"), no_check).klass == CRASH
    assert grade_stop("c", _proc(1, "error: boom"), no_check).klass == UNCODED
    assert grade_stop("c", _proc(6, "[RIVET_INTERNAL_TYPE_BUILDER] no builder"), no_check).klass == UNCODED
    assert grade_stop("c", _proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] x"), no_check).klass == SPLIT, "without the column the refusal is not read"
    refusal = "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] column `c03` holds 1.123456789012345678"
    report = lambda fid, *warnings: core.Proc(["rivet"], 0, json.dumps({"columns": [{"column": "C03", "fidelity": fid, "warnings": list(warnings)}]}), "", gated=False)
    for fid in ("exact", "lossy", "logical_string"):
        assert grade_stop("c", _proc(5, refusal), report(fid), "c03").klass == "", f"a value refusal of a column check calls {fid} is the run's decision, no split"
    assert grade_stop("c", _proc(5, refusal), no_check, "c03").verdict == REFUSED
    assert grade_stop("c", _proc(5, "[RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE] column `c03` holds NULL"), no_check, "c03").klass == "", "every code of the registry's value section is a value refusal"
    assert grade_stop("c", _proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] column `c04` holds 1.5"), no_check, "c03").klass == SPLIT, "another column's refusal is no match for this column"
    assert grade_stop("c", _proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] column `c030` holds 1.5"), no_check, "c03").klass == SPLIT, "a column whose name only starts with this one is another column"
    assert grade_stop("c", _proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] column `C03` holds 1.5"), no_check, "c03").klass == "", "the column is matched in any case"
    assert grade_stop("c", _proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] column `ac03` holds 1.5"), no_check, "c03").klass == SPLIT, "a column whose name only ends with this one is another column"
    assert all(c.table.startswith(TABLE) for e in engines.SQL_SOURCES for c in columns(e)), "every seed column names a seed table"
    held = [c for c in columns("oracle") if c.native in ONE_PER_TABLE]
    assert len(held) == len(ONE_PER_TABLE) and len({c.table for c in held}) == len(held), "every LONG-family column of a table is alone in it (ORA-01754)"
    dec = Col("c03", "DECIMAL(18,2)", "Float64", "float", ("1",))
    assert grade_run("mysql", "x", _proc(5, refusal), report("exact"), "exact", Path("."), "csv", dec, 1, "float8", ["1"]).klass == "", "the batch grade passes the column it grades"
    assert grade_mongo("m", _proc(5, refusal), report("exact"), Path("."), "parquet", "c03", "float8", 1).klass == "", "the Mongo grade passes the column it grades"
    for decided in ("RIVET_SOURCE_CDC_UNDECODABLE", "RIVET_SOURCE_CDC_PREREQUISITE", "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", "RIVET_TYPE_UNSAFE_MAPPING"):
        assert grade_stop("c", _proc(5, f"[{decided}] column `c03` x"), report("lossy", f"refused at run ({decided})"), "c03").klass == SPLIT, f"{decided} is decided by config, catalog or server, never a value: check owes it"
    assert value_codes() == frozenset({"RIVET_SOURCE_VALUE_UNREPRESENTABLE", "RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"}), value_codes()
    real_doc = globals()["ERRORS_DOC"]
    for body in ("# Errors\n", "## Decided by a value\n\nno codes\n"):
        globals()["ERRORS_DOC"] = Path(tempfile.mkdtemp()) / "errors.md"
        ERRORS_DOC.write_text(body)
        value_codes.cache_clear()
        try:
            value_codes()
            raise SystemExit(f"a doc {body!r} gave value codes")
        except RuntimeError:
            pass
    globals()["ERRORS_DOC"] = real_doc
    value_codes.cache_clear()
    assert grade_stop("c", _proc(5, "[RIVET_SOURCE_CONNECT_FAILED] listener refused"), _proc(0)).klass == NOT_GRADED, "a stand that would not connect is not a graded refusal"
    assert grade_stop("c", _proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] x"), _proc(5, "[RIVET_SOURCE_CONNECT_FAILED] x")).klass == NOT_GRADED
    probe = _proc(0, "WARN rivet::preflight] type report for 'nsn' failed: oracle: listener at host \"127.0.0.1\" port 1521 refused connection.")
    assert stand_refused(probe) and not stand_refused(_proc(0, "WARN type report for 'nsn' failed: column X has no mapping"))
    assert grade_stop("c", _proc(1, "[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH] x"), probe).klass == NOT_GRADED, "a check whose type probe never ran is no evidence of a split"
    assert grade_stop("c", _proc(2, "[RIVET_CONFIG_COLUMN_OVERRIDE_CASE] x"), _proc(2)).klass == UNGRADED, "a refusal of the harness's own config is not a graded refusal"
    assert grade_stop("c", _proc(2, "[RIVET_STATE_RUN_IN_PROGRESS] x"), _proc(0)).klass == UNGRADED, "a lease refusal between two cells is not a graded refusal"
    assert grade_stop("c", _proc(5, f"[{MISSING_SEED}] x"), _proc(5, f"[{MISSING_SEED}] x")).klass == UNGRADED, "a stand that lost the seed table is no refusal that check and run agree on"
    seen: dict = {}
    real_run = core.run
    core.run = lambda argv, **kw: seen.update(kw["env"]) or _proc(0)
    try:
        rivet(["check"], {"RIVET_NSN_URL": "u"}, Path("."))
    finally:
        core.run = real_run
    assert seen == {**CELL_STATE, "RIVET_NSN_URL": "u"}, "a cell runs on the state beside its config, never on the gate's shared state"
    sent: list[str] = []
    real_mysql, real_psql = cdc._mysql, cdc._psql
    cdc._mysql = lambda url, text: sent.append(text) or _proc(0)
    cdc._psql = lambda url, **kw: sent.append(kw["sql"]) or _proc(0)
    try:
        for stmt in ("INSERT INTO t VALUES ('0000-00-00')", "UPDATE t SET c = '2026-00-00 00:00:00'", "ALTER TABLE t MODIFY n BIGINT", "INSERT INTO t VALUES (1)"):
            sql("mysql", "u", stmt)
        sql("postgres", "u", "ALTER TABLE t ADD n INT")
    finally:
        cdc._mysql, cdc._psql = real_mysql, real_psql
    assert [s.startswith(MYSQL_LAX) for s in sent] == [True, True, True, False, False], "a zero-date or ALTER statement on MySQL runs under an empty sql_mode, any other as it is"
    zoned: list[str] = []
    real_sql = engines.sql
    engines.sql = lambda engine, url, text: zoned.append(text) or _proc(0)
    try:
        sql("oracle", "u", "INSERT INTO t VALUES (1)")
        sql("postgres", "u", "SELECT 1")
    finally:
        engines.sql = real_sql
    assert zoned == [ORACLE_ZONE + "INSERT INTO t VALUES (1)", "SELECT 1"], "an Oracle seed runs in the fixed session zone, not the host zone the known-red keys depend on"
    assert "C00" in config("oracle", "U", "incremental", "parquet", "c00", "int8", "o") and "cursor_column: ID" in config("oracle", "U", "incremental", "parquet", "c00", "none", "o")
    refused = grade_stop("c", _proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] x"), _proc(2))
    assert refused.klass == "" and refused.verdict == REFUSED and refused.code == "RIVET_SOURCE_VALUE_UNREPRESENTABLE"
    mongo_ran = _mongo_grader_self_test()
    cols = [Col("c00", "INT", "Int32", "int", ("1", "2")), Col("c01", "TEXT", "Utf8", "text", ("'a'",)), Col("c02", "BIGINT", "Int64", "int", ("3",))]
    smoke, full = grid("mysql", cols, "smoke"), grid("mysql", cols, "full")
    pair = lambda units: {(c.name, t) for c, t, _, _ in units}
    assert pair(smoke) == pair(full) == {(c.name, t) for c in cols for t in ax["targets"]}, "every source column x override pair is in both tiers"
    modes = lambda units, name: {(m, f) for c, t, m, fs in units if c.name == name and t == "float4" for f in fs}
    assert modes(full, "c02") == {(m, f) for m in ax["modes"] if m in MODE_SHAPES for f in ax["formats"]}, "the full tier crosses every mode and format"
    assert ("incremental", "parquet") in modes(smoke, "c00") and ("chunked", "csv") not in modes(smoke, "c00"), "smoke crosses the modes for one column per family"
    assert modes(smoke, "c02") == {("full", "parquet")}, "every other column is one cell per override"
    a = [Result("e/INT->float4/full/parquet", DELIVERED, NULLED)]
    b = a + [Result("e/INT->float8/full/parquet", DELIVERED, NULLED)]
    assert failure_message("mysql", NULLED, a) != failure_message("mysql", NULLED, b), "a new pair changes the known-red message"
    wider = a + [Result("e/INT->float4/chunked/csv", DELIVERED, NULLED)]
    assert failure_message("mysql", NULLED, a) == failure_message("mysql", NULLED, wider), "the same pairs in more modes keep the message"
    led = Ledger(colour=False)
    led._buf = []
    record(led, "mysql", [Result("mysql/INT->none/full/parquet", DELIVERED)], "smoke")
    record(led, "mysql", b, "smoke")
    assert [c.status.name for c in led.cells] == ["PASS", "FAIL"], [c.status for c in led.cells]
    only_in_mode = [Result("mysql/INT->float4/chunked/csv", DELIVERED, NULLED)]
    tiers = Ledger(colour=False)
    tiers._buf = []
    record(tiers, "mysql", only_in_mode, "smoke")
    record(tiers, "mysql", only_in_mode, "full")
    keys = [ln.strip().removeprefix("✗ ") for ln in tiers._buf if "✗" in ln]
    assert len(keys) == 2 and keys[0] != keys[1], "the same failing results graded at two tiers are two ledger keys"
    assert keys[0].startswith("no_silent_null[mysql] smoke: ") and keys[1].startswith("no_silent_null[mysql] full: "), keys
    record(led, "mysql", [Result("mysql/INT->none/full/parquet", DELIVERED), Result("mysql/INT->int8/full/parquet", REFUSED, NOT_GRADED)], "smoke")
    assert [c.status.name for c in led.cells][2:] == ["SKIP", "PASS"], "a not-graded cell is a skip row beside the pass, never a silent pass"
    n0 = len(led.cells)
    record(led, "mysql", [Result("mysql/INT->int8/full/parquet", REFUSED, NOT_GRADED), Result("mysql/INT->int4/full/parquet", REFUSED, NOT_GRADED)], "smoke")
    record(led, "mysql", [], "smoke")
    assert [c.status.name for c in led.cells][n0:] == ["SKIP", "SKIP"], "an axis where no cell was graded, or none returned, never records a PASS"
    assert exit_code([Result("c", DELIVERED)]) == 0 and exit_code([Result("c", DELIVERED), Result("d", REFUSED, NOT_GRADED)]) == 0
    assert exit_code([Result("c", DELIVERED, NULLED)]) == 1 and exit_code([Result("c", REFUSED, NOT_GRADED)]) == 2 and exit_code([]) == 2, "red exits 1, nothing graded exits 2"
    mixed = [Result("m/INT UNSIGNED->none/full/parquet", DELIVERED), Result("m/INT->float4/full/parquet", DELIVERED, NULLED, "20 fields"), Result("m/X->none/full/parquet", REFUSED, NOT_GRADED, "stand")]
    lines = [verdict_line(r) for r in mixed]
    assert [ln.split(" ")[2] for ln in lines] == ["PASS", "RED", "NOT_GRADED"] and all(len(ln.split(" ", 3)) == 4 for ln in lines), lines
    assert summary_line(mixed) == "no_silent_null summary PASS=1 RED=1 NOT_GRADED=1"
    assert "m/INT_UNSIGNED->none" in lines[0], "a cell key has no space"
    assert set(rivet_types()) == set(RIVET_TYPE_FAMILY)
    saved = dict(RIVET_TYPE_FAMILY)
    del RIVET_TYPE_FAMILY["interval"]
    try:
        rivet_types()
        raise SystemExit("a RivetType variant without a sample family built the grid")
    except AssertionError:
        pass
    finally:
        RIVET_TYPE_FAMILY.update(saved)
    liar = lambda out, fmt: ({"id": "INTEGER", "c00": "INTEGER"}, {1: {"id": 1, "c00": 7}}, 1)

    def crasher(out, fmt):
        raise RuntimeError("reader crashed")

    for bad in (liar, crasher):
        assert reader_trusted(bad), f"{bad.__name__ if hasattr(bad, '__name__') else bad} reader graded the canaries as trusted"
        global READER
        saved_reader, READER = READER, bad
        try:
            rs, _ = _run_engine("mysql", "smoke", Path(tempfile.gettempdir()), "mysql://none", lambda s: None)
        finally:
            READER = saved_reader
        assert [r.klass for r in rs] == [NOT_GRADED], "an untrusted reader turns the whole engine into NOT_GRADED, never PASS"
    with tempfile.TemporaryDirectory() as t:
        (Path(t) / "p.csv").write_text("id,c00\n1,\n")
        (Path(t) / "manifest.json").write_text('{"status": "success", "parts": ["p.csv"]}')
        col1 = Col("c00", "INT", "Int32", "int", ("7",))
        assert grade_run("mysql", "x", _proc(0), _proc(0), "exact", Path(t), "csv", col1, 1, "none", ["7"], reader=crasher).klass == NOT_GRADED
        assert grade_run("mysql", "x", _proc(0), _proc(0), "exact", Path(t), "csv", col1, 1, "none", ["7"], reader=liar).klass == "", "a liar reader is caught by the canary, not by one cell"
        pair = Col("c", "rivet_pair", "server_text", "other", ("ROW(1,'a')",))
        for held, klass in (("(1,a)", ""), ("(1,zz)", WRONG)):
            got = grade_run("postgres", "x", _proc(0), _proc(0), "logical_string", Path(t), "csv", pair, 1, "none", list(pair.lits), reader=lambda out, fmt, held=held: ({"id": "INTEGER", "c": "VARCHAR"}, {1: {"id": 1, "c": held}}, 1), expect=["(1,a)"])
            assert got.klass == klass, f"fidelity logical_string excuses no change of the source's own text: {got}"
    ran = _reader_self_test()
    print(f"self-test ok: {len(ax['targets'])} override targets, {len(ax['modes'])} modes, grader classes fire on their harm; second reader {'ran' if ran else 'NOT RUN (no pyarrow or duckdb)'}; mongo grader {'ran' if mongo_ran else 'NOT RUN (no pymongo)'}")


def _mongo_grader_self_test() -> bool:
    """Grade dropped and changed fields of the Mongo grid through BSON relaxed JSON; False when pymongo is not installed."""
    try:
        from bson import json_util
    except ImportError:
        return False
    from . import type_matrix as tm

    docs, want = tm.mongo_grid()
    wired = lambda d: json_util.dumps(d, json_options=json_util.RELAXED_JSON_OPTIONS)
    first = next(k for k in want if "double" in {c.native for c, _, _ in want[k].values()})
    name, (col, _, _) = next((x, y) for x, y in want[first].items() if y[0].native == "double")
    assert tm.mongo_grid_verdict(wired({"n": len(docs)}), len(docs)) == [], "the sparse document owes nothing"
    lost = {k: v for k, v in docs[first - 1].items() if k != name}
    assert (NULLED, True) in {(c, d.startswith("double[")) for c, d in tm.mongo_grid_verdict(wired(lost), first)}, "a field the delivered document dropped"
    changed = tm.mongo_grid_verdict(wired({**lost, name: "changed"}), first)
    assert (WRONG, True) in {(c, d.startswith("double[")) for c, d in changed}, "a field delivered as another value"
    return True


def _reader_self_test() -> bool:
    """Write real Parquet and CSV parts and grade them through the DuckDB reader; False when it is not installed."""
    try:
        import duckdb  # noqa: F401
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        return False
    assert _same_instant("mssql", "TIME", "00:00:00.0000001", Decimal("0.0000001")) == "OK" and _same_instant("mssql", "TIME", "00:00:00.0000001", Decimal("0")) == WRONG, "a 100ns tick is graded in seconds-of-day, never dropped to the microsecond"
    assert nanosecond_read_keeps_every_digit(), "a nanosecond column is read as the text DuckDB holds, never a microsecond datetime"
    assert csv_read_keeps_apostrophes(), "a CSV cell with apostrophes is read as written, never re-quoted by DuckDB dialect sniffing"
    col = Col("c00", "INT", "Int32", "int", ("1", "16777217", "-5"))
    with tempfile.TemporaryDirectory() as t:
        root = Path(t)

        def parts(name: str, values: list, typ) -> Path:
            d = root / name
            d.mkdir()
            pq.write_table(pa.table({"id": pa.array([1, 2, 3, 4]), "c00": pa.array(values, typ)}), d / "p.parquet")
            (d / "manifest.json").write_text('{"status": "success", "parts": ["p.parquet"]}')
            return d

        def grade(d: Path, target: str, fmt: str = "parquet") -> Result:
            return grade_run("mysql", "x", _proc(0), _proc(0), "exact", d, fmt, col, 4, target, list(col.lits))

        good = parts("good", [1.0, 16777216.0, -5.0, None], pa.float32())
        assert grade(good, "float4").klass == "", grade(good, "float4")
        nulled = parts("nulled", [None, None, None, None], pa.float32())
        assert grade(nulled, "float4").klass == NULLED, "every row NULL for non-NULL input exits 0 on main for int->float4"
        changed = parts("changed", [1.0, 16777216.0, 5.0, None], pa.float32())
        assert grade(changed, "float4").klass == WRONG
        ignored = parts("ignored", [1, 16777217, -5, None], pa.int32())
        assert grade(ignored, "float4").klass == IGNORED and grade(ignored, "none").klass == ""
        short = root / "short"
        short.mkdir()
        pq.write_table(pa.table({"id": pa.array([1]), "c00": pa.array([1], pa.int32())}), short / "p.parquet")
        (short / "manifest.json").write_text('{"status": "success", "parts": ["p.parquet"]}')
        assert grade(short, "none").klass == EMPTY
        csvd = root / "csv"
        csvd.mkdir()
        (csvd / "p.csv").write_text("id,c00\n1,1\n2,\n3,-5\n4,\n")
        (csvd / "manifest.json").write_text('{"status": "success", "parts": ["p.csv"]}')
        assert grade(csvd, "none", "csv").klass == NULLED
        for name, native, lits, body, want in (
            ("csv-empty-bytes", "VARBINARY(4)", ("0x", "0xAB"), 'id,c00\n1,""\n2,ab\n3,\n4,\n', ""),
            ("csv-null-for-empty-bytes", "VARBINARY(4)", ("0x", "0xAB"), "id,c00\n1,\n2,ab\n3,\n4,\n", NULLED),
            ("csv-null-for-empty-text", "VARCHAR(4)", ("''", "'a'"), "id,c00\n1,\n2,a\n3,\n4,\n", NULLED),
            ("csv-padded-char", "CHAR(8)", ("' '", "'a'"), 'id,c00\n1,""\n2,a\n3,\n4,\n', ""),
        ):
            d = root / name
            d.mkdir()
            (d / "p.csv").write_text(body)
            (d / "manifest.json").write_text('{"status": "success", "parts": ["p.csv"]}')
            cc = Col("c00", native, "Binary" if "BINARY" in native else "Utf8", "other" if "BINARY" in native else "text", lits)
            r = grade_run("mysql", name, _proc(0), _proc(0), "exact", d, "csv", cc, 4, "none", list(lits))
            assert r.klass == want, f"{name}: a CSV cell is NULL when bare and empty when quoted: {r}"
        stray = parts("stray", [1.0, 16777216.0, -5.0, None], pa.float32())
        pq.write_table(pa.table({"id": pa.array([9]), "c00": pa.array([1.0], pa.float32())}), stray / "extra.parquet")
        assert grade(stray, "float4").klass == PARTS, "a part on disk no manifest declares"
        gone = parts("gone", [1.0, 16777216.0, -5.0, None], pa.float32())
        (gone / "manifest.json").write_text('{"status": "success", "parts": ["p.parquet", "lost.parquet"]}')
        assert grade(gone, "float4").klass == PARTS, "a part the manifest declares and the disk lacks"
        wide = root / "wide"
        wide.mkdir()
        pq.write_table(pa.table({"id": pa.array([1, 2, 3, 4]), "c00": pa.array([1.0, 16777216.0, -5.0, None], pa.float32()), "extra": pa.array([0] * 4)}), wide / "p.parquet")
        (wide / "manifest.json").write_text('{"status": "success", "parts": ["p.parquet"]}')
        assert grade_run("mysql", "x", _proc(0), _proc(0), "exact", wide, "parquet", col, 4, "float4", list(col.lits), frozenset({"id", "c00"})).klass == COLUMNS
        assert reader_trusted(read_parts) == "", "the real reader tells the canaries apart"
        mg = root / "mongo-wide"
        mg.mkdir()
        pq.write_table(pa.table({"_id": pa.array(["a"]), "document": pa.array(["{}"]), "extra": pa.array([0])}), mg / "p.parquet")
        (mg / "manifest.json").write_text('{"status": "success", "parts": ["p.parquet"]}')
        assert grade_mongo("m", _proc(0), _proc(0), mg, "parquet", "document", "none", 1).klass == COLUMNS, "a Mongo run with an extra column"
        mp = root / "mongo-stray"
        mp.mkdir()
        pq.write_table(pa.table({"_id": pa.array(["a"]), "document": pa.array(["{}"])}), mp / "p.parquet")
        pq.write_table(pa.table({"_id": pa.array(["b"]), "document": pa.array(["{}"])}), mp / "extra.parquet")
        (mp / "manifest.json").write_text('{"status": "success", "parts": ["p.parquet"]}')
        assert grade_mongo("m", _proc(0), _proc(0), mp, "parquet", "document", "none", 1).klass == PARTS, "a Mongo part no manifest declares"
        assert grade_mongo("m", _proc(0), _proc(0), mp, "parquet", "document", "none", 1, reader=lambda o, f: 1 / 0).klass == NOT_GRADED
    return True


def main() -> int:
    """Developer entry: run one engine's grid against the stand and print the failure classes."""
    import argparse

    ap = argparse.ArgumentParser(prog="no_silent_null")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--engine", default="mysql", help="one engine or `all`")
    ap.add_argument("--tier", choices=("smoke", "full"), default="smoke")
    ap.add_argument("--work", default=str(Path(tempfile.gettempdir()) / "no_silent_null"))
    ap.add_argument("--out", default="")
    ns = ap.parse_args()
    if ns.self_test:
        self_test()
        return 0
    print(binary_line(), flush=True)
    t0 = time.time()
    names = [e for e in axes()["engines"] if e in STAND] if ns.engine == "all" else [ns.engine]
    results: list[Result] = []
    for name in names:
        try:
            rs, _ = run_engine(name, ns.tier, Path(ns.work) / name, lambda s: print(s, flush=True))
        except RuntimeError as e:
            rs = [Result(f"{name}/*", REFUSED, NOT_GRADED, f"the stand could not seed: {e}"[:300])]
        results += rs
        groups = summary(name, rs)
        for k, g in groups.items():
            print(f"{name:9} {k or 'ok':18} {len(g)}")
        print("\n".join(known_red_lines(name, rs, tier=ns.tier)))
        for k in FAIL_CLASSES:
            for r in sorted(groups[k], key=lambda r: r.cell)[:12]:
                print(f"  {k}: {r.cell}: {r.detail}")
    lines = [verdict_line(r) for r in sorted(results, key=lambda r: r.cell)] + [summary_line(results)]
    print("\n".join(lines))
    if ns.out:
        Path(ns.out).write_text("\n".join(json.dumps(r.__dict__) for r in results))
    print(f"{len(results)} cells in {time.time() - t0:.0f}s")
    return exit_code(results)


if __name__ == "__main__":
    raise SystemExit(main())
