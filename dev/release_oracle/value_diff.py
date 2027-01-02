"""Source vs warehouse, value by value, through one DuckDB session.

The expected value is the SOURCE row, never a golden rivet wrote: a golden blessed
from rivet's output grades change, not correctness (it froze 16 raw UUID bytes as
"expected" for months). DuckDB reads both sides — the source through its own
scanner, BigQuery through the community extension — and each cell is reduced to a
canonical form that two correct renderings of one value share.
"""

from __future__ import annotations

import abc
import contextlib
import datetime as dt
import decimal
import json
import re
import sys
import uuid
from pathlib import Path
from typing import ClassVar
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.per_engine import PerEngine

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)


def canon(v: object) -> object:
    """One canonical form per value, so a correct round trip compares equal across readers."""
    if v is None:
        return None
    if isinstance(v, bool):
        return ("num", str(int(v)))
    if isinstance(v, uuid.UUID):
        return v.hex
    if isinstance(v, (bytes, bytearray, memoryview)):
        return bytes(v).hex()
    if isinstance(v, dt.datetime):
        aware = v if v.tzinfo else v.replace(tzinfo=dt.timezone.utc)
        return ("ts", _secs(decimal.Decimal((aware - _EPOCH) // dt.timedelta(microseconds=1)).scaleb(-6)))
    if isinstance(v, dt.date):
        return ("date", v.isoformat())
    if isinstance(v, dt.time):
        return ("dur", 0, 0, _secs(decimal.Decimal(v.hour * 3600 + v.minute * 60 + v.second) + decimal.Decimal(v.microsecond).scaleb(-6)))
    if isinstance(v, dt.timedelta):
        return ("dur", 0, 0, _secs(decimal.Decimal(v // dt.timedelta(microseconds=1)).scaleb(-6)))
    if isinstance(v, decimal.Decimal):
        return ("num", format(v.normalize(decimal.Context(prec=max(len(v.as_tuple().digits), 1))), "f"))
    if isinstance(v, int):
        return ("num", str(v))
    if isinstance(v, float):
        return ("num", repr(v))
    if isinstance(v, (dict, JsonObject)):
        # Keys sorted (jsonb and warehouse JSON reorder them); a duplicate key keeps every value, in document order.
        return ["obj", *sorted(([str(k), canon(x)] for k, x in (v.items() if isinstance(v, dict) else v)), key=lambda p: p[0])]
    if isinstance(v, (list, tuple)):
        # rivet lands an array as ARRAY<STRUCT<item T>> (docs/type-mapping.md): same values, one wrapper deeper.
        return [canon(x["item"]) if isinstance(x, dict) and set(x) == {"item"} else canon(x) for x in v]
    if isinstance(v, str):
        bc = _bc_text(v)
        if bc is not None:
            return ("bc", bc)
        stamp = _timestamp_text(v)
        if stamp is not None:
            return ("ts", stamp)
        clock = re.fullmatch(r"(-?)(\d{1,3}):(\d{2}):(\d{2})(?:\.(\d+))?", v)
        if clock:
            sign, h, m, sec, frac = clock.groups()
            total = decimal.Decimal((int(h) * 60 + int(m)) * 60 + int(sec)) + decimal.Decimal("0." + (frac or "0"))
            return ("dur", 0, 0, _secs(-total if sign else total))
        try:
            interval = _interval(v)
        except decimal.InvalidOperation:
            interval = None
        if interval is not None:
            return ("dur", *interval)
        s = v.strip()
        if s[:1] in "{[":
            try:
                return canon(json_value(s))
            except ValueError:
                pass
        return v
    return str(v)


class JsonObject(list):
    """A JSON object as its (key, value) pairs in document order: a duplicate key is kept, never collapsed."""


def json_value(text: str) -> object:
    """JSON text parsed exactly: numbers as Decimal (never float), objects as `JsonObject` pairs (duplicate keys survive)."""
    return json.loads(text, parse_float=decimal.Decimal, object_pairs_hook=JsonObject)


def _secs(d: decimal.Decimal) -> str:
    """Seconds as an exact decimal string — every fractional digit the value carries, none invented."""
    return format(d.normalize(), "f") if d else "0"


def _bc_text(s: str) -> str | None:
    """A BC date/timestamp text — Oracle's signed `-0001-06-15 …` or DuckDB's `0001-06-15 (BC) …` — as one form; `None` otherwise."""
    m = re.fullmatch(r"-(\d{4}-\d{2}-\d{2})(.*)|(\d{4}-\d{2}-\d{2}) \(BC\)(.*)", s.strip())
    if not m:
        return None
    day, rest = (m.group(1), m.group(2)) if m.group(1) else (m.group(3), m.group(4))
    rest = re.sub(r"\.0+$", "", rest.strip().lstrip("T")) or "00:00:00"
    return f"{day} {rest}"


def _timestamp_text(s: str) -> str | None:
    """Epoch seconds (exact, every fractional digit kept) of an ISO timestamp text, naive read as UTC; `None` when `s` is not one."""
    m = re.fullmatch(
        r"(\d{4}-\d{2}-\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?\s*(Z|[+-]\d{2}(?::?\d{2})?)?", s.strip()
    )
    if not m:
        return None
    day, h, mi, sec, frac, zone = m.groups()
    try:
        base = dt.datetime.fromisoformat(f"{day}T{h}:{mi}:{sec}").replace(tzinfo=dt.timezone.utc)
    except ValueError:
        return None
    offset = 0
    if zone and zone != "Z":
        zh, zm = zone[1:3], (zone[3:].lstrip(":") or "0")
        offset = (int(zh) * 3600 + int(zm) * 60) * (1 if zone[0] == "+" else -1)
    whole = (base - _EPOCH) // dt.timedelta(seconds=1) - offset
    return _secs(decimal.Decimal(whole) + decimal.Decimal("0." + (frac or "0")))


def _interval(s: str) -> tuple[int, int, str] | None:
    """(months, days, exact seconds) of an ISO-8601 duration (`P1Y2M3D`) or DuckDB interval text (`1 year 2 months 3 days`)."""
    iso = re.fullmatch(
        r"P(?:(-?\d+)Y)?(?:(-?\d+)M)?(?:(-?\d+)D)?(?:T(?:(-?\d+)H)?(?:(-?\d+)M)?(?:(-?[\d.]+)S)?)?", s
    )
    if iso and s != "P":
        y, mo, d, h, mi, sec = (g or "0" for g in iso.groups())
        secs = decimal.Decimal(int(h) * 3600 + int(mi) * 60) + decimal.Decimal(sec)
        return (int(y) * 12 + int(mo), int(d), _secs(secs))
    parts = re.fullmatch(
        r"(?:(-?\d+) years? ?)?(?:(-?\d+) mons?(?:ths?)? ?)?(?:(-?\d+) days? ?)?(?:(-?\d+):(\d+):([\d.]+))?", s.strip()
    )
    if parts and any(parts.groups()):
        y, mo, d, h, mi, sec = (g or "0" for g in parts.groups())
        hours = int(h)
        secs = decimal.Decimal(abs(hours) * 3600 + int(mi) * 60) + decimal.Decimal(sec)
        return (int(y) * 12 + int(mo), int(d), _secs(-secs if h.startswith("-") else secs))
    return None


NUMERIC_SPECIALS = ("NaN", "Infinity", "-Infinity")
_ARRAY_TOKEN = re.compile(r"[{},]|[^{},]+")


def numeric_value(v: object) -> object:
    """A PostgreSQL numeric (scalar or array) as a Decimal, a special spelled `NaN` / `Infinity` / `-Infinity`, or a list of them; the server's text, a Decimal, a float, an int and a one-key `item` list all land on one form."""
    if v is None:
        return None
    if isinstance(v, (list, tuple)):
        return [numeric_value(x["item"] if isinstance(x, dict) and set(x) == {"item"} else x) for x in v]
    if isinstance(v, bool):
        return v
    if isinstance(v, int):
        return decimal.Decimal(v)
    if isinstance(v, (float, decimal.Decimal)):
        if v != v:
            return "NaN"
        if v in (float("inf"), float("-inf")):
            return "Infinity" if v > 0 else "-Infinity"
        return v if isinstance(v, decimal.Decimal) else decimal.Decimal(repr(v))
    if not isinstance(v, str):
        return v
    s = v.strip()
    if s.startswith("{"):
        return _pg_array_text(s)
    if s in NUMERIC_SPECIALS:
        return s
    try:
        d = decimal.Decimal(s)
    except decimal.InvalidOperation:
        return v
    return d if d.is_finite() else v


def _pg_array_text(s: str) -> object:
    """A PostgreSQL array literal of numerics (`{1.5,NaN,{NULL}}`) as nested lists of `numeric_value`; the text itself when it is not one."""
    stack: list[list] = []
    root: list | None = None
    for tok in _ARRAY_TOKEN.findall(s):
        if tok == "{":
            stack.append([])
        elif tok == "}":
            if not stack:
                return s
            done = stack.pop()
            if stack:
                stack[-1].append(done)
            else:
                root = done
        elif tok != ",":
            if not stack:
                return s
            stack[-1].append(None if tok.strip() == "NULL" else numeric_value(tok))
    return s if stack or root is None else root


def diff_rows(
    source: list[dict],
    dest: list[dict],
    key: str = "id",
    padded: frozenset = frozenset(),
    bits: frozenset = frozenset(),
    numerics: frozenset = frozenset(),
    nanos: frozenset = frozenset(),
) -> list[str]:
    """Every column whose values differ between source and destination, keyed by `key`, with one example each; `padded` names CHAR(n) columns (trailing blanks insignificant), `bits` names BIT(n) columns (bytes read as an unsigned integer), `numerics` names PostgreSQL numeric columns (both sides compared as exact decimals or the spelled specials), `nanos` names columns the destination holds as INT64 nanoseconds since the epoch."""
    src = {canon(r[key]): r for r in source}
    dst = {canon(r[key]): r for r in dest}
    out: list[str] = []
    missing = sorted(map(str, set(src) - set(dst)))
    extra = sorted(map(str, set(dst) - set(src)))
    if missing:
        out.append(f"rows missing from the warehouse: {missing[:5]}")
    if extra:
        out.append(f"rows only in the warehouse: {extra[:5]}")
    columns = sorted(set().union(*(r.keys() for r in source)) if source else set())
    for col in columns:
        for k in sorted(set(src) & set(dst), key=str):
            if col not in dst[k]:
                out.append(f"column `{col}` is not in the warehouse table")
                break
            a, b = src[k].get(col), dst[k].get(col)
            if col in padded and isinstance(a, str) and isinstance(b, str):
                a, b = a.rstrip(" "), b.rstrip(" ")
            if col in bits and isinstance(a, (bytes, bytearray)):
                a = int.from_bytes(a, "big")
            if col in numerics:
                a, b = numeric_value(a), numeric_value(b)
            a, b = canon(a), nanos_instant(b) if col in nanos else canon(b)
            if a != b:
                out.append(f"`{col}` differs at {key}={k}: source {src[k].get(col)!r} vs warehouse {dst[k].get(col)!r}")
                break
    return out


def nanos_instant(v: object) -> object:
    """The canonical instant of an INT64 nanosecond count; any other value but NULL equals no source instant."""
    if v is None:
        return None
    if type(v) is not int:
        return ("not int64 nanoseconds", repr(v))
    return ("ts", _secs(decimal.Decimal(v).scaleb(-9)))


def fetch(ora, sql: str) -> list[dict]:
    """Rows of `sql` over the oracle's DuckDB session, as dicts."""
    rel = ora.db.sql(sql)
    names = rel.columns
    return [dict(zip(names, row)) for row in rel.fetchall()]


def invalid_text_columns(ora, relation: str) -> list[str]:
    """The text columns of `relation` holding bytes that are not UTF-8 — a STRING the warehouse cannot render."""
    bad = []
    for name, typ, *_ in ora.db.sql(f"DESCRIBE {relation}").fetchall():
        if str(typ) != "VARCHAR":
            continue
        try:
            ora.db.sql(f"SELECT {name} FROM {relation}").fetchall()
        except Exception as e:  # noqa: BLE001 — the decode failure IS the finding
            if "unicode" in str(e).lower():
                bad.append(name)
    return bad


def source_select(ora, relation: str, dates: list[tuple[str, str]] = ()) -> str:
    """`SELECT *` over `relation`, INTERVAL columns read as text (DuckDB's Python conversion folds months into days) and `dates` read from the staged engine text through TRY_CAST, so a date the scanner cannot hold is NULL, never an error."""
    described = ora.db.sql(f"DESCRIBE {relation}").fetchall()
    intervals = [row[0] for row in described if str(row[1]).startswith("INTERVAL")]
    replace = ", ".join(f"CAST({c} AS VARCHAR) AS {c}" for c in intervals)
    replace_clause = f"REPLACE ({replace}) " if replace else ""
    if not dates:
        return f"SELECT * {replace_clause}FROM {relation} ORDER BY id"
    skipped = ", ".join(f'"{c}"' for c, _ in dates)
    casts = ", ".join(f'TRY_CAST(d."{c}" AS {t}) AS "{c}"' for c, t in dates)
    return (
        f"SELECT s.*, {casts} FROM (SELECT * EXCLUDE ({skipped}) {replace_clause}FROM {relation}) s "
        f"LEFT JOIN {SOURCE_DATE_TEXT} d ON s.id = d.id ORDER BY s.id"
    )


class OracleReadLost(RuntimeError):
    """The oracle's typed read of the source holds NULL where the source holds a value: the comparison cannot be trusted."""


ZERO_DATE_TEXT = re.compile(r"\d{4}-(00-\d\d|\d\d-00)( .*)?")
SOURCE_DATE_TEXT = "source_date_text"


def _through(function: str, attached: str, inner: str) -> str:
    """`inner` run by the engine itself through a DuckDB table function."""
    return f"SELECT * FROM {function}('{attached}', '{inner.replace(chr(39), chr(39) * 2)}')"


class Source(PerEngine):
    """How the oracle reads one engine's table: the DuckDB attach, the engine's own text form of a column, and what its values need in the comparison."""

    stages_dates: ClassVar[bool] = True
    selects_staged_dates: ClassVar[bool] = False

    @abc.abstractmethod
    def attach(self, url: str) -> tuple[dict, str]:
        """The `Oracle` keyword that attaches `url`, and the DuckDB schema prefix its tables live under; both empty where DuckDB has no attach."""

    def text_select(self, schema: str, table: str, columns: list[str]) -> str | None:
        """A query returning `id` and the engine's own text form of each of `columns`, or None where the engine has no text pass-through."""
        return None

    def numerics(self, ora, schema: str, table: str) -> frozenset:
        """Columns graded by the engine's own text, since DuckDB's type of them is narrower."""
        return frozenset()

    def nanos(self, ora, table: str) -> frozenset:
        """Columns finer than a microsecond that BigQuery holds as text."""
        return frozenset()

    def padded(self, ora, table: str) -> frozenset:
        """Columns whose text the engine pads."""
        return frozenset()

    def bits(self, ora, schema: str, table: str) -> frozenset:
        """Columns of bit strings."""
        return frozenset()

    def count(self, ora, url: str, prefix: str, table: str) -> int:
        """The source table's row count."""
        return ora.db.sql(f"SELECT count(*) FROM {prefix}.{table}").fetchone()[0]

    def pairs(self, url: str, table: str) -> list[tuple[int, int]]:
        """(id, v) of every row of `table`, by id, in a session of its own."""
        from .duck import Oracle

        attached, schema = self.attach(url)
        with Oracle(**attached) as ora:
            return sorted((int(i), int(v)) for i, v in ora.rows(f"SELECT id, v FROM {schema}.{table}"))

    def tuples(self, ora, url: str, prefix: str, table: str, dest: str) -> tuple[int, list[str]]:
        """`tuple_mismatches` of the source table against `dest`."""
        return tuple_mismatches(ora, f"{prefix}.{table}", dest)

    def rows(
        self, ora, url: str, prefix: str, table: str, dest: str, declared_null: frozenset = frozenset(), lost: dict | None = None,
        nanos: frozenset = frozenset(),
    ) -> tuple[int, list[str]]:
        """`diff_rows` of the source table against `dest`."""
        return _rows_against_source(ora, self, prefix, table, dest, declared_null, lost, nanos)


class PostgresSource(Source):
    """The postgres extension."""

    engine = "postgres"

    def attach(self, url: str) -> tuple[dict, str]:
        """The URL as it is."""
        return {self.engine: url}, "pg.public"

    def text_select(self, schema: str, table: str, columns: list[str]) -> str | None:
        """`::text` through `postgres_query`."""
        cols = ", ".join(f'"{c}"::text AS "{c}"' for c in columns)
        return _through("postgres_query", "pg", f'SELECT "id", {cols} FROM "{schema}"."{table}"')

    def numerics(self, ora, schema: str, table: str) -> frozenset:
        """`numeric` columns."""
        return pg_numeric_columns(ora, schema, table)

    def padded(self, ora, table: str) -> frozenset:
        """`char(n)` columns."""
        return pg_padded_columns(ora, table)


class MysqlSource(Source):
    """The mysql extension, which reads a zero date as NULL: the staged text stands in."""

    engine = "mysql"
    selects_staged_dates = True

    def attach(self, url: str) -> tuple[dict, str]:
        """A DSN; the database only when the URL names one."""
        u = urlparse(url)
        db = u.path.lstrip("/")
        dsn = f"host={u.hostname} port={u.port} user={u.username} password={u.password}" + (f" database={db}" if db else "")
        return {self.engine: dsn}, f"my.{db}"

    def text_select(self, schema: str, table: str, columns: list[str]) -> str | None:
        """`CAST(.. AS CHAR)` through `mysql_query`."""
        cols = ", ".join(f"CAST(`{c}` AS CHAR) AS `{c}`" for c in columns)
        return _through("mysql_query", "my", f"SELECT `id`, {cols} FROM `{table}`")

    def bits(self, ora, schema: str, table: str) -> frozenset:
        """`bit(n)` columns."""
        return mysql_bit_columns(ora, schema, table)


class MssqlSource(Source):
    """The mssql extension."""

    engine = "mssql"
    stages_dates = False

    def attach(self, url: str) -> tuple[dict, str]:
        """The URL under the extension's scheme."""
        return {self.engine: "mssql://" + url.split("://", 1)[1]}, "ms.dbo"

    def text_select(self, schema: str, table: str, columns: list[str]) -> str | None:
        """Style 121 through `mssql_scan`."""
        text = ", ".join(f"CONVERT(varchar(40), [{c}], 121) AS [{c}]" for c in columns)
        return _through("mssql_scan", "ms", f"SELECT [id], {text} FROM [{schema}].[{table}]")

    def nanos(self, ora, table: str) -> frozenset:
        """Columns of seven fractional digits."""
        return mssql_nanosecond_columns(ora, table)


class MongoSource(Source):
    """The mongo extension."""

    engine = "mongo"

    def attach(self, url: str) -> tuple[dict, str]:
        """The server alone; the database is the schema."""
        u = urlparse(url)
        return {self.engine: f"mongodb://{u.netloc}"}, f"mg.{u.path.lstrip('/')}"

    def tuples(self, ora, url: str, prefix: str, table: str, dest: str) -> tuple[int, list[str]]:
        """The collection against the columns of the delivered document."""
        source = f"{prefix}.{table}"
        return tuple_mismatches(ora, source, mongo_document_columns(ora, source, dest))


class OracleSource(Source):
    """No DuckDB attach: python-oracledb reads it."""

    engine = "oracle"

    def attach(self, url: str) -> tuple[dict, str]:
        """Nothing to attach."""
        return {}, ""

    def count(self, ora, url: str, prefix: str, table: str) -> int:
        """The driver's count."""
        return int(oracle_rows(url, f"SELECT COUNT(*) AS n FROM {table}")[0]["N"])

    def pairs(self, url: str, table: str) -> list[tuple[int, int]]:
        """The driver's rows."""
        return sorted((int(r["ID"]), int(r["V"])) for r in oracle_rows(url, f"SELECT id, v FROM {table}"))

    def tuples(self, ora, url: str, prefix: str, table: str, dest: str) -> tuple[int, list[str]]:
        """The table registered in the session."""
        return tuple_mismatches(ora, oracle_relation(ora, url, table), dest)

    def rows(
        self, ora, url: str, prefix: str, table: str, dest: str, declared_null: frozenset = frozenset(), lost: dict | None = None,
        nanos: frozenset = frozenset(),
    ) -> tuple[int, list[str]]:
        """The driver's rows."""
        return _oracle_against_dest(ora, url, table, dest)


def source_text_select(engine: str, prefix: str, table: str, columns: list[str]) -> str | None:
    """A query returning `id` and the engine's own text form of each of `columns`, or None where the engine has no text pass-through."""
    return Source.of(engine).text_select(prefix.split(".", 1)[1], table, columns)


def stage_date_text(ora, engine: str, prefix: str, table: str) -> list[tuple[str, str]]:
    """Read the engine's own text of each date or timestamp column once into a temp table; the (name, DuckDB type) of the columns staged, none where the engine has no text pass-through."""
    described = ora.db.sql(f"DESCRIBE SELECT * FROM {prefix}.{table}").fetchall()
    dates = [(r[0], str(r[1])) for r in described if str(r[1]).startswith(("DATE", "TIMESTAMP"))]
    sql = source_text_select(engine, prefix, table, [c for c, _ in dates]) if dates and Source.of(engine).stages_dates else None
    if sql is None:
        return []
    ora.db.sql(f"CREATE OR REPLACE TEMP TABLE {SOURCE_DATE_TEXT} AS {sql}")
    return dates


def lost_values(ora, dates: list[tuple[str, str]], typed: list[dict]) -> dict[str, list[tuple[object, str]]]:
    """Per staged date or timestamp column, the (id, text) of every row whose typed read is NULL while the engine's own text form holds a value."""
    if not dates:
        return {}
    text = {canon(r["id"]): r for r in fetch(ora, f"SELECT * FROM {SOURCE_DATE_TEXT}")}
    out: dict[str, list[tuple[object, str]]] = {}
    for row in typed:
        for c, _ in dates:
            t = text.get(canon(row["id"]), {}).get(c)
            if row.get(c) is None and t is not None:
                out.setdefault(c, []).append((row["id"], t))
    return out


def graded_losses(lost: dict[str, list[tuple[object, str]]], declared: frozenset) -> dict[str, int]:
    """The lost values a declared column may hold (zero or partial dates, per column count); anything else is an oracle error."""
    bad = [
        f"`{c}` id={k}: {t!r}"
        for c, vs in lost.items()
        for k, t in vs
        if c not in declared or not ZERO_DATE_TEXT.fullmatch(t)
    ]
    if bad:
        raise OracleReadLost(
            f"the typed read of the source is NULL where the source holds a value ({len(bad)}): {'; '.join(bad[:3])}"
        )
    return {c: len(vs) for c, vs in lost.items()}


def pg_padded_columns(ora, table: str) -> frozenset:
    """The CHAR(n) columns of a PostgreSQL table attached as `pg`, from its own catalog."""
    inner = (
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_name = '{table}' AND data_type = 'character'"
    ).replace("'", "''")
    rows = ora.db.sql(f"SELECT * FROM postgres_query('pg', '{inner}')").fetchall()
    return frozenset(r[0] for r in rows)


def pg_numeric_columns(ora, schema: str, table: str) -> frozenset:
    """The NUMERIC and NUMERIC[] columns of a PostgreSQL table attached as `pg`, from its own catalog."""
    inner = (
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_schema = '{schema}' AND table_name = '{table}' "
        "AND (data_type = 'numeric' OR (data_type = 'ARRAY' AND udt_name = '_numeric'))"
    ).replace("'", "''")
    rows = ora.db.sql(f"SELECT * FROM postgres_query('pg', '{inner}')").fetchall()
    return frozenset(r[0] for r in rows)


def overlay_source_text(ora, engine: str, prefix: str, table: str, rows: list[dict], columns: frozenset) -> None:
    """Replace each `columns` value of `rows` by the engine's own text of it, read by id: the scanner reads a NaN or an infinity as 0, a wide numeric as DOUBLE and a datetime2(7) at microseconds."""
    sql = source_text_select(engine, prefix, table, sorted(columns))
    if sql is None:
        raise OracleReadLost(f"{engine} has no text pass-through for {sorted(columns)}")
    text = {canon(r["id"]): r for r in fetch(ora, sql)}
    for row in rows:
        held = text.get(canon(row["id"]))
        if held is None:
            raise OracleReadLost(f"id={row['id']} is in the typed read of the source and not in its text read")
        for c in columns:
            row[c] = held[c]


def mssql_nanosecond_columns(ora, table: str) -> frozenset:
    """The datetime2(7) and datetimeoffset(7) columns of a SQL Server table attached as `ms`, from its own catalog."""
    inner = (
        "SELECT c.name FROM sys.columns c JOIN sys.types t ON t.user_type_id = c.user_type_id "
        f"WHERE c.object_id = OBJECT_ID('dbo.{table}') AND t.name IN ('datetime2', 'datetimeoffset') AND c.scale > 6"
    ).replace("'", "''")
    return frozenset(r[0] for r in ora.db.sql(f"SELECT * FROM mssql_scan('ms', '{inner}')").fetchall())


def int64_columns(ora, rel: str) -> frozenset:
    """The BIGINT columns of a relation: where BigQuery holds a nanosecond instant, a declared `timestamp_ns`."""
    return frozenset(r[0] for r in ora.db.sql(f"DESCRIBE SELECT * FROM {rel}").fetchall() if r[1] == "BIGINT")


def mysql_bit_columns(ora, database: str, table: str) -> frozenset:
    """The BIT(n) columns of a MySQL table attached as `my`, from its own catalog."""
    inner = (
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_schema = '{database}' AND table_name = '{table}' AND data_type = 'bit'"
    ).replace("'", "''")
    rows = ora.db.sql(f"SELECT * FROM mysql_query('my', '{inner}')").fetchall()
    return frozenset(r[0] for r in rows)


def oracle_available() -> bool:
    """Whether the pinned python-oracledb (the Oracle source reader) is importable."""
    try:
        import oracledb  # noqa: F401
    except ImportError:
        return False
    return True


def oracle_rows(url: str, sql: str) -> list[dict]:
    """Rows of `sql` read by python-oracledb (thin): exact Decimals, LOBs read in full (an empty LOB is b''/'', not NULL), session zone UTC."""
    names, rows = oracle_result(url, sql)
    return [dict(zip(names, row)) for row in rows]


@contextlib.contextmanager
def _oracle_cursor(url: str):
    """A python-oracledb cursor on `url` (`oracle://user:pass@host:port/service`), session zone UTC, exact Decimals."""
    from urllib.parse import unquote, urlparse

    import oracledb

    oracledb.defaults.fetch_decimals = True
    u = urlparse(url)
    with oracledb.connect(
        user=unquote(u.username or ""), password=unquote(u.password or ""),
        dsn=f"{u.hostname}:{u.port or 1521}/{u.path.lstrip('/')}",
    ) as con, con.cursor() as cur:
        cur.execute("ALTER SESSION SET TIME_ZONE = 'UTC'")
        cur.arraysize = 5000
        yield cur


def oracle_describe(url: str, sql: str) -> list[tuple[str, bool, bool]]:
    """`(column name, zoned, stamp)` of the SELECT `sql`, parsed and not run; zoned is TIMESTAMP WITH [LOCAL] TIME ZONE, which python-oracledb returns naive; stamp is any TIMESTAMP."""
    import oracledb

    with _oracle_cursor(url) as cur:
        cur.parse(sql)
        zoned = (oracledb.DB_TYPE_TIMESTAMP_TZ, oracledb.DB_TYPE_TIMESTAMP_LTZ)
        return [(d[0], d[1] in zoned, d[1] in zoned or d[1] == oracledb.DB_TYPE_TIMESTAMP) for d in cur.description]


def mysql_describe(url: str, sql: str) -> list[tuple[str, int, int, int]]:
    """`(column name, MySQL field type code, fractional digits, display length)` of the SELECT `sql` from the result metadata of a zero-row read; `[]` for a query whose columns cannot be wrapped (duplicate names)."""
    from urllib.parse import unquote, urlsplit

    import pymysql

    u = urlsplit(url)
    with pymysql.connect(
        host=u.hostname, port=u.port or 3306, user=unquote(u.username or ""), password=unquote(u.password or ""),
        database=u.path.lstrip("/") or None, connect_timeout=10,
    ) as con, con.cursor() as cur:
        try:
            cur.execute(f"SELECT * FROM (\n{sql.rstrip().rstrip(';')}\n) AS rivet_oracle_q LIMIT 0")
        except pymysql.err.OperationalError as e:
            if e.args[0] != 1060:
                raise
            return []
        return [(d[0], d[1], d[5], d[3]) for d in cur.description]


ORACLE_LOB_BATCH_ROWS = 64


@contextlib.contextmanager
def oracle_batches(url: str, sql: str):
    """`(column names, batches)` of `sql` read by python-oracledb: each batch a list of at most one fetch array of rows, so a wide LOB table is never held whole. A LOB arrives inline as str/bytes (no round trip per LOB); the server's own LOB length tells an empty LOB from a NULL one."""
    import oracledb

    inline = {
        oracledb.DB_TYPE_CLOB: oracledb.DB_TYPE_LONG,
        oracledb.DB_TYPE_NCLOB: oracledb.DB_TYPE_LONG_NVARCHAR,
        oracledb.DB_TYPE_BLOB: oracledb.DB_TYPE_LONG_RAW,
    }

    def as_inline(cursor, md):
        if md.type_code in inline:
            return cursor.var(inline[md.type_code], size=1 << 30, arraysize=cursor.arraysize)

    with _oracle_cursor(url) as cur:
        cur.parse(sql)
        names = [d[0] for d in cur.description]
        lobs = {i: d[1] is oracledb.DB_TYPE_BLOB for i, d in enumerate(cur.description) if d[1] in inline}
        if lobs:
            lens = ", ".join(f'DBMS_LOB.GETLENGTH(q."{names[i]}")' for i in lobs)
            sql = f"SELECT q.*, {lens} FROM ({sql}) q"
            cur.outputtypehandler = as_inline
            cur.arraysize = ORACLE_LOB_BATCH_ROWS

        def batches():
            cur.execute(sql)
            while rows := cur.fetchmany():
                out = []
                for row in rows:
                    row = list(row)
                    for k, (i, blob) in enumerate(lobs.items()):
                        if row[i] is None and row[len(names) + k] == 0:
                            row[i] = b"" if blob else ""
                    out.append(tuple(row[: len(names)]))
                yield out

        yield names, batches()


def oracle_result(url: str, sql: str) -> tuple[list[str], list[tuple]]:
    """(column names, rows) of `sql` read by python-oracledb, as `oracle_rows` reads them — the names survive an empty result."""
    with oracle_batches(url, sql) as (names, batches):
        return names, [row for batch in batches for row in batch]


ORACLE_INTERVAL_DS = (
    "CASE WHEN {c} IS NOT NULL THEN 'P' || EXTRACT(DAY FROM {c}) || 'DT' || EXTRACT(HOUR FROM {c}) || 'H' || EXTRACT(MINUTE FROM {c})"
    " || 'M' || RTRIM(TO_CHAR(EXTRACT(SECOND FROM {c}), 'FM90.999999999'), '.') || 'S' END"
)


def oracle_table_select(url: str, table: str, renders: dict | None = None) -> str:
    """`SELECT` of every column `SELECT *` returns of `table` (`OWNER.TABLE` allowed; an INVISIBLE column is not one), DATE/TIMESTAMP as ISO text with every fractional digit (python-oracledb would truncate TIMESTAMP(9) to microseconds and refuses BC years), an INTERVAL DAY TO SECOND as ISO text of the server's own fields (its timedelta drops nanoseconds), a WITH TIME ZONE column rendered at UTC; `renders` maps a column name to its own `{c}` expression."""
    owner, name = table.split(".", 1) if "." in table else (None, table)
    where = f"owner = '{owner.upper()}' AND " if owner else "owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AND "
    cols = oracle_rows(
        url,
        "SELECT column_name, data_type FROM all_tab_cols "
        f"WHERE {where}table_name = '{name.upper()}' AND hidden_column = 'NO' ORDER BY column_id",
    )

    def one(name: str, typ: str) -> str:
        q = f'"{name}"'
        if renders and name in renders:
            return f"{renders[name].replace('{c}', q)} AS {q}"
        if typ.endswith(" WITH TIME ZONE") and "LOCAL" not in typ:
            return f"TO_CHAR({q} AT TIME ZONE 'UTC', 'SYYYY-MM-DD HH24:MI:SS.FF9') AS {q}"
        if typ.startswith("TIMESTAMP"):
            return f"TO_CHAR({q}, 'SYYYY-MM-DD HH24:MI:SS.FF9') AS {q}"
        if typ == "DATE":
            return f"TO_CHAR({q}, 'SYYYY-MM-DD HH24:MI:SS') AS {q}"
        if typ.startswith("INTERVAL DAY"):
            return f"{ORACLE_INTERVAL_DS.replace('{c}', q)} AS {q}"
        return q

    proj = ", ".join(one(c["COLUMN_NAME"], c["DATA_TYPE"]) for c in cols)
    return f"SELECT {proj} FROM {table}"


def oracle_relation(ora, url: str, table: str) -> str:
    """The Oracle table registered in the DuckDB session `ora` (read by python-oracledb, via pyarrow); returns its relation name."""
    import pyarrow as pa

    ora.db.register("ora_src", pa.Table.from_pylist(oracle_rows(url, oracle_table_select(url, table))))
    return "ora_src"


def source_attach(engine: str, url: str) -> tuple[dict, str]:
    """The `Oracle` keyword that attaches `url`, and the DuckDB schema prefix its tables live under."""
    attach, prefix = Source.of(engine).attach(url)
    if not attach:
        raise ValueError(f"no DuckDB source attach for {engine}")
    return attach, prefix


def tuple_mismatches(ora, source: str, dest: str) -> tuple[int, list[str]]:
    """(rows differing both ways, columns only one side has), the source strictly CAST to the destination's column types — never TRY_CAST, which would read an uncastable value as NULL."""
    dst_types = {r[0]: r[1] for r in ora.db.sql(f"DESCRIBE SELECT * FROM {dest}").fetchall()}
    src_cols = [r[0] for r in ora.db.sql(f"DESCRIBE SELECT * FROM {source}").fetchall()]
    shared = [c for c in src_cols if c in dst_types]
    one_sided = [f"{c} (source only)" for c in src_cols if c not in dst_types] + [f"{c} (destination only)" for c in dst_types if c not in src_cols]
    s_proj = ", ".join(f'CAST("{c}" AS {dst_types[c]}) AS "{c}"' for c in shared)
    d_proj = ", ".join(f'"{c}"' for c in shared)
    n = ora.db.sql(
        f"WITH s AS (SELECT {s_proj} FROM {source}), d AS (SELECT {d_proj} FROM {dest}) "
        "SELECT (SELECT count(*) FROM (SELECT * FROM s EXCEPT ALL SELECT * FROM d)) + "
        "(SELECT count(*) FROM (SELECT * FROM d EXCEPT ALL SELECT * FROM s))"
    ).fetchone()[0]
    return n, one_sided


def _mongo_json(**kw):
    """The `json_util` options both sides of a document are read and written with: an instant past Python's calendar stays an instant."""
    from bson.codec_options import DatetimeConversion
    from bson.json_util import JSONOptions

    return JSONOptions(tz_aware=True, datetime_conversion=DatetimeConversion.DATETIME_AUTO, **kw)


def mongo_form(document: object) -> str:
    """The `mongo_delivered_form` of a document as pymongo read it."""
    from bson import json_util

    return mongo_delivered_form(json_util.dumps(document, json_options=_mongo_json(json_mode=json_util.JSONMode.CANONICAL)))


def mongo_delivered_form(document: str) -> str:
    """An extended-JSON `document`, relaxed or canonical, with one spelling per value and its key order kept; int32 and int64 are one type (a relaxed text cannot tell them apart), and a stored `$` key stays the text it is."""
    def one(x: object) -> object:
        """The one spelling of a JSON value and everything under it."""
        if isinstance(x, list):
            return [one(e) for e in x]
        if isinstance(x, float):
            return {"$numberDouble": repr(x)}
        if isinstance(x, int) and not isinstance(x, bool):
            return {"$numberLong": str(x)}
        if not isinstance(x, dict):
            return x
        name, v = next(iter(x.items())) if len(x) == 1 else ("", None)
        if name == "$numberInt" and isinstance(v, str):
            return {"$numberLong": v}
        if name == "$numberDouble" and isinstance(v, str):
            with contextlib.suppress(ValueError):
                return {name: repr(float(v))}
        if name == "$date" and isinstance(v, str):
            with contextlib.suppress(ValueError, TypeError):
                since = dt.datetime.fromisoformat(v) - dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
                return {name: {"$numberLong": str(since // dt.timedelta(milliseconds=1))}}
        if name == "$undefined":
            return None
        if name in ("$symbol", "$dbPointer"):
            return one(v)
        return {k: one(e) for k, e in x.items()}

    return json.dumps(one(json.loads(document)), ensure_ascii=False)


def mongo_id_text(v: object) -> str:
    """The text rivet's `_id` column shows for one `_id`: a string or an ObjectId bare, any other type as relaxed extended JSON."""
    from bson import ObjectId, json_util

    if isinstance(v, (str, ObjectId)):
        return str(v)
    return json_util.dumps(v, json_options=_mongo_json(json_mode=json_util.JSONMode.RELAXED), separators=(",", ":"))


def mongo_id_type(v: object) -> str:
    """The BSON type of one `_id` as rivet's `_id_type` column names it: MongoDB's `$type` alias, one name for every number."""
    import uuid

    from bson import Binary, Code, Decimal128, MaxKey, MinKey, ObjectId, Regex, Timestamp
    from bson.datetime_ms import DatetimeMS

    named = ((Code, "other"), (bool, "bool"), ((int, float, Decimal128), "number"), (str, "string"), (dict, "object"), ((bytes, Binary, uuid.UUID), "binData"),
             (ObjectId, "objectId"), ((dt.datetime, DatetimeMS), "date"), (Timestamp, "timestamp"), (Regex, "regex"), (type(None), "null"), (MinKey, "minKey"), (MaxKey, "maxKey"))
    return next((name for kind, name in named if isinstance(v, kind)), "other")


def mongo_table(ids: list, documents: list[str], typed: bool = False):
    """The Arrow table of a collection: `_id` as BIGINT when every one is an integer, else as `mongo_id_text`; `document` in `mongo_form`; when `typed`, `_id_type` too."""
    import pyarrow as pa

    number = bool(ids) and all(isinstance(v, int) and not isinstance(v, bool) for v in ids)
    shown = pa.array([int(v) for v in ids], pa.int64()) if number else pa.array([mongo_id_text(v) for v in ids], pa.string())
    types = {"_id_type": pa.array([mongo_id_type(v) for v in ids], pa.string())} if typed else {}
    return pa.table({"_id": shown, **types, "document": pa.array(documents, pa.string())})


def mongo_source(ora, url: str, database: str, collection: str, grants: bool = False, name: str = "mongo_source_rows", typed: bool = False) -> str:
    """Every document of `collection` (with `grants`, as the only view over it shows it), read by pymongo, as the relation `name` of `_id` and `document` (`mongo_table`); an absent collection is an error."""
    import pymongo

    with pymongo.MongoClient(url, serverSelectionTimeoutMS=5000, tz_aware=True, datetime_conversion="DATETIME_AUTO") as client:
        if grants:
            views = [c["name"] for c in client[database].list_collections() if c.get("options", {}).get("viewOn") == collection]
            collection = views[0] if len(views) == 1 else collection
        rows = [(d["_id"], mongo_form(d)) for d in client[database][collection].find({})]
        if not rows and collection not in client[database].list_collection_names():
            raise LookupError(f"collection {database}.{collection} does not exist")
    ora.db.register(name, mongo_table([i for i, _ in rows], [d for _, d in rows], typed))
    return name


def mongo_either(source: str, were: str, delivered: str) -> str:
    """`source` where a document delivered as `were` holds it is owed as it was: documents changed while the run read them, each is owed in one of its two states."""
    return (f'(SELECT s."_id", CASE WHEN d."document" IS NOT NULL THEN d."document" ELSE s."document" END AS "document" FROM {source} s '
            f'LEFT JOIN (SELECT DISTINCT g."_id", g."document" FROM {delivered} g JOIN {were} w ON CAST(w."_id" AS VARCHAR) = CAST(g."_id" AS VARCHAR) '
            f'AND w."document" = g."document") d ON d."_id" = s."_id")')


def mongo_delivered(ora, source: str, dest: str) -> str:
    """`dest` (rivet's `_id` and `document`) with `_id` in the source's type and `document` in `mongo_form`."""
    import pyarrow as pa

    typ = dict(r[:2] for r in ora.db.sql(f"DESCRIBE SELECT * FROM {source}").fetchall())["_id"]
    got = ora.db.sql(f'SELECT * REPLACE (CAST("_id" AS {typ}) AS "_id", CAST("document" AS VARCHAR) AS "document") FROM {dest}').to_arrow_table()
    forms = [None if d is None else mongo_delivered_form(d) for d in got["document"].to_pylist()]
    ora.db.register("mongo_delivered_rows", got.set_column(got.schema.get_field_index("document"), "document", pa.array(forms, pa.string())))
    return "mongo_delivered_rows"


def mongo_document_columns(ora, source: str, dest: str) -> str:
    """`dest` (rivet's `_id` + extended-JSON `document`) unpacked into the source's columns and types, so `tuple_mismatches` can compare them."""
    cols = ora.db.sql(f"DESCRIBE SELECT * FROM {source}").fetchall()
    proj = []
    for name, typ, *_ in cols:
        if name == "_id":
            proj.append(f'CAST("_id" AS {typ}) AS "_id"')
            continue
        cell = f"document->'{name}'"
        # A one-key `$`-wrapper (`$date`, `$numberDecimal`, `$numberLong`, `$oid`) is unwrapped; any other value is read as is.
        wrapped = f"json_type({cell}) = 'OBJECT' AND len(json_keys({cell})) = 1 AND starts_with(json_keys({cell})[1], '$')"
        text = f"""CASE WHEN {wrapped} THEN {cell}->>('$."' || json_keys({cell})[1] || '"') ELSE document->>'{name}' END"""
        proj.append(f'CAST({text} AS {typ}) AS "{name}"')
    return f"(SELECT {', '.join(proj)} FROM {dest})"


def compare_to_parquet(engine: str, url: str, table: str, preamble: str, dest: str) -> tuple[int, list[str]]:
    """`tuple_mismatches` between the source table and a parquet relation (`preamble` sets up its store)."""
    from .duck import Oracle

    source = Source.of(engine)
    attach, prefix = source.attach(url)
    with Oracle(**attach) as ora:
        if preamble:
            ora.db.sql(preamble)
        return source.tuples(ora, url, prefix, table, dest)


def chain_census(
    engine: str, url: str, table: str, bucket: str, prefix: str, state: str, dataset: str, wh_table: str
) -> dict:
    """Source, declared manifests, parquet footers in GCS, rivet's ledger and BigQuery, counted in ONE DuckDB session for one run."""
    from .duck import Oracle

    source = Source.of(engine)
    attach, src_prefix = source.attach(url)
    root = f"gs://{bucket}/{prefix.strip('/')}"
    with Oracle(bigquery=True, bq_dataset=dataset, gcs=True, state=state, **attach) as ora:
        mans = fetch(ora, f"SELECT * FROM read_json_auto('{root}/manifest-*.json', union_by_name = true)")
        from .scenarios import success_part_names

        ok = [m for m in mans if str(m.get("status") or "success").lower() == "success"]
        run_ids = sorted({m["run_id"] for m in ok})
        declared = sorted({
            n if n.startswith("gs://") else f"{root}/{n}" for m in ok for n in success_part_names(m)
        })
        held = sorted(r[0] for r in ora.db.sql(f"SELECT file FROM glob('{root}/**/*.parquet')").fetchall())
        in_list = ", ".join(f"'{r}'" for r in run_ids) or "NULL"
        lst = ", ".join(f"'{d}'" for d in declared)
        one = lambda sql: ora.db.sql(sql).fetchone()[0]  # noqa: E731
        return {
            "run_ids": run_ids,
            "source": source.count(ora, url, src_prefix, table),
            "manifest": sum(int(m.get("row_count") or 0) for m in ok),
            "footers": one(f"SELECT coalesce(sum(num_rows), 0) FROM parquet_file_metadata([{lst}])") if declared else 0,
            "undeclared": sorted(set(held) - set(declared)),
            "missing": sorted(set(declared) - set(held)),
            "metrics": one(f"SELECT coalesce(sum(total_rows), 0) FROM st.export_metrics WHERE run_id IN ({in_list})"),
            "file_log": one(f"SELECT coalesce(sum(row_count), 0) FROM st.file_log WHERE run_id IN ({in_list})"),
            "loaded": one(
                "SELECT coalesce(sum(rows_loaded), 0) FROM st.load_run WHERE "
                + " OR ".join(f"source_run_ids LIKE '%{r}%'" for r in run_ids or ["\x00"])
            ),
            "warehouse": one(f"SELECT count(*) FROM bq.{dataset}.{wh_table}"),
        }


def chain_disagreements(c: dict) -> list[str]:
    """What is wrong with a `chain_census`, empty when every point agrees."""
    out = []
    if len(c["run_ids"]) != 1:
        out.append(f"expected ONE successful run's manifest, found {c['run_ids']}")
    counts = {k: c[k] for k in ("source", "manifest", "footers", "metrics", "file_log", "loaded", "warehouse")}
    if len(set(counts.values())) != 1:
        out.append(f"counts disagree: {counts}")
    if not c["source"]:
        out.append("the source is empty — a census of nothing agrees with everything")
    if c["undeclared"]:
        out.append(f"parquet in the bucket that no manifest declares: {c['undeclared'][:3]}")
    if c["missing"]:
        out.append(f"parts a manifest declares that the bucket does not hold: {c['missing'][:3]}")
    return out


def _oracle_against_dest(ora, url: str, table: str, dest: str) -> tuple[int, list[str]]:
    """`diff_rows` of the Oracle table (read by python-oracledb) against `dest` in the session `ora`; unreadable text is a finding."""
    bad = invalid_text_columns(ora, dest)
    if bad:
        return 0, [f"STRING column(s) {bad} hold bytes that are not UTF-8 — unreadable as text"]
    dst = fetch(ora, f"SELECT * FROM {dest} ORDER BY id")
    return len(dst), diff_rows(oracle_rows(url, oracle_table_select(url, table)), dst, key="ID")


def compare_to_bigquery(
    engine: str, url: str, dataset: str, table: str, warehouse_table: str | None = None
) -> tuple[int, list[str]]:
    """(warehouse rows, differences) between the source table and its BigQuery load (`warehouse_table`, default the same name), read by DuckDB on both sides."""
    from .duck import Oracle

    source = Source.of(engine)
    attach, prefix = source.attach(url)
    with Oracle(bigquery=True, bq_dataset=dataset, **attach) as ora:
        dest = f"bq.{dataset}.{warehouse_table or table}"
        nanos = source.nanos(ora, table)
        return source.rows(ora, url, prefix, table, dest, nanos=nanos and nanos & int64_columns(ora, dest))


def compare_rows_to_parquet(
    engine: str, url: str, table: str, parquet: str, declared_null: frozenset = frozenset(), lost: dict | None = None
) -> tuple[int, list[str]]:
    """(delivered rows, differences) between the source table and a `read_parquet(...)` relation, every value in canonical form; a typed source read that is NULL for a value the engine holds as text raises `OracleReadLost` unless the column is in `declared_null` and the text is a zero or partial date, whose per-column count lands in `lost`."""
    from .duck import Oracle

    source = Source.of(engine)
    attach, prefix = source.attach(url)
    with Oracle(**attach) as ora:
        return source.rows(ora, url, prefix, table, f"(SELECT * FROM {parquet})", declared_null, lost)


def _rows_against_source(
    ora, source: Source, prefix: str, table: str, dest: str, declared_null: frozenset = frozenset(), lost: dict | None = None,
    nanos: frozenset = frozenset(),
) -> tuple[int, list[str]]:
    """`diff_rows` of the source table against `dest` in one session; unreadable text is a finding, a typed source NULL over a held value is `OracleReadLost`."""
    bad = invalid_text_columns(ora, dest)
    if bad:
        return 0, [f"STRING column(s) {bad} hold bytes that are not UTF-8 — unreadable as text"]
    dates, schema = stage_date_text(ora, source.engine, prefix, table), prefix.split(".", 1)[1]
    src = fetch(ora, source_select(ora, f"{prefix}.{table}", dates if source.selects_staged_dates else []))
    numerics = source.numerics(ora, schema, table)
    if numerics | nanos:
        overlay_source_text(ora, source.engine, prefix, table, src, numerics | nanos)
    counted = graded_losses(lost_values(ora, dates, src), declared_null)
    if lost is not None:
        lost.update(counted)
    dst = fetch(ora, f"SELECT * FROM {dest} ORDER BY id")
    padded = source.padded(ora, table)
    bits = source.bits(ora, schema, table)
    return len(dst), diff_rows(src, dst, padded=padded, bits=bits, numerics=numerics, nanos=nanos)


class _SevenDigitSource:
    """An oracle session whose SQL Server `datetime2(7)` is typed at microseconds and whole only as text."""

    def __init__(self, typed: dt.datetime, delivered: int):
        self.db, self.typed, self.delivered = self, typed, delivered

    def sql(self, query: str):
        """The canned relation answering `query`."""
        if query.startswith("DESCRIBE"):
            return _Canned(["column_name", "column_type"], [("id", "BIGINT"), ("t", "TIMESTAMP")])
        if "mssql_scan" in query:
            return _Canned(["id", "t"], [(1, self.typed.strftime("%Y-%m-%d %H:%M:%S.%f") + "3")])
        return _Canned(["id", "t"], [(1, self.delivered if "bq." in query else self.typed)])


class _Canned:
    """A relation of fixed columns and rows."""

    def __init__(self, columns: list[str], rows: list[tuple]):
        self.columns, self.rows = columns, rows

    def fetchall(self) -> list[tuple]:
        """The fixed rows."""
        return self.rows


def _self_test() -> None:
    u = uuid.UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380011")
    assert canon(u) == canon(u.bytes), "a UUID and its 16 bytes are one value"
    t = dt.datetime(2035, 8, 7, 9, 8, 7, 987654)
    assert canon(t) == canon(t.replace(tzinfo=dt.timezone.utc))
    assert canon(t) != canon(t.replace(microsecond=0)), "microseconds must count"
    assert canon(decimal.Decimal("1.50")) == canon(decimal.Decimal("1.5"))
    assert canon(decimal.Decimal("100")) == canon(100)
    wide = "123456789012345678901234567890.012345678"
    assert canon(decimal.Decimal(wide + "9")) != canon(decimal.Decimal(wide + "8")), "a 40-digit decimal keeps every digit"
    assert canon('{"b":1,"a":2}') == canon({"a": 2, "b": 1})
    assert canon('{"a": 0.1000000000000000000001}') != canon('{"a":0.1}'), "a JSON number keeps every digit"
    assert canon('{"x": 12345678901234567.89}') != canon('{"x":12345678901234568.0}'), "a JSON number is never read as a double"
    assert canon('{"a":1,"a":2}') != canon('{"a":2}'), "a duplicate JSON key is kept, never collapsed to the last"
    assert canon('{"a": 1.50, "b": [1]}') == canon('{"b":[1],"a":1.5}'), "key order and trailing zeros are not differences"
    for bad in ("1:2:3.4.5", "PT1..S"):
        assert canon(bad) == bad, f"malformed interval text {bad!r} is compared as text, never raises"
    assert canon(dt.time(4, 0)) != canon(dt.timedelta(hours=100)), "a wrapped TIME is a difference"
    assert diff_rows([{"id": 1, "u": u}], [{"id": 1, "u": b"\x00" * 16}]), "garbage bytes are a finding"
    assert not diff_rows([{"id": 1, "u": u}], [{"id": 1, "u": u.bytes}])
    assert canon("P1Y2M3D") == canon("1 year 2 months 3 days")
    assert canon("P1Y2M3D") != canon("P1Y2M4D")
    assert canon([1, 2]) == canon([{"item": 1}, {"item": 2}])
    assert not diff_rows([{"id": 1, "c": "a"}], [{"id": 1, "c": "a  "}], padded=frozenset({"c"}))
    assert diff_rows([{"id": 1, "c": "a"}], [{"id": 1, "c": "a  "}]), "varchar blanks count"
    stamp, nine = [{"id": 1, "t": t}], frozenset({"t"})
    ns = (t - dt.datetime(1970, 1, 1)) // dt.timedelta(microseconds=1) * 1000
    assert not diff_rows(stamp, [{"id": 1, "t": ns}], nanos=nine), "INT64 nanoseconds are the source instant"
    assert diff_rows(stamp, [{"id": 1, "t": ns // 1000}], nanos=nine), "INT64 microseconds are not nanoseconds"
    assert diff_rows(stamp, [{"id": 1, "t": ns + 100}], nanos=nine), "the 100 ns tick counts"
    assert diff_rows(stamp, [{"id": 1, "t": t}], nanos=nine), "a TIMESTAMP where INT64 is due is a difference"
    assert diff_rows(stamp, [{"id": 1, "t": ns}]), "an integer is an instant only in a declared column"
    seventh = ns // 10**9 * 10**9 + 987654300

    def graded(delivered: int) -> list[str]:
        """`_rows_against_source` over a SQL Server stand-in whose typed read stops at microseconds."""
        return _rows_against_source(_SevenDigitSource(t, delivered), MssqlSource(), "ms.dbo", "m", "bq.d.m", nanos=nine)[1]

    assert not graded(seventh), "the exact INT64 nanoseconds of a datetime2(7) are the source instant"
    assert graded(seventh - 300), "a dropped 7th digit is a difference"
    with_types = _SevenDigitSource(t, seventh)
    assert int64_columns(with_types, "bq.d.m") == {"id"}, "only a BIGINT column holds a nanosecond count"
    nums = frozenset({"v"})
    for spec in NUMERIC_SPECIALS:
        assert not diff_rows([{"id": 1, "v": spec}], [{"id": 1, "v": spec}], numerics=nums)
        assert diff_rows([{"id": 1, "v": spec}], [{"id": 1, "v": 0.0}], numerics=nums), f"{spec} read back as 0.0 is a difference"
        assert diff_rows([{"id": 1, "v": spec}], [{"id": 1, "v": decimal.Decimal("0.00")}], numerics=nums)
        assert diff_rows([{"id": 1, "v": spec}], [{"id": 1, "v": None}], numerics=nums)
    assert not diff_rows([{"id": 1, "v": "Infinity"}], [{"id": 1, "v": float("inf")}], numerics=nums)
    assert not diff_rows([{"id": 1, "v": "NaN"}], [{"id": 1, "v": float("nan")}], numerics=nums)
    assert diff_rows([{"id": 1, "v": "Infinity"}], [{"id": 1, "v": float("-inf")}], numerics=nums)
    assert diff_rows([{"id": 1, "v": "NaN"}], [{"id": 1, "v": "nan"}], numerics=nums), "only the server's own spelling is NaN"
    assert not diff_rows([{"id": 1, "v": "1.50"}], [{"id": 1, "v": decimal.Decimal("1.5")}], numerics=nums)
    assert diff_rows([{"id": 1, "v": "0.1000000000000000000001"}], [{"id": 1, "v": "0.1"}], numerics=nums), "a numeric keeps every digit"
    assert not diff_rows([{"id": 1, "v": "{1.5,NaN,-Infinity,NULL}"}], [{"id": 1, "v": [{"item": 1.5}, {"item": float("nan")}, {"item": float("-inf")}, {"item": None}]}], numerics=nums)
    assert not diff_rows([{"id": 1, "v": "{NaN,1.5}"}], [{"id": 1, "v": "{NaN,1.50}"}], numerics=nums)
    assert diff_rows([{"id": 1, "v": "{NaN,1.5}"}], [{"id": 1, "v": [0.0, 1.5]}], numerics=nums), "an array NaN read back as 0.0 is a difference"
    assert diff_rows([{"id": 1, "v": "{{1,2},{3,4}}"}], [{"id": 1, "v": "{{1,2},{3,5}}"}], numerics=nums)
    assert numeric_value("{1,") == "{1,", "an unbalanced array literal is compared as text"
    assert canon("09:08:07.987654") == canon(dt.time(9, 8, 7, 987654))
    assert canon("100:00:00") != canon(dt.time(4, 0)), "a MySQL TIME past 24h must not match its wrap"
    assert canon("-01:30:00") == canon(-dt.timedelta(hours=1, minutes=30))
    assert not diff_rows([{"id": 1, "b": b"\xff"}], [{"id": 1, "b": 255}], bits=frozenset({"b"}))
    assert canon("00:00:00") == canon("PT0S"), "a zero interval read as clock text or as ISO is one value"
    assert canon("2035-08-07 09:08:07.1234567") != canon(dt.datetime(2035, 8, 7, 9, 8, 7, 123456)), \
        "a 7th fractional digit the delivery truncated is a difference"
    assert canon("2035-08-07 09:08:07.123456789") != canon("2035-08-07 09:08:07.123456"), "nanoseconds must count"
    assert canon("2035-08-07 09:08:07.123456") == canon(t.replace(microsecond=123456)), "text and datetime are one value"
    assert canon("2035-08-07 11:08:07.5+02") == canon("2035-08-07 09:08:07.500"), "an offset is applied, trailing zeros are not digits"
    assert canon("09:08:07.1234567") != canon("09:08:07.123456"), "a TIME's 7th digit must count"
    assert canon("PT0.0000001S") != canon("PT0S"), "a 100ns interval is not zero"
    assert canon("-0001-06-15 00:00:00") == canon("0001-06-15 (BC) 00:00:00"), "Oracle and DuckDB spell 1 BC differently"
    assert canon("-0001-06-15T00:00:00") == canon("0001-06-15 (BC) 00:00:00"), "an ISO `T` separator is not a difference"
    assert canon("-0001-06-15 00:00:00") != canon("0001-06-15 00:00:00"), "BC is not AD"
    assert canon("P1D") != canon("24:00:00"), "one day and 24 hours differ in PostgreSQL interval semantics"
    good = {"run_ids": ["r"], "source": 3, "manifest": 3, "footers": 3, "metrics": 3, "file_log": 3,
            "loaded": 3, "warehouse": 3, "undeclared": [], "missing": []}
    assert not chain_disagreements(good)
    for k in ("manifest", "footers", "metrics", "file_log", "loaded", "warehouse"):
        assert chain_disagreements({**good, k: 4}), f"a wrong {k} must be a disagreement"
    assert chain_disagreements({**good, "undeclared": ["x"]})
    assert chain_disagreements({**good, "run_ids": []})
    assert chain_disagreements({**good, **{k: 0 for k in good if k not in ("run_ids", "undeclared", "missing")}})
    from .scenarios import success_part_names

    parts = [{"path": "a.parquet", "status": "committed"}, {"path": "b.parquet", "status": "rejected"}]
    assert success_part_names({"status": "success", "parts": parts}) == ["a.parquet"]
    for st in ("failed", "interrupted", "running", "Failed"):
        assert success_part_names({"status": st, "parts": parts}) == [], f"a {st} manifest delivers nothing"
    from .duck import Oracle

    with Oracle() as ora:
        ora.db.sql("CREATE TEMP TABLE s (id INTEGER, v DATE)")
        narrow, wide = "(SELECT 1 AS id)", "(SELECT 1 AS id, 2 AS extra)"
        assert tuple_mismatches(ora, narrow, wide) == (0, ["extra (destination only)"]) and tuple_mismatches(ora, wide, narrow) == (0, ["extra (source only)"])
        ora.db.sql("INSERT INTO s VALUES (1, DATE '1999-09-09'), (2, DATE '1999-09-09'), (3, DATE '1999-09-09'), (4, DATE '1999-09-09')")
        ora.db.sql(f"CREATE TEMP TABLE {SOURCE_DATE_TEXT} (id INTEGER, v VARCHAR)")
        ora.db.sql(f"INSERT INTO {SOURCE_DATE_TEXT} VALUES (1, '2026-01-02'), (2, '2026-00-00'), (3, '0000-00-00'), (4, NULL)")
        dates = [("v", "DATE")]
        rows = fetch(ora, source_select(ora, "s", dates))
        assert [r["v"] for r in rows] == [dt.date(2026, 1, 2), None, None, None], "a calendar date is read, a non-calendar one is NULL"
        lost = lost_values(ora, dates, rows)
        assert lost == {"v": [(2, "2026-00-00"), (3, "0000-00-00")]}, "every non-calendar text is a lost value, a source NULL is not"
        assert graded_losses(lost, frozenset({"v"})) == {"v": 2}, "a declared column counts every zero or partial date"
        try:
            graded_losses(lost, frozenset())
        except OracleReadLost:
            pass
        else:
            raise AssertionError("an undeclared column holding a non-calendar date is an oracle error")
    import oracledb

    class Cursor:
        """A cursor of 200 rows with a CLOB column whose fetchall is forbidden."""

        description = [("ID", oracledb.DB_TYPE_NUMBER), ("V", oracledb.DB_TYPE_CLOB)]
        arraysize = 5000
        left = 200

        def parse(self, sql):
            pass

        def execute(self, sql):
            pass

        def fetchall(self):
            raise AssertionError("fetchall holds the whole table")

        def fetchmany(self):
            n, self.left = min(self.arraysize, self.left), self.left - min(self.arraysize, self.left)
            return [(i, None if i == 0 else "x", 0 if i == 0 else 1) for i in range(n)]

    @contextlib.contextmanager
    def fake_cursor(url):
        yield Cursor()

    real_cursor, globals()["_oracle_cursor"] = _oracle_cursor, fake_cursor
    try:
        with oracle_batches("", "SELECT id, v FROM t") as (names, batches):
            sizes = [len(b) for b in batches]
        names, rows = oracle_result("", "SELECT id, v FROM t")
    finally:
        globals()["_oracle_cursor"] = real_cursor
    assert names == ["ID", "V"] and len(rows) == 200 and rows[0] == (0, ""), "an empty CLOB is '', not NULL"
    assert sizes == [ORACLE_LOB_BATCH_ROWS] * 3 + [8], f"a LOB table is read {ORACLE_LOB_BATCH_ROWS} rows at a time: {sizes}"
    print("value_diff self-test ok")


def _cli(argv: list[str]) -> int:
    """`bigquery <engine> <source-url> <dataset> <source-table> <warehouse-table>` → JSON `{rows, diffs}` on stdout."""
    import argparse

    parser = argparse.ArgumentParser(prog="value_diff")
    command = parser.add_subparsers(required=True).add_parser("bigquery")
    for name in ("engine", "url", "dataset", "table", "warehouse_table"):
        command.add_argument(name)
    rows, diffs = compare_to_bigquery(**vars(parser.parse_args(argv)))
    print(json.dumps({"rows": rows, "diffs": diffs}))
    return 0


if __name__ == "__main__":
    import sys

    if len(sys.argv) > 1:
        raise SystemExit(_cli(sys.argv[1:]))
    _self_test()
