"""The one performance table `rivet_perf`, the same rows on every engine, generated from the row number alone (ADR-0043 H14)."""

from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import json
import re
import sys
from collections.abc import Iterator

from .live_owners import SOURCE_ENGINES

TABLE = "rivet_perf"
DELTA_TABLE = "rivet_perf_delta"
HEAD_VIEW = "rivet_perf_head"
N = 1_000_000
DELTA = N // 4
HEAD = 10_000
PARTS = 8
CHUNK = 100_000
SAMPLE_EVERY = 997
_LETTERS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
_EPOCH = dt.datetime(2000, 1, 1)
_START = dt.datetime(2026, 1, 1)


def _filler(length: int) -> str:
    """The fixed ASCII text the long text column is cut from, by a linear congruential step."""
    out, x = [], 20261227
    for _ in range(length):
        x = (x * 1103515245 + 12345) & 0x7FFFFFFF
        out.append(_LETTERS[(x >> 16) % len(_LETTERS)])
    return "".join(out)


K = _filler(1024)


@dataclasses.dataclass(frozen=True)
class Column:
    """One column, and the residue of `i mod 10` that is NULL."""

    name: str
    null_at: int | None


@dataclasses.dataclass(frozen=True)
class Dialect:
    """How one SQL engine spells the table: a value as text, the SHA-256 of a text, and per column its type, its value of `i` and the text the fingerprint reads."""

    text: str
    digest: str
    columns: dict[str, tuple[str, str, str]]


COLUMNS = (
    Column("id", None),
    Column("updated_at", None),
    Column("c_int", 1),
    Column("c_bigint", 2),
    Column("c_decimal", 3),
    Column("c_text_short", 4),
    Column("c_text_long", 5),
    Column("c_ts", 6),
    Column("c_tstz", 7),
    Column("c_date", 8),
    Column("c_bool", 9),
    Column("c_json", 0),
    Column("c_binary", 0),
)
SUMMED = ("id", "c_int", "c_bigint", "c_decimal")


def _dialects() -> dict[str, Dialect]:
    """The spec of `rivet_perf` on each SQL engine."""
    return {
        "postgres": Dialect("({})::text", "encode(sha256(convert_to({}, 'UTF8')), 'hex')", {
            "id": ("BIGINT PRIMARY KEY", "i", "id::text"),
            "updated_at": ("TIMESTAMP NOT NULL", "TIMESTAMP '2026-01-01' + i * INTERVAL '1 second'", "to_char(updated_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.US')"),
            "c_int": ("INTEGER", "((i * 7919) % 2000003 - 1000001)::int", "c_int::text"),
            "c_bigint": ("BIGINT", "i * 1000000007", "c_bigint::text"),
            "c_decimal": ("NUMERIC(18,4)", "(i % 100000000) + (i % 10000)::numeric / 10000", "c_decimal::text"),
            "c_text_short": ("VARCHAR(50)", "'k' || lpad(i::text, 15, '0')", "c_text_short"),
            "c_text_long": ("TEXT", f"lpad(i::text, 20, '0') || substr('{K}', ((i * 37) % 509 + 1)::int, 492)", "c_text_long"),
            "c_ts": ("TIMESTAMP", "TIMESTAMP '2000-01-01' + (i * 7000 + i % 1000) * INTERVAL '1 millisecond'", "to_char(c_ts, 'YYYY-MM-DD\"T\"HH24:MI:SS.US')"),
            "c_tstz": ("TIMESTAMPTZ", "TIMESTAMPTZ '2000-01-01 00:00:00+00' + (i * 7000 + i % 1000) * INTERVAL '1 millisecond'", "to_char(c_tstz AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US') || 'Z'"),
            "c_date": ("DATE", "DATE '2000-01-01' + (i % 36524)::int", "to_char(c_date, 'YYYY-MM-DD')"),
            "c_bool": ("BOOLEAN", "i % 3 = 0", "c_bool::text"),
            "c_json": ("JSONB", "jsonb_build_object('g', i % 97, 'k', i)", "replace(c_json::text, ' ', '')"),
            "c_binary": ("BYTEA", "decode(lpad(to_hex(i), 16, '0') || lpad(to_hex(i * 2654435761), 16, '0'), 'hex')", "encode(c_binary, 'hex')"),
        }),
        "mysql": Dialect("CAST({} AS CHAR)", "SHA2({}, 256)", {
            "id": ("BIGINT PRIMARY KEY", "i", "CAST(id AS CHAR)"),
            "updated_at": ("DATETIME(6) NOT NULL", "TIMESTAMPADD(SECOND, i, '2026-01-01 00:00:00.000000')", "DATE_FORMAT(updated_at, '%Y-%m-%dT%H:%i:%s.%f')"),
            "c_int": ("INT", "(i * 7919) % 2000003 - 1000001", "CAST(c_int AS CHAR)"),
            "c_bigint": ("BIGINT", "i * 1000000007", "CAST(c_bigint AS CHAR)"),
            "c_decimal": ("DECIMAL(18,4)", "(i % 100000000) + (i % 10000) / 10000", "CAST(c_decimal AS CHAR)"),
            "c_text_short": ("VARCHAR(50)", "CONCAT('k', LPAD(i, 15, '0'))", "c_text_short"),
            "c_text_long": ("TEXT", f"CONCAT(LPAD(i, 20, '0'), SUBSTR('{K}', (i * 37) % 509 + 1, 492))", "c_text_long"),
            "c_ts": ("DATETIME(6)", "TIMESTAMPADD(MICROSECOND, (i * 7000 + i % 1000) * 1000, '2000-01-01 00:00:00.000000')", "DATE_FORMAT(c_ts, '%Y-%m-%dT%H:%i:%s.%f')"),
            "c_tstz": ("TIMESTAMP(6) NULL", "TIMESTAMPADD(MICROSECOND, (i * 7000 + i % 1000) * 1000, '2000-01-01 00:00:00.000000')", "CONCAT(DATE_FORMAT(c_tstz, '%Y-%m-%dT%H:%i:%s.%f'), 'Z')"),
            "c_date": ("DATE", "TIMESTAMPADD(DAY, i % 36524, '2000-01-01')", "DATE_FORMAT(c_date, '%Y-%m-%d')"),
            "c_bool": ("BOOLEAN", "i % 3 = 0", "IF(c_bool, 'true', 'false')"),
            "c_json": ("JSON", "JSON_OBJECT('g', i % 97, 'k', i)", "REPLACE(CAST(c_json AS CHAR), ' ', '')"),
            "c_binary": ("VARBINARY(255)", "UNHEX(CONCAT(LPAD(HEX(i), 16, '0'), LPAD(HEX(i * 2654435761), 16, '0')))", "LOWER(HEX(c_binary))"),
        }),
        "mssql": Dialect("CAST({} AS VARCHAR(60))", "LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', CAST({} AS VARCHAR(MAX))), 2))", {
            "id": ("BIGINT NOT NULL PRIMARY KEY", "i", "CAST(id AS VARCHAR(20))"),
            "updated_at": ("DATETIME2(6) NOT NULL", "DATEADD(SECOND, i, CAST('2026-01-01' AS DATETIME2(6)))", "FORMAT(updated_at, 'yyyy-MM-ddTHH:mm:ss.ffffff')"),
            "c_int": ("INT", "(i * 7919) % 2000003 - 1000001", "CAST(c_int AS VARCHAR(20))"),
            "c_bigint": ("BIGINT", "i * 1000000007", "CAST(c_bigint AS VARCHAR(20))"),
            "c_decimal": ("DECIMAL(18,4)", "(i % 100000000) + CAST(i % 10000 AS DECIMAL(18,4)) / 10000", "CAST(c_decimal AS VARCHAR(30))"),
            "c_text_short": ("VARCHAR(50)", "'k' + RIGHT(REPLICATE('0', 15) + CAST(i AS VARCHAR(20)), 15)", "c_text_short"),
            "c_text_long": ("VARCHAR(MAX)", f"RIGHT(REPLICATE('0', 20) + CAST(i AS VARCHAR(20)), 20) + SUBSTRING('{K}', (i * 37) % 509 + 1, 492)", "CAST(c_text_long AS VARCHAR(600))"),
            "c_ts": ("DATETIME2(6)", "DATEADD(MILLISECOND, i % 1000, DATEADD(SECOND, i * 7, CAST('2000-01-01' AS DATETIME2(6))))", "FORMAT(c_ts, 'yyyy-MM-ddTHH:mm:ss.ffffff')"),
            "c_tstz": ("DATETIMEOFFSET(6)", "TODATETIMEOFFSET(DATEADD(MILLISECOND, i % 1000, DATEADD(SECOND, i * 7, CAST('2000-01-01' AS DATETIME2(6)))), '+00:00')", "FORMAT(SWITCHOFFSET(c_tstz, '+00:00'), 'yyyy-MM-ddTHH:mm:ss.ffffff') + 'Z'"),
            "c_date": ("DATE", "DATEADD(DAY, i % 36524, CAST('2000-01-01' AS DATE))", "CONVERT(VARCHAR(10), c_date, 23)"),
            "c_bool": ("BIT", "CASE WHEN i % 3 = 0 THEN 1 ELSE 0 END", "IIF(c_bool = 1, 'true', 'false')"),
            "c_json": ("NVARCHAR(MAX)", "CONCAT(N'{\"g\":', i % 97, N',\"k\":', i, N'}')", "CAST(c_json AS VARCHAR(60))"),
            "c_binary": ("VARBINARY(16)", "CAST(i AS BINARY(8)) + CAST(i * CAST(2654435761 AS BIGINT) AS BINARY(8))", "LOWER(CONVERT(VARCHAR(32), c_binary, 2))"),
        }),
        "oracle": Dialect("TO_CHAR({})", "LOWER(RAWTOHEX(STANDARD_HASH({}, 'SHA256')))", {
            "id": ("NUMBER(18) PRIMARY KEY", "i", "TO_CHAR(id)"),
            "updated_at": ("TIMESTAMP(6) NOT NULL", "TIMESTAMP '2026-01-01 00:00:00' + NUMTODSINTERVAL(i, 'SECOND')", "TO_CHAR(updated_at, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF6')"),
            "c_int": ("NUMBER(9)", "MOD(i * 7919, 2000003) - 1000001", "TO_CHAR(c_int)"),
            "c_bigint": ("NUMBER(18)", "i * 1000000007", "TO_CHAR(c_bigint)"),
            "c_decimal": ("NUMBER(18,4)", "MOD(i, 100000000) + MOD(i, 10000) / 10000", "TO_CHAR(c_decimal, 'FM99999999999990.0000')"),
            "c_text_short": ("VARCHAR2(50)", "'k' || LPAD(TO_CHAR(i), 15, '0')", "c_text_short"),
            "c_text_long": ("VARCHAR2(4000)", f"LPAD(TO_CHAR(i), 20, '0') || SUBSTR('{K}', MOD(i * 37, 509) + 1, 492)", "c_text_long"),
            "c_ts": ("TIMESTAMP(6)", "TIMESTAMP '2000-01-01 00:00:00' + NUMTODSINTERVAL(i * 7 + MOD(i, 1000) / 1000, 'SECOND')", "TO_CHAR(c_ts, 'YYYY-MM-DD\"T\"HH24:MI:SS.FF6')"),
            "c_tstz": ("TIMESTAMP(6) WITH TIME ZONE", "FROM_TZ(TIMESTAMP '2000-01-01 00:00:00' + NUMTODSINTERVAL(i * 7 + MOD(i, 1000) / 1000, 'SECOND'), '+00:00')", "TO_CHAR(c_tstz AT TIME ZONE '+00:00', 'YYYY-MM-DD\"T\"HH24:MI:SS.FF6') || 'Z'"),
            "c_date": ("DATE", "DATE '2000-01-01' + MOD(i, 36524)", "TO_CHAR(c_date, 'YYYY-MM-DD')"),
            "c_bool": ("BOOLEAN", "CASE WHEN MOD(i, 3) = 0 THEN TRUE ELSE FALSE END", "CASE WHEN c_bool THEN 'true' ELSE 'false' END"),
            "c_json": ("JSON", "JSON('{\"g\":' || MOD(i, 97) || ',\"k\":' || i || '}')", "JSON_SERIALIZE(c_json)"),
            "c_binary": ("RAW(16)", "HEXTORAW(LPAD(TO_CHAR(i, 'FMXXXXXXXXXXXXXXXX'), 16, '0') || LPAD(TO_CHAR(i * 2654435761, 'FMXXXXXXXXXXXXXXXX'), 16, '0'))", "LOWER(RAWTOHEX(c_binary))"),
        }),
    }


DIALECTS = _dialects()


def value_row(i: int) -> dict[str, object]:
    """Row `i` as Python values, the reference every engine is held to."""
    ts = _EPOCH + dt.timedelta(seconds=7 * i, milliseconds=i % 1000)
    row: dict[str, object] = {
        "id": i,
        "updated_at": _START + dt.timedelta(seconds=i),
        "c_int": i * 7919 % 2000003 - 1000001,
        "c_bigint": i * 1000000007,
        "c_decimal": f"{i % 10**8}.{i % 10**4:04d}",
        "c_text_short": f"k{i:015d}",
        "c_text_long": f"{i:020d}{K[i * 37 % 509:][:492]}",
        "c_ts": ts,
        "c_tstz": ts.replace(tzinfo=dt.timezone.utc),
        "c_date": (_EPOCH + dt.timedelta(days=i % 36524)).date(),
        "c_bool": i % 3 == 0,
        "c_json": {"g": i % 97, "k": i},
        "c_binary": i.to_bytes(8, "big") + (i * 2654435761).to_bytes(8, "big"),
    }
    return {c.name: None if c.null_at == i % 10 else row[c.name] for c in COLUMNS}


def canonical(row: dict[str, object]) -> str:
    """The text of one row the fingerprint hashes."""

    def cell(v: object) -> str:
        if v is None:
            return "\\N"
        if isinstance(v, bool):
            return str(v).lower()
        if isinstance(v, dt.datetime):
            return v.strftime("%Y-%m-%dT%H:%M:%S.%f") + ("Z" if v.tzinfo else "")
        if isinstance(v, bytes):
            return v.hex()
        return json.dumps(v, sort_keys=True, separators=(",", ":")) if isinstance(v, dict) else str(v)

    return "|".join(cell(row[c.name]) for c in COLUMNS)


@dataclasses.dataclass(frozen=True)
class Fingerprint:
    """What a table holds: its rows, the NULLs of each column, the exact sums of the number columns and a hash over a sample of rows."""

    rows: int
    nulls: tuple[int, ...]
    sums: tuple[str, ...]
    sample: str


def sample_hash(row_hashes: list[str]) -> str:
    """One hash over the sampled rows' hashes in id order."""
    return hashlib.sha256("\n".join(row_hashes).encode()).hexdigest()


def expected(lo: int, hi: int) -> Fingerprint:
    """The fingerprint of ids `lo + 1` to `hi`, computed without a server."""
    ids = range(lo + 1, hi + 1)
    sums = {
        "id": sum(ids),
        "c_int": sum(i * 7919 % 2000003 - 1000001 for i in ids if i % 10 != 1),
        "c_bigint": sum(i * 1000000007 for i in ids if i % 10 != 2),
        "c_decimal": sum(i % 10**8 * 10**4 + i % 10**4 for i in ids if i % 10 != 3),
    }
    shown = [str(sums[c]) for c in SUMMED[:3]] + [f"{sums['c_decimal'] // 10**4}.{sums['c_decimal'] % 10**4:04d}"]
    nulls = tuple(0 if c.null_at is None else sum(1 for i in ids if i % 10 == c.null_at) for c in COLUMNS)
    sampled = [hashlib.sha256(canonical(value_row(i)).encode()).hexdigest() for i in ids if i % SAMPLE_EVERY == 1]
    return Fingerprint(len(ids), nulls, tuple(shown), sample_hash(sampled))


def _source(engine: str, lo: int, count: int) -> str:
    """A derived table of the numbers `lo + 1` to `lo + count` as `i`."""
    if engine == "postgres":
        return f"generate_series({lo + 1}::bigint, {lo + count}::bigint) AS s(i)"
    if engine == "oracle":
        return f"(SELECT {lo} + LEVEL AS i FROM dual CONNECT BY LEVEL <= {count})"
    if engine == "mssql":
        return (f"(SELECT TOP ({count}) CAST({lo} + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS BIGINT) AS i "
                "FROM sys.all_objects a CROSS JOIN sys.all_objects b ORDER BY i) AS s")
    digit = "(SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)"
    number = " + ".join(f"d{p}.d * {10**p}" for p in range(5))
    joins = " CROSS JOIN ".join(f"{digit} d{p}" for p in range(5))
    return f"(SELECT CAST({lo + 1} + {number} AS SIGNED) AS i FROM {joins} HAVING i <= {lo + count} ORDER BY i) AS s"


def create_sql(engine: str, table: str) -> str:
    """The `CREATE TABLE` of the spec on one engine."""
    cols = ",\n  ".join(f"{c.name} {DIALECTS[engine].columns[c.name][0]}" for c in COLUMNS)
    return f"CREATE TABLE {table} (\n  {cols}\n)"


def insert_sql(engine: str, table: str, lo: int, count: int) -> str:
    """One `INSERT` of ids `lo + 1` to `lo + count`, at most CHUNK rows."""
    if count > CHUNK:
        raise ValueError(f"{count} rows in one statement, at most {CHUNK}")
    rem = "MOD(i, 10)" if engine == "oracle" else "i % 10"
    cells = ",\n  ".join(
        DIALECTS[engine].columns[c.name][1] if c.null_at is None else f"CASE WHEN {rem} = {c.null_at} THEN NULL ELSE {DIALECTS[engine].columns[c.name][1]} END" for c in COLUMNS)
    return f"INSERT INTO {table} ({', '.join(c.name for c in COLUMNS)})\nSELECT {cells}\nFROM {_source(engine, lo, count)}"


def view_statements(engine: str, n: int) -> Iterator[str]:
    """The small head view and the eight views that share out `rivet_perf`."""
    names = ", ".join(c.name for c in COLUMNS)
    yield f"CREATE VIEW {HEAD_VIEW} AS SELECT {names} FROM {TABLE} WHERE id <= {min(HEAD, n)}"
    for k in range(PARTS):
        yield f"CREATE VIEW {TABLE}_part_{k + 1} AS SELECT {names} FROM {TABLE} WHERE id > {k * n // PARTS} AND id <= {(k + 1) * n // PARTS}"


def _read_statements(engine: str, table: str) -> tuple[str, str]:
    """The totals and the sampled row hashes of `table`, one text column each."""
    text = DIALECTS[engine].text
    wide = "CAST({} AS DECIMAL(38,4))" if engine == "mssql" else "{}"
    total = [text.format("COUNT(*)")] + [text.format(f"COUNT(*) - COUNT({c.name})") for c in COLUMNS]
    money = "TO_CHAR(SUM(c_decimal), 'FM99999999999999999990.0000')" if engine == "oracle" else text.format(f"SUM({wide.format('c_decimal')})")
    whole = "CAST({} AS DECIMAL(38,0))" if engine == "mssql" else "{}"
    total += [text.format(f"SUM({whole.format(c)})") for c in SUMMED[:3]] + [money]

    def join(parts: list[str]) -> str:
        """The parts glued by `|` in the engine's own spelling."""
        if engine == "mysql":
            return f"CONCAT_WS('|', {', '.join(parts)})"
        return (" + '|' + " if engine == "mssql" else " || '|' || ").join(parts)

    null = "'\\\\N'" if engine == "mysql" else "'\\N'"
    row = join([f"CASE WHEN {c.name} IS NULL THEN {null} ELSE {DIALECTS[engine].columns[c.name][2]} END" for c in COLUMNS])
    digest = DIALECTS[engine].digest.format(row)
    rem = f"MOD(id, {SAMPLE_EVERY})" if engine == "oracle" else f"id % {SAMPLE_EVERY}"
    return f"SELECT {join(total)} FROM {table}", f"SELECT {digest} FROM {table} WHERE {rem} = 1 ORDER BY id"


def _answer(engine: str, url: str, statement: str) -> str:
    """What the engine's own client printed for `statement`; a refusal raises."""
    from . import engines

    zone = {"mysql": "SET time_zone = '+00:00'; ", "mssql": "" if statement.startswith("CREATE VIEW") else "SET NOCOUNT ON; "}.get(engine, "")
    p = engines.sql(engine, url, zone + statement)
    if not p.ok:
        raise RuntimeError(f"{engine}: exit {p.returncode}: {(p.stderr or p.stdout or '').strip()[:600]}")
    return p.stdout or ""


def _mongo_fingerprint(url: str, table: str) -> Fingerprint:
    """The fingerprint of a collection, read through mongosh."""
    nulls = ", ".join(f"n{k}: {{$sum: {{$cond: [{{$eq: [{{$type: '${_field(c.name)}'}}, 'null']}}, 1, 0]}}}}" for k, c in enumerate(COLUMNS))
    sums = ", ".join(f"s{k}: {{$sum: {{$toDecimal: '${_field(c)}'}}}}" for k, c in enumerate(SUMMED))
    out = _answer("mongo", url, (
        f"print('T ' + EJSON.stringify(db.{table}.aggregate([{{$group: {{_id: null, n: {{$sum: 1}}, {nulls}, {sums}}}}}]).toArray()[0], {{relaxed: true}}));"
        f"db.{table}.find({{_id: {{$mod: [{SAMPLE_EVERY}, 1]}}}}).sort({{_id: 1}}).forEach(d => print('R ' + EJSON.stringify(d, {{relaxed: false}})))"))
    from bson import json_util

    lines = [line.strip() for line in out.splitlines()]
    total = json.loads(next(line[2:] for line in lines if line.startswith("T ")))
    hashes = [hashlib.sha256(canonical(_from_document(json_util.loads(line[2:]))).encode()).hexdigest() for line in lines if line.startswith("R ")]
    return Fingerprint(total["n"], tuple(total[f"n{k}"] for k in range(len(COLUMNS))),
                       tuple(total[f"s{k}"]["$numberDecimal"] for k in range(len(SUMMED))), sample_hash(hashes))


def _field(column: str) -> str:
    """The document field of a column."""
    return "_id" if column == "id" else column


def _from_document(doc: dict[str, object]) -> dict[str, object]:
    """A document as the values of the reference row."""
    out: dict[str, object] = {}
    for c in COLUMNS:
        v = doc[_field(c.name)]
        if isinstance(v, dt.datetime):
            v = v.replace(tzinfo=dt.timezone.utc if c.name == "c_tstz" else None)
            v = v.date() if c.name == "c_date" and isinstance(v, dt.datetime) else v
        out[c.name] = str(v) if c.name == "c_decimal" and v is not None else v
    return out


def _to_document(i: int) -> dict[str, object]:
    """Row `i` as a document; every field is present and a NULL is a BSON null."""
    from bson import Decimal128, Int64

    row = value_row(i)
    for name in ("id", "c_bigint"):
        row[name] = None if row[name] is None else Int64(int(str(row[name])))
    if row["c_decimal"] is not None:
        row["c_decimal"] = Decimal128(str(row["c_decimal"]))
    if isinstance(day := row["c_date"], dt.date):
        row["c_date"] = dt.datetime(day.year, day.month, day.day)
    return {_field(k): v for k, v in row.items()}


def fingerprint(engine: str, url: str, table: str) -> Fingerprint:
    """What `table` holds, read by the engine's own client."""
    if engine == "mongo":
        return _mongo_fingerprint(url, table)
    totals, sampled = _read_statements(engine, table)
    line = next(x for x in _answer(engine, url, totals).splitlines() if x.count("|") == len(COLUMNS) + len(SUMMED))
    cells = [x.strip() for x in line.split("|")]
    hashes = re.findall(r"\b[0-9a-f]{64}\b", _answer(engine, url, sampled))
    return Fingerprint(int(cells[0]), tuple(map(int, cells[1:1 + len(COLUMNS)])), tuple(cells[1 + len(COLUMNS):]), sample_hash(hashes))


def stored(engine: str, name: str) -> str:
    """How the engine's catalog spells an unquoted `name`."""
    return name.upper() if engine == "oracle" else name


def append(engine: str, url: str, table: str, lo: int, hi: int) -> None:
    """Add ids `lo + 1` to `hi`; every added row has a newer cursor than the rows before it."""
    if engine == "mongo":
        import pymongo

        with pymongo.MongoClient(url) as client:
            for at in range(lo, hi, HEAD):
                client.get_default_database()[table].insert_many([_to_document(i) for i in range(at + 1, min(at + HEAD, hi) + 1)])
        return
    for at in range(lo, hi, CHUNK):
        _answer(engine, url, insert_sql(engine, table, at, min(CHUNK, hi - at)))


def create(engine: str, url: str, table: str, rows: int) -> None:
    """A fresh `table` of the canonical shape holding ids 1 to `rows`."""
    drop(engine, url, table)
    if engine != "mongo":
        _answer(engine, url, create_sql(engine, table))
    append(engine, url, table, 0, rows)


def drop(engine: str, url: str, table: str) -> None:
    """Drop `table` when it is there."""
    _answer(engine, url, f"db.{table}.drop();" if engine == "mongo" else f"DROP TABLE IF EXISTS {table}")


def load(engine: str, url: str, n: int = N) -> None:
    """Create and fill `rivet_perf`, its delta and its views on the server behind `url`; an object that exists already is refused by the server."""
    for table, lo in ((TABLE, 0), (DELTA_TABLE, n)):
        if engine != "mongo":
            _answer(engine, url, create_sql(engine, table))
        append(engine, url, table, lo, lo + n)
    if engine == "mongo":
        _answer(engine, url, f"db.createView('{HEAD_VIEW}', '{TABLE}', [{{$match: {{_id: {{$lte: {min(HEAD, n)}}}}}}}]);")
        return
    for statement in view_statements(engine, n):
        _answer(engine, url, statement)


def problems(engine: str, url: str, n: int = N) -> list[str]:
    """Every part of the fingerprint of either table that differs from the generator's."""
    out = []
    for table, lo in ((TABLE, 0), (DELTA_TABLE, n)):
        want, got = expected(lo, lo + n), fingerprint(engine, url, table)
        out += [f"{engine}: {table}: {f.name}: the server holds {getattr(got, f.name)}, the generator writes {getattr(want, f.name)}"
                for f in dataclasses.fields(Fingerprint) if getattr(got, f.name) != getattr(want, f.name)]
    return out


def main(argv: list[str]) -> int:
    """`load ENGINE URL [N]` or `check ENGINE URL [N]`; the exit status is 1 when the server holds other rows."""
    if len(argv) < 3 or argv[0] not in ("load", "check") or argv[1] not in SOURCE_ENGINES:
        raise SystemExit(main.__doc__)
    engine, url, n = argv[1], argv[2], int(argv[3]) if len(argv) > 3 else N
    if argv[0] == "load":
        load(engine, url, n)
    found = problems(engine, url, n)
    print("\n".join(found) or f"{engine}: {TABLE} and {DELTA_TABLE} hold {n} rows each, equal to the generator's")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
