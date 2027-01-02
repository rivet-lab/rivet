"""The one table the performance checks read, `rivet_perf`: the same rows on every engine, written from dev/stand/perf_table.yaml (ADR-0043 H14)."""

from __future__ import annotations

import datetime as dt
import functools
import hashlib
import json
import sys
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlsplit

from ..pytools.engines import Engine
from ..pytools.per_engine import PerEngine
from . import core, engines

SPEC = core.ROOT / "dev" / "stand" / "perf_table.yaml"
SEEDS = core.ROOT / "seeds" / "perf"
_LETTERS = "abcdefghijklmnopqrstuvwxyz0123456789"
#: The fixed text the long text column cuts its windows from.
FILLER = "".join(_LETTERS[b % 36] for n in range(32) for b in hashlib.sha256(str(n).encode()).digest())
#: Every row whose id leaves 1 by this number is compared value by value.
SAMPLE = 997


@functools.cache
def spec() -> dict:
    """The parsed spec."""
    return core.read_yaml(SPEC)


def table() -> str:
    """The table's name."""
    return spec()["table"]


def row_count() -> int:
    """The rows the table holds."""
    return spec()["rows"]


def streams_many(engine: str) -> bool:
    """Whether one change stream of rivet reads several tables of `engine`."""
    return spec()["engines"][engine].get("tables_in_a_stream") != 1


def native(engine: str, name: str) -> str:
    """`name` as the engine's catalog holds it."""
    return Engine.of(engine).stored(name)


def key(engine: str) -> str:
    """The id of an exported row, as DuckDB reads it from rivet's files."""
    return f"CAST({Engine.of(engine).row_key} AS BIGINT)"


def _columns(engine: str, captured: bool) -> dict[str, list[str]]:
    """The type and the expression of each column; a `captured` table leaves out those rivet's CDC refuses on the engine."""
    e = spec()["engines"][engine]
    return {c: v for c, v in e["columns"].items() if not (captured and c in e.get("not_captured", ()))}


def _values(engine: str, captured: bool = False) -> list[str]:
    """The expression of each column of row `i`, in column order."""
    e, nulls = spec()["engines"][engine], spec()["nulls"]
    plain = {c: x.format(k=FILLER) for c, (_, x) in _columns(engine, captured).items()}
    return [e["or_null"].format(r=nulls[c], x=x) if c in nulls else x for c, x in plain.items()]


_JS_HEAD = """var D = db.getSiblingDB("rivet");

// Drops collection `name`, then inserts the documents make(1..count) in batches of `batch`.
function fill(name, count, make, batch) {
  var c = D.getCollection(name);
  c.drop();
  for (var from = 1; from <= count; from += batch) {
    var docs = [];
    for (var i = from; i < from + batch && i <= count; i++) { docs.push(make(i)); }
    c.insertMany(docs, {ordered: false});
  }
  return c;
}
"""


class Form(PerEngine):
    """How one engine's table is written, made, dropped and read back; the defaults are those of a SQL engine DuckDB attaches."""

    suffix = "sql"

    def names(self, columns: dict[str, list[str]]) -> list[str]:
        """The name of each of the spec's columns in the table."""
        return list(columns)

    def drop(self, name: str) -> str:
        """The statement that removes table `name`."""
        return f"DROP TABLE IF EXISTS {name};"

    def create(self, name: str, filled: list[str], captured: bool) -> list[str]:
        """The statements that make table `name` anew and run `filled`."""
        e = spec()["engines"][self.engine]
        columns = ", ".join(f"{c} {t}{' PRIMARY KEY' if c == 'id' else '' if c in spec()['nulls'] else ' NOT NULL'}" for c, (t, _) in _columns(self.engine, captured).items())
        capture = [s.format(t=name) for s in e.get("capture", ())] if captured else []
        return [self.drop(name)[:-1], f"CREATE TABLE {name} ({columns})", *filled, e["after"].format(t=name, T=name.upper()), *capture]

    def sampled(self, url: str, name: str, columns: list[str]) -> tuple[int, list[tuple]]:
        """The rows `name` holds and, by id, every row whose id leaves 1 by `SAMPLE`, read by DuckDB or the engine's Python driver and never by rivet."""
        from .duck import Oracle
        from .value_diff import source_attach

        attach, schema = source_attach(self.engine, url)
        with Oracle(**attach) as ora:
            ora.db.sql("SET TimeZone = 'UTC'")
            listed = ", ".join(["id", "updated_at", *columns])
            return ora.scalar(f"SELECT COUNT(*) FROM {schema}.{name}"), ora.rows(f"SELECT {listed} FROM {schema}.{name} WHERE id % {SAMPLE} = 1 ORDER BY id")

    def seed(self, words: str) -> str:
        """The text of the seed file, headed by `words`."""
        return f"-- {words}\n" + "".join(f"{s};\n" for s in create(self.engine, table(), row_count()))


class PostgresForm(Form):
    """PostgreSQL."""

    engine = "postgres"


class MySqlForm(Form):
    """MySQL."""

    engine = "mysql"


class SqlServerForm(Form):
    """SQL Server."""

    engine = "mssql"


class OracleForm(Form):
    """Oracle, which DuckDB does not attach."""

    engine = "oracle"

    def sampled(self, url: str, name: str, columns: list[str]) -> tuple[int, list[tuple]]:
        """Through python-oracledb."""
        import oracledb

        u, listed = urlsplit(url), ", ".join(["id", "updated_at", *columns])
        with oracledb.connect(user=unquote(u.username or ""), password=unquote(u.password or ""), dsn=f"{u.hostname}:{u.port}{u.path}") as conn, conn.cursor() as cur:
            n = cur.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
            return n, [tuple(r) for r in cur.execute(f"SELECT {listed} FROM {name} WHERE MOD(id, {SAMPLE}) = 1 ORDER BY id")]


class MongoForm(Form):
    """A collection: its fields carry the spec's type words as names, and nothing declares it."""

    engine = "mongo"
    suffix = "js"

    def names(self, columns: dict[str, list[str]]) -> list[str]:
        """The field each column is written to."""
        return [field for field, _ in columns.values()]

    def drop(self, name: str) -> str:
        """Drop the collection."""
        return f"db.{name}.drop();"

    def create(self, name: str, filled: list[str], captured: bool) -> list[str]:
        """Only a captured collection is made before its first document."""
        return [self.drop(name)[:-1], *([spec()["engines"][self.engine]["create"].format(t=name)] if captured else []), *filled]

    def sampled(self, url: str, name: str, columns: list[str]) -> tuple[int, list[tuple]]:
        """Through pymongo."""
        import pymongo

        with pymongo.MongoClient(url) as client:
            docs = client.get_default_database("rivet")[name]
            found = docs.find({"$expr": {"$eq": [{"$mod": ["$_id", SAMPLE]}, 1]}}).sort("_id")
            return docs.count_documents({}), [(d["_id"], d["updated_at"], *(d[c] for c in columns)) for d in found]

    def seed(self, words: str) -> str:
        """A mongosh script."""
        fields = ",\n    ".join(f"{n}: {v}" for n, v in zip(self.names(spec()["engines"][self.engine]["columns"]), _values(self.engine)))
        return f'// {words}\n{_JS_HEAD}\nfill("{table()}", {row_count()}, function (i) {{\n  return {{\n    {fields}}};\n}}, 10000);\n'


def append(engine: str, name: str, lo: int, hi: int, captured: bool = False) -> list[str]:
    """The statements that add rows `lo`..`hi` to table `name`."""
    e, values = spec()["engines"][engine], _values(engine, captured)
    names = Form.of(engine).names(_columns(engine, captured))
    body = e["insert"].format(t=name, lo=lo, hi=hi, n=hi - lo + 1, cols=", ".join(names), vals=",\n".join(values),
                              fields=", ".join(f"{n}: {v}" for n, v in zip(names, values)))
    return [*([e["before"]] if "before" in e else []), body]


def drop(engine: str, name: str) -> str:
    """The statement that removes table `name`."""
    return Form.of(engine).drop(name)


def changes(engine: str, name: str, lo: int, hi: int) -> list[str]:
    """The statements that update every tenth and delete every seventeenth of rows `lo`..`hi`."""
    return [s.format(t=name, lo=lo, hi=hi) for s in spec()["engines"][engine]["changes"]]


def fresh(engine: str, name: str) -> list[str]:
    """The statements that take from the server what an earlier reader of the same changes of table `name` left it."""
    return [s.format(t=name) for s in spec()["engines"][engine].get("fresh", ())]


def released(engine: str, name: str) -> list[str]:
    """The statements that end the capture of table `name` before it is dropped."""
    return [s.format(t=name) for s in spec()["engines"][engine].get("release", ())]


def create(engine: str, name: str, rows: int, captured: bool = False) -> list[str]:
    """The statements that make table `name` anew with rows 1..`rows`, none of them when `rows` is 0; a `captured` one is ready for a CDC stream."""
    return Form.of(engine).create(name, append(engine, name, 1, rows, captured) if rows else [], captured)


def run(engine: str, url: str, statements: list[str]) -> str:
    """Run `statements` through the engine's own client in one session; the client's words when one is refused, else ""."""
    p = engines.sql(engine, url, "".join(f"{s};\n" for s in statements))
    return "" if p.ok else (p.stderr or p.stdout or f"exit {p.returncode}").strip()[-600:]


def expected_row(i: int) -> dict[str, object]:
    """Row `i` as Python values, computed without any engine; the second opinion the read-back compares with."""
    start = dt.datetime(2000, 1, 1)
    moment = start + dt.timedelta(seconds=7 * i, milliseconds=i % 1000)
    row = {
        "id": i,
        "updated_at": dt.datetime(2026, 1, 1) + dt.timedelta(seconds=i),
        "c_int": i * 7919 % 2000003 - 1000001,
        "c_bigint": i * 1000000007,
        "c_decimal": Decimal(i % 10**8) + Decimal(i % 10**4).scaleb(-4),
        "c_text_short": f"k{i:015d}",
        "c_text_long": f"{i:020d}{FILLER[i * 37 % 509:][:492]}",
        "c_ts": moment,
        "c_tstz": moment,
        "c_date": (start + dt.timedelta(days=i % 36524)).date(),
        "c_bool": i % 3 == 0,
        "c_json": {"g": i % 97, "k": i},
        "c_binary": i.to_bytes(8, "big") + (i * 2654435761).to_bytes(8, "big"),
    }
    return {c: None if spec()["nulls"].get(c) == i % 10 else v for c, v in row.items()}


def _plain(column: str, value: object) -> object:
    """A value as a client returned it, in the form `expected_row` holds."""
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        value = value.astimezone(dt.timezone.utc).replace(tzinfo=None) if value.tzinfo else value
        return value.date() if column == "c_date" else value
    if column == "c_json":
        return json.loads(value) if isinstance(value, str) else {k: int(v) for k, v in dict(value).items()}
    if column == "c_bool":
        return bool(value)
    if column == "c_binary":
        return bytes(value)
    if column == "c_decimal":
        return Decimal(str(value)).quantize(Decimal("0.0001"))
    return int(value) if isinstance(value, (int, Decimal)) else value


def problems(engine: str, url: str, name: str, rows: int) -> list[str]:
    """What table `name` holds that the spec does not say: a row count, a missing sampled row, or a sampled value."""
    held, sample = Form.of(engine).sampled(url, name, list(spec()["nulls"]))
    out = [] if held == rows else [f"{engine}: {name} holds {held} rows, the spec writes {rows}"]
    wanted = [expected_row(i) for i in range(1, rows + 1, SAMPLE)]
    if [int(r[0]) for r in sample] != [w["id"] for w in wanted]:
        return [*out, f"{engine}: {name} lacks sampled rows: {len(sample)} of {len(wanted)}"]
    for row, want in zip(sample, wanted):
        for (column, value), got in zip(want.items(), row):
            if (got := _plain(column, got)) != value:
                out.append(f"{engine}: {name} row {want['id']}, {column}: {got!r}, the spec writes {value!r}")
    return out


@functools.cache
def unfit(engine: str, url: str) -> str:
    """Why `rivet_perf` behind `url` cannot be measured on, "" when it holds the spec's rows."""
    try:
        return "; ".join(problems(engine, url, table(), row_count())[:3])
    except Exception as why:
        return f"{engine}: {table()} cannot be read ({str(why)[:200]}): python3 -m dev.pytools.stand_seed --load-absent"


def seed_path(engine: str) -> Path:
    """The committed seed file of one engine."""
    return SEEDS / f"{engine}.{Form.of(engine).suffix}"


def seed(engine: str) -> str:
    """The text of one engine's seed file."""
    words = "Generated by dev/release_oracle/perf_table.py --write from dev/stand/perf_table.yaml; do not edit."
    return Form.of(engine).seed(words)


def self_test() -> None:
    """The committed seed files are what the spec writes, in lines sqlplus reads, and a row is NULL in the columns the spec says."""
    for engine in spec()["engines"]:
        path, want = seed_path(engine), seed(engine)
        assert path.is_file() and path.read_text() == want, f"{path.relative_to(core.ROOT)} is not what the spec writes: python3 -m dev.release_oracle.perf_table --write"
        assert max(map(len, want.splitlines())) < 2499, f"{engine}: a line is longer than sqlplus reads"
        columns = list(spec()["engines"][engine]["columns"])
        assert columns == list(expected_row(1)), f"{engine}: the spec's columns are not the expected row's: {columns}"
    assert [c for c, v in expected_row(20).items() if v is None] == ["c_json", "c_binary"] and expected_row(21)["c_int"] is None
    print(f"perf_table self-test ok: {row_count()} rows of {len(expected_row(1))} columns on {len(spec()['engines'])} engines")


def main(argv: list[str]) -> int:
    """`--write` the seed files, `--read-back` every engine of the stand, or `--self-test`."""
    if "--write" in argv:
        SEEDS.mkdir(exist_ok=True)
        for engine in spec()["engines"]:
            seed_path(engine).write_text(seed(engine))
    elif "--read-back" in argv:
        from .typed_seed import stand_url

        found = [p for engine in spec()["engines"] for p in problems(engine, stand_url(engine), table(), row_count())]
        print("\n".join(found) or f"{table()} holds the spec's rows on every engine")
        return 1 if found else 0
    else:
        self_test()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
