"""The stand as an operator's second client sees it: five engines with one small table each, ClickHouse and the fake bucket, all read without rivet."""

from __future__ import annotations

import datetime
import decimal
import functools
import json
import re
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterable, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path

from dev.pytools import registry

NULL = "<NULL>"
BUCKET = "operator-walk"
MARKER = "operator_walk_marker"
CLIENT_TIMEOUT = 300
REFUSED_BY_CLIENT = re.compile(r"^(ORA-|SP2-|Msg \d+|ERROR )", re.MULTILINE)

Row = tuple[int, str, decimal.Decimal, str, str]


@dataclass
class Rows:
    """The rows of one table by id, and how many ids came more than once."""

    by_id: dict[int, Row] = field(default_factory=dict)
    duplicates: int = 0

    def __len__(self) -> int:
        return len(self.by_id)


def rows_of(fields: Iterable[Sequence]) -> Rows:
    """`(id, customer_id, name, amount, updated_at, note)` tuples of any reader in one comparable form."""
    out = Rows()
    for raw in fields:
        r = [x.strip() if isinstance(x, str) else x for x in raw]
        key = int(r[0])
        out.duplicates += key in out.by_id
        out.by_id[key] = (int(r[1]), r[2], decimal.Decimal(str(r[3])).normalize(), str(r[4])[:26].ljust(26, "0"), r[5])
    return out


def client(args: Sequence[str], text: str) -> str:
    """The stdout of a database client that reads its statements from stdin; a refusal raises."""
    p = subprocess.run(list(args), input=text, capture_output=True, text=True, check=False, timeout=CLIENT_TIMEOUT)
    if p.returncode or REFUSED_BY_CLIENT.search(p.stdout):
        raise RuntimeError(f"{args[4] if len(args) > 4 else args[0]} refused {text[:200]!r}: {p.stdout[-800:]} {p.stderr[-800:]}")
    return p.stdout


class Statements:
    """The named statements of one file under `sql/`, where the walk's tables and rows are defined."""

    def __init__(self, name: str) -> None:
        path = next((Path(__file__).parent / "sql").glob(f"{name}.*"))
        parts = re.split(r"^(?:--|//) (.+)\n", path.read_text(encoding="utf-8"), flags=re.MULTILINE)
        self.named = {k: v.strip() for k, v in zip(parts[1::2], parts[2::2], strict=True)}

    def __call__(self, name: str, **values: object) -> str:
        """The statement `name` with each `{key}` of `values` filled in."""
        text = self.named[name]
        for key, value in values.items():
            text = text.replace(f"{{{key}}}", str(value))
        return text


class Engine:
    """One source engine: its batch and CDC servers and the dialect of the walk's table."""

    name = ""
    batch = ""
    stream = ""
    #: The name `rivet init` gives an export of table `t`.
    upper = False
    #: The password in the engine's URL, empty when it has none.
    password = "rivet"
    #: Whether `--strict` takes a decimal(12,2) declared float64 as exact.
    decimal_as_float = False
    #: A newer `updated_at` for the rows of batch `k`.
    touched = ""
    #: Whether the engine reports a TRUNCATE in its change stream.
    truncates = True
    #: The flags `rivet cdc` needs beside the table.
    cdc_flags = ""
    #: The keyword the DSN of `dev/correctness/verify_export.py` names the database by, None where it does not read the engine.
    verifier_database: str | None = None
    #: What two streams over the same changes have in common of a delivered row, as DuckDB selects it.
    streamed = "*"
    #: Whether parallel pages of the key are cut at the same keys in every run.
    even_pages = True

    @functools.cached_property
    def statement(self) -> Statements:
        """The statements of this engine."""
        return Statements(self.name)

    def service(self, cdc: bool) -> str:
        """The stand service of the batch or the CDC side."""
        return self.stream if cdc else self.batch

    def url(self, cdc: bool) -> str:
        """The source URL an operator exports as DATABASE_URL."""
        return registry.stand_source(self.service(cdc))["url"]

    def sql(self, text: str, cdc: bool = False) -> str:
        """Run `text` through the engine's own client inside its container."""
        return client(["docker", "exec", "-i", registry.stand_source(self.service(cdc))["container"], *self.client_args()], self.framed(text))

    def client_args(self) -> list[str]:
        """The client's command line."""
        raise NotImplementedError

    def framed(self, text: str) -> str:
        """`text` with the session settings the client needs."""
        return text

    def export(self, table: str) -> str:
        """The export name `rivet init` gives `table`."""
        return table.upper() if self.upper else table

    def cdc_table(self, table: str) -> str:
        """`table` as the CDC commands name it."""
        return table

    def loaded(self, table: str) -> str:
        """The warehouse table a CDC load of `table` fills."""
        return table

    def column(self, name: str) -> str:
        """`name` as the engine stores an unquoted column."""
        return name.upper() if self.upper else name

    def keyset(self, table: str, page: int) -> dict:
        """The export keys of a read of `table` by pages of its key, side by side."""
        return {"table": table, "mode": "chunked", "chunk_by_key": self.column("id"), "chunk_size": page, "parallel": 4}

    def incremental(self, table: str, page: int) -> dict:
        """The export keys of a read of what `table` gained since the last run."""
        return {"query": f"SELECT * FROM {table}", "mode": "incremental", "cursor_column": self.column("updated_at")}

    def drop(self, table: str, cdc: bool = False) -> None:
        """Drop `table` when it exists."""
        self.sql(self.statement("drop", t=table), cdc)

    def forget(self, table: str) -> None:
        """Drop the CDC source `table` and what its streams left on the server."""
        self.drop(table, cdc=True)

    def create(self, table: str, rows: int, cdc: bool = False) -> None:
        """(Re)create `table` with ids 1..`rows` and fresh statistics."""
        self.drop(table, cdc)
        self.sql(self.statement("table", t=table), cdc)
        self.insert(table, 1, rows, cdc)
        if "analyze" in self.statement.named:
            self.sql(self.statement("analyze", t=table), cdc)

    def insert(self, table: str, first: int, last: int, cdc: bool = False) -> None:
        """Add ids `first`..`last`; `updated_at` grows with the id, every fifth note is NULL."""
        if last >= first:
            self.sql(self.statement("insert", t=table, a=first, b=last), cdc)

    def change(self, table: str, k: int, cdc: bool = False) -> None:
        """Insert ids k..k+2, update ids 1 and 2, delete one id between 3 and 52."""
        self.insert(table, k, k + 2, cdc)
        self.sql(self.statement("change", t=table, k=k, gone=3 + k % 50), cdc)

    def rename(self, table: str, to: str) -> None:
        """Rename `table`."""
        self.sql(self.statement("rename", a=table, b=to))

    def rows(self, table: str, cdc: bool = False) -> Rows:
        """Every row of `table` as the engine's own client prints it."""
        return rows_of(line.split("|") for line in self.sql(self.statement("rows", t=table), cdc).splitlines() if line.count("|") == 5)

    def stream_ready(self, table: str) -> None:
        """Make `table` a CDC source."""

    def drop_slots(self, like: str) -> None:
        """Drop what an idle stream named like `like` left on the server."""

    def settle(self) -> None:
        """Wait until the changes already committed are in the change stream."""


class Postgres(Engine):
    """PostgreSQL."""

    name, batch, stream = "postgres", "postgres", "postgres-cdc"
    touched = "timestamp '2026-02-01'+({k}*100+id)*interval '1 second'"
    cdc_flags = " --slot {t}_slot"
    verifier_database = "dbname"

    def client_args(self) -> list[str]:
        """psql, tuples only, stopping at the first error."""
        return ["psql", "-U", "rivet", "-d", "rivet", "-qtA", "-v", "ON_ERROR_STOP=1"]

    def stream_ready(self, table: str) -> None:
        """Drop the idle slots an earlier walk left for `table`."""
        self.drop_slots(f"%{table}%")

    def forget(self, table: str) -> None:
        """Drop the slots of `table` with it."""
        self.drop_slots(f"%{table}%")
        super().forget(table)

    def drop_slots(self, like: str) -> None:
        """Drop the idle replication slots whose name matches `like`."""
        self.sql(self.statement("drop slots", like=like), cdc=True)


class MySql(Engine):
    """MySQL."""

    name, batch, stream = "mysql", "mysql", "mysql-cdc"
    decimal_as_float = True
    touched = "'2026-02-01'+INTERVAL ({k}*100+id) SECOND"
    cdc_flags = " --server-id 990811"
    verifier_database = "database"

    def client_args(self) -> list[str]:
        """mysql, raw rows without a header."""
        return ["mysql", "-uroot", "-privet", "--default-character-set=utf8mb4", "-N", "-B", "-r", "rivet"]


class SqlServer(Engine):
    """SQL Server."""

    name, batch, stream = "mssql", "mssql", "mssql-cdc"
    password = "Rivet_Passw0rd!"
    touched = "DATEADD(second,{k}*100+id,CAST('2026-02-01' AS datetime2(6)))"
    truncates = False
    cdc_flags = " --capture-instance dbo_{t}"

    def client_args(self) -> list[str]:
        """sqlcmd over a file, so a statement of any length and any script reaches it whole."""
        return ["bash", "-c", 'f=$(mktemp); cat > $f; /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -y 0 -f 65001 -d rivet -i $f; r=$?; rm $f; exit $r']

    def framed(self, text: str) -> str:
        """`text` without row counts."""
        return "SET NOCOUNT ON;\n" + text

    def drop(self, table: str, cdc: bool = False) -> None:
        """Drop `table`, its capture instances first."""
        if cdc:
            self.sql(self.statement("end capture", t=table), cdc)
        super().drop(table, cdc)

    def stream_ready(self, table: str) -> None:
        """Enable CDC on the database, on the walk's marker table and on `table`."""
        self.sql(self.statement("capture", t=table, marker=MARKER), cdc=True)
        self.settle()

    def settle(self) -> None:
        """The capture job copies the log in commit order on its own clock: commit a marker row and wait until it is captured."""
        mark = int(self.sql(self.statement("mark", marker=MARKER), cdc=True).split()[0])
        deadline = time.monotonic() + 90
        while not int(self.sql(self.statement("captured", marker=MARKER, mark=mark), cdc=True).split()[0]):
            if time.monotonic() > deadline:
                raise RuntimeError(f"SQL Server's capture job did not copy marker {mark} in 90 s")
            time.sleep(0.5)


class Oracle(Engine):
    """Oracle."""

    name, batch, stream, upper = "oracle", "oracle", "oracle", True
    decimal_as_float = True
    touched = "TIMESTAMP '2026-02-01 00:00:00'+NUMTODSINTERVAL({k}*100+id,'SECOND')"
    #: `low_water` is where the run began to read the redo, not where the change is.
    streamed = "* REPLACE (json_extract_string(__pos, '$.commit_scn') AS __pos)"

    def loaded(self, table: str) -> str:
        """The warehouse table a CDC load of `table` fills: Oracle's carries the schema."""
        return f"RIVET_{table.upper()}"

    def url(self, cdc: bool) -> str:
        """The batch user's URL, or the LogMiner user's on the same server."""
        batch = super().url(False)
        return batch.replace("://rivet:", "://c%23%23rivetcdc:", 1) if cdc else batch

    def client_args(self) -> list[str]:
        """sqlplus in UTF-8."""
        return ["env", "NLS_LANG=AMERICAN_AMERICA.AL32UTF8", "sqlplus", "-s", "-L", "rivet/rivet@//localhost/FREEPDB1"]

    def framed(self, text: str) -> str:
        """`text` printed bare, committed, and stopped at the first error."""
        return ("SET PAGESIZE 0 FEEDBACK OFF HEADING OFF LINESIZE 4000 TRIMSPOOL ON DEFINE OFF\nWHENEVER SQLERROR EXIT FAILURE\n"
                f"{text}\nCOMMIT;\nEXIT\n")

    def cdc_table(self, table: str) -> str:
        """The LogMiner user reads the table of another schema."""
        return f"RIVET.{table}"

    def stream_ready(self, table: str) -> None:
        """Log every column of `table` and let the LogMiner user read it."""
        self.sql(self.statement("capture", t=table))


class Mongo(Engine):
    """MongoDB."""

    name, batch, stream = "mongo", "mongo", "mongo-rs"
    password = ""
    truncates = False
    #: The pages start at keys of a random sample.
    even_pages = False

    def url(self, cdc: bool) -> str:
        """The walk's own database of the server, `directConnection` on the replica set."""
        u = urllib.parse.urlsplit(super().url(cdc))
        return urllib.parse.urlunsplit(u._replace(path="/rivet", query="directConnection=true" if cdc else ""))

    def keyset(self, table: str, page: int) -> dict:
        """MongoDB pages by `_id` inside its one mode; the page size is a source setting."""
        return {"table": table, "mode": "full", "parallel": 4, "source": {self.name: {"page_size": page}}}

    def incremental(self, table: str, page: int) -> dict:
        """MongoDB goes on after the last `_id` it read."""
        return {"table": table, "mode": "full", "source": {self.name: {"page_size": page, "resume": True}}}

    def sql(self, text: str, cdc: bool = False) -> str:
        """Run a mongosh script."""
        return client(["docker", "exec", "-i", registry.stand_source(self.service(cdc))["container"], "mongosh", "--quiet", "rivet", "--eval", text], "")


ENGINES: dict[str, Engine] = {e.name: e() for e in Engine.__subclasses__()}
#: The batch and the CDC service of every engine.
SOURCES = tuple(dict.fromkeys(s for e in ENGINES.values() for s in (e.batch, e.stream)))


def _document(text: str) -> list:
    """The walk's fields of one delivered extended-JSON document."""
    d = json.loads(text)

    def inner(v: object, key: str) -> object:
        """The value under a one-key extended-JSON wrapper."""
        return v[key] if isinstance(v, dict) and key in v else next(iter(v.values())) if isinstance(v, dict) else v

    at = inner(d["updated_at"], "$date")
    if isinstance(at, dict):
        at = datetime.datetime.fromtimestamp(int(next(iter(at.values()))) / 1000, datetime.UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
    stamp = str(at).replace("T", " ").replace("Z", "").replace("+00:00", "")
    return [inner(d["_id"], ""), inner(d["customer_id"], ""), d["name"], inner(d["amount"], "$numberDecimal"), stamp, NULL if d["note"] is None else d["note"]]


def parquet_rows(files: Sequence[str], mongo: bool = False, tail: str = "") -> Rows:
    """The rows of `files` read by DuckDB, `tail` appended to the query."""
    if not files:
        return Rows()
    import duckdb

    with closing(duckdb.connect()) as c:
        c.execute("SET TimeZone='UTC'")
        if mongo:
            got = c.execute(f"SELECT document FROM read_parquet(?,union_by_name=true) {tail}", [list(files)]).fetchall()
            return rows_of(_document(r[0]) for r in got)
        return rows_of(c.execute(
            "SELECT id,customer_id,name,amount::varchar,strftime(updated_at::timestamp,'%Y-%m-%d %H:%M:%S.%f'),coalesce(note,'<NULL>') "
            f"FROM read_parquet(?,union_by_name=true) {tail}", [list(files)]).fetchall())


def http(url: str, data: bytes | None = None, method: str | None = None, headers: dict[str, str] | None = None) -> bytes:
    """One request to a stand service, past any proxy."""
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with closing(opener.open(urllib.request.Request(url, data=data, method=method, headers=headers or {}), timeout=120)) as r:
        return r.read()


class ClickHouse:
    """The warehouse, read over its HTTP interface."""

    @property
    def url(self) -> str:
        """Its HTTP address on the stand."""
        return registry.url_of(registry.stand_entries()["clickhouse"])

    @property
    def netloc(self) -> str:
        """`host:port` of its HTTP address."""
        return urllib.parse.urlsplit(self.url).netloc

    def query(self, sql: str, database: str = "default") -> str:
        """The text answer of `sql`."""
        return http(f"{self.url}/?database={database}&output_format_decimal_trailing_zeros=1", sql.encode(), "POST",
                    {"X-ClickHouse-User": "rivet", "X-ClickHouse-Key": "rivet"}).decode()

    @functools.cached_property
    def statement(self) -> Statements:
        """The walk's statements for ClickHouse."""
        return Statements("clickhouse")

    def drop_database(self, name: str) -> None:
        """Drop the database `name` when it exists."""
        self.query(self.statement("database gone", db=name))

    def fresh_database(self, name: str) -> str:
        """An empty database `name`."""
        self.drop_database(name)
        self.query(self.statement("database", db=name))
        return name

    def table(self, database: str, table: str) -> str:
        """The name the load gave `table`, whatever its case or schema prefix."""
        names = self.query(f"SELECT name FROM system.tables WHERE database='{database}'").split()
        return next((n for n in names if n.lower() in (table.lower(), f"dbo_{table.lower()}")), table)

    def rows(self, database: str, table: str, mongo: bool = False, live: bool = False) -> Rows:
        """The rows of `table`, only those not flagged deleted when `live`."""
        where = " WHERE NOT __is_deleted" if live else ""
        if mongo:
            lines = self.query(f"SELECT document FROM {database}.`{table}`{where} FORMAT JSONEachRow", database).splitlines()
            return rows_of(_document(json.loads(line)["document"]) for line in lines)
        named = {line.split("\t")[0].lower(): line.split("\t")[0] for line in self.query(f"DESCRIBE {database}.`{table}`", database).splitlines()}
        col = {c: f"`{named[c]}`" for c in ("id", "customer_id", "name", "amount", "updated_at", "note")}
        lines = self.query(f"SELECT {col['id']},{col['customer_id']},{col['name']},toString({col['amount']}),toString({col['updated_at']}),ifNull({col['note']},'{NULL}') "
                           f"FROM {database}.`{table}`{where} FORMAT JSONCompactEachRow", database).splitlines()
        return rows_of(json.loads(line) for line in lines)


class Bucket:
    """The walk's bucket on the fake GCS."""

    @property
    def endpoint(self) -> str:
        """The store's address."""
        return registry.url_of(registry.stand_entries()["fake-gcs"])

    def _object(self, name: str) -> str:
        """The address of one object."""
        return f"{self.endpoint}/storage/v1/b/{BUCKET}/o/{urllib.parse.quote(name, safe='')}"

    def create(self) -> None:
        """Create the bucket; one that exists stays."""
        try:
            http(f"{self.endpoint}/storage/v1/b?project=x", json.dumps({"name": BUCKET}).encode(), "POST", {"content-type": "application/json"})
        except urllib.error.HTTPError as e:
            if e.code != 409:
                raise

    def names(self, prefix: str) -> list[str]:
        """Every object under `prefix`, in name order."""
        out, page = [], ""
        while True:
            j = json.loads(http(f"{self.endpoint}/storage/v1/b/{BUCKET}/o?prefix={urllib.parse.quote(prefix, safe='')}{page}"))
            out += [i["name"] for i in j.get("items", [])]
            if not j.get("nextPageToken"):
                return out
            page = "&pageToken=" + j["nextPageToken"]

    def get(self, name: str) -> bytes:
        """The bytes of one object."""
        return http(self._object(name) + "?alt=media")

    def put(self, name: str, body: bytes) -> None:
        """Write one object."""
        http(f"{self.endpoint}/upload/storage/v1/b/{BUCKET}/o?uploadType=media&name={urllib.parse.quote(name, safe='')}", body, "POST")

    def remove(self, name: str) -> None:
        """Delete one object."""
        http(self._object(name), method="DELETE")


CLICKHOUSE, GCS = ClickHouse(), Bucket()

