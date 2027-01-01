"""SQL on a stand engine, addressed by (engine, url): the one place the harness picks a client.

The clients themselves are cdc.py's shims (`_psql` / `_mysql` / `_sqlcmd` / `_mongosh`), which
parse credentials from the URL and route to the container that serves it.
"""

from __future__ import annotations

import abc
import dataclasses
import re
from collections.abc import Callable
from typing import ClassVar
from urllib.parse import urlsplit

from dev.pytools.per_engine import PerEngine, SomeEngines

from . import cdc
from .core import Proc, run
from .red_axes import SourceEngine


class Client(PerEngine):
    """One engine's own client: how a statement runs and a table is counted through it.

    `maintenance_database` is where its first boot runs the init files that are no seed, and `generated_load` says that
    tests/live/live_init_delta.rs takes a generated config of it into the warehouse. `scaled` says that the scale-memory
    stage reads a pair of its tables.
    """

    maintenance_database: ClassVar[str | None] = None
    generated_load: ClassVar[bool] = True
    scaled: ClassVar[bool] = True

    @abc.abstractmethod
    def sql(self, url: str, statement: str) -> Proc:
        """Run `statement` on the engine behind `url`."""

    @abc.abstractmethod
    def counted(self, url: str, table: str) -> Proc:
        """The client's answer whose last number is `table`'s row count."""

    def server_url(self, url: str) -> str:
        """The URL a listing of the whole server is asked through."""
        return url


class PostgresClient(Client):
    """psql."""

    engine = "postgres"

    def sql(self, url: str, statement: str) -> Proc:
        """SQL on stdin."""
        return cdc._psql(url, sql=statement)

    def counted(self, url: str, table: str) -> Proc:
        """The bare count."""
        return cdc._psql(url, "-Atc", f"SELECT count(*) FROM {table}")


class MysqlClient(Client):
    """The mysql client."""

    engine = "mysql"

    def sql(self, url: str, statement: str) -> Proc:
        """SQL on stdin."""
        return cdc._mysql(url, statement)

    def counted(self, url: str, table: str) -> Proc:
        """The count under its header."""
        return cdc._mysql(url, f"SELECT COUNT(*) FROM {table};")

    def server_url(self, url: str) -> str:
        """The image's root account, since `rivet` sees neither the other accounts nor their databases."""
        u = urlsplit(url)
        return u._replace(netloc=f"root:rivet@{u.netloc.rpartition('@')[2]}").geturl() if u.username == "rivet" else url


class MssqlClient(Client):
    """sqlcmd."""

    engine = "mssql"
    maintenance_database = "master"

    def sql(self, url: str, statement: str) -> Proc:
        """One `-Q` query."""
        return cdc._sqlcmd(url, q=statement)

    def counted(self, url: str, table: str) -> Proc:
        """The count of the table, in `dbo` unless it names its schema."""
        return cdc._sqlcmd(url, q=f"SET NOCOUNT ON; SELECT COUNT(*) FROM {table if '.' in table else f'dbo.{table}'}")


class MongoClient(Client):
    """mongosh."""

    engine = "mongo"
    generated_load = False

    def sql(self, url: str, statement: str) -> Proc:
        """A mongosh script."""
        return cdc._mongosh(url, statement)

    def counted(self, url: str, table: str) -> Proc:
        """The count of the collection's documents."""
        return cdc._mongosh(url, f"db.{table}.countDocuments({{}})")


class OracleClient(Client):
    """python-oracledb."""

    engine = "oracle"
    generated_load = False
    scaled = False

    def sql(self, url: str, statement: str) -> Proc:
        """`;`-separated plain SQL statements, committed together."""
        return _oracle(url, statement)

    def counted(self, url: str, table: str) -> Proc:
        """The count as the driver reads it; its refusal is the answer's stderr."""
        from .value_diff import oracle_rows

        try:
            return Proc(("oracledb",), 0, str(int(oracle_rows(url, f"SELECT COUNT(*) AS n FROM {table}")[0]["N"])), "")
        except Exception as e:
            return Proc(("oracledb",), 1, "", f"{type(e).__name__}: {e}")


class CommandProbe(SomeEngines):
    """The engine a cell about a command, not about an engine, runs on: one answer holds for all."""

    @abc.abstractmethod
    def ran(self, url: str, statement: str) -> bool:
        """Whether the host's own client ran `statement`."""


class PostgresProbe(CommandProbe):
    """psql from PATH."""

    engine = "postgres"

    def ran(self, url: str, statement: str) -> bool:
        """One `-c` statement, stopped at its first error."""
        return run(["psql", url, "-v", "ON_ERROR_STOP=1", "-c", statement], timeout=120).ok


def maintenance_database(engine: str) -> str | None:
    """The database `engine`'s non-seed init files run in; None when it has none or is no source."""
    client = Client.every().get(engine)
    return client.maintenance_database if client else None


def in_maintenance_database(engine: str, url: str, statement: str) -> Proc | None:
    """Run `statement` in the database the engine's first boot runs its non-seed init files in, before the seeded database exists; None when the engine has none."""
    database = maintenance_database(engine)
    return sql(engine, urlsplit(url)._replace(path=f"/{database}").geturl(), statement) if database else None


def sql(engine: str, url: str, statement: str) -> Proc:
    """Run `statement` on the engine behind `url`: SQL, or a mongosh script on Mongo."""
    return Client.of(engine).sql(url, statement)


TEXT_MARK = "RIVET_SEED_CELL"


@dataclasses.dataclass(frozen=True)
class TextRead:
    """How one engine prints the bytes of a text it holds: the codec its hex literal is in, a text from that hex, the hex of a text, a text cast to a declared column type, and the statement head."""

    codec: str
    from_hex: Callable[[str], str]
    hex_of: Callable[[str], str]
    as_declared: Callable[[str, str], str]
    head: str = ""


class TextReads:
    """Each `SourceEngine` member's text read, one attribute per member by its key name; None where the engine has no SQL text read."""

    postgres = TextRead(
        "utf-8",
        lambda h: f"convert_from(decode('{h}', 'hex'), 'UTF8')",
        lambda x: f"encode(convert_to(CAST({x} AS text), 'UTF8'), 'hex')",
        lambda x, t: f"CAST({x} AS {t})",
    )
    mysql = TextRead(
        "utf-8",
        lambda h: f"CONVERT(UNHEX('{h}') USING utf8mb4)",
        lambda x: f"HEX(CONVERT({x} USING utf8mb4))",
        lambda x, t: f"CAST({x} AS JSON)" if t.split()[0].lower() == "json" else x,
    )
    mssql = TextRead(
        "utf-16-le",
        lambda h: f"CAST(0x{h} AS nvarchar(max))",
        lambda x: f"CONVERT(varchar(max), CONVERT(varbinary(max), CAST({x} AS nvarchar(max))), 2)",
        lambda x, t: f"CAST({x} AS {t})",
        "SET NOCOUNT ON;\n",
    )
    oracle = TextRead(
        "utf-8",
        lambda h: f"UTL_I18N.RAW_TO_CHAR(HEXTORAW('{h}'), 'AL32UTF8')",
        lambda x: f"RAWTOHEX(UTL_RAW.CAST_TO_RAW(TO_CHAR({x})))",
        lambda x, t: f"CAST({x} AS {t})",
    )
    mongo = None


TEXT_READS: dict[SourceEngine, TextRead | None] = {e: getattr(TextReads, e.value) for e in SourceEngine}

SOURCES = tuple(e.value for e in SourceEngine)
SCALE_SOURCES = tuple(e for e, client in Client.every().items() if client.scaled)
SQL_SOURCES = tuple(e.value for e, form in TEXT_READS.items() if form)


def stored_text_read(engine: str, cells: list) -> str | None:
    """For each seeded text cell, a SELECT of the hex of the bytes the server holds in it and one of the hex of the seed text cast to the cell's declared type, both rendered by the server and tagged `TEXT_MARK:i:held|seed:`; None on an engine with no SQL text read."""
    form = TEXT_READS[SourceEngine(engine)]
    if form is None:
        return None
    out = [form.head]
    for i, c in enumerate(cells):
        seed = form.as_declared(form.from_hex(c.text.encode(form.codec).hex()), c.declared)
        for side, expr in (("held", c.column), ("seed", seed)):
            out.append(f"SELECT CONCAT(CONCAT('{TEXT_MARK}:{i}:{side}:', {form.hex_of(expr)}), ':END') FROM {c.table} WHERE {c.key_column} = {c.key_value};\n")
    return "".join(out)


def rows(engine: str, url: str, table: str) -> int | None:
    """`table`'s row count, read by the engine's own client; None when it could not be read, with the client's refusal printed."""
    p = Client.of(engine).counted(url, table)
    nums = re.findall(r"\d+", p.stdout or "") if p.ok else []
    if not nums:
        print(f"{engine}: {table}: count refused: exit {p.returncode}: {(p.stderr or p.stdout or '').strip()[:400]}")
    return int(nums[-1]) if nums else None


OBJECT_MARK = "RIVET_OBJECT"


def _listed(kind: str, name: str, source: str) -> str:
    """One SELECT that prints `name` of every row of `source` as a `kind` line `objects` reads."""
    return f"SELECT CONCAT(CONCAT('{OBJECT_MARK}:{kind}:', {name}), ':END') AS held FROM {source};\n"


class ObjectLists:
    """Each `SourceEngine` member's listing of what its server holds beside its own system objects, one attribute per member by its key name: relations of the entry's database, databases, accounts (not the logins the servers of an availability group reach each other's endpoint by), and PostgreSQL's replication slots and publications."""

    postgres = "".join((
        _listed("relation", "CONCAT(n.nspname, '.', c.relname)", "pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND n.nspname <> 'information_schema' AND left(n.nspname, 3) <> 'pg_' "
                "AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = c.oid AND d.deptype = 'e')"),
        _listed("slot", "slot_name", "pg_replication_slots"),
        _listed("publication", "pubname", "pg_publication"),
        _listed("database", "datname", "pg_database WHERE NOT datistemplate AND datname <> 'postgres'"),
        _listed("account", "rolname", "pg_roles WHERE left(rolname, 3) <> 'pg_'"),
    ))
    mysql = "".join((
        _listed("relation", "CONCAT(table_schema, '.', table_name)", "information_schema.tables WHERE table_schema = DATABASE() "
                "OR (DATABASE() IS NULL AND table_schema NOT IN ('mysql', 'sys', 'information_schema', 'performance_schema'))"),
        _listed("database", "schema_name", "information_schema.schemata WHERE schema_name NOT IN ('mysql', 'sys', 'information_schema', 'performance_schema')"),
        _listed("account", "user", "mysql.user WHERE user <> 'root' AND user NOT LIKE 'mysql.%'"),
    ))
    mssql = "SET NOCOUNT ON;\n" + "".join((
        _listed("relation", "CONCAT(s.name, '.', o.name)", "sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id "
                "WHERE o.type IN ('U', 'V') AND o.is_ms_shipped = 0 AND s.name <> 'cdc'"),
        _listed("database", "name", "sys.databases WHERE database_id > 4"),
        _listed("account", "name", "sys.server_principals WHERE type = 'S' AND principal_id > 1 AND name NOT LIKE '##%' "
                "AND NOT EXISTS (SELECT 1 FROM sys.server_permissions p WHERE p.class_desc = 'ENDPOINT' AND p.grantee_principal_id = principal_id)"),
        _listed("account", "name", "sys.database_principals WHERE type = 'S' AND principal_id > 4 AND name <> 'cdc'"),
    ))
    oracle = "".join((
        _listed("relation", "object_name", "user_objects WHERE object_type IN ('TABLE', 'VIEW') AND object_name NOT LIKE 'BIN$%'"),
        _listed("account", "username", "all_users WHERE oracle_maintained = 'N' AND username <> 'PDBADMIN'"),
    ))
    mongo = (
        f"const held = (kind, name) => print('{OBJECT_MARK}:' + kind + ':' + name + ':END');"
        "db.getCollectionNames().filter(c => !c.startsWith('system.')).forEach(c => held('relation', c));"
        "db.adminCommand({listDatabases: 1}).databases.map(d => d.name).filter(d => !['admin', 'config', 'local', 'rivet_seeded'].includes(d)).forEach(d => held('database', d));"
        "db.getSiblingDB('admin').getCollection('system.users').find().forEach(u => held('account', u.user));"
    )


OBJECT_LISTS: dict[SourceEngine, str] = {e: getattr(ObjectLists, e.value) for e in SourceEngine}


def objects(engine: str, url: str) -> list[tuple[str, str]] | None:
    """(kind, name) of every object the server behind `url` holds, read by the engine's own client; None when the listing was refused, with the refusal printed."""
    p = sql(engine, Client.of(engine).server_url(url), OBJECT_LISTS[SourceEngine(engine)])
    if not p.ok:
        print(f"{engine}: the object listing was refused: exit {p.returncode}: {(p.stderr or p.stdout or '').strip()[:400]}")
        return None
    return sorted(set(re.findall(rf"{OBJECT_MARK}:(\w+):(.*?):END", p.out)))


QUOTE_CLOSE = {"[": "]", "{": "}", "(": ")", "<": ">"}


def _token_end(text: str, i: int) -> int:
    """The end of the quoted token (`'...'`, `"..."`, `q'[...]'`) that opens at `i`, or -1 when none opens there; an unterminated one runs to the end."""
    n, c = len(text), text[i]
    if c in "qQ" and text[i + 1 : i + 2] == "'" and i + 2 < n and not text[i + 2].isspace():
        j = i - 1 - (i > 0 and text[i - 1] in "nN")
        if j < 0 or not (text[j].isalnum() or text[j] in "_$#\"'"):
            end = text.find(QUOTE_CLOSE.get(text[i + 2], text[i + 2]) + "'", i + 3)
            return n if end < 0 else end + 2
    if c == '"':
        end = text.find('"', i + 1)
        return n if end < 0 else end + 1
    if c == "'":
        j = i + 1
        while True:
            end = text.find("'", j)
            if end < 0:
                return n
            if text[end + 1 : end + 2] != "'":
                return end + 1
            j = end + 2
    return -1


def split_statements(text: str) -> list[str]:
    """`text` cut at every `;` outside a quoted token, with its `--` and `/* */` comments replaced by a space and its `/*+ */` hints kept, each part stripped, empty parts dropped."""
    out, cur, i, n = [], [], 0, len(text)
    while i < n:
        c = text[i]
        end = _token_end(text, i)
        if end >= 0:
            cur.append(text[i:end])
            i = end
        elif c == ";":
            out.append("".join(cur))
            cur, i = [], i + 1
        elif text.startswith("--", i):
            nl = text.find("\n", i)
            cur.append(" ")
            i = n if nl < 0 else nl
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            end = n if end < 0 else end + 2
            cur.append(text[i:end] if text.startswith("/*+", i) else " ")
            i = end
        else:
            cur.append(c)
            i += 1
    return [x for x in (y.strip() for y in [*out, "".join(cur)]) if x]


def _oracle(url: str, statement: str) -> Proc:
    """`;`-separated plain SQL statements through python-oracledb (no PL/SQL blocks), committed together."""
    from urllib.parse import unquote, urlparse

    import oracledb

    u = urlparse(url)
    try:
        with oracledb.connect(user=unquote(u.username or ""), password=unquote(u.password or ""),
                              dsn=f"{u.hostname}:{u.port or 1521}/{u.path.lstrip('/')}") as con:
            cur = con.cursor()
            shown = []
            for s in split_statements(statement):
                cur.execute(s)
                shown += [str(r[0]) for r in cur.fetchall()] if cur.description else []
            con.commit()
        return Proc(("oracledb",), 0, "\n".join(shown), "")
    except oracledb.DatabaseError as e:
        return Proc(("oracledb",), 1, "", str(e))
