"""What the Debezium differential needs of each source engine: its client, its table, its cursor, its reference connector and the changes only it can make."""

from __future__ import annotations

import abc
import os
import subprocess
import sys
import time
from typing import NamedTuple
from urllib.parse import urlsplit

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(os.path.dirname(HERE)))
from dev.pytools import registry  # noqa: E402
from dev.pytools.per_engine import PerEngine  # noqa: E402
from dev.pytools.shell import loopback_publish  # noqa: E402

NET = "rivet_default"
#: The scenario whose second change is committed while a rivet run is open.
MID_RUN = "mid-run"
MYSQL_IMAGE = "mysql:8.0.46@sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b"
DEBEZIUM_IMAGE = "quay.io/debezium/server:3.0.0.Final@sha256:11a759a438270574ff3a5f1aea3c781e8a5e11bf944765e2853df2273679ac6c"
DEBEZIUM_ORACLE_IMAGE = "quay.io/debezium/server:3.7.0.Final@sha256:f66869737e4dad136f75c5a5ada2211491e9c8296af98a3d56b79a6d56c386d7"
FILE_HISTORY = """debezium.source.schema.history.internal=io.debezium.storage.file.history.FileSchemaHistory
debezium.source.schema.history.internal.file.filename=/data/schema-history.dat"""


class Names(NamedTuple):
    """The names one run mints: the table, the two slots and the publication."""

    table: str
    dbz_slot: str
    riv_slot: str
    pub: str


def sh(*args, check=True):
    """Run a command; a failure is fatal unless `check` is false."""
    r = subprocess.run(args, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise SystemExit(f"failed: {' '.join(args)}\n{r.stderr[-500:]}")
    return r


def _container(env_var: str, port: int, fallback: str) -> str:
    """The container to `docker exec`: the env override, else the one publishing `port` (compose may recreate it as `-2`)."""
    if os.environ.get(env_var):
        return os.environ[env_var]
    names = subprocess.run(["docker", "ps", "--filter", f"publish={port}", "--format", "{{.Names}}"],
                           capture_output=True, text=True).stdout.split()
    return names[0] if names else fallback


def _network_of(container: str, fallback: str) -> str:
    """The first docker network `container` sits in, else `fallback`."""
    out = subprocess.run(["docker", "inspect", "-f", "{{range $n, $_ := .NetworkSettings.Networks}}{{$n}} {{end}}", container],
                         capture_output=True, text=True).stdout.split()
    return out[0] if out else fallback


def create(t: str, v: str = "varchar(50)", key: str = "int") -> str:
    """The two-column table every scenario writes."""
    return f"CREATE TABLE {t} (id {key} PRIMARY KEY, v {v})"


def insert(t: str, *rows: str) -> str:
    """One statement inserting `rows`, each written as `(id, v)`."""
    return f"INSERT INTO {t} VALUES {', '.join(rows)}"


def drop(*tables: str) -> str:
    """Drop the tables that exist."""
    return f"DROP TABLE IF EXISTS {', '.join(tables)}"


class Server(PerEngine):
    """One source engine under the differential."""

    #: The client's name in a failure, and the word before the statement it ran.
    client = ""
    script = "sql"
    #: The scenarios beyond the shared ones, and what they are.
    own_scenarios: tuple[str, ...] = ()
    #: The name the key has on both sides, and the value column in the exported files.
    key = "id"
    value = "v"
    #: The arguments of compare.py that say how this engine's rows are read.
    reading: tuple[str, ...] = ()
    unread: tuple[str, ...] = ()
    #: Whether the server holds the start position (a slot, a capture instance); without it the reference must deliver a probe row before a scenario starts.
    keeps_start = False
    #: Whether rivet's position is a file a first run writes, so a run goes before the scenario.
    anchored_by_a_run = True
    #: How often the probe row is looked for, two seconds apart.
    probe_looks = 30
    reference_image = DEBEZIUM_IMAGE

    def argv(self) -> list[str]:
        """The client's command line up to the statement."""
        raise NotImplementedError

    def framed(self, statement: str) -> str:
        """`statement` as the client takes it."""
        return statement

    def run(self, statement: str) -> str:
        """Run `statement` through the engine's own client; a refusal is fatal."""
        r = subprocess.run([*self.argv(), self.framed(statement)], capture_output=True, text=True)
        if r.returncode != 0:
            raise SystemExit(f"{self.client} failed: {self.refusal(r)}\n  {self.script}: {statement}")
        return r.stdout.strip()

    def refusal(self, r: subprocess.CompletedProcess) -> str:
        """What the client said of a failure."""
        return r.stderr.strip()

    def network(self) -> str:
        """The docker network the source is reached on."""
        return NET

    def stand_up(self, net: str) -> None:
        """Start the source when the run owns it."""

    @abc.abstractmethod
    def source(self, names: Names, ckpt: str) -> tuple[str, str, str]:
        """The `source:`, `table:` and `cdc:` values of rivet's config."""

    @abc.abstractmethod
    def connector(self, names: Names) -> str:
        """Debezium's source connector properties."""

    @abc.abstractmethod
    def fixture(self, names: Names) -> None:
        """Create the table, and the position the server keeps, before any change."""

    @abc.abstractmethod
    def clean(self, names: Names) -> None:
        """Remove what a run left on the server."""

    def clock_ms(self) -> int:
        """The server's clock when the reference starts, where `streaming` needs it."""
        return 0

    @abc.abstractmethod
    def streaming(self, names: Names, work: str, started_ms: int) -> bool:
        """Whether the reference reads changes, by the server's own word or by its progress file."""

    def probe(self, t: str, key: int) -> None:
        """Write one row into the probe table, which only the reference captures."""
        self.run(insert(f"{t}_probe", f"({key},'probe')"))

    def probe_table(self, t: str) -> str:
        """The probe table as the reference names it."""
        return f"{t}_probe"

    def scenario(self, name: str, t: str) -> None:
        """Drive one change pattern the two tools could disagree about: a key that moves, one large transaction, a table made after both positions were pinned."""
        if name == "crud":
            self.run(insert(t, "(1,'a')", "(2,'b')"))
            self.run(f"UPDATE {t} SET v='B' WHERE id=2")
            self.run(f"DELETE FROM {t} WHERE id=1")
        elif name == MID_RUN:
            self.run(insert(t, "(1,'owed')"))
        elif name == "key-update":
            self.run(insert(t, "(1,'a')"))
            self.run(f"UPDATE {t} SET id=9 WHERE id=1")
        elif name == "wide-txn":
            self.run(insert(t, *(f"({i},'v{i}')" for i in range(1, 51))))
            self.run(f"UPDATE {t} SET v='x' WHERE id <= 25")
        elif name == "mid-stream-table":
            self.run(create(f"{t}_late"))
            self.run(insert(f"{t}_late", "(1,'late')"))
            self.run(insert(t, "(1,'a')", "(2,'b')"))
            self.run(f"UPDATE {t} SET v='B' WHERE id=2")
        else:
            raise SystemExit(f"unknown scenario {name}")

    def late_change(self, t: str) -> None:
        """The one change committed while the run is held, the last thing the source does."""
        self.run(insert(t, "(2,'late')"))

    def captured(self, t: str) -> None:
        """Wait until the source has made the changes readable."""


class Postgres(Server):
    """PostgreSQL: both positions are slots on the server."""

    engine = "postgres"
    client = "psql"
    keeps_start = True
    anchored_by_a_run = False
    url = os.environ.get("POSTGRES_CDC_URL", "postgresql://rivet:rivet@127.0.0.1:5434/rivet")
    host = os.environ.get("CDC_ORACLE_PG_HOST", "postgres-cdc")

    def argv(self) -> list[str]:
        """psql, values only."""
        return ["docker", "exec", os.environ.get("CDC_ORACLE_PG_CONTAINER", "rivet-postgres-cdc-1"),
                "psql", "postgresql://rivet:rivet@127.0.0.1:5432/rivet", "-tAc"]

    def source(self, names: Names, ckpt: str) -> tuple[str, str, str]:
        """No checkpoint file: the slot is the position."""
        return f'{{ type: postgres, url: "{self.url}" }}', f"public.{names.table}", f"{{ slot: riv_{names.table}, until_current: true }}"

    def connector(self, names: Names) -> str:
        """A publication and a slot of its own."""
        return f"""debezium.source.connector.class=io.debezium.connector.postgresql.PostgresConnector
debezium.source.database.hostname={self.host}
debezium.source.database.port=5432
debezium.source.database.user=rivet
debezium.source.database.password=rivet
debezium.source.database.dbname=rivet
debezium.source.topic.prefix=oracle
debezium.source.plugin.name=pgoutput
debezium.source.slot.name={names.dbz_slot}
debezium.source.publication.name={names.pub}
debezium.source.table.include.list=public.{names.table}"""

    def fixture(self, names: Names) -> None:
        """The table, the publication and rivet's slot."""
        self.run(create(names.table, "text"))
        self.run(f"CREATE PUBLICATION {names.pub} FOR TABLE {names.table}")
        self.run(f"SELECT pg_create_logical_replication_slot('{names.riv_slot}','test_decoding')")

    def clean(self, names: Names) -> None:
        """The tables, the publication and both slots."""
        self.run(f"{drop(names.table, names.table + '_late')}; DROP PUBLICATION IF EXISTS {names.pub}")
        self.run(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                 f"WHERE slot_name IN ('{names.dbz_slot}','{names.riv_slot}')")

    def streaming(self, names: Names, work: str, started_ms: int) -> bool:
        """The reference's slot has a reader."""
        return self.run(f"SELECT active FROM pg_replication_slots WHERE slot_name='{names.dbz_slot}'") == "t"


class MySql(Server):
    """MySQL, by default a server of its own: on a shared one Debezium takes minutes from its attach to its first row."""

    engine = "mysql"
    client = "mysql"
    fresh = "CDC_ORACLE_MYSQL_HOST" not in os.environ
    probe_looks = 30 if fresh else 150
    url = os.environ.get("MYSQL_CDC_URL", "mysql://rivet:rivet@127.0.0.1:3307/rivet")
    host = os.environ.get("CDC_ORACLE_MYSQL_HOST", "mysql-cdc")
    exec_argv = ["docker", "exec", os.environ.get("CDC_ORACLE_MYSQL_CONTAINER", "rivet-mysql-cdc-1"),
                 "mysql", "-uroot", "-privet", "--default-character-set=utf8mb4", "rivet", "-N", "-e"]
    FRESH_NAME = "mysql-diff-oracle"
    FRESH_PORT = 13317

    def argv(self) -> list[str]:
        """mysql on the server the run uses."""
        return self.exec_argv

    def stand_up(self, net: str) -> None:
        """Start the dedicated server and point this object at it; readiness is asked over TCP, since the image's init server answers on the socket."""
        if not self.fresh:
            return
        subprocess.run(["docker", "rm", "-f", self.FRESH_NAME], capture_output=True)
        sh("docker", "run", "-d", "--name", self.FRESH_NAME, "--network", net,
           *loopback_publish(self.FRESH_PORT, 3306),
           "-e", "MYSQL_ROOT_PASSWORD=rivet", "-e", "MYSQL_DATABASE=rivet",
           "-e", "MYSQL_USER=rivet", "-e", "MYSQL_PASSWORD=rivet",
           MYSQL_IMAGE, "--server-id=7001", "--binlog_format=ROW",
           "--binlog-row-metadata=FULL")
        probe = ["docker", "exec", self.FRESH_NAME, "mysql", "-h", "127.0.0.1",
                 "--protocol=tcp", "-uroot", "-privet", "--default-character-set=utf8mb4", "-N", "-e"]
        for _ in range(90):
            if subprocess.run(probe + ["SELECT 1"], capture_output=True).returncode == 0:
                break
            time.sleep(2)
        else:
            raise SystemExit("fresh mysql source never came up")
        subprocess.run(
            probe + ["GRANT ALL ON *.* TO 'rivet'@'%'; "
                     "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'rivet'@'%'; "
                     "FLUSH PRIVILEGES"],
            capture_output=True,
        )
        self.host = self.FRESH_NAME
        self.url = f"mysql://rivet:rivet@127.0.0.1:{self.FRESH_PORT}/rivet"
        self.exec_argv = ["docker", "exec", self.FRESH_NAME, "mysql", "-h", "127.0.0.1",
                          "--protocol=tcp", "-uroot", "-privet", "--default-character-set=utf8mb4", "rivet", "-N", "-e"]

    def source(self, names: Names, ckpt: str) -> tuple[str, str, str]:
        """The checkpoint file is the position."""
        return f'{{ type: mysql, url: "{self.url}" }}', f"rivet.{names.table}", f"{{ server_id: 9912, until_current: true, checkpoint: {ckpt} }}"

    def connector(self, names: Names) -> str:
        """A server id apart from rivet's, or the two dumps evict each other."""
        return f"""debezium.source.connector.class=io.debezium.connector.mysql.MySqlConnector
debezium.source.database.hostname={self.host}
debezium.source.database.port=3306
debezium.source.database.user=root
debezium.source.database.password=rivet
debezium.source.database.server.id=9911
debezium.source.topic.prefix=oracle
{FILE_HISTORY}
debezium.source.table.include.list=rivet.{names.table},rivet.{names.table}_probe"""

    def fixture(self, names: Names) -> None:
        """The table."""
        self.run(create(names.table, "text"))

    def clean(self, names: Names) -> None:
        """The dedicated server dies whole; a shared one loses this run's tables."""
        if self.fresh:
            sh("docker", "rm", "-f", self.FRESH_NAME, check=False)
        else:
            self.run(drop(names.table, f"{names.table}_late", f"{names.table}_probe"))

    def streaming(self, names: Names, work: str, started_ms: int) -> bool:
        """The server serves a binlog dump."""
        return "Binlog Dump" in self.run("SHOW PROCESSLIST")

    def probe(self, t: str, key: int) -> None:
        """The probe table is made here: an interrupted run may have left it."""
        self.run(create(f"IF NOT EXISTS {t}_probe", key="bigint"))
        super().probe(t, key)


class SqlServer(Server):
    """SQL Server: a capture instance keeps the start, a capture job fills it on its own clock."""

    engine = "mssql"
    client = "sqlcmd"
    keeps_start = True
    url = os.environ.get("MSSQL_CDC_URL", "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1434/rivet")
    host = os.environ.get("CDC_ORACLE_MSSQL_HOST", "mssql-cdc")
    exec_argv = ["docker", "exec", _container("CDC_ORACLE_MSSQL_CONTAINER", 1434, "rivet-mssql-cdc-1"),
                 "/opt/mssql-tools18/bin/sqlcmd", "-S", "localhost", "-U", "sa",
                 "-P", "Rivet_Passw0rd!", "-C", "-d", "rivet", "-h", "-1", "-W", "-b", "-Q"]

    def argv(self) -> list[str]:
        """sqlcmd, stopping at the first error."""
        return self.exec_argv

    def framed(self, statement: str) -> str:
        """No row counts, which would stand where a value is read."""
        return f"SET NOCOUNT ON; {statement}"

    def refusal(self, r: subprocess.CompletedProcess) -> str:
        """sqlcmd tells a SQL error on stdout."""
        return (r.stderr or r.stdout).strip()

    def source(self, names: Names, ckpt: str) -> tuple[str, str, str]:
        """The capture instance by name, and a checkpoint file."""
        return (f'{{ type: mssql, url: "{self.url}" }}', f"dbo.{names.table}",
                f"{{ capture_instance: dbo_{names.table}, until_current: true, checkpoint: {ckpt} }}")

    def connector(self, names: Names) -> str:
        """The captured table, its history in a file."""
        return f"""debezium.source.connector.class=io.debezium.connector.sqlserver.SqlServerConnector
debezium.source.database.hostname={self.host}
debezium.source.database.port=1433
debezium.source.database.user=sa
debezium.source.database.password=Rivet_Passw0rd!
debezium.source.database.names=rivet
debezium.source.database.encrypt=false
debezium.source.topic.prefix=oracle
{FILE_HISTORY}
debezium.source.table.include.list=dbo.{names.table}"""

    def fixture(self, names: Names) -> None:
        """The table and its capture instance, until it can be read: enabled is not ready."""
        t = names.table
        self.run("IF (SELECT is_cdc_enabled FROM sys.databases WHERE name='rivet') = 0 "
                 "EXEC sys.sp_cdc_enable_db")
        self.run(create(f"dbo.{t}"))
        self.run(f"EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='{t}', "
                 f"@role_name=NULL, @capture_instance='dbo_{t}'")
        for _ in range(40):
            if self.run(f"SELECT sys.fn_cdc_get_min_lsn('dbo_{t}')").strip() not in ("", "NULL"):
                break
            time.sleep(2)
        else:
            raise SystemExit("capture instance never became readable")

    def clean(self, names: Names) -> None:
        """Each table, its capture instance first."""
        for tt in (names.table, f"{names.table}_late"):
            self.run(f"IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance='dbo_{tt}') "
                     f"EXEC sys.sp_cdc_disable_table @source_schema='dbo', @source_name='{tt}', "
                     f"@capture_instance='dbo_{tt}'")
            self.run(f"IF OBJECT_ID('dbo.{tt}') IS NOT NULL DROP TABLE dbo.{tt}")

    def streaming(self, names: Names, work: str, started_ms: int) -> bool:
        """The reference wrote its progress file."""
        return wrote_progress(work)

    def captured(self, t: str) -> None:
        """Until the change table holds rows, then long enough for the job's last batch."""
        for _ in range(30):
            if self.run(f"SELECT COUNT(*) FROM cdc.dbo_{t}_CT").strip().isdigit() and \
               int(self.run(f"SELECT COUNT(*) FROM cdc.dbo_{t}_CT").strip()) > 0:
                break
            time.sleep(2)
        time.sleep(6)


class Mongo(Server):
    """MongoDB: a value lives in a document, and a delete reaches the sink without its key."""

    engine = "mongo"
    client = "mongosh"
    script = "js"
    key = "_id"
    reading = ("--rivet-json-column", "document")
    unread = ("--exclude-op", "delete")
    url = os.environ.get("MONGO_CDC_URL") or os.environ.get("RIVET_CDC_MONGO_URL") or "mongodb://127.0.0.1:27018/rivet?directConnection=true"
    container = _container("CDC_ORACLE_MONGO_CONTAINER", urlsplit(url).port or 27017, "rivet-mongo-rs-1")
    host = os.environ.get("CDC_ORACLE_MONGO_HOST", container)

    def argv(self) -> list[str]:
        """mongosh on the replica set."""
        return ["docker", "exec", self.container, "mongosh", "--quiet", "rivet", "--eval"]

    def network(self) -> str:
        """The network the replica set's container is in."""
        return _network_of(self.container, NET)

    def source(self, names: Names, ckpt: str) -> tuple[str, str, str]:
        """The checkpoint file is the position."""
        return f'{{ type: mongo, url: "{self.url}" }}', names.table, f"{{ until_current: true, checkpoint: {ckpt} }}"

    def connector(self, names: Names) -> str:
        """A direct connection, since the set advertises 127.0.0.1; documents flattened, which is how a delete gets compared at all."""
        t = names.table
        return f"""debezium.source.connector.class=io.debezium.connector.mongodb.MongoDbConnector
debezium.source.mongodb.connection.string=mongodb://{self.host}:27017/?replicaSet=rs0&directConnection=true
debezium.source.topic.prefix=oracle
debezium.source.database.include.list=rivet
debezium.source.collection.include.list=rivet.{t},rivet.{t}_probe
debezium.source.capture.mode=change_streams_update_full
debezium.transforms=unwrap
debezium.transforms.unwrap.type=io.debezium.connector.mongodb.transforms.ExtractNewDocumentState
debezium.transforms.unwrap.add.headers=op
debezium.transforms.unwrap.add.fields=op,id,collection
debezium.transforms.unwrap.delete.tombstone.handling.mode=rewrite"""

    def document(self, t: str, key: int, v: str) -> str:
        """The statement that adds one document."""
        return f"db.{t}.insertOne({{_id:{key},v:'{v}'}})"

    def fixture(self, names: Names) -> None:
        """The collection, which must exist to be watched by name."""
        self.run(f"db.createCollection('{names.table}')")

    def clean(self, names: Names) -> None:
        """The collections."""
        t = names.table
        self.run(f"db.{t}.drop(); db.{t}_late.drop(); db.{t}_probe.drop()")

    def clock_ms(self) -> int:
        """The server's own clock, which its cursors are dated by."""
        return int(self.run("Date.now()"))

    def streaming(self, names: Names, work: str, started_ms: int) -> bool:
        """The server holds a change stream cursor opened since the reference started."""
        cur = self.run("db.getSiblingDB('admin').aggregate(["
                       "{$currentOp:{idleCursors:true}},"
                       "{$match:{'cursor.originatingCommand.pipeline.0.$changeStream':"
                       "{$exists:true},"
                       f"'cursor.createdDate':{{$gte:new Date({started_ms})}}}}}}]).toArray().length")
        return cur.strip().isdigit() and int(cur.strip()) > 0

    def probe(self, t: str, key: int) -> None:
        """One document."""
        self.run(f"db.{t}_probe.insertOne({{_id: {key}}})")

    def scenario(self, name: str, t: str) -> None:
        """The same change patterns in documents; `_id` never changes, so a moved key cannot be said."""
        if name == "crud":
            self.run(f"db.{t}.insertMany([{{_id:1,v:'a'}},{{_id:2,v:'b'}}]); "
                     f"db.{t}.updateOne({{_id:2}},{{$set:{{v:'B'}}}}); "
                     f"db.{t}.deleteOne({{_id:1}})")
        elif name == MID_RUN:
            self.run(self.document(t, 1, "owed"))
        elif name == "wide-txn":
            docs = ", ".join(f"{{_id:{i},v:'v{i}'}}" for i in range(1, 51))
            self.run(f"db.{t}.insertMany([{docs}]); "
                     f"db.{t}.updateMany({{_id:{{$lte:25}}}},{{$set:{{v:'x'}}}})")
        elif name == "mid-stream-table":
            self.run(f"{self.document(f'{t}_late', 1, 'late')}; "
                     f"db.{t}.insertMany([{{_id:1,v:'a'}},{{_id:2,v:'b'}}]); "
                     f"db.{t}.updateOne({{_id:2}},{{$set:{{v:'B'}}}})")
        elif name == "key-update":
            raise SystemExit("key-update is NA on MongoDB: _id is immutable, so the "
                             "scenario cannot be expressed")
        else:
            raise SystemExit(f"unknown scenario {name}")

    def late_change(self, t: str) -> None:
        """The same as a document."""
        self.run(self.document(t, 2, "late"))


class Oracle(Server):
    """Oracle: both tools mine the redo log."""

    engine = "oracle"
    client = "sqlplus"
    own_scenarios = ("trailing-null", "long-row", "log-switch", "rollback")
    key = "ID"
    value = "V"
    reference_image = DEBEZIUM_ORACLE_IMAGE
    stand = registry.stand_source("oracle")
    url = os.environ.get("ORACLE_CDC_URL", stand["url"].replace("//rivet:", "//c%23%23rivetcdc:"))
    container = os.environ.get("CDC_ORACLE_ORACLE_CONTAINER", stand["container"])
    host = os.environ.get("CDC_ORACLE_ORACLE_HOST", "oracle")
    OWNER = "rivet/rivet@localhost/FREEPDB1"
    SYSTEM = "system/rivet@localhost/FREEPDB1"

    def run(self, statement: str, login: str = OWNER) -> str:
        """Run `;`-separated SQL*Plus lines in one session, committed at its end; the first error stops it."""
        r = subprocess.run(["docker", "exec", "-i", self.container, "sqlplus", "-s", "-L", *login.split()],
                           input=f"WHENEVER SQLERROR EXIT FAILURE\nSET HEADING OFF FEEDBACK OFF PAGESIZE 0\n{statement};\nEXIT\n",
                           capture_output=True, text=True)
        if r.returncode != 0:
            raise SystemExit(f"sqlplus failed: {(r.stdout + r.stderr).strip()}\n  sql: {statement}")
        return r.stdout.strip()

    def source(self, names: Names, ckpt: str) -> tuple[str, str, str]:
        """The checkpoint file is the position."""
        return f'{{ type: oracle, url: "{self.url}" }}', f"RIVET.{names.table.upper()}", f"{{ until_current: true, checkpoint: {ckpt} }}"

    def connector(self, names: Names) -> str:
        """LogMiner with the online catalog."""
        return f"""debezium.source.connector.class=io.debezium.connector.oracle.OracleConnector
debezium.source.database.url=jdbc:oracle:thin:@//{self.host}/FREE
debezium.source.database.user=system
debezium.source.database.password=rivet
debezium.source.database.dbname=FREE
debezium.source.database.pdb.name=FREEPDB1
debezium.source.topic.prefix=oracle
debezium.source.log.mining.strategy=online_catalog
debezium.source.schema.history.internal.store.only.captured.tables.ddl=true
{FILE_HISTORY}
debezium.source.table.include.list=RIVET.{names.table.upper()},RIVET.{names.table.upper()}_PROBE"""

    def fixture(self, names: Names) -> None:
        """The table and the probe table, every column in the redo."""
        for tt in (names.table, f"{names.table}_probe"):
            self.run(create(tt, "varchar2(4000)", "number(18)"))
            self.run(f"ALTER TABLE {tt} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
        self.run(f"GRANT SELECT, FLASHBACK ON {names.table} TO c##rivetcdc")

    def clean(self, names: Names) -> None:
        """The tables, and the one Debezium flushes into."""
        for tt in (names.table, f"{names.table}_late", f"{names.table}_probe"):
            self.run(drop(tt))
        self.run(drop("log_mining_flush"), self.SYSTEM)

    def streaming(self, names: Names, work: str, started_ms: int) -> bool:
        """The reference wrote its progress file."""
        return wrote_progress(work)

    def probe_table(self, t: str) -> str:
        """Unquoted names are folded up."""
        return f"{t}_probe".upper()

    def scenario(self, name: str, t: str) -> None:
        """The shared patterns, and those only the redo has a shape of its own for."""
        if name not in self.own_scenarios:
            return super().scenario(name, t)
        switch = "HOST printf 'ALTER SYSTEM SWITCH LOGFILE;\\n' | sqlplus -s / as sysdba"
        script = {
            "trailing-null": [
                insert(t, "(1, NULL)", "(2, 'b')"), "COMMIT",
                f"UPDATE {t} SET v = NULL WHERE id = 1", "COMMIT",
                f"UPDATE {t} SET v = NULL WHERE id = 2", "COMMIT",
                f"UPDATE {t} SET v = 'back' WHERE id = 1"],
            "long-row": [
                insert(t, "(1, RPAD('a', 4000, 'bc'))", "(2, RPAD('it''s ', 4000, 'a''b'))"), "COMMIT",
                f"UPDATE {t} SET v = RPAD('d', 4000, 'ef') WHERE id = 1", "COMMIT",
                f"DELETE FROM {t} WHERE id = 2"],
            "log-switch": [
                insert(t, "(1, 'a')", "(2, 'b')"), switch,
                f"UPDATE {t} SET v = 'B' WHERE id = 2", switch,
                f"DELETE FROM {t} WHERE id = 1"],
            "rollback": [
                insert(t, "(1, 'kept')"), "SAVEPOINT s",
                insert(t, "(2, 'undone')"), f"UPDATE {t} SET v = 'undone' WHERE id = 1", "ROLLBACK TO s",
                insert(t, "(3, 'kept')"), "COMMIT",
                insert(t, "(4, 'undone')"), "ROLLBACK"],
        }[name]
        self.run("\n".join(line if line == switch else f"{line};" for line in script).removesuffix(";"))


def wrote_progress(work: str) -> bool:
    """Whether the reference's offsets file holds anything."""
    path = os.path.join(work, "offsets.dat")
    return os.path.exists(path) and os.path.getsize(path) > 0
