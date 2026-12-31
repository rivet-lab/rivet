#!/usr/bin/env python3
"""Run one differential scenario: rivet and Debezium over the SAME window.

Window alignment is the whole point of this script. The first hand-run produced
four spurious `debezium-only` rows purely because Debezium's slot was created
before rivet's, so the opening batch fell in one window and not the other. A
harness that reports legitimate timing skew as a difference gets muted within a
week, so both cursors are established BEFORE any change is applied:

    create table -> create publication -> create BOTH slots -> start Debezium
    -> wait until it is streaming -> apply changes -> run rivet -> compare

The wait matters as much as the ordering. Debezium's slot exists from the moment
`CREATE_REPLICATION_SLOT` returns, but the connector only begins consuming once
it has finished starting; applying changes before that is safe (the slot retains
them) while applying them before the SLOT exists is not.
"""
import argparse, json, os, re, shutil, subprocess, sys, time
from urllib.parse import urlsplit

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(os.path.dirname(HERE)))
from dev.pytools import registry  # noqa: E402
from dev.pytools.engine_keys import source_keys  # noqa: E402
from dev.pytools.shell import loopback_publish  # noqa: E402
# The sink must join the SAME network as the source, or Debezium cannot resolve it.
NET = "rivet_default"
PG_HOST_IN_NET = os.environ.get("CDC_ORACLE_PG_HOST", "postgres-cdc")
PG_URL = os.environ.get("POSTGRES_CDC_URL", "postgresql://rivet:rivet@127.0.0.1:5434/rivet")
PG_EXEC = ["docker", "exec", os.environ.get("CDC_ORACLE_PG_CONTAINER", "rivet-postgres-cdc-1"),
           "psql", "postgresql://rivet:rivet@127.0.0.1:5432/rivet", "-tAc"]
MYSQL_HOST_IN_NET = os.environ.get("CDC_ORACLE_MYSQL_HOST", "mysql-cdc")
MYSQL_URL = os.environ.get("MYSQL_CDC_URL", "mysql://rivet:rivet@127.0.0.1:3307/rivet")
MYSQL_EXEC = ["docker", "exec", os.environ.get("CDC_ORACLE_MYSQL_CONTAINER", "rivet-mysql-cdc-1"),
              "mysql", "-uroot", "-privet", "--default-character-set=utf8mb4", "rivet", "-N", "-e"]
# The mysql DIFFERENTIAL runs against a FRESH, DEDICATED source by default.
# Measured 2026-08-29 on the shared mysql-cdc (weeks of accumulated tables,
# 8MB binlogs): Debezium's attach-to-first-row-delivered warmup ranged from
# seconds to PAST FIVE MINUTES, so the drain quiesced on schema events alone
# and reported 4 rivet-only rows — a harness race wearing a rivet finding
# (three consecutive DISAGREE, then AGREE under a log tail; the liveness
# probe below refuses instead, and against a fresh server the probe passes in
# seconds and crud AGREEs 4/4 with values). Opt back into a shared server by
# setting CDC_ORACLE_MYSQL_HOST — the fresh path only runs on the default.
MYSQL_FRESH = "CDC_ORACLE_MYSQL_HOST" not in os.environ
MYSQL_FRESH_NAME = "mysql-diff-oracle"
MYSQL_FRESH_PORT = 13317
MYSQL_IMAGE = "mysql:8.0.46@sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b"
SINK_IMAGE = "python:3.12.13-slim@sha256:423ed6ab25b1921a477529254bfeeabf5855151dc2c3141699a1bfc852199fbf"
DEBEZIUM_IMAGE = "quay.io/debezium/server:3.0.0.Final@sha256:11a759a438270574ff3a5f1aea3c781e8a5e11bf944765e2853df2273679ac6c"
DEBEZIUM_ORACLE_IMAGE = "quay.io/debezium/server:3.7.0.Final@sha256:f66869737e4dad136f75c5a5ada2211491e9c8296af98a3d56b79a6d56c386d7"


def fresh_mysql_source(net: str) -> None:
    """Stand up the dedicated mysql source and re-point the module handles."""
    global MYSQL_HOST_IN_NET, MYSQL_URL, MYSQL_EXEC
    # MULTI-DAEMON HAZARD, observed 2026-08-29 on a dev Mac with THREE docker
    # CLIs on PATH and TWO live daemons (OrbStack + Docker Desktop): a
    # `docker run` on one daemon followed by an instant-succeeding exec that
    # could only have hit an OLD container on the OTHER, then "No such
    # container" mid-run. If that shape appears, pin the daemon
    # (`docker context use orbstack` or DOCKER_HOST) before blaming this
    # function — every docker call here resolves through ambient PATH/context
    # like the rest of the harness.
    subprocess.run(["docker", "rm", "-f", MYSQL_FRESH_NAME], capture_output=True)
    sh("docker", "run", "-d", "--name", MYSQL_FRESH_NAME, "--network", net,
       *loopback_publish(MYSQL_FRESH_PORT, 3306),
       "-e", "MYSQL_ROOT_PASSWORD=rivet", "-e", "MYSQL_DATABASE=rivet",
       "-e", "MYSQL_USER=rivet", "-e", "MYSQL_PASSWORD=rivet",
       MYSQL_IMAGE, "--server-id=7001", "--binlog_format=ROW",
       "--binlog-row-metadata=FULL")
    # TCP, not the socket: mysql's entrypoint runs a TEMPORARY init server that
    # listens on the SOCKET ONLY, so a socket probe reports ready, the init
    # server then shuts down for the real one, and the next command dies with
    # "Can't connect … through socket" (measured 2026-08-29). The same
    # readiness-signal-is-not-the-thing class as Debezium's attach-vs-delivery.
    probe = ["docker", "exec", MYSQL_FRESH_NAME, "mysql", "-h", "127.0.0.1",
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
    MYSQL_HOST_IN_NET = MYSQL_FRESH_NAME
    MYSQL_URL = f"mysql://rivet:rivet@127.0.0.1:{MYSQL_FRESH_PORT}/rivet"
    MYSQL_EXEC = ["docker", "exec", MYSQL_FRESH_NAME, "mysql", "-h", "127.0.0.1",
                  "--protocol=tcp", "-uroot", "-privet", "--default-character-set=utf8mb4", "rivet", "-N", "-e"]


MSSQL_HOST_IN_NET = os.environ.get("CDC_ORACLE_MSSQL_HOST", "mssql-cdc")
MSSQL_URL = os.environ.get("MSSQL_CDC_URL", "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1434/rivet")
def _container(env_var: str, port: int, fallback: str) -> str:
    """The container to `docker exec`: the env override, else the one publishing `port` (compose may recreate it as `-2`)."""
    if os.environ.get(env_var):
        return os.environ[env_var]
    names = subprocess.run(["docker", "ps", "--filter", f"publish={port}", "--format", "{{.Names}}"],
                           capture_output=True, text=True).stdout.split()
    return names[0] if names else fallback


MSSQL_EXEC = ["docker", "exec", _container("CDC_ORACLE_MSSQL_CONTAINER", 1434, "rivet-mssql-cdc-1"),
              "/opt/mssql-tools18/bin/sqlcmd", "-S", "localhost", "-U", "sa",
              "-P", "Rivet_Passw0rd!", "-C", "-d", "rivet", "-h", "-1", "-W", "-b", "-Q"]
MONGO_URL = os.environ.get("MONGO_CDC_URL") or os.environ.get("RIVET_CDC_MONGO_URL") or "mongodb://127.0.0.1:27018/rivet?directConnection=true"
MONGO_CONTAINER = _container("CDC_ORACLE_MONGO_CONTAINER", urlsplit(MONGO_URL).port or 27017, "rivet-mongo-rs-1")
MONGO_HOST_IN_NET = os.environ.get("CDC_ORACLE_MONGO_HOST", MONGO_CONTAINER)
MONGO_EXEC = ["docker", "exec", MONGO_CONTAINER, "mongosh", "--quiet", "rivet", "--eval"]


def _network_of(container: str, fallback: str) -> str:
    """The first docker network `container` sits in, else `fallback`."""
    out = subprocess.run(["docker", "inspect", "-f", "{{range $n, $_ := .NetworkSettings.Networks}}{{$n}} {{end}}", container],
                         capture_output=True, text=True).stdout.split()
    return out[0] if out else fallback


ORACLE = registry.stand_source("oracle")
ORACLE_URL = os.environ.get("ORACLE_CDC_URL", ORACLE["url"].replace("//rivet:", "//c%23%23rivetcdc:"))
ORACLE_CONTAINER = os.environ.get("CDC_ORACLE_ORACLE_CONTAINER", ORACLE["container"])
ORACLE_HOST_IN_NET = os.environ.get("CDC_ORACLE_ORACLE_HOST", "oracle")
ORACLE_REDO_SCENARIOS = ("trailing-null", "long-row", "log-switch", "rollback")
#: The engines whose server keeps the start position (a slot, a capture instance); every other reference must deliver a probe row before a scenario starts.
SERVER_KEEPS_START = ("postgres", "mssql")


def oracle(sql: str, login: str = "rivet/rivet@localhost/FREEPDB1") -> str:
    """Run `;`-separated SQL*Plus lines in one session, committed at its end; the first error stops it."""
    r = subprocess.run(["docker", "exec", "-i", ORACLE_CONTAINER, "sqlplus", "-s", "-L", *login.split()],
                       input=f"WHENEVER SQLERROR EXIT FAILURE\nSET HEADING OFF FEEDBACK OFF PAGESIZE 0\n{sql};\nEXIT\n",
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"sqlplus failed: {(r.stdout + r.stderr).strip()}\n  sql: {sql}")
    return r.stdout.strip()


def create(t: str, v: str = "varchar(50)", key: str = "int") -> str:
    """The two-column table every scenario writes."""
    return f"CREATE TABLE {t} (id {key} PRIMARY KEY, v {v})"


def insert(t: str, *rows: str) -> str:
    """One statement inserting `rows`, each written as `(id, v)`."""
    return f"INSERT INTO {t} VALUES {', '.join(rows)}"


def drop(*tables: str) -> str:
    """Drop the tables that exist."""
    return f"DROP TABLE IF EXISTS {', '.join(tables)}"


def run_redo_scenario(name: str, t: str) -> None:
    """The change patterns only Oracle's redo has a shape of its own for."""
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
    oracle("\n".join(line if line == switch else f"{line};" for line in script).removesuffix(";"))


def mongo(js: str) -> str:
    r = subprocess.run(MONGO_EXEC + [js], capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"mongosh failed: {r.stderr.strip()}\n  js: {js}")
    return r.stdout.strip()


def mssql(sql: str) -> str:
    # NOCOUNT: without it sqlcmd appends "(N rows affected)" to every result, so
    # `== NULL` / `.isdigit()` readiness checks below read the trailer, not the value.
    r = subprocess.run(MSSQL_EXEC + [f"SET NOCOUNT ON; {sql}"], capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"sqlcmd failed: {(r.stderr or r.stdout).strip()}\n  sql: {sql}")
    return r.stdout.strip()


def mysql(sql: str) -> str:
    r = subprocess.run(MYSQL_EXEC + [sql], capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"mysql failed: {r.stderr.strip()}\n  sql: {sql}")
    return r.stdout.strip()


def psql(sql: str) -> str:
    r = subprocess.run(PG_EXEC + [sql], capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"psql failed: {r.stderr.strip()}\n  sql: {sql}")
    return r.stdout.strip()


def sh(*args, check=True):
    r = subprocess.run(args, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise SystemExit(f"failed: {' '.join(args)}\n{r.stderr[-500:]}")
    return r


def _value_cols(a) -> list:
    """Which non-key columns to compare, per engine.

    MongoDB is the exception and it is structural, not a TODO: the document is a
    JSON STRING in the reference and a JSON string in rivet's `document` column,
    so a text comparison of the two would grade JSON key ORDER and whitespace
    rather than the values. The op/key comparison plus the per-column null-profile
    check in the live suite covers that engine; a value diff here would be noise.
    """
    return ["V"] if a.engine == "oracle" else ["v"]


def _rivet_json_column(a) -> list:
    """rivet's side of a Mongo value lives inside the `document` JSON column.

    Debezium's ExtractNewDocumentState flattens the document to the top level, so
    `$.v` reads the same cell on both sides. Comparing the two whole documents as
    text would grade JSON key ORDER and whitespace instead — which is what made
    this look like an engine a value comparison cannot cover.
    """
    return ["--rivet-json-column", "document"] if a.engine == "mongo" else []


def run_scenario(name: str, sql, t: str) -> None:
    """Drive one change pattern. Each is a shape the two tools could legitimately
    disagree about, which is the only reason to run it through a differential
    harness rather than a plain assertion."""
    if name == "crud":
        sql(insert(t, "(1,'a')", "(2,'b')"))
        sql(f"UPDATE {t} SET v='B' WHERE id=2")
        sql(f"DELETE FROM {t} WHERE id=1")
    elif name == "key-update":
        # An UPDATE that MOVES the primary key. PostgreSQL renders it as
        # `old-key: … new-tuple: …` on one line and rivet has a dedicated split for
        # it (finding #42); Debezium emits before/after. Whether the two agree on
        # which key the event belongs to is exactly the kind of question this
        # harness answers and a self-comparison cannot.
        sql(insert(t, "(1,'a')"))
        sql(f"UPDATE {t} SET id=9 WHERE id=1")
    elif name == "wide-txn":
        # Many rows in ONE transaction. rivet buffers a transaction whole and never
        # splits it across parts; the reference has no such constraint. A rollover
        # boundary landing inside the transaction is where an at-least-once break
        # would show up as a difference rather than as a count mismatch.
        sql(insert(t, *(f"({i},'v{i}')" for i in range(1, 51))))
        sql(f"UPDATE {t} SET v='x' WHERE id <= 25")
    elif name == "mid-stream-table":
        # A table created AFTER both cursors were pinned — Airbyte's
        # `newTableSnapshotTest`, which this repo has no equivalent of. rivet's
        # config names one table, so the point is not that it captures the new one:
        # it is that traffic on a table it does NOT capture must not disturb what it
        # does. The reference sees only its own include-list too, so agreement here
        # means both ignored the newcomer the same way.
        sql(create(f"{t}_late"))
        sql(insert(f"{t}_late", "(1,'late')"))
        sql(insert(t, "(1,'a')", "(2,'b')"))
        sql(f"UPDATE {t} SET v='B' WHERE id=2")
    else:
        raise SystemExit(f"unknown scenario {name}")


def run_scenario_mongo(name: str, t: str) -> None:
    """The same change patterns in the document model.

    `_id` is the key on both sides, and it is IMMUTABLE in MongoDB — so
    `key-update` cannot be expressed as an update at all. Replacing the document
    under a new `_id` is delete+insert by construction, which makes Mongo's answer
    to that scenario structurally the reference's answer. Recorded as `na` rather
    than run, because a scenario the engine cannot express is not a passing cell.
    """
    if name == "crud":
        mongo(f"db.{t}.insertMany([{{_id:1,v:'a'}},{{_id:2,v:'b'}}]); "
              f"db.{t}.updateOne({{_id:2}},{{$set:{{v:'B'}}}}); "
              f"db.{t}.deleteOne({{_id:1}})")
    elif name == "wide-txn":
        docs = ", ".join(f"{{_id:{i},v:'v{i}'}}" for i in range(1, 51))
        mongo(f"db.{t}.insertMany([{docs}]); "
              f"db.{t}.updateMany({{_id:{{$lte:25}}}},{{$set:{{v:'x'}}}})")
    elif name == "mid-stream-table":
        mongo(f"db.{t}_late.insertOne({{_id:1,v:'late'}}); "
              f"db.{t}.insertMany([{{_id:1,v:'a'}},{{_id:2,v:'b'}}]); "
              f"db.{t}.updateOne({{_id:2}},{{$set:{{v:'B'}}}})")
    elif name == "key-update":
        raise SystemExit("key-update is NA on MongoDB: _id is immutable, so the "
                         "scenario cannot be expressed — see run_scenario_mongo")
    else:
        raise SystemExit(f"unknown scenario {name}")


def _write_cfg(work, a, t, ckpt, out) -> str:
    """One rivet config writer, used for both the MySQL anchoring run and the
    scenario run — two copies would drift and the anchor would stop anchoring the
    thing being measured."""
    if a.engine == "postgres":
        src, tbl = f'{{ type: postgres, url: "{PG_URL}" }}', f"public.{t}"
        cdc_opts = f"{{ slot: riv_{t}, until_current: true }}"
    elif a.engine == "mongo":
        src, tbl = f'{{ type: mongo, url: "{MONGO_URL}" }}', t
        cdc_opts = f"{{ until_current: true, checkpoint: {ckpt} }}"
    elif a.engine == "mssql":
        src, tbl = f'{{ type: mssql, url: "{MSSQL_URL}" }}', f"dbo.{t}"
        cdc_opts = f"{{ capture_instance: dbo_{t}, until_current: true, checkpoint: {ckpt} }}"
    elif a.engine == "oracle":
        src, tbl = f'{{ type: oracle, url: "{ORACLE_URL}" }}', f"RIVET.{t.upper()}"
        cdc_opts = f"{{ until_current: true, checkpoint: {ckpt} }}"
    else:
        src, tbl = f'{{ type: mysql, url: "{MYSQL_URL}" }}', f"rivet.{t}"
        cdc_opts = f"{{ server_id: 9912, until_current: true, checkpoint: {ckpt} }}"
    cfg = os.path.join(work, "rivet.yaml")
    with open(cfg, "w") as f:
        f.write(f"""source: {src}
exports:
  - name: {t}_{a.scenario.replace('-', '_')}
    table: {tbl}
    mode: cdc
    format: parquet
    cdc: {cdc_opts}
    destination: {{ type: local, path: {out} }}
""")
    return cfg


def _fresh_work(path: str) -> str:
    """An empty, world-writable work dir the Debezium container (a different uid) can write its offsets and schema history into."""
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path, exist_ok=True)
    os.chmod(path, 0o777)
    return path


def sql_client(engine: str):
    """The function that runs SQL on `engine`; an engine without one is refused."""
    match engine:
        case "postgres":
            return psql
        case "mysql":
            return mysql
        case "mssql":
            return mssql
        case "oracle":
            return oracle
    raise ValueError(f"no SQL client for `{engine}`")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", default="postgres",
                    choices=source_keys())
    ap.add_argument("--table", default="oracle_t")
    ap.add_argument("--scenario", default="crud",
                    choices=["crud", "mid-stream-table", "key-update", "wide-txn", *ORACLE_REDO_SCENARIOS],
                    help="which change pattern to drive through both tools")
    ap.add_argument("--work", default="/tmp/cdc-oracle")
    ap.add_argument("--keep", action="store_true", help="leave the stand fixtures in place")
    a = ap.parse_args()
    if a.scenario in ORACLE_REDO_SCENARIOS and a.engine != "oracle":
        ap.error(f"--scenario {a.scenario} is an Oracle redo shape")

    t = a.table
    work = _fresh_work(os.path.join(a.work, a.engine, a.table, a.scenario))
    dbz_slot, riv_slot, pub = f"dbz_{t}", f"riv_{t}", f"pub_{t}"
    # Hyphens, NOT underscores: an underscore is illegal in a hostname per RFC 952,
    # and Debezium's http sink rejects the URL with `unsupported URI` — a message
    # that names the URI without saying which character offends. Cost three runs.
    safe = t.replace("_", "-")
    # The SCENARIO is part of the identity, same as the work dir: named from the
    # table alone, a leftover `srv-oracle-t` from the previous scenario made the
    # next one die on `Conflict. The container name is already in use` — a harness
    # failure that reads as an engine problem. Slots and publications key off the
    # table on purpose (they are server objects the scenario's own SQL manages).
    scen = a.scenario.replace("_", "-")
    sink, srv = f"sink-{safe}-{scen}", f"srv-{safe}-{scen}"
    # And remove a stale pair before starting: a run killed mid-flight (Ctrl-C, a
    # timeout) leaves them behind, and the next run must not inherit its capture.
    for c in (sink, srv):
        subprocess.run(["docker", "rm", "-f", c], capture_output=True)

    net = os.environ.get("CDC_ORACLE_NET") or (_network_of(MONGO_CONTAINER, NET) if a.engine == "mongo" else NET)
    ckpt = os.path.join(work, "rivet.ckpt")

    def cleanup():
        sh("docker", "rm", "-f", sink, srv, check=False)
        if a.engine == "postgres":
            psql(f"{drop(t, t + '_late')}; DROP PUBLICATION IF EXISTS {pub}")
            psql(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                 f"WHERE slot_name IN ('{dbz_slot}','{riv_slot}')")
        elif a.engine == "mongo":
            mongo(f"db.{t}.drop(); db.{t}_late.drop(); db.{t}_probe.drop()")
        elif a.engine == "mssql":
            for tt in (t, f"{t}_late"):
                mssql(f"IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance='dbo_{tt}') "
                      f"EXEC sys.sp_cdc_disable_table @source_schema='dbo', @source_name='{tt}', "
                      f"@capture_instance='dbo_{tt}'")
                mssql(f"IF OBJECT_ID('dbo.{tt}') IS NOT NULL DROP TABLE dbo.{tt}")
        elif a.engine == "oracle":
            for tt in (t, f"{t}_late", f"{t}_probe"):
                oracle(drop(tt))
            oracle(drop("log_mining_flush"), "system/rivet@localhost/FREEPDB1")
        elif MYSQL_FRESH:
            # The whole dedicated server dies with the run — dropping tables
            # through it first is not just pointless, it EXECS INTO A REMOVED
            # CONTAINER when ordered wrong (the first cut removed the server
            # above this drop, and cleanup's own SystemExit then MASKED the
            # run's real verdict as "No such container").
            sh("docker", "rm", "-f", MYSQL_FRESH_NAME, check=False)
        else:
            # `_probe` included: without it the liveness probe's table leaked on
            # the SHARED server and its fixed key made the second run die on a
            # duplicate — the documented escape hatch was single-use, and the
            # harness littered the very server whose litter it fled.
            mysql(drop(t, f"{t}_late", f"{t}_probe"))
        subprocess.run(["rm", "-f", ckpt, ckpt + ".owner"], check=False)

    cleanup()
    # AFTER the stale-state cleanup, never before: cleanup() also removes the
    # dedicated server (it IS stale state from a prior run), so creating first
    # meant the start-call silently destroyed the just-created server and the
    # first mysql() died with "No such container" — masked, on the first cut,
    # by the finally-cleanup's own crash.
    if a.engine == "mysql" and MYSQL_FRESH:
        fresh_mysql_source(net)
    try:
        # 1. fixture, and rivet's cursor, BEFORE any change.
        #
        # The engines pin their cursor differently and that is the whole alignment
        # question: PostgreSQL's slot is a server-side object created here, while
        # MySQL has NO server-side anchor — its checkpoint is a file, written by
        # the first run. So MySQL gets an anchoring run before the scenario, which
        # is the same guarantee reached by the other of the two documented anchor
        # models (see the process rules on per-engine anchors).
        if a.engine == "postgres":
            psql(create(t, "text"))
            psql(f"CREATE PUBLICATION {pub} FOR TABLE {t}")
            psql(f"SELECT pg_create_logical_replication_slot('{riv_slot}','test_decoding')")
        elif a.engine == "mongo":
            # A change stream needs the collection to EXIST before it can be
            # watched by name, so create it explicitly rather than relying on the
            # first insert — which would land before the cursor.
            mongo(f"db.createCollection('{t}')")
        elif a.engine == "mssql":
            # CDC must be enabled on the DB and the table, and the capture job needs
            # to have populated fn_cdc_get_min_lsn before either tool can read —
            # "enabled" is not "ready", the trap the process rules records for this engine.
            mssql("IF (SELECT is_cdc_enabled FROM sys.databases WHERE name='rivet') = 0 "
                  "EXEC sys.sp_cdc_enable_db")
            mssql(create(f"dbo.{t}"))
            mssql(f"EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='{t}', "
                  f"@role_name=NULL, @capture_instance='dbo_{t}'")
            for _ in range(40):
                if mssql(f"SELECT sys.fn_cdc_get_min_lsn('dbo_{t}')").strip() not in ("", "NULL"):
                    break
                time.sleep(2)
            else:
                raise SystemExit("capture instance never became readable")
        elif a.engine == "oracle":
            for tt in (t, f"{t}_probe"):
                oracle(create(tt, "varchar2(4000)", "number(18)"))
                oracle(f"ALTER TABLE {tt} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
            oracle(f"GRANT SELECT ON {t} TO c##rivetcdc")
        else:
            mysql(create(t, "text"))

        # 3. sink inside the stand's network: host.docker.internal did not carry
        #    the traffic, addressing the receiver by container name does.
        subprocess.run(["cp", os.path.join(HERE, "sink.py"), work], check=True)
        sh("docker", "run", "-d", "--name", sink, "--network", net,
           "-v", f"{work}:/data", "-e", "DBZ_SINK_OUT=/data/debezium.jsonl", "-e", "DBZ_SINK_HEADERS=1",
           SINK_IMAGE, "python", "/data/sink.py")

        # Per-engine connector config. The two differ in more than credentials:
        # PostgreSQL needs a publication and a slot name; MySQL needs a server id
        # distinct from rivet's, or the two dumps evict each other.
        if a.engine == "postgres":
            connector_block = f"""debezium.source.connector.class=io.debezium.connector.postgresql.PostgresConnector
debezium.source.database.hostname={PG_HOST_IN_NET}
debezium.source.database.port=5432
debezium.source.database.user=rivet
debezium.source.database.password=rivet
debezium.source.database.dbname=rivet
debezium.source.topic.prefix=oracle
debezium.source.plugin.name=pgoutput
debezium.source.slot.name={dbz_slot}
debezium.source.publication.name={pub}
debezium.source.table.include.list=public.{t}"""
        elif a.engine == "mongo":
            connector_block = f"""debezium.source.connector.class=io.debezium.connector.mongodb.MongoDbConnector
# The replica set advertises itself as 127.0.0.1:27017, so a driver that follows
# the RS topology from inside another container dials ITSELF. directConnection
# skips topology discovery; change streams still work because the node IS an RS
# member — only the discovery step is bypassed.
debezium.source.mongodb.connection.string=mongodb://{MONGO_HOST_IN_NET}:27017/?replicaSet=rs0&directConnection=true
debezium.source.topic.prefix=oracle
debezium.source.database.include.list=rivet
debezium.source.collection.include.list=rivet.{t},rivet.{t}_probe
debezium.source.capture.mode=change_streams_update_full
# A Mongo DELETE carries its `_id` only in the message KEY, and the http sink
# forwards the value alone — so the body arrives as
# an empty envelope and the key is unrecoverable. ExtractNewDocumentState
# lifts the key fields INTO the value (`__key.` prefixed), which is what makes the
# delete comparable at all. Without it the harness has to exclude Mongo deletes,
# i.e. stop checking the one operation whose loss is hardest to notice downstream.
debezium.transforms=unwrap
debezium.transforms.unwrap.type=io.debezium.connector.mongodb.transforms.ExtractNewDocumentState
debezium.transforms.unwrap.add.headers=op
debezium.transforms.unwrap.add.fields=op,id,collection
debezium.transforms.unwrap.delete.tombstone.handling.mode=rewrite"""
        elif a.engine == "mssql":
            connector_block = f"""debezium.source.connector.class=io.debezium.connector.sqlserver.SqlServerConnector
debezium.source.database.hostname={MSSQL_HOST_IN_NET}
debezium.source.database.port=1433
debezium.source.database.user=sa
debezium.source.database.password=Rivet_Passw0rd!
debezium.source.database.names=rivet
debezium.source.database.encrypt=false
debezium.source.topic.prefix=oracle
debezium.source.schema.history.internal=io.debezium.storage.file.history.FileSchemaHistory
debezium.source.schema.history.internal.file.filename=/data/schema-history.dat
debezium.source.table.include.list=dbo.{t}"""
        elif a.engine == "oracle":
            connector_block = f"""debezium.source.connector.class=io.debezium.connector.oracle.OracleConnector
debezium.source.database.url=jdbc:oracle:thin:@//{ORACLE_HOST_IN_NET}/FREE
debezium.source.database.user=system
debezium.source.database.password=rivet
debezium.source.database.dbname=FREE
debezium.source.database.pdb.name=FREEPDB1
debezium.source.topic.prefix=oracle
debezium.source.log.mining.strategy=online_catalog
debezium.source.schema.history.internal.store.only.captured.tables.ddl=true
debezium.source.schema.history.internal=io.debezium.storage.file.history.FileSchemaHistory
debezium.source.schema.history.internal.file.filename=/data/schema-history.dat
debezium.source.table.include.list=RIVET.{t.upper()},RIVET.{t.upper()}_PROBE"""
        else:
            connector_block = f"""debezium.source.connector.class=io.debezium.connector.mysql.MySqlConnector
debezium.source.database.hostname={MYSQL_HOST_IN_NET}
debezium.source.database.port=3306
debezium.source.database.user=root
debezium.source.database.password=rivet
debezium.source.database.server.id=9911
debezium.source.topic.prefix=oracle
debezium.source.schema.history.internal=io.debezium.storage.file.history.FileSchemaHistory
debezium.source.schema.history.internal.file.filename=/data/schema-history.dat
debezium.source.table.include.list=rivet.{t},rivet.{t}_probe"""

        props = f"""debezium.sink.type=http
debezium.sink.http.url=http://{sink}:8088/events
debezium.format.value=json
debezium.format.value.schemas.enable=false
debezium.format.key=json
debezium.format.key.schemas.enable=false
{connector_block}
debezium.source.offset.storage.file.filename=/data/offsets.dat
debezium.source.offset.flush.interval.ms=1000
debezium.source.snapshot.mode=no_data
quarkus.log.level=WARN
"""
        with open(os.path.join(work, "application.properties"), "w") as f:
            f.write(props)
        started_ms = int(mongo("Date.now()")) if a.engine == "mongo" else 0
        sh("docker", "create", "--name", srv, "--network", net,
           "-v", f"{work}:/data", DEBEZIUM_ORACLE_IMAGE if a.engine == "oracle" else DEBEZIUM_IMAGE)
        sh("docker", "cp", os.path.join(work, "application.properties"),
           f"{srv}:/debezium/config/application.properties")
        sh("docker", "start", srv)

        # 4. wait for the connector to be STREAMING, not merely for the container
        #    to be up. Refuses rather than proceeding: a scenario run against a
        #    dead reference is the silent-agreement case this harness forbids.
        for _ in range(60):
            time.sleep(2)
            st = sh("docker", "ps", "-q", "--filter", f"name={srv}", check=False).stdout.strip()
            if not st:
                # The MESSAGE is near the start of the JSON log line and the stack
                # frames are the tail — printing the tail shows only frames and
                # diagnoses nothing, which cost two runs here.
                raw = sh("docker", "logs", srv, check=False)
                blob = (raw.stdout or "") + (raw.stderr or "")
                msgs = re.findall(r'"message"\s*:\s*"(.*?)"', blob)
                why = "\n".join(dict.fromkeys(m[:300] for m in msgs[-6:])) or blob[:600]
                raise SystemExit(f"Debezium exited before streaming:\n{why}")
            if a.engine == "postgres":
                if psql(f"SELECT active FROM pg_replication_slots "
                        f"WHERE slot_name='{dbz_slot}'") == "t":
                    break
            elif a.engine == "mongo":
                cur = mongo("db.getSiblingDB('admin').aggregate(["
                            "{$currentOp:{idleCursors:true}},"
                            "{$match:{'cursor.originatingCommand.pipeline.0.$changeStream':"
                            "{$exists:true},"
                            f"'cursor.createdDate':{{$gte:new Date({started_ms})}}}}}}]).toArray().length")
                if cur.strip().isdigit() and int(cur.strip()) > 0:
                    break
            elif a.engine in ("mssql", "oracle"):
                # No slot and no dump thread to ask about. The connector's progress
                # IS its offsets file, so wait for it to appear rather than for the
                # container to be up — the same distinction the other engines make
                # with `active` and the binlog dump thread.
                if os.path.getsize(os.path.join(work, "offsets.dat")) > 0 \
                        if os.path.exists(os.path.join(work, "offsets.dat")) else False:
                    break
            else:
                # MySQL exposes no per-connector flag, so ask the SERVER who is
                # dumping its binlog: Debezium shows up in SHOW PROCESSLIST as a
                # Binlog Dump thread. Waiting on the container being up instead
                # would let the scenario start against a connector that has not
                # begun reading — the silent-agreement case by another route.
                if "Binlog Dump" in mysql("SHOW PROCESSLIST"):
                    break
        else:
            raise SystemExit("Debezium never became active on its slot")

        # 4b. STREAMING liveness, end to end — mysql only. The Binlog Dump
        # thread proves a dump CONNECTION, not delivery: on the shared
        # mysql-cdc server the connector intermittently stalls right after
        # attach (its own log warns "server has purged some binlogs"), the
        # drain then quiesces on schema events alone, and an empty reference
        # reads as 4 rivet-only rows — a harness race reported as a finding
        # (the exact class the mssql fixed-sleep comment below describes;
        # measured 2026-08-29: 3 consecutive DISAGREE, then AGREE under a log
        # tail). A probe row through a SEPARATE included table (excluded from
        # the comparison by compare.py's `%_probe` filter) proves the pipe
        # delivers DATA before the scenario is allowed to start.
        if a.engine not in SERVER_KEEPS_START:
            # A per-run key, so a leaked probe table from an interrupted run
            # cannot make the next INSERT a duplicate-key failure (which
            # mysql() turns into SystemExit -> a SKIPPED gate cell).
            probe_key = int(time.time() * 1000)
            if a.engine == "mysql":
                mysql(create(f"IF NOT EXISTS {t}_probe", key="bigint"))
                mysql(insert(f"{t}_probe", f"({probe_key},'probe')"))
            elif a.engine == "oracle":
                oracle(insert(f"{t}_probe", f"({probe_key},'probe')"))
            else:
                mongo(f"db.{t}_probe.insertOne({{_id: {probe_key}}})")
            probe_jsonl = os.path.join(work, "debezium.jsonl")
            # 300s, not 120: measured 2026-08-29 on the shared mysql-cdc
            # (weeks of accumulated test tables), the connector takes 2-4
            # MINUTES from Binlog-Dump-attach to actually delivering row
            # events — a manual insert flowed only ~3.5min after start. The
            # probe's whole point is to absorb that warmup instead of letting
            # the 6s drain quiescence grade it as 4 rivet-only rows.
            # 300s only for a SHARED server (measured warmup there ranged into
            # minutes); on the dedicated one the probe lands in seconds, and a
            # long ceiling would just turn a broken stand into a 5-minute hang
            # inside a 900s gate cell.
            for _ in range(30 if MYSQL_FRESH or a.engine != "mysql" else 150):
                if os.path.exists(probe_jsonl):
                    with open(probe_jsonl) as fh:
                        # Mongo's flattened events carry the op as `__op`.
                        if any(str(probe_key) in ln and ('"op"' in ln or '"__op"' in ln)
                               for ln in fh):
                            break
                time.sleep(2)
            else:
                # FACTS, not just a refusal: which is the ONE line that tells a
                # harness race from a genuinely broken reference (the original
                # diagnosis needed "server has purged some binlogs" out of the
                # container log, read by hand).
                blob = subprocess.run(["docker", "logs", srv],
                                      capture_output=True, text=True).stdout + \
                       subprocess.run(["docker", "logs", srv],
                                      capture_output=True, text=True).stderr
                msgs = [m for m in re.findall(r'"message":"(.*?)"', blob)][-6:]
                delivered = sum(1 for _ in open(probe_jsonl)) if os.path.exists(probe_jsonl) else 0
                tables = sorted(set(re.findall(r'"table":"([^"]+)"', 
                    open(probe_jsonl).read() if os.path.exists(probe_jsonl) else "")))
                # A MARKER on stdout the gate can grade: a bare SystemExit
                # lands in the gate's catch-all and becomes a non-blocking
                # SKIP, so the whole differential for an engine could vanish
                # silently — the same class of loss the harness exists to
                # catch, one layer up (critic RED-proof, 2026-08-29).
                print("REFERENCE-STALLED: the reference pipe never delivered "
                      "the liveness probe", flush=True)
                raise SystemExit(
                    f"Debezium never delivered the {a.engine} liveness probe — the "
                    "reference pipe is stalled; refusing to run a scenario that "
                    "would report the stall as a rivet finding.\n"
                    f"  reference lines delivered: {delivered}\n"
                    f"  source tables seen: {tables or '(none)'}\n"
                    "  last connector messages:\n    "
                    + "\n    ".join(dict.fromkeys(m[:200] for m in msgs)))

        # 5. the scenario — applied through the engine's own client
        binary = os.environ.get("RIVET_BIN", "./target/debug/rivet")
        if a.engine != "postgres":
            # MySQL has no server-side anchor: the checkpoint file IS the cursor,
            # and it is written by a run. Anchor BEFORE the scenario so both tools
            # start from the same point.
            _anchor_cfg = _write_cfg(work, a, t, ckpt, os.path.join(work, "anchor_out"))
            subprocess.run([binary, "run", "--config", _anchor_cfg],
                           capture_output=True, text=True)
        if a.engine == "mongo":
            run_scenario_mongo(a.scenario, t)
        elif a.scenario in ORACLE_REDO_SCENARIOS:
            run_redo_scenario(a.scenario, t)
        else:
            run_scenario(a.scenario, sql_client(a.engine), t)
        # Wait for the SOURCE to have made the changes readable, then let the
        # reference flush. A fixed sleep produced an intermittent false
        # disagreement on SQL Server: its capture job is asynchronous, and 75
        # changes did not always reach the change table within 8s — the second run
        # of the identical scenario agreed. A harness that reports its own race as
        # a finding is worse than none, so the wait is on the engine's own
        # progress marker where it has one.
        if a.engine == "mssql":
            for _ in range(30):
                if mssql(f"SELECT COUNT(*) FROM cdc.dbo_{t}_CT").strip().isdigit() and \
                   int(mssql(f"SELECT COUNT(*) FROM cdc.dbo_{t}_CT").strip()) > 0:
                    break
                time.sleep(2)
            # let the job settle past the last batch it just reported
            time.sleep(6)
        # Wait for the REFERENCE to stop producing, not for a clock. A fixed 8s
        # flush let Debezium deliver 30 of 100 changes on a 75-change SQL Server
        # scenario, and the 63 resulting `rivet-only` rows read as a finding
        # against rivet when the truth was that the reference had not finished.
        # Quiescence is the honest signal: stop when the capture has not grown for
        # three consecutive checks.
        jsonl = os.path.join(work, "debezium.jsonl")
        stable, last = 0, -1
        for _ in range(60):
            time.sleep(2)
            n = sum(1 for _ in open(jsonl)) if os.path.exists(jsonl) else 0
            stable = stable + 1 if n == last and n > 0 else 0
            last = n
            if stable >= 3:
                break
        else:
            print(f"warning: reference never quiesced (last count {last})", file=sys.stderr)

        # 6. rivet over the same window
        out = os.path.join(work, "rivet_out")
        subprocess.run(["rm", "-rf", out], check=False)
        cfg = _write_cfg(work, a, t, ckpt, out)
        r = subprocess.run([binary, "run", "--config", cfg], capture_output=True, text=True)
        if r.returncode != 0:
            print(r.stdout[-800:], r.stderr[-800:], file=sys.stderr)
            raise SystemExit("rivet run failed")

        # 7. compare — the guard inside refuses a silent capture
        argv = ([sys.executable, os.path.join(HERE, "compare.py"),
                               "--rivet-dir", out,
                               "--debezium-jsonl", os.path.join(work, "debezium.jsonl"),
                               # The liveness probe's own table, by EXACT name:
                               # its events are harness plumbing on the
                               # reference side and must not read as a finding.
                               *(["--exclude-table", f"{t}_probe".upper() if a.engine == "oracle" else f"{t}_probe"]
                                 if a.engine not in SERVER_KEEPS_START else []),
                               # MongoDB's key is `_id` on both sides — rivet writes
                               # it under that name and Debezium's after-document
                               # carries it likewise.
                               "--key", {"mongo": "_id", "oracle": "ID"}.get(a.engine, "id"),
                               # Compare the VALUE too — ON by default as of
                               # 2026-08-25. Without it the harness is blind to cell
                               # corruption: a parquet with 100% of a column NULLed
                               # reports AGREE, measured, and says so in its own
                               # output now.
                               #
                               # It was opt-in because the DELETE path "compared
                               # unequal". Diagnosing that turned up two defects in
                               # the COMPARISON, not in either tool: (1) the two
                               # views projected columns in different orders and
                               # EXCEPT compares by POSITION, so with values on, all
                               # four rows of a four-row scenario reported as
                               # both-sides-only; (2) a DELETE carries its image in
                               # `before`, not `after`, so rivet's before-image was
                               # compared against NULL. Both fixed; PostgreSQL crud
                               # now AGREES on (op, key, v).
                               *sum((["--value", v] for v in _value_cols(a)), []),
                               *_rivet_json_column(a),
                               ]
                              # MEASURED after adding ExtractNewDocumentState: the
                              # transform flattens inserts and updates so their `_id`
                              # IS comparable, but a delete still arrives as
                              # `__deleted: true, __op: d` with no key at all. The
                              # key lives in the message KEY, which the http sink does
                              # not forward, and no transform option tried lifts it
                              # for the delete case. Excluded BY FLAG, with the reason
                              # here and in the README — an excluded op nobody wrote
                              # down is an op nobody checks.
                              + (["--exclude-op", "delete"] if a.engine == "mongo" else [])
                              )
        rc = subprocess.run(argv).returncode
        # Positive control: with the probe NOT excluded the reference holds one row
        # rivet never saw, so the same comparison must DISAGREE — an oracle that
        # cannot is blind, and its AGREE above means nothing.
        if rc == 0 and a.engine not in SERVER_KEEPS_START:
            ex = argv.index("--exclude-table")
            ctl = subprocess.run(argv[:ex] + argv[ex + 2:], capture_output=True, text=True)
            if ctl.returncode == 0:
                print("ORACLE-BLIND: the comparison still AGREEs with the liveness probe "
                      "left in — it cannot see a one-sided row", flush=True)
                return 1
            print("control: the probe left in reads as DISAGREE — the comparison sees "
                  "one-sided rows", flush=True)
        return rc
    finally:
        if not a.keep:
            cleanup()


if __name__ == "__main__":
    sys.exit(main())
