"""Source-parity sweep (BATCH) + the stale-fixture pre-run sweep.

Two ports that share a name and nothing else:

* `dev/sweep/source_parity_sweep.sh` → `source_parity()`
  The BATCH half of rivet's strongest oracle. Per engine it seeds a hostile type
  fixture (1000 rows: low-cardinality, null-heavy, `DECIMAL(38,10)` differing in
  the 10th decimal, unicode/emoji, uuid, json, date), exports it with rivet, and
  compares a per-column profile computed from the SOURCE (direct DB query)
  against the DESTINATION parquet read by DuckDB. It does NOT trust rivet's own
  counters, which is the point: row loss, null injection, distinct collapse and
  decimal truncation all survive a self-oracle. Exit 1 on any mismatch.

  The CDC half is `dev/pytools/cdc_soak.py source-parity`, and this module
  deliberately IMPORTS its comparison core (`Tally`, `norm`, `chk`, `grade`,
  `ddv`, `dc_exec`) rather than re-deriving it — the two sweeps drifted apart in
  bash precisely because each carried its own copy of `norm`/`chk`.

* `dev/sweep-test-cruft.sh` → `test_cruft()`
  Drops test objects left behind by INTERRUPTED live runs, on every stand source (`source: true` in the
  compose x-stand blocks) (tables, PG slots, Mongo databases and collections,
  fake-gcs objects under a dead pid's prefix; the cloud with `--cloud`). Live tests name objects `<prefix>_<pid>r<counter>`
  (`rivet_core::object_name::unique_name`, `registry.mint`); an object is dropped only when that pid is no
  longer running, so a concurrent live run is never swept. Until `legacy_object_names.until` the dated
  transition arm (`registry.legacy_orphaned`) also drops main's `<prefix>[_h<tag>]_<pid>_<n>` names and
  `rivet_matrix_soak` by the same rule. Cloud objects (BigQuery
  `rivet_tmp_*` datasets, `rivet_e2e` tables, the GCS test bucket) are dropped by
  AGE past `cloud_ttl_hours`, since several machines share them.

Usage:

    python3 dev/pytools/sweep.py source-parity [rivet-binary]
    python3 dev/pytools/sweep.py test-cruft

WHAT IS DELIBERATELY DIFFERENT FROM THE BASH (each one a bug it shipped):

1. **No `trap`, so every early exit leaked.** Same gap as the CDC sibling: a
   Ctrl-C mid-sweep, or the `exit 2` preconditions, left `sweep_src` behind on
   whichever engines had been seeded plus the `mktemp -d` output tree (three
   engines × 1000 rows of parquet). Each engine's body is now `try/finally`, and
   the tempdir is removed in a `finally` around all three. (The batch sweep has
   no replication slot or capture instance to leak — that half of the CDC
   sibling's leak is CDC-only.)
2. **An empty source read no longer compares equal to an empty destination.**
   `MY()`/`MS()` sent the client's stderr to `/dev/null` (bug class 8), so a
   down engine produced `src=""`; the export then wrote no parquet, so `ddv`
   returned `""` too — and `chk` printed **`ok`** for a comparison of nothing
   against nothing. CONFIRMED by running the bash against this stack with the
   batch mssql container down: it printed **13 `ok` cells for an engine that was
   not running**, then exited 1 on the single "rivet FAILED" tally — i.e. it
   reported `SILENT-CORRUPTION DETECTED` (which
   `tests/live/live_source_parity_sweep.rs` reads as a real regression) for a
   service that was merely absent. Now: a seed that cannot run marks that engine
   NOT AVAILABLE, prints no cells for it, and — unless a genuine mismatch was
   found elsewhere, which outranks it — ends as `sweep INCOMPLETE` with **exit
   2**, the code that wrapper already documents as "a service down" and turns
   into a SKIP. A destination with no `.parquet` is likewise a named failure
   rather than an agreement.
KNOWN-WEAK ORACLE, kept as-is for fidelity: `norm()` (imported from `cdc_soak`)
strips trailing zeros — `sed 's/0*$//'` — so the two sides can agree across
engines that render decimals differently. It also means `1000` normalises to `1`,
so the comparison is blind to some magnitude differences in the LAST field of a
value. Reproduced bug-for-bug rather than tightened, because tightening it would
change which cells fail.
"""

from __future__ import annotations

import os
import shutil
import socket
import sys
import tempfile
from pathlib import Path
from typing import Sequence
from unittest import mock

if __package__:
    from . import cdc_soak, cdc_stand, registry, shell, warehouse_env
    from .engine_keys import source_keys
else:  # executed as a plain script: `python3 dev/pytools/sweep.py`
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import cdc_soak  # type: ignore[no-redef]
    import cdc_stand  # type: ignore[no-redef]
    import registry  # type: ignore[no-redef]
    import shell  # type: ignore[no-redef]
    import warehouse_env  # type: ignore[no-redef]
    from engine_keys import source_keys  # type: ignore[no-redef]

ROOT = shell.ROOT

USAGE = (
    "usage: dev/pytools/sweep.py source-parity [rivet-binary]\n"
    "       dev/pytools/sweep.py test-cruft [--cloud [--gate]]\n"
    "       dev/pytools/sweep.py --self-test | live-self-test"
)

# The comparison core is the CDC sibling's, on purpose — one `norm`, one `chk`,
# one column list for both sweeps.
Tally = cdc_soak.Tally
grade = cdc_soak.grade
norm = cdc_soak.norm
ddv = cdc_soak.ddv
SWEEP_ROWS = cdc_soak.SWEEP_ROWS

# ── batch stack (the OTHER ports than the cdc profile: 5432 / 3306 / 1433) ─────
PG_URL = registry.stand_source("postgres")["url"]
MY_URL = registry.stand_source("mysql")["url"]
MS_URL = registry.stand_source("mssql")["url"]


def export_parquet(t: Tally, rivet: Path, engine: str, url: str, query: str, out: Path) -> bool:
    """Write `<out>.yaml`, run one `mode: full` export into `<out>` and say whether the run succeeded.

    `atomic_write` rather than `printf > "$4.yaml"`: the redirect truncates the
    config before the generator writes it, so an interrupted write left a
    half-config that rivet then reported as a parse error.
    """
    cfg = Path(f"{out}.yaml")
    shell.atomic_write(
        cfg,
        f'source: {{ type: {engine}, url: "{url}" }}\n'
        "exports:\n"
        "  - name: s\n"
        f'    query: "{query}"\n'
        "    mode: full\n"
        "    format: parquet\n"
        f'    destination: {{ type: local, path: "{out}" }}\n',
    )
    return cdc_soak.run_rivet(t, rivet, cfg)


def _unavailable(engine: str, proc: shell.Proc, hint: str) -> str:
    """A down engine is an ENVIRONMENT gap (exit 2), not a corruption finding.

    The bash reported it as corruption: with the client's stderr in `/dev/null`
    the source profile came back empty, the export failed ("rivet FAILED"), and
    the run ended on `SILENT-CORRUPTION DETECTED` + exit 1 — which
    `tests/live/live_source_parity_sweep.rs` reads as a real regression. Exit 2 is
    the code that wrapper turns into a SKIP, and it is what "a service down"
    already meant in its own comment.
    """
    detail = (proc.stderr or proc.stdout).strip().splitlines()
    reason = detail[-1] if detail else f"exit {proc.returncode}"
    # stdout, because the Rust wrapper echoes stdout when it decides to skip.
    print(f"  {engine} NOT AVAILABLE: {reason}")
    shell.skip(f"{engine}: not available — {hint}")
    return f"{engine} not available ({reason})"


# ── Postgres ───────────────────────────────────────────────────────────────────
PG_SEED = (
    "DROP TABLE IF EXISTS sweep_src; CREATE TABLE sweep_src (id BIGINT PRIMARY KEY, "
    "k INT, maybe_null INT, amount DECIMAL(38,10), label TEXT, uid UUID, ts TIMESTAMP, "
    "payload JSONB, d DATE);\n"
    "INSERT INTO sweep_src SELECT g, g%50, CASE WHEN g%3=0 THEN NULL ELSE g END, "
    "(g::numeric*0.0000000001), CASE WHEN g%7=0 THEN NULL ELSE 'rôw_😀_'||(g%100) END, "
    "gen_random_uuid(), timestamp '2020-01-01'+(g||' minutes')::interval, "
    f"json_build_object('k',g%50,'v',g)::jsonb, date '2020-01-01'+g FROM generate_series(1,{SWEEP_ROWS}) g;"
)


def _sweep_postgres(t: Tally, rivet: Path, out: Path) -> str | None:
    """Returns None when the engine ran, or a reason string when it was down."""

    def pg(q: str, *, timeout: float | None = 600) -> shell.Proc:
        return cdc_soak.dc_exec("postgres", *cdc_stand.psql_argv(q), timeout=timeout)

    print("== BATCH postgres ==")
    # Checked where the bash had `>/dev/null`: a seed that cannot run is the
    # difference between "this engine is corrupting values" and "this engine is
    # not up", and the bash reported the second as the first.
    seeded = pg(PG_SEED, timeout=None)
    if not seeded.ok:
        return _unavailable("postgres", seeded, "docker compose up -d postgres")
    try:
        ran = export_parquet(t, rivet, "postgres", PG_URL, "SELECT * FROM sweep_src", out / "pg")
        grade(
            t,
            ran,
            out / "pg",
            lambda c: pg(
                f"SELECT count(*)||'/'||count({c})||'/'||count(distinct {c}) FROM sweep_src"
            ).check("postgres: read sweep_src").stdout.strip(),
            lambda c: pg(f"SELECT COALESCE(SUM({c}),0) FROM sweep_src").check("postgres: read sweep_src").stdout.strip(),
            f"read_parquet('{out / 'pg'}/*.parquet')",
        )
    finally:
        pg("DROP TABLE sweep_src;")
    return None


# ── MySQL ──────────────────────────────────────────────────────────────────────
MY_SEED = (
    "DROP TABLE IF EXISTS sweep_src; CREATE TABLE sweep_src (id BIGINT PRIMARY KEY, "
    "k INT, maybe_null INT, amount DECIMAL(38,10), label VARCHAR(60), uid CHAR(36), "
    "ts DATETIME, payload JSON, d DATE);\n"
    "SET SESSION cte_max_recursion_depth=4000;\n"
    "INSERT INTO sweep_src WITH RECURSIVE seq(g) AS (SELECT 1 UNION ALL SELECT g+1 FROM seq "
    f"WHERE g<{SWEEP_ROWS}) SELECT g,g%50,IF(g%3=0,NULL,g),CAST(g AS DECIMAL(38,10))"
    "*0.0000000001,IF(g%7=0,NULL,CONCAT('rôw_😀_',g%100)),UUID(),"
    "TIMESTAMP('2020-01-01')+INTERVAL g MINUTE,JSON_OBJECT('k',g%50,'v',g),"
    "DATE('2020-01-01')+INTERVAL g DAY FROM seq;"
)


def _sweep_mysql(t: Tally, rivet: Path, out: Path) -> str | None:
    def my(q: str, *, timeout: float | None = 600) -> shell.Proc:
        return cdc_soak.dc_exec("mysql", *cdc_stand.mysql_argv(q), timeout=timeout)

    print("== BATCH mysql ==")
    seeded = my(MY_SEED, timeout=None)
    if not seeded.ok:
        return _unavailable("mysql", seeded, "docker compose up -d mysql")
    try:
        ran = export_parquet(t, rivet, "mysql", MY_URL, "SELECT * FROM sweep_src", out / "my")
        grade(
            t,
            ran,
            out / "my",
            lambda c: my(
                f"SELECT CONCAT(count(*),'/',count({c}),'/',count(distinct {c})) FROM sweep_src"
            ).check("mysql: read sweep_src").stdout.strip(),
            lambda c: my(f"SELECT COALESCE(SUM({c}),0) FROM sweep_src").check("mysql: read sweep_src").stdout.strip(),
            f"read_parquet('{out / 'my'}/*.parquet')",
        )
    finally:
        my("DROP TABLE sweep_src;")
    return None


# ── SQL Server ─────────────────────────────────────────────────────────────────
MS_SEED = (
    "IF OBJECT_ID('dbo.sweep_src','U') IS NOT NULL DROP TABLE dbo.sweep_src; "
    "CREATE TABLE dbo.sweep_src (id BIGINT PRIMARY KEY, k INT, maybe_null INT, "
    "amount DECIMAL(38,10), label NVARCHAR(60), uid UNIQUEIDENTIFIER, ts DATETIME2, "
    "payload NVARCHAR(200), d DATE);\n"
    ";WITH seq(g) AS (SELECT 1 UNION ALL SELECT g+1 FROM seq WHERE "
    f"g<{SWEEP_ROWS}) INSERT INTO dbo.sweep_src SELECT g,g%50,"
    "CASE WHEN g%3=0 THEN NULL ELSE g END,CAST(g*0.0000000001 AS DECIMAL(38,10)),"
    "CASE WHEN g%7=0 THEN NULL ELSE N'rôw_'+CAST(g%100 AS NVARCHAR(10)) END,NEWID(),"
    "DATEADD(MINUTE,g,CAST('2020-01-01' AS DATETIME2)),"
    "N'{\"k\":'+CAST(g%50 AS NVARCHAR(10))+N',\"v\":'+CAST(g AS NVARCHAR(10))+N'}',"
    "DATEADD(DAY,g,CAST('2020-01-01' AS DATE)) FROM seq OPTION (MAXRECURSION 0);"
)


def _sweep_mssql(t: Tally, rivet: Path, out: Path) -> str | None:
    def ms(q: str, *, timeout: float | None = 600) -> shell.Proc:
        return cdc_soak.dc_exec(
            "mssql", *cdc_stand.sqlcmd_argv(q, wide=True, nocount=True), timeout=timeout
        )

    print("== BATCH mssql ==")
    seeded = ms(MS_SEED, timeout=None)
    if not seeded.ok:
        return _unavailable("mssql", seeded, "docker compose up -d mssql")
    try:
        ran = export_parquet(t, rivet, "mssql", MS_URL, "SELECT * FROM dbo.sweep_src", out / "ms")
        grade(
            t,
            ran,
            out / "ms",
            lambda c: ms(
                f"SELECT CAST(count(*) AS VARCHAR)+'/'+CAST(count({c}) AS VARCHAR)+'/'"
                f"+CAST(count(distinct {c}) AS VARCHAR) FROM dbo.sweep_src"
            ).check("mssql: read sweep_src").stdout.strip(),
            lambda c: ms(
                f"SELECT CAST(COALESCE(SUM({c}),0) AS VARCHAR(64)) FROM dbo.sweep_src"
            ).check("mssql: read sweep_src").stdout.strip(),
            f"read_parquet('{out / 'ms'}/*.parquet')",
        )
    finally:
        ms("DROP TABLE dbo.sweep_src;")
    return None


def source_parity(binary: str | Path | None = None) -> int:
    """The BATCH value-parity sweep across PostgreSQL, MySQL and SQL Server.

    All three engines always run, as in the CDC sibling: a sweep that quietly
    drops an engine is worse than one that fails, because the missing engine's
    decode path is exactly where a silent-corruption bug survives.

    Exit codes are the ones `tests/live/live_source_parity_sweep.rs` reads: 0
    clean, 1 corruption, **2 environment/setup missing** (which that wrapper
    turns into a SKIP rather than a failure).
    """
    spelled = str(binary or os.environ.get("RIVET") or "target/debug/rivet")
    rivet = Path(spelled)
    if not rivet.is_absolute():
        rivet = ROOT / rivet
    if not (rivet.is_file() and os.access(rivet, os.X_OK)):
        raise shell.Fail(
            f"rivet not at {spelled} (cargo build --bin rivet, or set RIVET=)", code=2
        )
    if not shell.have("duckdb"):
        raise shell.Fail("the pinned duckdb package is not importable — run through `uv run`", code=2)

    t = Tally()
    out = Path(tempfile.mkdtemp(prefix="rivet-parity-batch-"))
    print("###### rivet source-parity sweep (batch) ######")
    missing: list[str] = []
    try:
        for engine in source_keys():
            engine_sweep = globals().get(f"_sweep_{engine}")
            if engine_sweep is None:
                print(f"  {engine}: this sweep has no batch comparison for it")
                continue
            reason = engine_sweep(t, rivet, out)
            if reason:
                missing.append(reason)
    finally:
        # The bash's `rm -rf "$OUT"` ran only on the happy path.
        shutil.rmtree(out, ignore_errors=True)

    print("###############################################")
    cdc_soak.verdict(t, "BATCH")
    if missing:
        raise shell.Fail("sweep INCOMPLETE: " + "; ".join(missing), code=2)
    return 0


# ══ dev/sweep-test-cruft.sh ════════════════════════════════════════════════════
def _orphaned(name: str) -> bool:
    """A test object whose owner is gone: a grammar name, or a main-era name through the dated transition arm."""
    return registry.orphaned(name) or registry.legacy_orphaned(name)


def _orphaned_here(name: str) -> bool:
    """A server-level test object of THIS machine whose owner is gone: a grammar name, or a main-era one until the arm's date."""
    return registry.orphaned_here(name) or registry.legacy_orphaned_here(name)


def _lines(p: shell.Proc) -> list[str]:
    """Non-empty stripped stdout lines."""
    return [ln.strip() for ln in p.stdout.splitlines() if ln.strip()]


def _report(source: str, what: str, dropped: list[str], failed: list[str]) -> None:
    """One line per source and object kind."""
    print(f"  {source}: {len(dropped)} orphaned {what} dropped" + (f", {len(failed)} FAILED: {failed[:3]}" if failed else ""))


def _drop_gone(q, source: str, what: str, listing: str, drop, gone=_orphaned) -> None:
    """Run `drop(name)` for each name `listing` returns whose test process is `gone`, reporting only when one was found."""
    listed = q(listing)
    if not listed.ok:
        return
    dropped, failed = [], []
    for name in filter(gone, _lines(listed)):
        (dropped if q(drop(name)).ok else failed).append(name)
    if dropped or failed:
        _report(source, what, dropped, failed)


def _pg_slots(source: str, container: str, db: str | None = "rivet") -> None:
    """Inactive replication slots of gone test processes on one PostgreSQL cluster: each pins WAL."""
    q = lambda sql: shell.docker_exec(container, *cdc_stand.psql_argv(sql, db=db), timeout=300)  # noqa: E731
    _drop_gone(q, source, "replication slots", "SELECT slot_name FROM pg_replication_slots WHERE NOT active",
               lambda slot: f"SELECT pg_drop_replication_slot({_lit(slot)})")


def _as_admin(engine: str, container: str):
    """A runner of one statement as the administrator of `engine`'s server, outside any test database; a SQL error is a failed result."""
    match engine:
        case "postgres":
            return lambda sql: shell.docker_exec(container, *cdc_stand.psql_argv(sql, db="rivet"), timeout=300)
        case "mysql":
            root = shell.mysql_client("-N", "-e", user="root", password=os.environ.get("RIVET_MYSQL_ROOT_PASSWORD", "rivet"))
            return lambda sql: shell.docker_exec(container, *root, sql, timeout=300)
        case "mssql":
            return _ms_query(container, "master")
        case "oracle":
            return _ora_query(container, "system")
        case "clickhouse":
            return lambda sql: shell.docker_exec(container, "clickhouse-client", "-u", "rivet", "--password", "rivet", "-q", sql, timeout=300)
    raise ValueError(f"no administrator login is known for `{engine}`")


def _ora_query(container: str, user: str):
    """A runner of one SQL*Plus statement as `user` in the Oracle stand's pluggable database."""
    from urllib.parse import urlparse

    u = urlparse(registry.stand_source("oracle")["url"])
    who = f"{user}/{u.password}@localhost/{u.path.lstrip('/')}"
    head = "set heading off feedback off pagesize 0 linesize 4000 trimspool on\nwhenever sqlerror exit failure\n"
    return lambda sql: shell.docker_exec(container, "sqlplus", "-s", "-L", who, stdin=f"{head}{sql}\nexit\n", timeout=300)


def _pg_server_cruft(source: str, container: str) -> None:
    """Orphaned databases of one PostgreSQL cluster, then its roles with what they own or were granted in the persistent databases."""
    ident = lambda name: '"' + name.replace('"', '""') + '"'  # noqa: E731
    q = _as_admin("postgres", container)
    _drop_gone(q, source, "databases", "SELECT datname FROM pg_database", lambda n: f"DROP DATABASE IF EXISTS {ident(n)}")
    roles = "SELECT rolname FROM pg_roles"
    for role in filter(_orphaned, _lines(q(roles))):
        for db in registry.load()["databases"]:
            shell.docker_exec(container, *cdc_stand.psql_argv(f"DROP OWNED BY {ident(role)} CASCADE", db=db), timeout=300)
    _drop_gone(q, source, "roles", roles, lambda n: f"DROP ROLE IF EXISTS {ident(n)}")


def _pg_cruft(source: str, container: str, db: str) -> None:
    """Orphaned tables, publications and inactive replication slots on one PostgreSQL database."""
    q = lambda sql: shell.docker_exec(container, *cdc_stand.psql_argv(sql, db=db), timeout=300)  # noqa: E731
    listed = q("SELECT schemaname||'.'||tablename FROM pg_tables WHERE schemaname NOT IN ('pg_catalog','information_schema')")
    if not listed.ok:
        return
    dropped, failed = [], []
    for fq in _lines(listed):
        schema, name = fq.split(".", 1)
        if _orphaned(name):
            ident = '"' + schema.replace('"', '""') + '"."' + name.replace('"', '""') + '"'
            (dropped if q(f"DROP TABLE IF EXISTS {ident} CASCADE").ok else failed).append(fq)
    _report(f"{source}/{db}", "tables", dropped, failed)
    _drop_gone(q, f"{source}/{db}", "publications", "SELECT pubname FROM pg_publication",
               lambda n: 'DROP PUBLICATION IF EXISTS "' + n.replace('"', '""') + '"')
    _pg_slots(source, container, db)


def _my_cruft(source: str, container: str, db: str) -> None:
    """Orphaned tables on one MySQL database."""
    listed = shell.docker_exec(container, *cdc_stand.mysql_argv("SHOW TABLES", db=db), timeout=300)
    if not listed.ok:
        return
    dropped, failed = [], []
    for name in _lines(listed):
        if _orphaned(name):
            ok = shell.docker_exec(container, *cdc_stand.mysql_argv(f"DROP TABLE IF EXISTS {_my_quote(name)}", db=db)).ok
            (dropped if ok else failed).append(name)
    _report(f"{source}/{db}", "tables", dropped, failed)


def _my_server_cruft(source: str, container: str) -> None:
    """Orphaned databases and accounts of one MySQL server, as root."""
    q = _as_admin("mysql", container)
    _drop_gone(q, source, "databases", "SHOW DATABASES", lambda n: f"DROP DATABASE IF EXISTS {_my_quote(n)}")
    _drop_gone(q, source, "accounts", "SELECT user FROM mysql.user WHERE host = '%'", lambda n: f"DROP USER IF EXISTS {_my_quote(n)}@'%'")


def _ora_cruft(source: str, container: str) -> None:
    """Orphaned tables in the Oracle stand's app schema, dropped with PURGE, then the logon triggers and users of gone tests."""
    q = _ora_query(container, "rivet")
    listed = q("SELECT table_name FROM user_tables;")
    if not listed.ok:
        return
    dropped, failed = [], []
    for name in _lines(listed):
        if _orphaned(name):
            ident = '"' + name.replace('"', '""') + '"'
            (dropped if q(f"DROP TABLE {ident} PURGE;").ok else failed).append(name)
    _report(source, "tables", dropped, failed)
    system = _as_admin("oracle", container)
    _drop_gone(system, source, "logon triggers", "SELECT trigger_name FROM user_triggers WHERE base_object_type LIKE 'SCHEMA%';",
               lambda n: f'DROP TRIGGER "{n}";', gone=lambda n: _orphaned(n.removesuffix("_LOGON")))
    _drop_gone(system, source, "users", "SELECT username FROM all_users;", lambda n: f'DROP USER "{n}" CASCADE;')


def _ms_query(container: str, db: str):
    """A runner of one SQL Server statement in `db` whose SQL error is a failed result, not an exit 0."""
    return lambda sql: shell.docker_exec(
        container, *cdc_stand.sqlcmd_argv(sql, db=db, wide=True, nocount=True, fail_on_error=True), timeout=300
    )


def _ms_cruft(source: str, container: str, db: str) -> None:
    """Orphaned tables and users on one SQL Server database — CDC disabled BEFORE the drop, or the change table is orphaned."""
    q = _ms_query(container, db)
    listed = q("SELECT s.name+'|'+t.name+'|'+CAST(t.is_tracked_by_cdc AS varchar) FROM sys.tables t "
               "JOIN sys.schemas s ON s.schema_id=t.schema_id WHERE s.name <> 'cdc' AND t.is_ms_shipped=0")
    if not listed.ok:
        return
    dropped, failed = [], []
    for row in _lines(listed):
        parts = row.split("|")
        if len(parts) != 3 or not _orphaned(parts[1]):
            continue
        schema, name, tracked = parts
        sq, nq = schema.replace("'", "''"), name.replace("'", "''")
        disable = (f"EXEC sys.sp_cdc_disable_table @source_schema=N'{sq}', @source_name=N'{nq}', "
                   "@capture_instance=N'all'; ") if tracked == "1" else ""
        ident = "[" + schema.replace("]", "]]") + "].[" + name.replace("]", "]]") + "]"
        (dropped if q(f"{disable}DROP TABLE IF EXISTS {ident}").ok else failed).append(f"{schema}.{name}")
    _report(f"{source}/{db}", "tables", dropped, failed)
    _ms_orphans(q, f"{source}/{db}", "users", "SELECT name FROM sys.database_principals WHERE type = 'S'", "DROP USER")


def _ms_orphans(q, source: str, what: str, listing: str, drop: str) -> None:
    """Drop each name `listing` returns that this machine's dead process created with `drop <name>`."""
    on_server = " ON SERVER" if drop.startswith("DROP EVENT SESSION") else ""
    _drop_gone(q, source, what, listing, lambda n: f"{drop} [{n.replace(']', ']]')}]{on_server}", gone=_orphaned_here)


def _ms_server_cruft(source: str, container: str) -> None:
    """Orphaned databases, Extended Events sessions and logins of one SQL Server instance, after its users are dropped."""
    q = _as_admin("mssql", container)
    _drop_gone(q, source, "databases", "SELECT name FROM sys.databases", lambda n: f"DROP DATABASE [{n.replace(']', ']]')}]")
    _ms_orphans(q, source, "event sessions", "SELECT name FROM sys.server_event_sessions", "DROP EVENT SESSION")
    _ms_orphans(q, source, "logins", "SELECT name FROM sys.server_principals WHERE type = 'S'", "DROP LOGIN")


def _clickhouse_cruft(source: str, container: str) -> None:
    """Orphaned databases and users of one ClickHouse server."""
    q = _as_admin("clickhouse", container)
    for what, listing, drop in (("databases", "SHOW DATABASES", "DROP DATABASE"), ("users", "SHOW USERS", "DROP USER")):
        _drop_gone(q, source, what, listing, lambda n, drop=drop: f"{drop} IF EXISTS {_my_quote(n)}")


_MONGO_SWEEP_JS = """
const keep = %s, orphan = new Set(%s);
let dbs = 0, colls = 0;
db.adminCommand({listDatabases: 1}).databases.forEach(d => {
  if (orphan.has(d.name)) { db.getSiblingDB(d.name).dropDatabase(); dbs++; return; }
  if (!keep.includes(d.name)) return;
  db.getSiblingDB(d.name).getCollectionNames().forEach(c => {
    if (orphan.has(d.name + "." + c)) { db.getSiblingDB(d.name).getCollection(c).drop(); colls++; }
  });
});
print(dbs + " " + colls);
"""


def _mongo_cruft(source: str, container: str) -> None:
    """Orphaned databases, and orphaned collections inside the persistent ones."""
    import json

    keep = registry.load()["databases"]
    listing = shell.docker_exec(container, "mongosh", "--quiet", "--eval",
        f"const k={json.dumps(keep)}; db.adminCommand({{listDatabases:1}}).databases.forEach(d => {{ print(d.name); "
        "if (k.includes(d.name)) db.getSiblingDB(d.name).getCollectionNames().forEach(c => print(d.name + '.' + c)); });",
        timeout=300)
    if not listing.ok:
        return
    orphan = [n for n in _lines(listing) if _orphaned(n.rsplit(".", 1)[-1])]
    swept = shell.docker_exec(container, "mongosh", "--quiet", "--eval",
                              _MONGO_SWEEP_JS % (json.dumps(keep), json.dumps(orphan)), timeout=900)
    if not swept.ok:
        shell.warn(f"  {source}: sweep FAILED: {(swept.stderr or swept.stdout).strip()[-200:]}")
        return
    dbs, colls = (_lines(swept)[-1].split() + ["?", "?"])[:2]
    print(f"  {source}: {dbs} orphaned databases, {colls} orphaned collections dropped")


def _cloud_ttl() -> tuple[int, str]:
    """`(seconds, BigQuery cutoff expression)` of the registry's `cloud_ttl_hours`."""
    hours = int(registry.load()["cloud_ttl_hours"])
    return hours * 3600, f"TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {hours} HOUR)"


def _bq_rows(proj: str, sql: str) -> list[dict] | None:
    """Rows of one standard-SQL query as dicts, or None when it failed (reported)."""
    import json

    r = shell.run(["bq", "query", f"--project_id={proj}", "--nouse_legacy_sql", "--format=json",
                   "--max_rows=100000", sql], timeout=600)
    if not r.ok:
        shell.warn(f"  bigquery: query FAILED: {(r.stderr or r.stdout).strip()[-200:]}")
        return None
    return json.loads(r.stdout or "[]")


def _bigquery_cruft() -> None:
    """Disposable (`tmp_prefix`) datasets and `e2e` tables older than the cloud TTL, and the
    TTL itself as every one of those datasets' default table expiration."""
    bq = registry.load()["bigquery"]
    proj, tmp, e2e, loc = bq["project"], bq["tmp_prefix"], bq["e2e"], bq["location"].lower()
    ttl_s, cutoff = _cloud_ttl()
    old = _bq_rows(proj, f"SELECT schema_name FROM `{proj}`.`region-{loc}`.INFORMATION_SCHEMA.SCHEMATA "
                         f"WHERE STARTS_WITH(schema_name, '{tmp}') AND creation_time < {cutoff}")
    dropped, failed = [], []
    for row in old or []:
        name = row["schema_name"]
        ok = shell.run(["bq", "rm", "-r", "-f", "-d", f"{proj}:{name}"], timeout=300).ok
        (dropped if ok else failed).append(name)
    _report("bigquery", f"datasets ({tmp}*) older than the TTL", dropped, failed)
    stale = _bq_rows(proj, f"SELECT table_id FROM `{proj}.{e2e}.__TABLES__` "
                           f"WHERE TIMESTAMP_MILLIS(last_modified_time) < {cutoff}")
    dropped, failed = [], []
    for row in stale or []:
        name = row["table_id"]
        ok = shell.run(["bq", "rm", "-f", "-t", f"{proj}:{e2e}.{name}"], timeout=300).ok
        (dropped if ok else failed).append(name)
    _report(f"bigquery/{e2e}", "tables older than the TTL", dropped, failed)
    if not shell.run(["bq", "update", f"--default_table_expiration={ttl_s}", f"{proj}:{e2e}"], timeout=300).ok:
        shell.warn(f"  bigquery/{e2e}: could not set the default table expiration to {ttl_s} s")


def _gcs_lifecycle(days: int) -> str:
    """The bucket lifecycle JSON that deletes every object `days` after it was written."""
    import json

    return json.dumps({"rule": [{"action": {"type": "Delete"}, "condition": {"age": days}}]})


def _gcs_cruft() -> None:
    """Objects of the test bucket older than the cloud TTL, and the bucket's lifecycle rule that
    deletes them on its own; a bucket holds only test output (registry `gcs.bucket`)."""
    import datetime
    import tempfile

    bucket = registry.load()["gcs"]["bucket"]
    ttl_s, _ = _cloud_ttl()
    days = max(1, -(-ttl_s // 86400))
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        f.write(_gcs_lifecycle(days))
    if not shell.run(["gcloud", "storage", "buckets", "update", f"gs://{bucket}",
                      f"--lifecycle-file={f.name}"], timeout=300).ok:
        shell.warn(f"  gcs/{bucket}: could not set the {days}-day delete rule")
    Path(f.name).unlink(missing_ok=True)
    ls = shell.run(["gcloud", "storage", "ls", "-l", "-r", f"gs://{bucket}/**"], timeout=900)
    if not ls.ok:
        if "matched no objects" not in (ls.stderr or ""):
            shell.warn(f"  gcs/{bucket}: listing FAILED: {(ls.stderr or ls.stdout).strip()[-200:]}")
        return
    cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=ttl_s)
    old = []
    for line in _lines(ls):
        parts = line.split()
        if len(parts) == 3 and parts[2].startswith("gs://"):
            written = datetime.datetime.fromisoformat(parts[1].replace("Z", "+00:00"))
            if written < cutoff:
                old.append(parts[2])
    if old:
        rm = shell.run(["gcloud", "storage", "rm", "-I"], stdin="\n".join(old) + "\n", timeout=1800)
        _report(f"gcs/{bucket}", "objects older than the TTL", old if rm.ok else [], [] if rm.ok else old)


def _gcs_json(base: str, path: str, method: str = "GET") -> dict:
    """One fake-gcs JSON API call; the decoded body, `{}` for an empty one."""
    import json
    import urllib.request

    req = urllib.request.Request(f"{base}{path}", method=method)
    with urllib.request.urlopen(req, timeout=60) as r:
        body = r.read()
    return json.loads(body) if body else {}


def _fake_gcs_objects(base: str, bucket: str) -> list[str]:
    """Every object name of one fake-gcs bucket, page by page."""
    from urllib.parse import quote

    names, token = [], ""
    while True:
        page = _gcs_json(base, f"/storage/v1/b/{quote(bucket, safe='')}/o?maxResults=1000"
                         + (f"&pageToken={quote(token, safe='')}" if token else ""))
        names += [o["name"] for o in page.get("items", [])]
        token = page.get("nextPageToken", "")
        if not token:
            return names


def _fake_gcs_orphaned(name: str) -> bool:
    """An object under a directory segment named by a gone test process."""
    return any(_orphaned(seg) for seg in name.split("/")[:-1])


def _fake_gcs_cruft(base: str) -> None:
    """Objects under a dead test process's prefix, on every bucket of the local fake-gcs; a reused pid finds none."""
    from urllib.parse import quote

    try:
        buckets = [b["name"] for b in _gcs_json(base, "/storage/v1/b?project=test").get("items", [])]
    except OSError:
        print("  fake-gcs: not up — skipped")
        return
    for bucket in buckets:
        dropped, failed = [], []
        try:
            names = _fake_gcs_objects(base, bucket)
        except OSError as e:
            shell.warn(f"  fake-gcs/{bucket}: listing FAILED: {e}")
            continue
        for name in names:
            if not _fake_gcs_orphaned(name):
                continue
            try:
                _gcs_json(base, f"/storage/v1/b/{quote(bucket, safe='')}/o/{quote(name, safe='')}", "DELETE")
                dropped.append(name)
            except OSError:
                failed.append(name)
        if dropped or failed:
            _report(f"fake-gcs/{bucket}", "objects", dropped, failed)


def _lit(text: str) -> str:
    """`text` as a SQL string literal."""
    return "'" + text.replace("'", "''") + "'"


def _my_quote(name: str) -> str:
    """MySQL identifier quoting: backticks, internal backticks doubled."""
    return "`" + name.replace("`", "``") + "`"


def _container_up(name: str) -> bool:
    """`docker exec <c> true` — the liveness gate."""
    return shell.docker_exec(name, "true", timeout=30).ok


def _cruft_arms(engine: str, source: str) -> tuple:
    """(per-database sweep, per-server sweep) of an engine; a source of an engine with no arm is refused."""
    match engine:
        case "postgres":
            return _pg_cruft, _pg_server_cruft
        case "mysql":
            return _my_cruft, _my_server_cruft
        case "mssql":
            return _ms_cruft, _ms_server_cruft
        case "mongo":
            return None, _mongo_cruft
        case "oracle":
            return None, _ora_cruft
        case "clickhouse":
            return None, _clickhouse_cruft
    raise ValueError(f"stand source `{source}` runs engine `{engine}`, which has no sweep arm in _cruft_arms")


def _servers() -> list[tuple[str, str, str]]:
    """(engine, registry name, container) of every source and every local warehouse of the stand."""
    warehouses = [(e["subject"]["warehouse"], n, e["container"]) for n, e in registry.stand_entries().items() if e["role"] == "warehouse"]
    return [(registry.engine_of(s), s, registry.stand_source(s)["container"]) for s in registry.sources()] + warehouses


def _sweep_server(engine: str, source: str, container: str) -> None:
    """Every sweep arm of `engine` over one server: each persistent database, then the server."""
    per_db, per_server = _cruft_arms(engine, source)
    for db in registry.load()["databases"] if per_db else []:
        per_db(source, container, db)
    if per_server:
        per_server(source, container)


def test_cruft(cloud: bool = False, gate: bool = False) -> int:
    """Drop test objects whose creating process is gone, on every source in the stand registry.

    Best-effort: a down container is skipped, a failed drop is reported, the exit code stays 0.
    Objects of a live process are never touched, so a concurrent run is safe.
    """
    print("sweep-test-cruft: dropping objects `<prefix>_<pid>r<n>` whose pid is gone")
    for engine, source, container in _servers():
        _cruft_arms(engine, source)
        if _container_up(container):
            _sweep_server(engine, source, container)
        else:
            print(f"  {source}: not up — skipped")
    for container in registry.load().get("slot_hosts", []):
        if _container_up(container):
            _pg_slots(container, container)
    _fake_gcs_cruft(registry.gate_profiles()["fake-gcs"]["url"])
    if cloud:
        _cloud_sweep(gate)
    _sweep_live_tmp()
    print("sweep-test-cruft: done")
    return 0


def _cloud_sweep(gate: bool) -> None:
    """Sweep the BigQuery datasets and GCS objects of old test runs, only where the run may touch a cloud warehouse (the release gate or RIVET_WAREHOUSE_LIVE)."""
    why = warehouse_env.wanted("bigquery", os.environ.get("RIVET_WAREHOUSE_LIVE", ""), gate)
    if why:
        print(f"  cloud sweep SKIP: {why}")
        return
    _bigquery_cruft()
    _gcs_cruft()


def _sweep_live_tmp(max_age_days: float = 2.0) -> None:
    """Prune old entries under `tests/.live-tmp`, the shared bind-mount workdir.

    Every `duckdb_oracle()` / `census_oracle()` / `resume_into_fresh_dest()`
    leaks its labeled dir forever: `live_shared_workdir` clears contents only on
    a label collision (pid+counter — near-never), the Rig's TempDir cleanup does
    not cover the shared mount, and nothing else sweeps it. Measured at the
    2026-08-29 harness audit: 3,715 dirs / 592 MB on one dev machine, including
    fossils from a pre-fix census. Age-gated so anything a LIVE run could still
    be using (hours old at most) is never touched; entries are removed whole.
    Two days, not seven: a workdir entry is only ever read by the test that
    created it, so anything past its own run is dead weight.
    """
    import time

    root = Path("tests/.live-tmp")
    if not root.is_dir():
        return
    cutoff = time.time() - max_age_days * 86400.0
    removed = 0
    for entry in root.iterdir():
        try:
            if entry.stat().st_mtime >= cutoff:
                continue
            if entry.is_dir():
                shutil.rmtree(entry)
            else:
                entry.unlink()
            removed += 1
        except OSError as e:
            print(f"  live-tmp: could not remove {entry.name}: {e}")
    if removed:
        print(f"  live-tmp: pruned {removed} entries older than {max_age_days:g} days")


#: Engine -> the server objects a test makes outside its tables: (kind, the statement that makes `{}`, the query that lists them).
_SERVER_OBJECTS: dict[str, tuple[tuple[str, str, str], ...]] = {
    "postgres": (("database", 'CREATE DATABASE "{}"', "SELECT datname FROM pg_database"),
                 ("role", 'CREATE ROLE "{0}" LOGIN; GRANT CONNECT ON DATABASE rivet TO "{0}"', "SELECT rolname FROM pg_roles"),
                 ("publication", 'CREATE PUBLICATION "{}"', "SELECT pubname FROM pg_publication")),
    "mysql": (("database", "CREATE DATABASE `{}`", "SHOW DATABASES"), ("account", "CREATE USER '{}'@'%'", "SELECT user FROM mysql.user")),
    "mssql": (("database", "CREATE DATABASE [{}]", "SELECT name FROM sys.databases"),),
    "oracle": (("user", 'CREATE USER "{}" IDENTIFIED BY "x1";', "SELECT username FROM all_users;"),
               ("logon trigger", 'CREATE TRIGGER "{}_LOGON" AFTER LOGON ON rivet.SCHEMA BEGIN NULL; END;\n/', "SELECT trigger_name FROM user_triggers;")),
    "clickhouse": (("database", "CREATE DATABASE `{}`", "SHOW DATABASES"), ("user", "CREATE USER `{}`", "SHOW USERS")),
}


def _server_objects_live() -> tuple[list[str], list[str]]:
    """Plant one object of a dead process and one of this process per kind on every server that is up, sweep, and return what was graded and what the sweep got wrong."""
    graded, wrong = [], []
    for engine, source, container in _servers():
        if engine not in _SERVER_OBJECTS or not _container_up(container):
            continue
        q = _as_admin(engine, container)
        gone, mine = f"SWEEP_{2**22 + 12345}R1", f"SWEEP_{os.getpid()}R1"
        for kind, make, _ in _SERVER_OBJECTS[engine]:
            wrong += [f"{source}: could not make a {kind}: {p.out[-200:]}" for p in map(q, (make.format(gone), make.format(mine))) if not p.ok]
        _sweep_server(engine, source, container)
        for kind, _, listing in _SERVER_OBJECTS[engine]:
            left = " ".join(_lines(q(listing)))
            graded.append(f"{source} {kind}")
            wrong += [f"{source}: the {kind} of a gone process is still there"] if gone in left else []
            wrong += [] if mine in left else [f"{source}: the {kind} of a live process was dropped"]
        with mock.patch.object(registry, "_gone", lambda pid: pid == os.getpid()):
            _sweep_server(engine, source, container)
    return graded, wrong


def _live_self_test() -> int:
    """Live: the server objects and a MySQL table with a non-ASCII name left by a dead process are swept, those of a live one stay."""
    graded, wrong = _server_objects_live()
    if wrong or not graded:
        print("sweep live-self-test FAILED: " + ("; ".join(wrong) or "no server is up, nothing was graded"))
        return 1
    print(f"sweep live-self-test: {len(graded)} kinds swept: {', '.join(graded)}")
    container = registry.stand_source("mysql-cdc")["container"]
    if not _container_up(container):
        print(f"sweep live-self-test FAILED: {container} is not up, nothing was graded")
        return 1
    name = f"sweep_selftest_\u00e8_{2**22 + 12345}r1"
    q = lambda sql: shell.docker_exec(container, *cdc_stand.mysql_argv(f"SET NAMES utf8mb4; {sql}", db="rivet"), timeout=300)  # noqa: E731
    try:
        made = q(f"CREATE TABLE {_my_quote(name)} (id INT)")
        if not made.ok:
            print(f"sweep live-self-test FAILED: could not create the table: {made.out}")
            return 1
        _my_cruft("mysql-cdc", container, "rivet")
        left = [t for t in _lines(q("SHOW TABLES")) if "sweep_selftest_" in t]
        if left:
            print(f"sweep live-self-test FAILED: the sweep left {left}")
            return 1
    finally:
        q(f"DROP TABLE IF EXISTS {_my_quote(name)}")
    print("sweep live-self-test ok: a table named with a non-ASCII character is dropped, not skipped or crashed on")
    return 0


_FAKE_DOCKER = """#!/usr/bin/env python3
import os, pathlib, sys
argv = sys.argv[1:]
query = argv[-1]
if "sqlplus" in argv:
    body = sys.stdin.read()
    if "FROM user_tables" in body:
        print(os.environ["FAKE_ORA_TABLES"])
    elif "DROP TABLE" in body:
        with open(pathlib.Path(__file__).with_name("ora_drops.txt"), "a") as f:
            f.write(body.splitlines()[2] + "\\n")
elif any(a.endswith("sqlcmd") for a in argv):
    here = pathlib.Path(__file__).parent
    if "DROP " in query:
        with open(here / "ms_drops.txt", "a") as f:
            f.write(query.split("; ", 1)[-1] + "\\n")
        if "[" + os.environ["FAKE_MS_HELD"] + "]" in query and "-b" in argv:
            print("Msg 15434, Level 16: Could not drop login as the user is currently logged in.", file=sys.stderr)
            sys.exit(1)
    else:
        for needle, var in (("sys.server_event_sessions", "FAKE_MS_SESSIONS"), ("sys.server_principals", "FAKE_MS_LOGINS"),
                            ("sys.database_principals", "FAKE_MS_USERS")):
            if needle in query:
                print(os.environ[var])
elif query == "SHOW TABLES":
    raw = "sweep_selftest_\\u00e8_4217305r1\\n".encode("utf-8" if "--default-character-set=utf8mb4" in argv else "latin-1")
    sys.stdout.buffer.write(raw)
elif query.startswith("DROP TABLE"):
    with open(pathlib.Path(__file__).with_name("drops.bin"), "ab") as f:
        f.write(query.encode("utf-8") + b"\\n")
"""


def _ms_fixture(env: dict) -> dict:
    """Publish the fake SQL Server's users, logins and sessions in `env`; return the names the sweep must drop and the one the server refuses."""
    here = registry.host_tag_of(socket.gethostname().encode())
    other = registry.host_tag_of(b"another-host")
    dead, live = 4217305, os.getpid()
    user, held, session = f"hints_denied_h{here}_{dead}r0", f"hints_held_h{here}_{dead}r5", f"hints_xe_h{here}_{dead}r2"
    spared = [f"hints_denied_h{other}_{dead}r1", f"hints_denied_h{here}_{live}r2", f"hints_denied_{dead}r3"]
    env["FAKE_MS_USERS"] = "\n".join(["dbo", user, *spared])
    env["FAKE_MS_LOGINS"] = "\n".join(["sa", user, held, *spared])
    env["FAKE_MS_SESSIONS"] = "\n".join(["system_health", session, f"hints_xe_h{other}_{dead}r9", f"hints_xe_h{here}_{live}r3"])
    env["FAKE_MS_HELD"] = held
    return {"user": user, "held": held, "session": session}


def _ms_sweep_through_entry() -> str:
    """Run `test_cruft` over a registry that holds only the fake SQL Server; return what it printed."""
    import contextlib
    import io
    from unittest import mock

    narrow = {"databases": ["rivet"], **{k: registry.load()[k] for k in ("object_name", "legacy_object_names")}}
    out = io.StringIO()
    with mock.patch.object(registry, "load", lambda: narrow), mock.patch.object(registry, "sources", lambda: ["mssql"]), \
            mock.patch.object(registry, "stand_source", lambda _name: {"container": "fake-container"}), \
            mock.patch.object(registry, "gate_profiles", lambda: {"fake-gcs": {"url": ""}}), \
            mock.patch.object(sys.modules[__name__], "_fake_gcs_cruft", lambda _url: None), \
            mock.patch.object(sys.modules[__name__], "_sweep_live_tmp", lambda: None), contextlib.redirect_stdout(out):
        test_cruft()
    return out.getvalue()


def _arms_self_test() -> None:
    """Every stand source's engine has a sweep arm, and a source of an engine with none is refused, not skipped."""
    for source in registry.sources():
        _cruft_arms(registry.engine_of(source), source)
    try:
        _cruft_arms("snowflake", "made-up")
    except ValueError:
        return
    raise AssertionError("a source of an engine with no sweep arm was skipped silently")


def _self_test() -> int:
    """Offline: a listed non-ASCII table name is dropped as itself, and a listing in the wrong charset cannot crash the sweep."""
    import contextlib
    import io
    import os
    import stat
    import tempfile

    want = f"DROP TABLE IF EXISTS {_my_quote('sweep_selftest_' + chr(0xe8) + '_4217305r1')}"
    with tempfile.TemporaryDirectory() as tmp:
        fake = Path(tmp) / "docker"
        fake.write_text(_FAKE_DOCKER)
        fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        old_path = os.environ["PATH"]
        os.environ["PATH"] = f"{tmp}{os.pathsep}{old_path}"
        os.environ["FAKE_ORA_TABLES"] = f"SAB_STATEFUL_4217305R0\nSAB_STATEFUL_4217305_1\nAPP_{os.getpid()}_0\nNSN_T\nUSERS\nLIVE_{os.getpid()}r1"
        ms = _ms_fixture(os.environ)
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                _my_cruft("mysql-cdc", "fake-container", "rivet")
                _ora_cruft("oracle", "fake-container")
            ms_report = _ms_sweep_through_entry()
        finally:
            os.environ["PATH"] = old_path
            for var in ("FAKE_ORA_TABLES", "FAKE_MS_USERS", "FAKE_MS_LOGINS", "FAKE_MS_SESSIONS", "FAKE_MS_HELD"):
                del os.environ[var]
        drops = (Path(tmp) / "drops.bin").read_bytes().decode("utf-8").splitlines()
        ora_drops = (Path(tmp) / "ora_drops.txt").read_text().splitlines()
        ms_drops = (Path(tmp) / "ms_drops.txt").read_text().splitlines()
    assert drops == [want], f"the sweep dropped {drops}, expected [{want!r}]"
    assert ora_drops == ['DROP TABLE "SAB_STATEFUL_4217305R0" PURGE;', 'DROP TABLE "SAB_STATEFUL_4217305_1" PURGE;'], \
        f"the Oracle sweep dropped {ora_drops}"
    assert ms_drops == [f"DROP USER [{ms['user']}]", f"DROP EVENT SESSION [{ms['session']}] ON SERVER",
                        f"DROP LOGIN [{ms['user']}]", f"DROP LOGIN [{ms['held']}]"], f"the SQL Server sweep dropped {ms_drops}"
    assert f"mssql: 1 orphaned logins dropped, 1 FAILED: ['{ms['held']}']" in ms_report, \
        f"a login the server refused to drop must be reported as not dropped, the sweep said: {ms_report}"
    _pg_slots_self_test()
    _fake_gcs_self_test()
    _cloud_sweep_self_test()
    _arms_self_test()
    print("sweep self-test ok: a non-ASCII table is dropped as itself, the Oracle and SQL Server arms drop only a dead pid's objects, "
          "the fake-gcs arm drops only a dead pid's prefix, and the cloud sweep runs only in the gate or when named")
    return 0


def _pg_slots_self_test() -> None:
    """Offline: the slot arm drops an inactive slot the grammar or main's transition arm names a dead owner of; a fixed, unminted or live name stays."""
    import contextlib
    import io
    from unittest import mock

    dead = 2**22 + 12345
    here, live = registry.host_tag_of(socket.gethostname().encode()), os.getpid()
    listed = [f"perf_pg_{dead}r0", f"perf_pg_{dead}_0", f"rivet_matrix_soak_{dead}_0", "rivet_matrix_soak", f"chmcdc_{dead}_2",
              f"rivet_x_h{here}_{dead}_1".upper(), f"perf_pg_{dead}", "perf_pg", "app_slot", f"app_{live}_0", "rivet_state_identity",
              f"rivet_x_h{registry.host_tag_of(b'another-host')}_{dead}_1", f"soak_pg_{live}r1"]
    dropped: list[str] = []

    def fake(_container: str, *argv: str, **_kw) -> shell.Proc:
        """A psql that lists `listed` and records each dropped slot."""
        if argv[-1].startswith("SELECT slot_name"):
            return shell.Proc(argv, 0, "\n".join(listed) + "\n", "")
        dropped.append(argv[-1].split("'")[1])
        return shell.Proc(argv, 0, "", "")

    with mock.patch.object(shell, "docker_exec", fake), contextlib.redirect_stdout(io.StringIO()):
        _pg_slots("postgres-cdc", "fake-container")
    assert dropped == listed[:6], f"the slot arm dropped {dropped}"


def _cloud_sweep_self_test() -> None:
    """Offline: the cloud sweep runs in the release gate or for a warehouse RIVET_WAREHOUSE_LIVE names, and nowhere else."""
    import contextlib
    import io
    from unittest import mock

    for switch, gate, want in (("", False, 0), ("snowflake", False, 0), ("none", False, 0), ("bigquery", False, 2), ("all", False, 2), ("", True, 2)):
        seen: list[str] = []
        with mock.patch.dict(os.environ, {"RIVET_WAREHOUSE_LIVE": switch}), contextlib.redirect_stdout(io.StringIO()), \
                mock.patch.object(sys.modules[__name__], "_bigquery_cruft", lambda: seen.append("bq")), \
                mock.patch.object(sys.modules[__name__], "_gcs_cruft", lambda: seen.append("gcs")):
            _cloud_sweep(gate)
        assert len(seen) == want, f"the cloud sweep (switch {switch!r}, gate {gate}) ran {seen}, expected {want} sweeps"


def _fake_gcs_self_test() -> None:
    """Offline: a stub fake-gcs holds a dead pid's prefix, a live one's and a fixture; only the dead one's objects are deleted."""
    import contextlib
    import http.server
    import io
    import json
    import threading
    from urllib.parse import unquote

    dead = 2**22 + 12345
    held = [f"chmcdc_{dead}r2/snapshot/_SUCCESS", f"rivet-live/chload_{dead}r7/a.parquet",
            f"chmcdc_{os.getpid()}r2/snapshot/_SUCCESS", "fixtures/users.csv", f"fixtures/export_{dead}r1"]
    deleted: list[str] = []

    class Stub(http.server.BaseHTTPRequestHandler):
        def _send(self, body: dict) -> None:
            raw = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            self._send({"items": [{"name": "bkt"}]} if self.path.startswith("/storage/v1/b?")
                       else {"items": [{"name": n} for n in held if n not in deleted]})

        def do_DELETE(self) -> None:
            deleted.append(unquote(self.path.rsplit("/o/", 1)[1]))
            self._send({})

        def log_message(self, *_: object) -> None:
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            _fake_gcs_cruft(f"http://127.0.0.1:{server.server_port}")
    finally:
        server.shutdown()
        server.server_close()
    assert sorted(deleted) == sorted(held[:2]), f"the fake-gcs sweep deleted {deleted}, expected {held[:2]}"


# ══ CLI ════════════════════════════════════════════════════════════════════════
def main_cli(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    cmd = args[0] if args else ""
    rest = args[1:]

    if cmd in ("source-parity", "source_parity", "parity"):
        return source_parity(rest[0] if rest else None)
    if cmd in ("test-cruft", "test_cruft", "cruft"):
        return test_cruft(cloud="--cloud" in rest or "--bigquery" in rest, gate="--gate" in rest)

    if cmd == "--self-test":
        return _self_test()
    if cmd == "live-self-test":
        return _live_self_test()

    print(USAGE)
    return 1


if __name__ == "__main__":
    shell.usage(USAGE)
    shell.main(lambda: main_cli())
