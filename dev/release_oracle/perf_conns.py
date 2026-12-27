"""How the source connections of one CDC run grow with its tables, over tables with a binary column."""

from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
import urllib.parse
from pathlib import Path

from ..pytools import registry
from . import perf_matrix
from .cdc import _wait_mssql_captured
from .core import Ledger, rivet_bin, run
from .engines import sql
from .perf import _cells, _CountingProxy

STAGE = "cdc-conns-tables"
TABLES = 4
ROWS = 3
# Oracle CDC captures RAW and refuses BLOB.
BINARY = {"postgres": "BYTEA", "mysql": "BLOB", "mssql": "VARBINARY(MAX)", "oracle": "RAW(200)"}
_VALUE = {"postgres": "'\\x00ff'", "mysql": "x'00ff'", "mssql": "0x00ff", "oracle": "HEXTORAW('00ff')"}


def _must(engine: str, url: str, statement: str) -> None:
    """Run `statement` on the source; a refusal raises."""
    p = sql(engine, url, statement)
    if not p.ok:
        raise RuntimeError(f"{engine}: {statement[:80]}: {(p.stderr or p.stdout or '').strip()[-300:]}")


def _owner_url(engine: str, url: str) -> str:
    """The login that owns the tables: on Oracle the capture user owns none."""
    return os.environ.get("RIVET_ORACLE_ORACLE_URL", "") if engine == "oracle" else url


def _create(engine: str, url: str, table: str) -> None:
    """An empty captured table of an id and a binary column."""
    if engine == "mongo":
        return _must(engine, url, f"db.createCollection('{table}');")
    key = "NUMBER(9)" if engine == "oracle" else "INT"
    _must(engine, url, f"CREATE TABLE {table} (id {key} PRIMARY KEY, b {BINARY[engine]});")
    if engine == "oracle":
        _must(engine, url, f"ALTER TABLE {table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS; GRANT SELECT ON {table} TO \"C##RIVETCDC\";")
    if engine == "mssql":
        _must(engine, url, f"EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='{table}', @role_name=NULL, @capture_instance='dbo_{table}';")
    return None


def _insert(engine: str, url: str, table: str, lo: int) -> None:
    """ROWS rows from id `lo`."""
    ids = range(lo, lo + ROWS)
    if engine == "mongo":
        return _must(engine, url, f"db.{table}.insertMany([{', '.join(f'{{_id: {i}, b: BinData(0, `AP8=`)}}' for i in ids)}]);")
    return _must(engine, url, " ".join(f"INSERT INTO {table} VALUES ({i}, {_VALUE[engine]});" for i in ids))


def _drop(engine: str, url: str, tables: list[str], slot: str) -> None:
    """Drop the tables and what the stream left on the server."""
    if engine == "postgres":
        sql(engine, url, f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{slot}' AND NOT active; DROP PUBLICATION IF EXISTS {slot};")
    for t in tables:
        if engine == "mssql":
            sql(engine, url, f"EXEC sys.sp_cdc_disable_table @source_schema='dbo', @source_name='{t}', @capture_instance='dbo_{t}';")
        sql(engine, url, f"db.{t}.drop();" if engine == "mongo" else f"DROP TABLE IF EXISTS {t};")


def config(engine: str, tables: list[str], slot: str, owner: str = "") -> dict[str, object]:
    """One stream over `tables`; SQL Server captures one table a stream."""
    source: dict[str, object] = {"type": engine, "url_env": "RIVET_PERF_URL"}
    if engine == "mssql":
        source["tls"] = {"accept_invalid_certs": True}
        streams = [({"table": f"dbo.{t}"}, {"capture_instance": f"dbo_{t}", "checkpoint": f"./{t}.ckpt"}) for t in tables]
    else:
        schema = {"postgres": "public.", "oracle": f"{owner.upper()}."}.get(engine, "")
        names = [schema + (t.upper() if engine == "oracle" else t) for t in tables]
        anchor: dict[str, object] = {"slot": slot} if engine == "postgres" else {"checkpoint": "./c.ckpt"}
        if engine == "mysql":
            anchor["server_id"] = 20000 + os.getpid() % 40000
        streams = [({"tables": names}, anchor)]
    return {"source": source, "exports": [
        {"name": f"s{i}", **what, "mode": "cdc", "format": "parquet", "cdc": {"until_current": True, **anchor},
         "destination": {"type": "local", "path": f"./out/s{i}/"}} for i, (what, anchor) in enumerate(streams)]}


def connections(binary: Path, engine: str, url: str, count: int) -> int:
    """Connections one steady run of `binary` over `count` tables opens; a run that failed or missed a row raises."""
    from .upgrade import _declared

    owner = _owner_url(engine, url)
    login = re.search(r"//([^:]+):", owner)
    tables, slot = [registry.mint("pconn") for _ in range(count)], registry.mint("pconn")
    u = urllib.parse.urlsplit(url)
    proxy = _CountingProxy((u.hostname or "127.0.0.1", u.port or 0))
    auth = u.netloc.rpartition("@")[0]
    via = urllib.parse.urlunsplit(u._replace(netloc=(f"{auth}@" if auth else "") + f"127.0.0.1:{proxy.port}"))
    work = Path(tempfile.mkdtemp(prefix="rivet-oracle-perf-conns-"))
    env = {"RIVET_PERF_URL": via, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}
    try:
        for t in tables:
            _create(engine, owner, t)
        (work / "c.yaml").write_text(json.dumps(config(engine, tables, slot, login.group(1) if login else "")))
        before = 0
        for turn in range(3):
            before = proxy.accepted
            p = run([str(binary), "run", "-c", "c.yaml"], env=env, cwd=work, timeout=None)
            if p.returncode:
                raise RuntimeError(f"run {turn + 1} over {count} table(s): exit {p.returncode}: {(p.stderr or '').strip()[-300:]}")
            if turn < 2:
                for i, t in enumerate(tables):
                    _insert(engine, owner, t, (turn * TABLES + i) * ROWS)
                    if engine == "mssql" and not _wait_mssql_captured(url, f"dbo_{t}", "insert", (turn * TABLES + i) * ROWS + ROWS - 1):
                        raise RuntimeError(f"{t}: the capture job never took the change")
        opened = proxy.accepted - before
        key = {"mongo": "_id", "oracle": "ID"}.get(engine, "id")
        got = _declared(work / "out", f"SELECT count(DISTINCT {key}) FROM {{parts}}")
        if not got or got[0][0] != 2 * count * ROWS:
            raise RuntimeError(f"{got[0][0] if got else 0} of {2 * count * ROWS} rows delivered over {count} table(s)")
        return opened
    finally:
        proxy.close()
        _drop(engine, owner, tables, slot)
        shutil.rmtree(work, ignore_errors=True)


def growth_verdict(prev: tuple[int, int], cur: tuple[int, int]) -> list[str]:
    """How `cur`, the connections over one table and over TABLES, grows faster than the previous release (empty = it does not)."""
    grown, was = cur[1] - cur[0], prev[1] - prev[0]
    return [f"{TABLES - 1} more tables open {grown} more connections, {was} on the previous release"] if grown > was else []


def verify(led: Ledger, prev: Path) -> None:
    """Connections of a steady CDC run over 1 and over TABLES tables, per engine: no more per added table than prev."""
    scenario = perf_matrix.SCENARIO
    for engine, url in _cells(led, STAGE):
        try:
            p, c = ((connections(b, engine, url, 1), connections(b, engine, url, TABLES)) for b in (prev, rivet_bin()))
        except RuntimeError as e:
            led.failed(engine, "-", scenario, STAGE, f"perf[{engine}/{STAGE}]: {e}", "run failed")
            continue
        shown = f"connections over 1 and {TABLES} tables: this {c[0]} and {c[1]}, prev {p[0]} and {p[1]}"
        worse = growth_verdict(p, c)
        if worse:
            led.failed(engine, "-", scenario, STAGE, f"perf[{engine}/{STAGE}]: {'; '.join(worse)}", shown)
        else:
            led.passed(engine, "-", scenario, STAGE, f"perf[{engine}/{STAGE}]: {shown}", shown)
