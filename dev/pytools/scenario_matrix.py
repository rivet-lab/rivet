"""Expand docs/scenario-behaviour-matrix.yaml into cells, check the ledger, and run the cells the drivers here implement."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

import yaml

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
LEDGER = ROOT / "docs" / "scenario-behaviour-matrix.yaml"
ERRORS = ROOT / "docs" / "reference" / "errors.md"
NA, UNDEF = "NA", "UNDEFINED"
PASS, FAIL, NOT_RUN, OBSERVED = "PASS", "FAIL", "NOT_RUN", "OBSERVED"
LOCAL_TARGETS = {"local", "stdout"}
NO_DEST_TARGETS = {"none"}
WRITE_CMDS = {"run", "run_strict", "run_validate", "apply", "apply_resume", "run_resume", "repair_execute"}
PRIOR_CMDS = {"apply_resume", "run_resume", "validate_full", "repair_execute"}
LAST_RUN_CMDS = {"validate_light", "validate_sample", "validate_full", "reconcile", "repair", "repair_execute"}
EXPORT = "scn_export"
URL_ENV = "RIVET_SCENARIO_CELL_URL"
PROJ = "id, name, email, age, balance, is_active, bio, created_at, updated_at"
ARGV = {
    "run": ["run", "--config", "{cfg}"],
    "run_validate": ["run", "--config", "{cfg}", "--validate"],
    "run_strict": ["run", "--config", "{cfg}", "--strict"],
    "run_resume": ["run", "--config", "{cfg}", "--resume"],
    "repair_execute": ["repair", "--config", "{cfg}", "--export", EXPORT, "--execute"],
    "check": ["check", "--config", "{cfg}"],
    "check_strict": ["check", "--config", "{cfg}", "--strict"],
    "doctor": ["doctor", "--config", "{cfg}"],
    "plan": ["plan", "--config", "{cfg}"],
    "validate_light": ["validate", "--config", "{cfg}", "--depth", "light"],
    "validate_sample": ["validate", "--config", "{cfg}", "--depth", "sample"],
    "validate_full": ["validate", "--config", "{cfg}", "--depth", "full"],
    "apply": ["apply", "{cfg}"],
    "apply_resume": ["apply", "{cfg}", "--resume"],
    "reconcile": ["reconcile", "--config", "{cfg}", "--export", EXPORT],
    "repair": ["repair", "--config", "{cfg}", "--export", EXPORT],
    "init": ["init", "--source-env", URL_ENV, "--table", "{table}", "-o", "{init_out}"],
    "state_show": ["state", "show", "--config", "{cfg}"],
    "state_reset": ["state", "reset", "--config", "{cfg}", "--export", EXPORT],
    "state_reset_chunks": ["state", "reset-chunks", "--config", "{cfg}", "--export", EXPORT],
    "state_accept": ["state", "accept", "--config", "{cfg}", "--export", EXPORT],
    "state_files": ["state", "files", "--config", "{cfg}", "--export", EXPORT],
    "state_chunks": ["state", "chunks", "--config", "{cfg}", "--export", EXPORT],
    "state_progression": ["state", "progression", "--config", "{cfg}", "--export", EXPORT],
    "state_runs": ["state", "runs", "--config", "{cfg}"],
    "state_vacuum": ["state", "vacuum", "--config", "{cfg}"],
    "state_loads": ["state", "loads", "--config", "{cfg}"],
    "metrics": ["metrics", "--config", "{cfg}", "--export", EXPORT],
    "journal": ["journal", "--config", "{cfg}", "--export", EXPORT],
}
SOURCE_SQL = {
    "clean_first_run": "CREATE TABLE {t} AS SELECT * FROM users",
    "rerun_nothing_new": "CREATE TABLE {t} AS SELECT * FROM users",
    "empty_source": "CREATE TABLE {t} AS SELECT * FROM users WHERE 1 = 0",
}
MODE_OPTS = {
    "new_rows_since_last_run": {"mode": "incremental", "cursor_column": "id"},
    "mode_incremental": {"mode": "incremental", "cursor_column": "id"},
    "mode_chunked_keyset": {"mode": "chunked", "chunk_by_key": "id", "chunk_size": 20000, "chunk_checkpoint": True},
    "manifest_missing": {"mode": "chunked", "chunk_by_key": "id", "chunk_size": 20000, "chunk_checkpoint": True},
    "destination_part_removed": {"mode": "chunked", "chunk_by_key": "id", "chunk_size": 20000, "chunk_checkpoint": True},
    "destination_part_renamed": {"mode": "chunked", "chunk_by_key": "id", "chunk_size": 20000, "chunk_checkpoint": True},
    "destination_part_corrupted": {"mode": "chunked", "chunk_by_key": "id", "chunk_size": 20000, "chunk_checkpoint": True},
    "success_marker_missing": {"mode": "chunked", "chunk_by_key": "id", "chunk_size": 20000, "chunk_checkpoint": True},
    "schema_change": {"on_schema_drift": "fail"},
}


class PrimeFailed(Exception):
    """A setup run the cell needs did not succeed, so the cell cannot observe its situation."""


def load_ledger(path: Path = LEDGER) -> dict:
    """Read the ledger YAML."""
    return yaml.safe_load(path.read_text())


def error_codes() -> dict[str, set[int]]:
    """Map each RIVET_ code in docs/reference/errors.md to the exit values its exit cell allows."""
    rows = re.findall(r"^\| `(RIVET_[A-Z0-9_]+)` \| [^|]+ \| ([^|]+) \|", ERRORS.read_text(), re.M)
    return {code: {int(d) for d in re.findall(r"\d", cell)} for code, cell in rows}


def check_ledger(ledger: dict) -> list[str]:
    """Return ledger errors: dangling outcome names, citations off their line, unknown codes."""
    errs: list[str] = []
    outcomes = ledger["outcomes"]
    codes = error_codes()
    for name, o in outcomes.items():
        if "undefined" in o:
            continue
        if o.get("finding") and not any(o["finding"] in f.read_text() for f in (ROOT / "src").rglob("*.rs")):
            errs.append(f"outcome {name}: finding {o['finding']} not in src/")
        if o.get("code") and o["code"] not in codes:
            errs.append(f"outcome {name}: code {o['code']} not in errors.md")
        elif o.get("code") and o["exit"] not in codes[o["code"]]:
            errs.append(f"outcome {name}: exit {o['exit']} not in errors.md {sorted(codes[o['code']])}")
        if "at" in o:
            f, ln = o["at"].rsplit(":", 1)
            lines = (ROOT / f).read_text().splitlines()
            line = lines[int(ln) - 1] if 0 < int(ln) <= len(lines) else ""
            if o["has"] not in line:
                errs.append(f"outcome {name}: {o['at']} does not contain {o['has']!r}")
    for sit in ledger["situations"]:
        refs = [sit["run"]] + list(sit.get("overrides", {}).values()) + list(sit.get("engine_overrides", {}).values())
        refs += [v for v in sit.get("target_overrides", {}).values() if isinstance(v, str)]
        errs += [f"situation {sit['id']}: unknown outcome {r}" for r in refs if r not in outcomes]
    for cmd in ledger["commands"]:
        refs = list(cmd.get("overrides", {}).values()) + [cmd[k] for k in ("default", "every") if k in cmd]
        errs += [f"command {cmd['id']}: unknown outcome {r}" for r in refs if r not in outcomes]
    cmd_ids = {c["id"] for c in ledger["commands"]}
    sit_ids = {s["id"] for s in ledger["situations"]}
    errs += [f"shape command {c}: not a command" for c in ledger["shape_commands"] if c not in cmd_ids]
    errs += [f"shape situation {s}: not a situation" for s in ledger["shape_situations"] if s not in sit_ids]
    for shape in ledger["run_shapes"]:
        for ov in shape.get("overrides", {}).values():
            errs += [f"shape {shape['id']}: unknown outcome {r}" for r in ov.values() if r not in outcomes]
        errs += [f"shape {shape['id']}: unknown outcome {r}" for r in shape.get("command_outcomes", {}).values() if r not in outcomes]
        errs += [f"shape {shape['id']}: unknown outcome {r}" for r in shape.get("target_outcomes", {}).values() if r not in outcomes]
    errs += [f"shape default: unknown outcome {r}" for r in ledger.get("shape_defaults", {}).values() if r not in outcomes]
    return errs


def expected_for(cmd: dict, sit: dict, engine: str, target: str) -> tuple[str, str | None]:
    """Return (outcome name, NA reason or None) for one cell."""
    if engine in sit.get("na", {}):
        return NA, sit["na"][engine]
    tov = sit.get("target_overrides", {}).get(target)
    if isinstance(tov, dict):
        return NA, tov["na"]
    if sit["id"] in cmd.get("overrides", {}):
        return cmd["overrides"][sit["id"]], None
    if "every" in cmd:
        return cmd["every"], None
    if cmd["id"] in sit.get("overrides", {}):
        return sit["overrides"][cmd["id"]], None
    if isinstance(tov, str):
        return tov, None
    if engine in sit.get("engine_overrides", {}):
        return sit["engine_overrides"][engine], None
    return sit.get("run") or cmd.get("default", UNDEF), None


def expand(ledger: dict, engines=None, situations=None, targets=None, commands=None, shapes=None) -> list[dict]:
    """Return every cell that passes the filters with its expected outcome."""
    cells = []
    for cmd in ledger["commands"]:
        if cmd.get("shape_only") or (commands and cmd["id"] not in commands):
            continue
        for sit in ledger["situations"]:
            if situations and sit["id"] not in situations:
                continue
            if not set(cmd["phases"]) & set(sit["phases"]):
                continue
            for engine in ledger["engines"]:
                if engines and engine not in engines:
                    continue
                for target in cmd["targets"]:
                    if targets and target not in targets:
                        continue
                    exp, reason = expected_for(cmd, sit, engine, target)
                    cells.append({"id": f"{cmd['id']}|{sit['id']}|{engine}|{target}", "command": cmd["id"],
                                  "situation": sit["id"], "engine": engine, "target": target,
                                  "expected": exp, "reason": reason, "shape": None})
    return cells + expand_shapes(ledger, engines, situations, targets, commands, shapes)


def expand_shapes(ledger: dict, engines=None, situations=None, targets=None, commands=None, shapes=None) -> list[dict]:
    """Return the run-shape cells: each shape times the shape commands, shape situations, engines and targets."""
    cmds = {c["id"]: c for c in ledger["commands"]}
    sits = {s["id"]: s for s in ledger["situations"]}
    cells = []
    for shape in ledger["run_shapes"]:
        if shapes and shape["id"] not in shapes:
            continue
        for cid in ledger["shape_commands"]:
            if commands and cid not in commands:
                continue
            cmd = cmds[cid]
            for sid in ledger["shape_situations"]:
                if situations and sid not in situations:
                    continue
                sit = sits[sid]
                for engine in ledger["engines"]:
                    if engines and engine not in engines:
                        continue
                    for target in cmd["targets"]:
                        if targets and target not in targets:
                            continue
                        exp, reason = expected_shaped(ledger, shape, cmd, sit, engine, target)
                        cells.append({"id": f"shape:{shape['id']}|{cid}|{sid}|{engine}|{target}", "command": cid,
                                      "situation": sid, "engine": engine, "target": target, "shape": shape["id"],
                                      "expected": exp, "reason": reason})
    return cells


def expected_shaped(ledger: dict, shape: dict, cmd: dict, sit: dict, engine: str, target: str) -> tuple[str, str | None]:
    """Return (outcome name, NA reason or None) for one run-shape cell, from the shape's own rows first."""
    if engine == "mongo" and "mongo" in shape:
        shape = {**shape, **{k: v for k, v in shape["mongo"].items() if k != "config" and k != "source"}}
    if engine in shape.get("na", {}):
        return NA, shape["na"][engine]
    tov = sit.get("target_overrides", {}).get(target)
    if isinstance(tov, dict):
        return NA, tov["na"]
    if target in shape.get("target_outcomes", {}):
        return shape["target_outcomes"][target], None
    if cmd["id"] in shape.get("command_na", {}):
        return NA, shape["command_na"][cmd["id"]]
    if cmd["id"] in shape.get("command_outcomes", {}):
        return shape["command_outcomes"][cmd["id"]], None
    ov = shape.get("overrides", {}).get(cmd["id"], {})
    if sit["id"] in ov:
        return ov[sit["id"]], None
    if sit["id"] in shape.get("undocumented_situations", []) and cmd["id"] != "validate_full":
        return "observed_no_doc", None
    if cmd["id"] in ledger.get("shape_defaults", {}):
        return ledger["shape_defaults"][cmd["id"]], None
    return expected_for(cmd, sit, engine, target)


def is_undef(ledger: dict, name: str) -> bool:
    """Return True when the outcome name is a documented-gap entry."""
    return "undefined" in ledger["outcomes"].get(name, {})


def summarize(ledger: dict, cells: list[dict]) -> dict:
    """Count cells by command and engine and count undefined and NA expectations."""
    by_cmd: dict[str, int] = {}
    by_eng: dict[str, int] = {}
    for c in cells:
        by_cmd[c["command"]] = by_cmd.get(c["command"], 0) + 1
        by_eng[c["engine"]] = by_eng.get(c["engine"], 0) + 1
    return {"cells": len(cells), "na": sum(c["expected"] == NA for c in cells),
            "undefined": sum(is_undef(ledger, c["expected"]) for c in cells if c["expected"] != NA),
            "by_command": by_cmd, "by_engine": by_eng}


def load_results(path: Path) -> dict[str, dict]:
    """Read the resumable JSONL results file keyed by cell id."""
    if not path.exists():
        return {}
    return {r["id"]: r for r in (json.loads(line) for line in path.read_text().splitlines() if line.strip())}


def scratch_table(cell_id: str) -> str:
    """Return a scratch table name for a cell; canonical tables are never written."""
    digest = hashlib.md5(cell_id.encode()).hexdigest()[:8]
    return "scn_" + re.sub(r"[^a-z0-9]", "_", cell_id.lower())[:40] + "_" + digest


def destination_block(target: str, out_dir: Path, dest: str | None) -> dict:
    """Return the export destination mapping for one cell."""
    if dest is not None:
        return yaml.safe_load(dest)
    if target == "stdout":
        return {"type": "stdout"}
    return {"type": "local", "path": str(out_dir)}


COLUMN_KEYS = {"cursor_column", "chunk_column", "chunk_by_key", "time_column", "partition_by"}


def rivet_config(engine: str, table: str, out_dir: Path, target: str, dest: str | None, opts: dict) -> str:
    """Render the rivet config for one cell; the source URL is read from an env var."""
    exp: dict = {"name": EXPORT, "mode": "full", "format": "parquet",
                 "destination": destination_block(target, out_dir, dest)}
    if "query" in opts:
        exp["query"] = opts["query"]
    else:
        exp["table"] = table
    column = SOURCES.get(engine, Source).column
    exp.update({k: column(v) if k in COLUMN_KEYS else v for k, v in opts.items() if k not in ("query", "source")})
    if "partition_by" in exp and exp["destination"]["type"] == "local":
        exp["destination"]["path"] = str(out_dir / "{partition}")
    source = {"type": engine, "url_env": URL_ENV}
    if engine == "mssql":
        source["tls"] = {"accept_invalid_certs": True}
    source.update(opts.get("source", {}))
    cfg = {"source": source, "exports": [exp]}
    return yaml.safe_dump(cfg, sort_keys=False)


def sql_literal(s: str) -> str:
    """Quote a SQL string literal for DuckDB."""
    return "'" + s.replace("'", "''") + "'"


class Source:
    """The second client for one engine's source, as DuckDB tables; DuckDB attaches postgres and mysql."""

    add_column_sql = "ALTER TABLE {t} ADD COLUMN extra_col integer DEFAULT 7"
    drop_sql = "DROP TABLE IF EXISTS {t}"
    column = staticmethod(str)

    def create(self, sit: str, table: str) -> None:
        """Create the cell's source table for its situation."""
        self.execute(setup_statements(sit, table, self.engine))

    def append(self, table: str, offset: int) -> None:
        """Append copies of the first 1000 source rows with ids shifted by offset."""
        self.execute([
            f"INSERT INTO {table} ({PROJ}) SELECT id + {offset}, name, email, age, balance, is_active, bio, "
            f"created_at, updated_at FROM {table} WHERE id <= 1000"])

    def add_column(self, table: str) -> None:
        """Add a column to the source table."""
        self.execute([self.add_column_sql.format(t=table)])

    def drop(self, table: str) -> None:
        """Drop the cell's source table."""
        self.execute([self.drop_sql.format(t=table)])

    def delivered(self, files: str) -> str:
        """Return the DuckDB relation over the delivered parquet files."""
        return f"read_parquet({files}, hive_partitioning=false)"

    def __init__(self, engine: str, url: str):
        """Attach the source database to a DuckDB session."""
        import duckdb
        self.engine, self.con = engine, duckdb.connect()
        dsn = url
        if engine == "mysql":
            u = urlsplit(url)
            dsn = (f"host={u.hostname} port={u.port} user={unquote(u.username)} "
                   f"password={unquote(u.password)} database={u.path[1:]}")
        self.con.execute(f"INSTALL {engine}; LOAD {engine};")
        self.con.execute(f"ATTACH {sql_literal(dsn)} AS src (TYPE {engine})")

    def execute(self, statements: list[str]) -> None:
        """Run statements on the source server in its own dialect."""
        fn, clear = ("postgres_execute", "pg_clear_cache") if self.engine == "postgres" else ("mysql_execute", "mysql_clear_cache")
        for s in statements:
            self.con.execute(f"CALL {fn}('src', {sql_literal(s)})")
        self.con.execute(f"CALL {clear}()")

    def relation(self, table: str) -> str:
        """Copy the source table's current rows into DuckDB and return that table."""
        self.con.execute(f"CREATE OR REPLACE TABLE source_rows AS SELECT * FROM src.{table}")
        return "source_rows"

    def close(self) -> None:
        """Close the DuckDB session."""
        self.con.close()


class OracleSource(Source):
    """Oracle read by python-oracledb and handed to DuckDB as a typed table."""

    add_column_sql = "ALTER TABLE {t} ADD (extra_col NUMBER(10) DEFAULT 7)"
    drop_sql = "DROP TABLE IF EXISTS {t} PURGE"
    column = staticmethod(str.upper)

    def __init__(self, engine: str, url: str):
        """Open the Oracle session and an empty DuckDB session."""
        import duckdb
        import oracledb
        oracledb.defaults.fetch_decimals = True
        u = urlsplit(url)
        self.engine, self.con = engine, duckdb.connect()
        self.ora = oracledb.connect(user=unquote(u.username), password=unquote(u.password),
                                    dsn=f"{u.hostname}:{u.port}/{u.path[1:]}")

    def execute(self, statements: list[str]) -> None:
        """Run statements on the source server and commit."""
        with self.ora.cursor() as cur:
            for s in statements:
                cur.execute(s)
        self.ora.commit()

    def relation(self, table: str) -> str:
        """Copy the source table's current rows into DuckDB and return that table."""
        import pyarrow as pa
        types = [pa.int64(), pa.string(), pa.string(), pa.int64(), pa.decimal128(12, 2), pa.bool_(), pa.string(),
                 pa.timestamp("us"), pa.timestamp("us")]
        with self.ora.cursor() as cur:
            cur.arraysize = 10000
            rows = cur.execute(f"SELECT {PROJ} FROM {table}").fetchall()
        cols = list(zip(*rows)) or [[] for _ in types]
        names = [c.strip() for c in PROJ.split(",")]
        arrow = pa.table([pa.array([int(v) if t == pa.int64() and v is not None else v for v in col], t)
                          for col, t in zip(cols, types)], names=names)
        self.con.register("ora_rows", arrow)
        self.con.execute("CREATE OR REPLACE TABLE source_rows AS SELECT * FROM ora_rows")
        self.con.unregister("ora_rows")
        return "source_rows"

    def close(self) -> None:
        """Close both sessions."""
        self.ora.close()
        self.con.close()


class MSSQLSource(Source):
    """SQL Server read by DuckDB's mssql scanner; DDL runs through the rig's sqlcmd client."""

    add_column_sql = "ALTER TABLE {t} ADD extra_col INT NULL"
    drop_sql = "DROP TABLE IF EXISTS {t}"
    column = staticmethod(str)

    def __init__(self, engine: str, url: str):
        """Attach the SQL Server database to a DuckDB session."""
        import duckdb
        u = urlsplit(url)
        self.engine, self.url, self.con = engine, url, duckdb.connect()
        dsn = (f"Server={u.hostname},{u.port};Database={u.path[1:]};User Id={unquote(u.username)};"
               f"Password={unquote(u.password)};TrustServerCertificate=true")
        self.con.execute("INSTALL mssql FROM community; LOAD mssql;")
        self.con.execute(f"ATTACH {sql_literal(dsn)} AS ms (TYPE mssql, READ_ONLY)")

    def create(self, sit: str, table: str) -> None:
        """Create the cell's source table with an int primary key, or none for a missing table."""
        if sit in NO_SOURCE:
            return
        src = SOURCE_TABLE.get(sit, "users")
        where = " WHERE 1 = 0" if sit == "empty_source" else ""
        cols = "CAST(id AS INT) AS id, " + ", ".join(c.strip() for c in PROJ.split(",")[1:]) if src == "users" else "*"
        self.execute([f"SELECT {cols} INTO {table} FROM {src}{where}",
                      f"ALTER TABLE {table} ALTER COLUMN id INT NOT NULL",
                      f"ALTER TABLE {table} ADD CONSTRAINT pk_{table} PRIMARY KEY (id)"])

    def execute(self, statements: list[str]) -> None:
        """Run statements on the SQL Server through the rig's sqlcmd client; a non-zero exit raises."""
        from dev.release_oracle.engines import sql
        for s in statements:
            p = sql("mssql", self.url, s)
            if not p.ok:
                raise RuntimeError(f"sqlserver statement failed: {(p.stderr + p.stdout).strip()[:300]}")

    def relation(self, table: str) -> str:
        """Copy the table's current rows into DuckDB through the scanner and return that table."""
        self.con.execute(f"CREATE OR REPLACE TABLE source_rows AS SELECT * FROM mssql_scan('ms', {sql_literal(f'SELECT * FROM dbo.{table}')})")
        return "source_rows"

    def close(self) -> None:
        """Close the DuckDB session."""
        self.con.close()


class MongoSource(Source):
    """MongoDB read by pymongo; the delivered JSON documents are unpacked into the same columns."""

    def __init__(self, engine: str, url: str):
        """Open the Mongo database and an empty DuckDB session."""
        import duckdb
        import pymongo
        self.engine, self.con = engine, duckdb.connect()
        self.client = pymongo.MongoClient(url)
        self.db = self.client.get_default_database()

    def create(self, sit: str, table: str) -> None:
        """Create the cell's collection with 150000 deterministic documents, or none."""
        from bson.decimal128 import Decimal128
        if sit in NO_SOURCE:
            return
        if SOURCE_TABLE.get(sit, "users") != "users":
            raise ValueError(f"no MongoDB source setup for situation {sit}")
        self.db.drop_collection(table)
        self.db.create_collection(table)
        if sit == "empty_source":
            return
        start = datetime(2023, 1, 1)
        for lo in range(1, 150001, 10000):
            self.db[table].insert_many([
                {"_id": i, "id": i, "name": f"name {i}", "email": f"u{i}@example.com", "age": 18 + i % 60,
                 "balance": Decimal128(f"{i % 100000}.{i % 100:02d}"), "is_active": i % 2 == 0, "bio": f"bio {i}",
                 "created_at": start + timedelta(minutes=i), "updated_at": start + timedelta(minutes=i)}
                for i in range(lo, lo + 10000)])

    def append(self, table: str, offset: int) -> None:
        """Append copies of the first 1000 documents with ids shifted by offset."""
        docs = list(self.db[table].find({"_id": {"$lte": 1000}}))
        for d in docs:
            d["_id"] = d["id"] = d["id"] + offset
        if docs:
            self.db[table].insert_many(docs)

    def drop(self, table: str) -> None:
        """Drop the cell's collection."""
        self.db.drop_collection(table)

    def relation(self, table: str) -> str:
        """Copy the collection's current documents into DuckDB and return that table."""
        import pyarrow as pa
        names = [c.strip() for c in PROJ.split(",")]
        types = [pa.int64(), pa.string(), pa.string(), pa.int64(), pa.decimal128(12, 2), pa.bool_(), pa.string(),
                 pa.timestamp("us"), pa.timestamp("us")]
        docs = list(self.db[table].find({}))
        cols = [[d["balance"].to_decimal() if n == "balance" else d[n] for d in docs] for n in names]
        arrow = pa.table([pa.array(c, t) for c, t in zip(cols, types)], names=names)
        self.con.register("mongo_rows", arrow)
        self.con.execute("CREATE OR REPLACE TABLE source_rows AS SELECT * FROM mongo_rows")
        self.con.unregister("mongo_rows")
        return "source_rows"

    def delivered(self, files: str) -> str:
        """Unpack the delivered document column; a document whose id differs from _id yields a NULL id."""
        d = "document"
        return (
            f"(SELECT CASE WHEN _id = ({d}->>'$.id') THEN CAST({d}->>'$.id' AS BIGINT) END AS id, "
            f"{d}->>'$.name' AS name, {d}->>'$.email' AS email, CAST({d}->>'$.age' AS BIGINT) AS age, "
            f"CAST({d}->>'$.balance.\"$numberDecimal\"' AS DECIMAL(12,2)) AS balance, "
            f"CAST({d}->>'$.is_active' AS BOOLEAN) AS is_active, {d}->>'$.bio' AS bio, "
            f"CAST({d}->>'$.created_at.\"$date\"' AS TIMESTAMP) AS created_at, "
            f"CAST({d}->>'$.updated_at.\"$date\"' AS TIMESTAMP) AS updated_at "
            f"FROM read_parquet({files}, hive_partitioning=false))")

    def close(self) -> None:
        """Close both sessions."""
        self.client.close()
        self.con.close()


SOURCES = {"postgres": Source, "mysql": Source, "mssql": MSSQLSource, "oracle": OracleSource, "mongo": MongoSource}


def step(rec: dict, binary: str, argv: list[str], env: dict, sink: Path | None = None) -> dict:
    """Run one rivet invocation, keep its stdout bytes in `sink` when given, and record its argv, exit, RIVET_ code and first output lines."""
    proc = subprocess.run([binary, *argv], capture_output=True, env=env, timeout=900)
    if sink is not None and proc.stdout:
        sink.write_bytes(proc.stdout)
    shown = b"" if sink is not None else proc.stdout
    out = (shown.decode(errors="replace") + proc.stderr.decode(errors="replace")).splitlines()
    text = "\n".join(out)
    code = next((c for c in re.findall(r"RIVET_[A-Z0-9_]+", text) if c in error_codes()), None)
    s = {"argv": argv, "exit": proc.returncode, "rivet_code": code, "first_lines": out[:3],
         "findings": sorted(set(re.findall(r"RIVET_VERIFY_[A-Z_]+", text))),
         "error": next((ln[:300] for ln in out if ln.startswith("Error:")), None)}
    rec["steps"].append(s)
    return s


class Ctx:
    """Per-cell state the situation handlers share: paths, env, source connection and the rec."""

    def __init__(self, cell: dict, binary: str, env: dict, cell_dir: Path, source: Source, table: str, rec: dict,
                 cfg: Path, out_dir: Path, opts: dict):
        """Hold the cell's paths, environment and source client."""
        self.cell, self.binary, self.env, self.cell_dir = cell, binary, env, cell_dir
        self.source, self.table, self.rec, self.cfg, self.out_dir, self.opts = source, table, rec, cfg, out_dir, opts
        self.init_out = cell_dir / "init.yaml"
        self.engine = cell["engine"]
        self.oracle = False
        self.shape = None
        self.command = cell["command"]
        self.base_where = "true"
        self.prior_where = "true"

    def sink(self) -> Path | None:
        """Where a run on the stdout target leaves the bytes it printed, one file per invocation."""
        if self.cell["target"] != "stdout":
            return None
        return self.out_dir / f"stdout-{len(self.rec['steps'])}.parquet"

    def fmt(self, argv: list[str]) -> list[str]:
        """Fill the argv placeholders for this cell."""
        return [a.format(cfg=self.cfg, table=self.table, init_out=self.init_out) for a in argv]

    def append(self, offset: int) -> None:
        """Append 1000 copies of the first 1000 source rows with ids shifted by offset."""
        self.source.append(self.table, offset)


def prime(ctx: Ctx) -> None:
    """Run the export once as setup and compare what it delivered with the source."""
    s = step(ctx.rec, ctx.binary, ctx.fmt(ARGV["run"]), ctx.env, ctx.sink())
    if s["exit"] != 0:
        raise PrimeFailed(f"setup run exit {s['exit']}: {s['error'] or s['first_lines'][:1]}")
    if ctx.cell["target"] != "local":
        return
    v = verify(ctx, "dir", ctx.base_where)
    ctx.rec["primes"].append(v)
    if not v["ok"] and not v.get("unreadable"):
        counts = {k: v.get(k) for k in ("delivered", "expected", "missing", "extra", "error")}
        raise PrimeFailed(f"setup run delivered rows that differ from the source: {counts}")


def manifest_parts(out_dir: Path) -> list[str] | None:
    """Return the part paths every destination manifest lists, or None when there is no manifest."""
    manifests = sorted(out_dir.rglob("manifest.json"))
    if not manifests:
        return None
    return [str(m.parent / p["path"]) for m in manifests for p in json.loads(m.read_text())["parts"]]


def last_printed(out_dir: Path) -> list[str]:
    """The bytes the last invocation on the stdout target printed, as a one-file list, or none."""
    printed = sorted(out_dir.glob("stdout-*.parquet"), key=lambda p: int(p.stem.split("-")[1]))
    return [str(printed[-1])] if printed else []


def verify(ctx: Ctx, scope: str, where: str, proj: str | None = PROJ, dedupe: bool = False) -> dict:
    """Compare destination parquet rows with the source table in DuckDB; dedupe compares sets, not multisets."""
    if scope == "manifest" and ctx.cell["target"] == "stdout":
        files = last_printed(ctx.out_dir)
    elif scope == "manifest":
        files = manifest_parts(ctx.out_dir)
    else:
        files = sorted(str(p) for p in ctx.out_dir.rglob("*.parquet"))
    res = {"scope": scope, "where": where, "proj": proj, "files": len(files or []), "dedupe": dedupe}
    if scope == "manifest" and files is None:
        res.update(ok=False, error="manifest.json missing")
        return res
    gone = [f for f in files or [] if not Path(f).exists()]
    if gone:
        res.update(ok=False, set_ok=False, error=f"the manifest lists {len(gone)} part(s) that are not on disk: {gone[:3]}")
        return res
    cols = proj or "*"
    lst = "[" + ", ".join(sql_literal(f) for f in files or []) + "]"
    try:
        con, rel = ctx.source.con, ctx.source.relation(ctx.table)
        src = f"SELECT {cols} FROM {rel} WHERE {where}"
        dst = (f"SELECT {cols} FROM {ctx.source.delivered(lst)} WHERE {where}" if files
               else f"SELECT {cols} FROM {rel} WHERE false")
        res["delivered"] = con.execute(f"SELECT count(*) FROM ({dst})").fetchone()[0]
        res["expected"] = con.execute(f"SELECT count(*) FROM ({src})").fetchone()[0]
        if proj is None:
            res["ok"] = res["delivered"] == res["expected"]
            return res
        res["set_missing"] = con.execute(f"SELECT count(*) FROM (({src}) EXCEPT ({dst}))").fetchone()[0]
        res["set_extra"] = con.execute(f"SELECT count(*) FROM (({dst}) EXCEPT ({src}))").fetchone()[0]
        res["set_ok"] = res["set_missing"] == 0 and res["set_extra"] == 0
        if dedupe:
            res["ok"] = res["set_ok"]
            return res
        res["missing"] = con.execute(f"SELECT count(*) FROM (({src}) EXCEPT ALL ({dst}))").fetchone()[0]
        res["extra"] = con.execute(f"SELECT count(*) FROM (({dst}) EXCEPT ALL ({src}))").fetchone()[0]
        res["ok"] = res["delivered"] == res["expected"] and res["missing"] == 0 and res["extra"] == 0
    except Exception as e:
        res.update(ok=False, unreadable=True, error=str(e).splitlines()[0][:300])
    return res


def time_window_days(source: Source, table: str) -> tuple[int, str]:
    """Return the window size in days that keeps about half the rows, and its UTC cutoff literal."""
    rel = source.relation(table)
    total = source.con.execute(f"SELECT COUNT(*) FROM {rel}").fetchone()[0]
    row = source.con.execute(f"SELECT created_at FROM {rel} ORDER BY created_at LIMIT 1 OFFSET {total // 2}").fetchone()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    days = max(1, (now - row[0]).days) if row else 1
    return days, (now - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")


def h_none(ctx: Ctx):
    """Situation with no setup beyond the source table; the observed command is the whole cell."""
    return None


def h_rerun(ctx: Ctx):
    """Prime a clean run, then observe a second run with nothing new."""
    prime(ctx)
    ctx.init_out.write_text("existing\n")
    return None


def h_empty(ctx: Ctx):
    """Observe a zero-row source, after a first run for the commands that read the last one."""
    if ctx.command in LAST_RUN_CMDS:
        prime(ctx)
    return [("dir", "true", PROJ)]


def h_new_rows(ctx: Ctx):
    """Prime a run, append rows, and observe; commands that read the last run see only its rows."""
    prime(ctx)
    ctx.append(1000000)
    if ctx.shape is None:
        return [("dir", ctx.prior_where if ctx.command in PRIOR_CMDS else "true", PROJ)]
    where = ctx.prior_where if ctx.command in PRIOR_CMDS else ctx.base_where
    return [("dir", where, PROJ)]


def h_incremental(ctx: Ctx):
    """Prime, append and run once more, then append again and observe the run that advances the cursor."""
    prime(ctx)
    ctx.append(1000000)
    prime(ctx)
    ctx.append(2000000)
    return [("dir", "id < 2000000" if ctx.command in PRIOR_CMDS else "true", PROJ)]


def h_keyset(ctx: Ctx):
    """Observe a keyset chunked run; the manifest and the parts must hold every source row."""
    return [("manifest", "true", PROJ), ("dir", "true", PROJ)]


def h_time_window(ctx: Ctx):
    """Choose a window that keeps about half the rows, and observe the run against the same cutoff."""
    days, cutoff = time_window_days(ctx.source, ctx.table)
    ctx.opts = {"mode": "time_window", "time_column": "created_at", "days_window": days}
    ctx.cfg.write_text(rivet_config(ctx.engine, ctx.table, ctx.out_dir, ctx.cell["target"], None, ctx.opts))
    return [("manifest", f"created_at >= TIMESTAMP '{cutoff}'", PROJ)]


def h_schema_change(ctx: Ctx):
    """Prime a run, add a column to the source, and observe a run that must refuse the drift."""
    prime(ctx)
    ctx.source.add_column(ctx.table)
    return [("manifest", "true", PROJ)]


def h_crash(ctx: Ctx):
    """Start a run, kill it as soon as it writes anything, then observe the command after the crash."""
    argv = ctx.fmt(ARGV["run"])
    proc = subprocess.Popen([ctx.binary, *argv], env=ctx.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    deadline = time.monotonic() + 120
    while proc.poll() is None and time.monotonic() < deadline:
        if any(p.is_file() for p in ctx.out_dir.rglob("*")):
            proc.kill()
            break
        time.sleep(0.002)
    proc.wait()
    ctx.rec["steps"].append({"argv": argv, "killed": proc.returncode in (-9, None), "exit": proc.returncode,
                             "rivet_code": None, "first_lines": []})
    if proc.returncode == 0:
        raise NotInduced("the run finished before a write could be interrupted")
    ctx.oracle = False
    return [("manifest", ctx.base_where, PROJ)]


class NotInduced(Exception):
    """A crash cannot be induced because the run finished before the kill."""


def h_part(ctx: Ctx, mutate) -> None:
    """Prime a run, mutate the first committed part on disk, and leave the observed command to the cell."""
    prime(ctx)
    parts = manifest_parts(ctx.out_dir) or sorted(str(p) for p in ctx.out_dir.rglob("*.parquet"))
    mutate(Path(parts[0]))
    ctx.oracle = True


def remove_part(p: Path) -> None:
    """Delete a committed part from the destination."""
    p.unlink()


def rename_part(p: Path) -> None:
    """Rename a committed part in the destination."""
    p.rename(p.with_name(p.name + ".moved"))


def corrupt_part(p: Path) -> None:
    """Flip one byte in the middle of a committed part, keeping its size."""
    data = bytearray(p.read_bytes())
    data[len(data) // 2] ^= 0xFF
    p.write_bytes(bytes(data))


def h_part_removed(ctx: Ctx):
    """Prime a run, delete a committed part, and observe."""
    h_part(ctx, remove_part)
    return []


def h_part_renamed(ctx: Ctx):
    """Prime a run, rename a committed part, and observe."""
    h_part(ctx, rename_part)
    return []


def h_part_corrupted(ctx: Ctx):
    """Prime a run, flip a byte in a committed part, and observe."""
    h_part(ctx, corrupt_part)
    return []


def h_manifest_missing(ctx: Ctx):
    """Prime a chunked run, remove the destination manifest, and observe."""
    prime(ctx)
    manifests = list(ctx.out_dir.rglob("manifest.json"))
    if not manifests:
        raise PrimeFailed("setup run left no manifest.json")
    for m in manifests:
        m.unlink()
    ctx.oracle = True
    return []


def h_success_missing(ctx: Ctx):
    """Prime a run, remove the _SUCCESS marker, and observe."""
    prime(ctx)
    markers = list(ctx.out_dir.rglob("_SUCCESS"))
    if not markers:
        raise PrimeFailed("setup run left no _SUCCESS")
    for m in markers:
        m.unlink()
    ctx.oracle = True
    return []


def h_query_fails(ctx: Ctx):
    """Observe an export whose query names a missing column or is rejected by the server."""
    return []


def h_unreadable(ctx: Ctx):
    """Observe with the source URL pointing at a wrong password for the same host."""
    good = ctx.env[URL_ENV]
    ctx.env[URL_ENV] = re.sub(r"(://[^:/@]+):[^@]*@", r"\1:wrong-password@", good, count=1)
    return []


def h_unwritable(ctx: Ctx):
    """Observe with the destination directory made read-only; as root, made immutable, since root ignores the mode bits."""
    ctx.out_dir.chmod(0o555)
    if os.geteuid() == 0 and subprocess.run(["chattr", "+i", str(ctx.out_dir)], capture_output=True, check=False).returncode != 0:
        raise NotInduced("running as root and chattr +i is unavailable, so the destination cannot be made unwritable")
    return []


def h_state_corrupt(ctx: Ctx):
    """Prime a run, overwrite the state database with bytes that are not SQLite, and observe."""
    prime(ctx)
    state = ctx.cell_dir / ".rivet_state.db"
    state.write_bytes(b"this is not a sqlite database\n" * 64)
    for side in ("-wal", "-shm"):
        Path(str(state) + side).unlink(missing_ok=True)
    ctx.oracle = True
    return []


def h_unsafe_type(ctx: Ctx):
    """Observe a table with a column whose type has no lossless mapping; compare row counts."""
    proc = subprocess.run([ctx.binary, *ctx.fmt(ARGV["check"])], capture_output=True, env=ctx.env, timeout=300, check=False)
    if "fidelity=" not in proc.stdout.decode(errors="replace") + proc.stderr.decode(errors="replace"):
        raise NotInduced(f"{ctx.table} has no column without a lossless mapping on {ctx.engine}: check prints no fidelity= warning")
    return [("manifest", "true", None)]


HANDLERS = {
    "clean_first_run": h_none,
    "rerun_nothing_new": h_rerun,
    "empty_source": h_empty,
    "new_rows_since_last_run": h_new_rows,
    "mode_incremental": h_incremental,
    "mode_chunked_keyset": h_keyset,
    "mode_time_window": h_time_window,
    "crash_mid_run_resume": h_crash,
    "schema_change": h_schema_change,
    "missing_table": h_none,
    "missing_column": h_query_fails,
    "failing_query": h_query_fails,
    "unreadable_source": h_unreadable,
    "bad_or_missing_secret": h_none,
    "unwritable_destination": h_unwritable,
    "state_db_corrupt": h_state_corrupt,
    "destination_part_removed": h_part_removed,
    "destination_part_renamed": h_part_renamed,
    "destination_part_corrupted": h_part_corrupted,
    "manifest_missing": h_manifest_missing,
    "success_marker_missing": h_success_missing,
    "unsafe_type": h_unsafe_type,
}
SITUATION_OPTS = {
    "missing_column": {"query": "SELECT id, no_such_column FROM users"},
    "failing_query": {"query": "SELEC id FROM users"},
    "unsafe_type": {},
}
SOURCE_TABLE = {"unsafe_type": "rivet_type_matrix", "missing_column": "users", "failing_query": "users"}
NO_SOURCE = {"missing_table"}


def setup_statements(sit: str, table: str, engine: str) -> list[str]:
    """Return the statements that create the cell's source table, empty of rows when the situation says so."""
    if sit in NO_SOURCE:
        return []
    src = SOURCE_TABLE.get(sit, "users")
    body = SOURCE_SQL.get(sit, f"CREATE TABLE {{t}} AS SELECT * FROM {src}")
    return [body.format(t=table), f"ALTER TABLE {table} ADD PRIMARY KEY (id)"]


def cell_dir_name(cell: dict) -> str:
    """The cell's directory name under the work directory."""
    return re.sub(r"[^A-Za-z0-9_.-]", "_", cell["id"])


def cell_setup(cell: dict, workdir: Path) -> tuple[Path, Path, dict]:
    """Create the cell's directory and return its paths and the sanitized name."""
    cell_dir = workdir / cell_dir_name(cell)
    if cell_dir.exists():
        shutil.rmtree(cell_dir)
    out_dir = cell_dir / "out"
    out_dir.mkdir(parents=True)
    return cell_dir, out_dir, {}


def prime_verdict(ledger: dict, cell: dict, rec: dict, e: Exception) -> tuple[str, str]:
    """A setup run that already ends with the cell's expected coded refusal passes the cell; any other setup failure fails it."""
    exp = ledger["outcomes"].get(cell["expected"], {})
    last = rec["steps"][-1] if rec["steps"] else {}
    if exp.get("code") and (last.get("exit"), last.get("rivet_code")) == (exp.get("exit"), exp["code"]):
        return PASS, f"the setup run already ends with the expected {exp['code']}"
    return FAIL, str(e)


def grade(ledger: dict, cell: dict, rec: dict) -> tuple[str, str | None]:
    """Grade a record from its recorded evidence; the one rule for a fresh and a stored record."""
    expected, observed = cell["expected"], rec["steps"][-1]
    checks = rec.get("verify", [])
    differs = any(not v.get("unreadable") and not (v["ok"] and v.get("set_ok", True)) for v in checks)
    reason = "destination differs from the source (DuckDB verify)" if differs else None
    readback = rec.get("readback")
    if readback and not readback.get("unreadable") and not readback["set_ok"] and expected != "ok_unverified":
        differs, reason = True, "validate exited 0 on a destination the DuckDB read-back does not match"
    if is_undef(ledger, expected):
        return OBSERVED, reason
    exp = ledger["outcomes"][expected]
    if exp.get("finding") and "findings" not in observed:
        return NOT_RUN, "recorded without the finding codes; re-run"
    exit_ok = (exp.get("exit") == observed["exit"] and exp.get("code") in (None, observed["rivet_code"])
               and (not exp.get("finding") or exp["finding"] in observed["findings"]))
    if not exit_ok or differs:
        return FAIL, "; ".join(r for r in (reason, exp.get("known_red") and "known red " + exp["known_red"]) if r) or None
    if any(v.get("unreadable") for v in checks + rec.get("primes", []) + ([readback] if readback else [])):
        return NOT_RUN, "the data check could not run: " + str([v.get("error") for v in checks if v.get("unreadable")])[:200]
    if "primes" not in rec:
        return NOT_RUN, "recorded before setup runs were data-checked; re-run"
    wrote = cell["command"] in WRITE_CMDS and observed["exit"] == 0 and cell["target"] == "local"
    if wrote and not checks:
        return NOT_RUN, "the cell wrote data and no data check ran"
    return PASS, None


def regrade(ledger: dict, path: Path) -> None:
    """Rewrite the stored results under the current ledger and grading rule."""
    done = load_results(path)
    cells = {c["id"]: c for c in expand(ledger)}
    for cid, rec in done.items():
        cell = cells.get(cid)
        if not cell or cell["expected"] == NA or rec["status"] == NOT_RUN or not rec["steps"]:
            continue
        rec["expected"] = cell["expected"]
        if (rec.get("reason") or "").startswith("setup run"):
            continue
        status, reason = grade(ledger, cell, rec)
        rec["status"] = status
        rec.pop("reason", None)
        if reason:
            rec["reason"] = reason
    tmp = path.with_suffix(".tmp")
    tmp.write_text("".join(json.dumps(r) + "\n" for r in done.values()))
    os.replace(tmp, path)


def run_cell(cell: dict, ledger: dict, binary: str, workdir: Path) -> dict:
    """Run one cell; a harness exception is recorded as NOT_RUN with its text so the batch continues."""
    try:
        return _run_cell(cell, ledger, binary, workdir)
    except Exception as e:
        return {"id": cell["id"], "shape": cell["shape"], "expected": cell["expected"], "steps": [],
                "status": NOT_RUN, "reason": f"harness error: {type(e).__name__}: {str(e)[:200]}"}
    finally:
        if not os.environ.get("RIVET_SCENARIO_KEEP_CELLS"):
            shutil.rmtree(workdir / cell_dir_name(cell), ignore_errors=True)


def _run_cell(cell: dict, ledger: dict, binary: str, workdir: Path) -> dict:
    """Run one cell: set up scratch source data, run rivet, verify with DuckDB, drop scratch data."""
    engine, target, sit, command = cell["engine"], cell["target"], cell["situation"], cell["command"]
    rec = {"id": cell["id"], "shape": cell["shape"], "expected": cell["expected"], "steps": [], "primes": [],
           "status": NOT_RUN}
    shape_def = next((s for s in ledger["run_shapes"] if s["id"] == cell["shape"]), None)
    if shape_def and shape_def.get("driver") is False:
        rec["reason"] = shape_def["not_run"]
        return rec
    if command not in ARGV or sit not in HANDLERS or engine not in SOURCES:
        rec["reason"] = "driver not implemented for this command, situation or engine"
        return rec
    url = os.environ.get(f"RIVET_SCENARIO_URL_{engine.upper()}")
    if not url:
        rec["reason"] = f"env RIVET_SCENARIO_URL_{engine.upper()} unset"
        return rec
    dest = os.environ.get(f"RIVET_SCENARIO_DEST_{target.upper()}") if target not in LOCAL_TARGETS | NO_DEST_TARGETS else None
    if target not in LOCAL_TARGETS | NO_DEST_TARGETS and not dest:
        rec["reason"] = f"env RIVET_SCENARIO_DEST_{target.upper()} unset"
        return rec
    cell_dir, out_dir, _ = cell_setup(cell, workdir)
    table = "missing_" + scratch_table(cell["id"]) if sit == "missing_table" else scratch_table(cell["id"])
    if shape_def and engine == "mongo" and "mongo" in shape_def:
        opts = {**shape_def["mongo"]["config"], "source": shape_def["mongo"].get("source", {})}
    elif shape_def:
        opts = dict(shape_def["config"])
    else:
        opts = dict(SITUATION_OPTS.get(sit, MODE_OPTS.get(sit, {})))
    cfg = cell_dir / "rivet.yaml"
    env = dict(os.environ)
    env[URL_ENV] = url
    if sit == "bad_or_missing_secret":
        env.pop(URL_ENV)
    source = None
    ctx = None
    try:
        source = SOURCES[engine](engine, url)
        if sit != "bad_or_missing_secret":
            source.create(sit, table)
        base_where = "true"
        if shape_def and shape_def["id"] == "time_window":
            days, cutoff = time_window_days(source, table)
            opts["days_window"] = days
            base_where = f"created_at >= TIMESTAMP '{cutoff}'"
        cfg.write_text(rivet_config(engine, table, out_dir, target, dest, opts))
        ctx = Ctx(cell, binary, env, cell_dir, source, table, rec, cfg, out_dir, opts)
        ctx.shape = shape_def["id"] if shape_def else None
        ctx.base_where = base_where
        ctx.prior_where = f"({base_where}) AND id < 1000000"
        specs = HANDLERS[sit](ctx)
        observed = step(rec, binary, ctx.fmt(ARGV[command]), ctx.env, ctx.sink())
        if not specs and command in WRITE_CMDS:
            specs = [("dir", base_where, PROJ)] if shape_def else [("manifest", "true", PROJ)]
        expected_name = cell["expected"]
        dedupe = expected_name in ledger["outcomes"] and ledger["outcomes"][expected_name].get("dups", False)
        dedupe = dedupe or command == "repair_execute"
        if observed["exit"] == 0 and command in WRITE_CMDS and target in LOCAL_TARGETS and specs:
            rec["verify"] = [verify(ctx, scope, where, proj, dedupe) for scope, where, proj in specs]
        if ctx.oracle:
            rec["oracle"] = verify(ctx, "dir", "true", PROJ, True)
        if shape_def and command == "validate_full" and observed["exit"] == 0:
            ref = ctx.prior_where if sit == "new_rows_since_last_run" else base_where
            if manifest_parts(ctx.out_dir) is not None:
                rec["readback"] = verify(ctx, "manifest", ref, PROJ, True)
        rec["status"], reason = grade(ledger, cell, rec)
        if reason:
            rec["reason"] = reason
    except PrimeFailed as e:
        rec["status"], rec["reason"] = prime_verdict(ledger, cell, rec, e)
    except NotInduced as e:
        rec["status"] = NOT_RUN
        rec["reason"] = str(e)
    finally:
        if ctx is not None:
            if os.geteuid() == 0:
                subprocess.run(["chattr", "-i", str(out_dir)], capture_output=True, check=False)
            out_dir.chmod(0o755)
        if source is not None:
            try:
                source.drop(table)
            finally:
                source.close()
    return rec


MODE_LABELS = {"A": 1000000, "B": 2000000}
MODE_PREDICATE = {"all": "true", "none": "false", "A": "id >= 1000000 AND id < 2000000", "B": "id >= 2000000"}
MODE_ENGINES = ["postgres", "mysql", "mssql", "oracle", "mongo"]


def delivered_rows(source: Source, files: list[str]) -> tuple[int, set[int]]:
    """Return the row count and the distinct ids of the given parquet files."""
    if not files:
        return 0, set()
    lst = "[" + ", ".join(sql_literal(f) for f in files) + "]"
    rows = [r[0] for r in source.con.execute(f"SELECT id FROM {source.delivered(lst)}").fetchall()]
    return len(rows), set(rows)


def source_ids(source: Source, table: str, where: str) -> set[int]:
    """Return the distinct source ids matching a predicate."""
    return {r[0] for r in source.con.execute(f"SELECT id FROM {source.relation(table)} WHERE {where}").fetchall()}


def grade_mode_step(source: Source, table: str, expect: dict, s: dict, new: list[str], files: list[str],
                    prior_ids: set[int]) -> dict:
    """Grade one run against the source: exit code, the ids it delivered, and what the destination still lacks."""
    rows, got = delivered_rows(source, new)
    want = source_ids(source, table, MODE_PREDICATE[expect["delivers"]])
    dest_missing = source_ids(source, table, "true") - delivered_rows(source, files)[1]
    res = {"delivered_rows": rows, "delivered_distinct": len(got), "redelivered": len(got & prior_ids),
           "missing": len(want - got), "extra": len(got - want), "dest_missing_after": len(dest_missing)}
    exit_ok = s["exit"] == expect["exit"] and expect.get("code") in (None, s["rivet_code"])
    rows_ok = res["missing"] == 0 and res["extra"] == 0 and (not expect.get("dest_complete") or not dest_missing)
    res["status"] = PASS if exit_ok and rows_ok else FAIL
    return res


def mode_switch_cell(scen: dict, engine: str, url: str, binary: str, label: str, workdir: Path) -> dict:
    """Run one delta scenario's steps in order on one destination; each step is graded against the source."""
    cid = f"mode_switch|{scen['id']}|{engine}|{label}"
    cell_dir, out_dir, _ = cell_setup({"id": cid}, workdir)
    table = scratch_table(f"mode_switch|{scen['id']}|{engine}")
    env = dict(os.environ)
    env[URL_ENV] = url
    rec = {"id": cid, "engine": engine, "scenario": scen["id"], "binary": label, "steps": [], "status": FAIL}
    source = SOURCES[engine](engine, url)
    try:
        source.create("clean_first_run", table)
        if scen.get("not_null_column") and engine == "postgres":
            source.execute([f"ALTER TABLE {table} ALTER COLUMN {scen['not_null_column']} SET NOT NULL"])
        cfg = cell_dir / "rivet.yaml"
        prior_files: list[str] = []
        prior_ids: set[int] = set()
        for st in scen["steps"]:
            if st.get("append"):
                source.append(table, MODE_LABELS[st["append"]])
            cfg.write_text(rivet_config(engine, table, out_dir, "local", None, dict(st["config"])))
            s = step(rec, binary, ["run", "--config", str(cfg)], env)
            files = sorted(str(p) for p in out_dir.rglob("*.parquet"))
            new = [f for f in files if f not in prior_files]
            rec["steps"][-1].update({"label": st["label"], "expect": st["expect"],
                                     **grade_mode_step(source, table, st["expect"], s, new, files, prior_ids)})
            prior_files = files
            prior_ids |= delivered_rows(source, files)[1]
        rec["status"] = PASS if rec["steps"] and all(x.get("status") == PASS for x in rec["steps"]) else FAIL
    finally:
        try:
            source.drop(table)
        finally:
            source.close()
    return rec


def run_mode_switch(ledger: dict, args: argparse.Namespace) -> int:
    """Run every delta scenario for the selected engines and append one record per engine and scenario."""
    ms = ledger["mode_switch"]
    recs = []
    for engine in args.engine or MODE_ENGINES:
        for scen in ms["scenarios"]:
            base = {"id": f"mode_switch|{scen['id']}|{engine}|{args.binary_label}", "engine": engine,
                    "scenario": scen["id"], "binary": args.binary_label}
            url = os.environ.get(f"RIVET_SCENARIO_URL_{engine.upper()}")
            if engine in ms["na"]:
                rec = {**base, "status": NA, "reason": ms["na"][engine]}
            elif not url:
                rec = {**base, "status": NOT_RUN, "reason": f"env RIVET_SCENARIO_URL_{engine.upper()} unset"}
            else:
                rec = mode_switch_cell(scen, engine, url, args.binary, args.binary_label, args.workdir)
            recs.append(rec)
            args.results.parent.mkdir(parents=True, exist_ok=True)
            with args.results.open("a") as fh:
                fh.write(json.dumps(rec) + "\n")
            print(rec["id"], rec["status"], flush=True)
    return 1 if any(r["status"] == FAIL for r in recs) else 0


def main(argv: list[str] | None = None) -> int:
    """Parse arguments, check the ledger, expand cells, and run or dry-run them."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--binary", default=os.environ.get("RIVET_SCENARIO_BINARY"))
    ap.add_argument("--ledger", type=Path, default=LEDGER)
    ap.add_argument("--workdir", type=Path, default=ROOT / "scenario-work")
    ap.add_argument("--results", type=Path, default=ROOT / "scenario-work" / "results.jsonl")
    ap.add_argument("--engine", action="append")
    ap.add_argument("--situation", action="append")
    ap.add_argument("--target", action="append")
    ap.add_argument("--command", action="append")
    ap.add_argument("--shape", action="append")
    ap.add_argument("-j", "--jobs", type=int, default=1)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--check-only", action="store_true")
    ap.add_argument("--rerun", action="store_true", help="run the selected cells even when a result is stored")
    ap.add_argument("--mode-switch", action="store_true", help="run the mode_switch delta scenarios of the ledger")
    ap.add_argument("--binary-label", default="binary")
    args = ap.parse_args(argv)
    ledger = load_ledger(args.ledger)
    errs = check_ledger(ledger)
    for e in errs:
        print("LEDGER", e)
    if args.check_only:
        return 1 if errs else 0
    if args.mode_switch:
        if not args.binary:
            print("error: --binary or RIVET_SCENARIO_BINARY is required", file=sys.stderr)
            return 2
        return run_mode_switch(ledger, args)
    cells = (expand_shapes(ledger, args.engine, args.situation, args.target, args.command, args.shape) if args.shape
             else expand(ledger, args.engine, args.situation, args.target, args.command))
    print(json.dumps(summarize(ledger, cells), indent=2))
    if args.dry_run:
        return 1 if errs else 0
    if not args.binary:
        print("error: --binary or RIVET_SCENARIO_BINARY is required", file=sys.stderr)
        return 2
    if args.results.exists():
        regrade(ledger, args.results)
    done = {} if args.rerun else load_results(args.results)
    todo = [c for c in cells if c["expected"] != NA and done.get(c["id"], {}).get("status") not in (PASS, FAIL, OBSERVED)]
    args.workdir.mkdir(parents=True, exist_ok=True)
    args.results.parent.mkdir(parents=True, exist_ok=True)
    with args.results.open("a") as fh, ThreadPoolExecutor(max_workers=max(1, min(args.jobs, 8))) as pool:
        for rec in pool.map(lambda c: run_cell(c, ledger, args.binary, args.workdir), todo):
            fh.write(json.dumps(rec) + "\n")
            fh.flush()
    final = load_results(args.results)
    counts: dict[str, int] = {}
    for c in cells:
        st = NA if c["expected"] == NA else final.get(c["id"], {}).get("status", NOT_RUN)
        counts[st] = counts.get(st, 0) + 1
    print(json.dumps({"status_counts": counts}, indent=2))
    return 1 if any(r.get("status") == FAIL for r in final.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
