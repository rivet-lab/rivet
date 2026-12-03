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
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
LEDGER = ROOT / "docs" / "scenario-behaviour-matrix.yaml"
ERRORS = ROOT / "docs" / "reference" / "errors.md"
NA, UNDEF = "NA", "UNDEFINED"
PASS, FAIL, NOT_RUN, OBSERVED = "PASS", "FAIL", "NOT_RUN", "OBSERVED"
LOCAL_TARGETS = {"local", "stdout"}
NO_DEST_TARGETS = {"none"}
WRITE_CMDS = {"run", "run_strict", "run_validate", "apply", "apply_resume"}
EXPORT = "scn_export"
URL_ENV = "RIVET_SCENARIO_CELL_URL"
PROJ = "id, name, email, age, balance, is_active, bio, created_at, updated_at"
ARGV = {
    "run": ["run", "--config", "{cfg}"],
    "run_validate": ["run", "--config", "{cfg}", "--validate"],
    "run_strict": ["run", "--config", "{cfg}", "--strict"],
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
    "state_show": ["state", "show", "--config", "{cfg}", "--export", EXPORT],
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
    "empty_source": "CREATE TABLE {t} AS SELECT * FROM users WHERE false",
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
        refs = list(cmd.get("overrides", {}).values()) + ([cmd["default"]] if "default" in cmd else [])
        errs += [f"command {cmd['id']}: unknown outcome {r}" for r in refs if r not in outcomes]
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
    if cmd["id"] in sit.get("overrides", {}):
        return sit["overrides"][cmd["id"]], None
    if isinstance(tov, str):
        return tov, None
    if engine in sit.get("engine_overrides", {}):
        return sit["engine_overrides"][engine], None
    return sit.get("run") or cmd.get("default", UNDEF), None


def expand(ledger: dict, engines=None, situations=None, targets=None, commands=None) -> list[dict]:
    """Return every cell that passes the filters with its expected outcome."""
    cells = []
    for cmd in ledger["commands"]:
        if commands and cmd["id"] not in commands:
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
                                  "expected": exp, "reason": reason})
    return cells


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


def rivet_config(engine: str, table: str, out_dir: Path, target: str, dest: str | None, opts: dict) -> str:
    """Render the rivet config for one cell; the source URL is read from an env var."""
    exp: dict = {"name": EXPORT, "mode": "full", "format": "parquet",
                 "destination": destination_block(target, out_dir, dest)}
    if "query" in opts:
        exp["query"] = opts["query"]
    else:
        exp["table"] = table
    exp.update({k: v for k, v in opts.items() if k != "query"})
    cfg = {"source": {"type": engine, "url_env": URL_ENV}, "exports": [exp]}
    return yaml.safe_dump(cfg, sort_keys=False)


def sql_literal(s: str) -> str:
    """Quote a SQL string literal for a DuckDB postgres_execute or mysql_execute call."""
    return "'" + s.replace("'", "''") + "'"


def source_sql(engine: str, con, statements: list[str]) -> None:
    """Run statements against the source through DuckDB's engine extension, the second client."""
    fn = "postgres_execute" if engine == "postgres" else "mysql_execute"
    for s in statements:
        con.execute(f"CALL {fn}('src', {sql_literal(s)})")


def open_source(engine: str, url: str):
    """Attach the source to DuckDB as the second client."""
    import duckdb
    con = duckdb.connect()
    kind = "postgres" if engine == "postgres" else "mysql"
    con.execute(f"INSTALL {kind}; LOAD {kind};")
    con.execute(f"ATTACH {sql_literal(url)} AS src (TYPE {kind})")
    return con


def step(rec: dict, binary: str, argv: list[str], env: dict) -> dict:
    """Run one rivet invocation and record its argv, exit, RIVET_ code and first output lines."""
    proc = subprocess.run([binary, *argv], capture_output=True, text=True, env=env, timeout=900)
    out = (proc.stdout + proc.stderr).splitlines()
    text = "\n".join(out)
    code = next((c for c in re.findall(r"RIVET_[A-Z0-9_]+", text) if c in error_codes()), None)
    s = {"argv": argv, "exit": proc.returncode, "rivet_code": code, "first_lines": out[:3]}
    rec["steps"].append(s)
    return s


class Ctx:
    """Per-cell state the situation handlers share: paths, env, source connection and the rec."""

    def __init__(self, cell: dict, binary: str, env: dict, cell_dir: Path, con, table: str, rec: dict,
                 cfg: Path, out_dir: Path, opts: dict):
        """Hold the cell's paths, environment and source connection."""
        self.cell, self.binary, self.env, self.cell_dir = cell, binary, env, cell_dir
        self.con, self.table, self.rec, self.cfg, self.out_dir, self.opts = con, table, rec, cfg, out_dir, opts
        self.init_out = cell_dir / "init.yaml"
        self.engine = cell["engine"]
        self.oracle = False

    def fmt(self, argv: list[str]) -> list[str]:
        """Fill the argv placeholders for this cell."""
        return [a.format(cfg=self.cfg, table=self.table, init_out=self.init_out) for a in argv]

    def src_scalar(self, expr: str):
        """Return one value read from the source table by DuckDB."""
        return self.con.execute(f"SELECT {expr} FROM src.{self.table}").fetchone()[0]

    def append(self, offset: int) -> None:
        """Append 1000 copies of the first 1000 source rows with ids shifted by offset."""
        cols = PROJ
        source_sql(self.engine, self.con, [
            f"INSERT INTO {self.table} ({cols}) SELECT id + {offset}, name, email, age, balance, is_active, bio, "
            f"created_at, updated_at FROM {self.table} WHERE id <= 1000"])


def prime(ctx: Ctx) -> None:
    """Run the export once as setup; the cell cannot observe its situation unless the run succeeds."""
    s = step(ctx.rec, ctx.binary, ctx.fmt(ARGV["run"]), ctx.env)
    if s["exit"] != 0:
        raise PrimeFailed(f"setup run exit {s['exit']}: {s['first_lines'][:1]}")


def manifest_parts(out_dir: Path) -> list[str] | None:
    """Return the part paths the destination manifest lists, or None when it is absent."""
    m = out_dir / "manifest.json"
    if not m.exists():
        return None
    return [str(out_dir / p["path"]) for p in json.loads(m.read_text())["parts"]]


def verify(ctx: Ctx, scope: str, where: str, proj: str | None = PROJ) -> dict:
    """Compare the destination parquet rows with the source table in DuckDB, a second client."""
    files = manifest_parts(ctx.out_dir) if scope == "manifest" else sorted(str(p) for p in ctx.out_dir.rglob("*.parquet"))
    res = {"scope": scope, "where": where, "proj": proj, "files": len(files or [])}
    if scope == "manifest" and files is None:
        res.update(ok=False, error="manifest.json missing")
        return res
    cols = proj or "*"
    lst = "[" + ", ".join(sql_literal(f) for f in files or []) + "]"
    src = f"SELECT {cols} FROM src.{ctx.table} WHERE {where}"
    dst = f"SELECT {cols} FROM read_parquet({lst})" if files else f"SELECT {cols} FROM src.{ctx.table} WHERE false"
    try:
        con = ctx.con
        res["delivered"] = con.execute(f"SELECT count(*) FROM ({dst})").fetchone()[0]
        res["expected"] = con.execute(f"SELECT count(*) FROM ({src})").fetchone()[0]
        if proj is None:
            res["ok"] = res["delivered"] == res["expected"]
            return res
        res["missing"] = con.execute(f"SELECT count(*) FROM (({src}) EXCEPT ALL ({dst}))").fetchone()[0]
        res["extra"] = con.execute(f"SELECT count(*) FROM (({dst}) EXCEPT ALL ({src}))").fetchone()[0]
        res["ok"] = res["delivered"] == res["expected"] and res["missing"] == 0 and res["extra"] == 0
    except Exception as e:  # DuckDB error text is the evidence
        res.update(ok=False, error=str(e).splitlines()[0][:300])
    return res


def h_none(ctx: Ctx):
    """Situation with no setup beyond the source table; the observed command is the whole cell."""
    return None


def h_rerun(ctx: Ctx):
    """Prime a clean run, then observe a second run with nothing new."""
    prime(ctx)
    ctx.init_out.write_text("existing\n")
    return None


def h_empty(ctx: Ctx):
    """Observe a run of a zero-row source; the destination must hold no rows."""
    return [("dir", "true", PROJ)]


def h_new_rows(ctx: Ctx):
    """Prime an incremental run, append rows, and observe the run that delivers only them."""
    prime(ctx)
    ctx.append(1000000)
    return [("dir", "true", PROJ)]


def h_incremental(ctx: Ctx):
    """Prime, append and run once more, then append again and observe the run that advances the cursor."""
    prime(ctx)
    ctx.append(1000000)
    prime(ctx)
    ctx.append(2000000)
    return [("dir", "true", PROJ)]


def h_keyset(ctx: Ctx):
    """Observe a keyset chunked run; the manifest and the parts must hold every source row."""
    return [("manifest", "true", PROJ), ("dir", "true", PROJ)]


def h_time_window(ctx: Ctx):
    """Choose a window that keeps about half the rows, and observe the run against the same cutoff."""
    mid = ctx.con.execute(f"SELECT created_at FROM src.{ctx.table} ORDER BY created_at LIMIT 1 OFFSET 75000").fetchone()[0]
    days = max(1, (datetime.now(timezone.utc).replace(tzinfo=None) - mid).days)
    ctx.opts = {"mode": "time_window", "time_column": "created_at", "days_window": days}
    ctx.cfg.write_text(rivet_config(ctx.engine, ctx.table, ctx.out_dir, ctx.cell["target"], None, ctx.opts))
    cutoff = (datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    return [("manifest", f"created_at >= TIMESTAMP '{cutoff}'", PROJ)]


def h_schema_change(ctx: Ctx):
    """Prime a run, add a column to the source, and observe a run that must refuse the drift."""
    prime(ctx)
    source_sql(ctx.engine, ctx.con, [f"ALTER TABLE {ctx.table} ADD COLUMN extra_col integer DEFAULT 7"])
    return [("manifest", "true", PROJ)]


def h_part(ctx: Ctx, mutate) -> None:
    """Prime a run, mutate the first committed part on disk, and leave the observed command to the cell."""
    prime(ctx)
    parts = manifest_parts(ctx.out_dir)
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
    (ctx.out_dir / "manifest.json").unlink()
    ctx.oracle = True
    return []


def h_success_missing(ctx: Ctx):
    """Prime a run, remove the _SUCCESS marker, and observe."""
    prime(ctx)
    (ctx.out_dir / "_SUCCESS").unlink()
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
    """Observe with the destination directory made read-only."""
    ctx.out_dir.chmod(0o555)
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
    return [("manifest", "true", None)]


HANDLERS = {
    "clean_first_run": h_none,
    "rerun_nothing_new": h_rerun,
    "empty_source": h_empty,
    "new_rows_since_last_run": h_new_rows,
    "mode_incremental": h_incremental,
    "mode_chunked_keyset": h_keyset,
    "mode_time_window": h_time_window,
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


def cell_setup(cell: dict, workdir: Path) -> tuple[Path, Path, dict]:
    """Create the cell's directory and return its paths and the sanitized name."""
    cell_dir = workdir / re.sub(r"[^A-Za-z0-9_.-]", "_", cell["id"])
    if cell_dir.exists():
        shutil.rmtree(cell_dir)
    out_dir = cell_dir / "out"
    out_dir.mkdir(parents=True)
    return cell_dir, out_dir, {}


def run_cell(cell: dict, ledger: dict, binary: str, workdir: Path) -> dict:
    """Run one cell: set up scratch source data, run rivet, verify with DuckDB, drop scratch data."""
    engine, target, sit, command = cell["engine"], cell["target"], cell["situation"], cell["command"]
    rec = {"id": cell["id"], "expected": cell["expected"], "steps": [], "status": NOT_RUN}
    url = os.environ.get(f"RIVET_SCENARIO_URL_{engine.upper()}")
    if not url:
        rec["reason"] = f"env RIVET_SCENARIO_URL_{engine.upper()} unset"
        return rec
    dest = os.environ.get(f"RIVET_SCENARIO_DEST_{target.upper()}") if target not in LOCAL_TARGETS | NO_DEST_TARGETS else None
    if target not in LOCAL_TARGETS | NO_DEST_TARGETS and not dest:
        rec["reason"] = f"env RIVET_SCENARIO_DEST_{target.upper()} unset"
        return rec
    if command not in ARGV or sit not in HANDLERS or engine != "postgres":
        rec["reason"] = "driver not implemented for this command, situation or engine"
        return rec
    cell_dir, out_dir, _ = cell_setup(cell, workdir)
    table = "missing_" + scratch_table(cell["id"]) if sit == "missing_table" else scratch_table(cell["id"])
    opts = SITUATION_OPTS.get(sit, MODE_OPTS.get(sit, {}))
    cfg = cell_dir / "rivet.yaml"
    cfg.write_text(rivet_config(engine, table, out_dir, target, dest, opts))
    env = dict(os.environ)
    env[URL_ENV] = url
    if sit == "bad_or_missing_secret":
        env.pop(URL_ENV)
    con = None
    ctx = None
    try:
        con = open_source(engine, url)
        if sit != "bad_or_missing_secret":
            source_sql(engine, con, setup_statements(sit, table, engine))
        ctx = Ctx(cell, binary, env, cell_dir, con, table, rec, cfg, out_dir, opts)
        specs = HANDLERS[sit](ctx)
        observed = step(rec, binary, ctx.fmt(ARGV[command]), ctx.env)
        rec["status"] = OBSERVED
        verdicts = []
        if specs is None and command in WRITE_CMDS:
            specs = [("manifest", "true", PROJ)]
        if observed["exit"] == 0 and command in WRITE_CMDS and target in LOCAL_TARGETS and specs:
            verdicts = [verify(ctx, scope, where, proj) for scope, where, proj in specs]
            rec["verify"] = verdicts
        if ctx.oracle:
            rec["oracle"] = verify(ctx, "dir", "true", PROJ)
        data_bad = any(not v["ok"] for v in verdicts)
        if not is_undef(ledger, cell["expected"]):
            exp = ledger["outcomes"][cell["expected"]]
            exit_ok = exp.get("exit") == observed["exit"] and exp.get("code") in (None, observed["rivet_code"])
            rec["status"] = PASS if exit_ok and not data_bad else FAIL
        elif data_bad:
            rec["status"] = FAIL
        if data_bad:
            rec["reason"] = "destination differs from the source (DuckDB verify)"
    except PrimeFailed as e:
        rec["status"] = FAIL
        rec["reason"] = str(e)
    finally:
        if ctx is not None:
            out_dir.chmod(0o755)
        if con is not None:
            try:
                source_sql(engine, con, [f"DROP TABLE IF EXISTS {table}"])
            finally:
                con.close()
    return rec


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
    ap.add_argument("-j", "--jobs", type=int, default=1)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--check-only", action="store_true")
    args = ap.parse_args(argv)
    ledger = load_ledger(args.ledger)
    errs = check_ledger(ledger)
    for e in errs:
        print("LEDGER", e)
    if args.check_only:
        return 1 if errs else 0
    cells = expand(ledger, args.engine, args.situation, args.target, args.command)
    print(json.dumps(summarize(ledger, cells), indent=2))
    if args.dry_run:
        return 1 if errs else 0
    if not args.binary:
        print("error: --binary or RIVET_SCENARIO_BINARY is required", file=sys.stderr)
        return 2
    done = load_results(args.results)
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
