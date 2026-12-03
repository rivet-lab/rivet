"""Expand docs/scenario-behaviour-matrix.yaml into cells, check the ledger, and run the cells this runner drives."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
LEDGER = ROOT / "docs" / "scenario-behaviour-matrix.yaml"
ERRORS = ROOT / "docs" / "reference" / "errors.md"
NA, UNDEF = "NA", "UNDEFINED"
PASS, FAIL, NOT_RUN, OBSERVED = "PASS", "FAIL", "NOT_RUN", "OBSERVED"
LOCAL_TARGETS = {"local", "stdout"}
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
}
SOURCE_SQL = {
    "clean_first_run": "CREATE TABLE {t} AS SELECT * FROM users",
    "rerun_nothing_new": "CREATE TABLE {t} AS SELECT * FROM users",
    "empty_source": "CREATE TABLE {t} AS SELECT * FROM users WHERE false",
}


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
    """Return (outcome name, NA or UNDEFINED, or None) and the NA reason for one cell."""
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
    return "scn_" + re.sub(r"[^a-z0-9]", "_", cell_id.lower())[:50]


def rivet_config(engine: str, table: str, out_dir: Path, target: str, dest: str | None) -> str:
    """Render the rivet config for one cell; the source URL is read from an env var."""
    if dest is None:
        dest = f"{{type: local, path: {out_dir}}}" if target == "local" else "{type: stdout}"
    return (f"source:\n  type: {engine}\n  url_env: RIVET_SCENARIO_CELL_URL\n"
            f"exports:\n  - name: scn_export\n    table: {table}\n    mode: full\n"
            f"    format: parquet\n    destination: {dest}\n")


def source_sql(engine: str, con, statements: list[str]) -> None:
    """Run statements against the source through DuckDB's engine extension, the second client."""
    fn = "postgres_execute" if engine == "postgres" else "mysql_execute"
    for s in statements:
        con.execute(f"CALL {fn}('src', '{s}')")


def source_count(con, table: str) -> int:
    """Return the row count of a source table read by DuckDB."""
    return con.execute(f"SELECT count(*) FROM src.{table}").fetchone()[0]


def open_source(engine: str, url: str):
    """Attach the source to DuckDB as the second client."""
    import duckdb
    con = duckdb.connect()
    kind = "postgres" if engine == "postgres" else "mysql"
    con.execute(f"INSTALL {kind}; LOAD {kind};")
    con.execute(f"ATTACH '{url}' AS src (TYPE {kind})")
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


def run_cell(cell: dict, ledger: dict, binary: str, workdir: Path) -> dict:
    """Run one cell: set up scratch source data, run rivet, verify with DuckDB, drop scratch data."""
    engine, target, sit = cell["engine"], cell["target"], cell["situation"]
    rec = {"id": cell["id"], "expected": cell["expected"], "steps": [], "status": NOT_RUN}
    url = os.environ.get(f"RIVET_SCENARIO_URL_{engine.upper()}")
    if not url:
        rec["reason"] = f"env RIVET_SCENARIO_URL_{engine.upper()} unset"
        return rec
    dest = os.environ.get(f"RIVET_SCENARIO_DEST_{target.upper()}") if target not in LOCAL_TARGETS else None
    if target not in LOCAL_TARGETS and not dest:
        rec["reason"] = f"env RIVET_SCENARIO_DEST_{target.upper()} unset"
        return rec
    implemented = set(SOURCE_SQL) | {"missing_table", "bad_or_missing_secret"}
    if cell["command"] not in ARGV or sit not in implemented:
        rec["reason"] = "driver not implemented for this command or situation"
        return rec
    cell_dir = workdir / re.sub(r"[^A-Za-z0-9_.-]", "_", cell["id"])
    shutil.rmtree(cell_dir, ignore_errors=True)
    out_dir = cell_dir / "out"
    out_dir.mkdir(parents=True)
    table = "missing_" + scratch_table(cell["id"]) if sit == "missing_table" else scratch_table(cell["id"])
    cfg = cell_dir / "rivet.yaml"
    cfg.write_text(rivet_config(engine, table, out_dir, target, dest))
    env = dict(os.environ)
    env["RIVET_SCENARIO_CELL_URL"] = url
    if sit == "bad_or_missing_secret":
        env.pop("RIVET_SCENARIO_CELL_URL")
    con = None
    try:
        if sit in SOURCE_SQL:
            con = open_source(engine, url)
            source_sql(engine, con, [SOURCE_SQL[sit].format(t=table)])
        if sit == "rerun_nothing_new":
            step(rec, binary, [a.format(cfg=cfg) for a in ARGV["run"]], env)
        argv = [a.format(cfg=cfg) for a in ARGV[cell["command"]]]
        observed = step(rec, binary, argv, env)
        rec["status"] = OBSERVED
        if not is_undef(ledger, cell["expected"]):
            exp = ledger["outcomes"][cell["expected"]]
            ok = exp.get("exit") == observed["exit"] and exp.get("code") in (None, observed["rivet_code"])
            if ok and cell["command"] == "run" and observed["exit"] == 0 and target in LOCAL_TARGETS and con \
                    and sit in ("clean_first_run", "empty_source"):
                delivered = duck_read_count(out_dir)
                expected_rows = source_count(con, table)
                rec["verify"] = {"delivered_rows": delivered, "source_rows": expected_rows}
                ok = delivered == expected_rows
            rec["status"] = PASS if ok else FAIL
    finally:
        if con is not None:
            try:
                source_sql(engine, con, [f"DROP TABLE IF EXISTS {table}"])
            finally:
                con.close()
    return rec


def duck_read_count(out_dir: Path) -> int:
    """Count delivered parquet rows with DuckDB, a second client, not rivet's counters."""
    import duckdb
    files = sorted(out_dir.rglob("*.parquet"))
    if not files:
        return 0
    return duckdb.connect().execute("SELECT count(*) FROM read_parquet(?)", [[str(f) for f in files]]).fetchone()[0]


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
    todo = [c for c in cells if c["expected"] != NA and done.get(c["id"], {}).get("status") not in (PASS, FAIL)]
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
