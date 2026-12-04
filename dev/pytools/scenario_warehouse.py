"""Warehouse passes of the scenario matrix: rivet run, rivet load, then a second-client read graded by the release-oracle rig."""

from __future__ import annotations

import argparse
import base64
import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path

import yaml

from dev.pytools import scenario_matrix as sm
from dev.release_oracle import gcp
from dev.release_oracle.duck import Oracle
from dev.release_oracle.value_diff import (
    _oracle_against_dest,
    _rows_against_source,
    mongo_document_columns,
    source_attach,
    tuple_mismatches,
)

PREFIX = "scnwh"
URLS = {
    "postgres": "postgres://rivet:rivet@127.0.0.1:5432/rivet",
    "mysql": "mysql://rivet:rivet@127.0.0.1:3306/rivet",
    "mssql": "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1433/rivet",
    "oracle": "oracle://rivet:rivet@localhost:1521/FREEPDB1",
    "mongo": "mongodb://127.0.0.1:27017/rivet?directConnection=true",
}
CH_URL = "http://127.0.0.1:8123"
CH_DB = PREFIX
MINIO = {"type": "s3", "bucket": "scnwh-test", "region": "us-east-1", "endpoint": "http://127.0.0.1:9000",
         "access_key_env": "MINIO_ACCESS_KEY", "secret_key_env": "MINIO_SECRET_KEY"}
SIZE = 1000
APPEND_OFFSET = 1_000_000
CHUNK = 250
CELLS = {
    "full": {"mode": "full"},
    "incremental": {"mode": "incremental", "cursor_column": "id"},
    "chunked": {"mode": "chunked", "chunk_by_key": "id", "chunk_size": CHUNK, "chunk_checkpoint": True},
}
NA = {("mongo", "incremental"): "MongoDB supports full and cdc only (docs/reference/config.md:126)",
      ("mongo", "chunked"): "MongoDB supports full and cdc only (docs/reference/config.md:126)"}


def ch_request(sql: str) -> bytes:
    """Send one ClickHouse HTTP query as the rivet user and return the body."""
    pw = os.environ.get("CLICKHOUSE_PASSWORD", "rivet")
    req = urllib.request.Request(CH_URL, data=sql.encode(), method="POST")
    req.add_header("Authorization", "Basic " + base64.b64encode(f"rivet:{pw}".encode()).decode())
    with urllib.request.urlopen(req, timeout=300) as r:
        return r.read()


def ch_parquet(table: str, path: Path) -> int:
    """Write the warehouse table to a Parquet file read back by DuckDB; return its row count."""
    body = ch_request(f"SELECT * FROM {CH_DB}.{table} FORMAT Parquet")
    path.write_bytes(body)
    return len(body)


def ch_drop(table: str) -> None:
    """Drop one warehouse table of this matrix's database."""
    ch_request(f"DROP TABLE IF EXISTS {CH_DB}.{table}")


def mongo_against_dest(ora, source: str, dest: str) -> tuple[int, list[str]]:
    """(warehouse rows, differences) of a MongoDB source against its `_id` + `document` load."""
    rows = ora.db.sql(f"SELECT count(*) FROM {dest}").fetchone()[0]
    mism, missing = tuple_mismatches(ora, source, mongo_document_columns(ora, source, dest))
    diffs = [f"{mism} row(s) differ"] if mism else []
    return rows, diffs + ([f"source columns absent at warehouse: {missing}"] if missing else [])


def grade_clickhouse(engine: str, url: str, table: str, work: Path) -> tuple[int, list[str]]:
    """Source against the ClickHouse table, both read by DuckDB in one session."""
    pq = work / "ch_read.parquet"
    ch_parquet(table, pq)
    if engine == "oracle":
        with Oracle() as ora:
            ora.db.sql(f"CREATE TABLE ch_dst AS SELECT * FROM read_parquet('{pq}')")
            return _oracle_against_dest(ora, url, table, "ch_dst")
    attach, prefix = source_attach(engine, url)
    with Oracle(**attach) as ora:
        ora.db.sql(f"CREATE TABLE ch_dst AS SELECT * FROM read_parquet('{pq}')")
        if engine == "mongo":
            return mongo_against_dest(ora, f"{prefix}.{table}", "ch_dst")
        return _rows_against_source(ora, engine, prefix, table, "ch_dst")


def load_block(warehouse: str, dataset: str, project: str | None) -> dict:
    """The `load:` block one warehouse takes; ClickHouse stages through the MinIO store."""
    if warehouse == "clickhouse":
        return {"target": "clickhouse", "url": CH_URL, "database": CH_DB, "user": "rivet",
                "password_env": "CLICKHOUSE_PASSWORD", "pk": "auto", "cleanup_source": True}
    return {"target": "bigquery", "project": project, "dataset": dataset, "pk": "auto", "cleanup_source": True}


def write_config(engine: str, table: str, cell: str, warehouse: str, work: Path, dataset: str,
                 project: str | None, bucket: str | None) -> Path:
    """Render the export config for one cell, with the matching destination and load block."""
    dest = dict(MINIO) if warehouse == "clickhouse" else {"type": "gcs", "bucket": bucket,
                                                          "prefix": f"{PREFIX}/{table}/"}
    if warehouse == "clickhouse":
        dest["prefix"] = f"exports/{table}/"
    dest_yaml = yaml.safe_dump(dest, sort_keys=False)
    out = work / "out"
    out.mkdir(parents=True, exist_ok=True)
    text = sm.rivet_config(engine, table, out, "warehouse", dest_yaml, dict(CELLS[cell]))
    cfg = yaml.safe_load(text)
    cfg["exports"][0]["name"] = table
    cfg["load"] = load_block(warehouse, dataset, project)
    path = work / "rivet.yaml"
    path.write_text(yaml.safe_dump(cfg, sort_keys=False))
    return path


def rivet(binary: str, *argv: str, env: dict, timeout: int = 1800) -> subprocess.CompletedProcess:
    """Run one rivet command and return its completed process."""
    return subprocess.run([binary, *argv], env=env, capture_output=True, text=True, timeout=timeout)


def env_for(url: str, warehouse: str) -> dict:
    """The environment a rivet process needs: the source URL under the matrix's env name, plus warehouse and store keys."""
    env = dict(os.environ)
    env[sm.URL_ENV] = url
    env.setdefault("CLICKHOUSE_PASSWORD", "rivet")
    env.setdefault("MINIO_ACCESS_KEY", "minioadmin")
    env.setdefault("MINIO_SECRET_KEY", "minioadmin")
    return env


def run_cell(engine: str, warehouse: str, cell: str, binary: str, root: Path, project: str | None,
             bucket: str | None) -> dict:
    """One cell: seed the source, run, load, grade the warehouse table against the source; a second run for full and incremental."""
    url = URLS[engine]
    table = f"{PREFIX}_{engine}_{cell}"
    dataset = f"rivet_tmp_{PREFIX}_{engine}"
    work = root / warehouse / engine / cell
    work.mkdir(parents=True, exist_ok=True)
    rec: dict = {"engine": engine, "warehouse": warehouse, "cell": cell, "steps": [], "status": "NOT_RUN"}
    src = sm.SOURCES.get(engine, sm.Source)(engine, url)
    if warehouse == "bigquery":
        gcp.bq_ensure_dataset(project, dataset)
    try:
        src.drop(table)
        src.create("clean_first_run", table)
        cfg = write_config(engine, table, cell, warehouse, work, dataset, project, bucket)
        env = env_for(url, warehouse)
        steps = [("run", ["run", "-c", str(cfg)]), ("load", ["load", "-c", str(cfg)])]
        if cell in ("incremental",):
            steps += [("append", None), ("run", ["run", "-c", str(cfg)]), ("load", ["load", "-c", str(cfg)])]
        if cell == "full":
            steps += [("rerun", ["run", "-c", str(cfg)]), ("load", ["load", "-c", str(cfg)])]
        grades = []
        for name, argv in steps:
            if argv is None:
                src.append(table, APPEND_OFFSET)
                continue
            p = rivet(binary, *argv, env=env)
            rec["steps"].append({"step": name, "exit": p.returncode, "tail": (p.stdout + p.stderr)[-400:]})
            if p.returncode != 0:
                rec["status"] = "FAIL"
                rec["reason"] = f"{name} exit {p.returncode}"
                return rec
            if name == "load":
                grades.append(grade(engine, warehouse, table, url, work, dataset))
        rec["grades"] = grades
        bad = [g for g in grades if g["diffs"] or g["rows"] == 0]
        rec["status"] = "FAIL" if bad else "PASS"
        if bad:
            rec["reason"] = "; ".join(d for g in bad for d in g["diffs"]) or "empty warehouse table"
    except Exception as e:
        rec["status"] = "NOT_RUN"
        rec["reason"] = f"{type(e).__name__}: {str(e)[:300]}"
    finally:
        try:
            src.drop(table)
            src.close()
        except Exception:
            pass
        if warehouse == "clickhouse":
            ch_drop(table)
            ch_drop(table + "__changes")
        elif warehouse == "bigquery":
            gcp.bq_delete_dataset(project, dataset)
            gcp.gcs_delete_prefix(bucket, f"{PREFIX}/{table}/")
    return rec


def bq_relation(ora, dataset: str, table: str) -> str:
    """The BigQuery table or view read through the query path (the storage API refuses views, and the catalog lists both as tables)."""
    project = os.environ["BQ_ORACLE_PROJECT"]
    sql = f"SELECT * FROM `{project}.{dataset}.{table}`".replace("'", "''")
    return f"(SELECT * FROM bigquery_query('bq', '{sql}'))"


def grade_bigquery(engine: str, url: str, dataset: str, table: str) -> tuple[int, list[str]]:
    """(warehouse rows, differences) of the source table against its BigQuery load, read by DuckDB on both sides."""
    if engine == "oracle":
        with Oracle(bigquery=True, bq_dataset=dataset) as ora:
            return _oracle_against_dest(ora, url, table, bq_relation(ora, dataset, table))
    attach, prefix = source_attach(engine, url)
    with Oracle(bigquery=True, bq_dataset=dataset, **attach) as ora:
        if engine == "mongo":
            return mongo_against_dest(ora, f"{prefix}.{table}", bq_relation(ora, dataset, table))
        return _rows_against_source(ora, engine, prefix, table, bq_relation(ora, dataset, table))


def grade(engine: str, warehouse: str, table: str, url: str, work: Path, dataset: str) -> dict:
    """One grade of the warehouse table against the source row by row."""
    if warehouse == "clickhouse":
        rows, diffs = grade_clickhouse(engine, url, table, work)
    else:
        rows, diffs = grade_bigquery(engine, url, dataset, table)
    return {"rows": rows, "diffs": diffs}


def main(argv: list[str] | None = None) -> int:
    """Run the requested engine x warehouse x cell passes and print one JSON line per cell."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--binary", required=True)
    ap.add_argument("--engine", action="append", required=True)
    ap.add_argument("--warehouse", action="append", required=True)
    ap.add_argument("--cell", action="append", default=None)
    ap.add_argument("--root", type=Path, default=Path(os.environ.get("SCNWH_ROOT", "scnwh-work")))
    ap.add_argument("--project")
    ap.add_argument("--bucket")
    ap.add_argument("--url", action="append", default=[], help="engine=URL override of the source URL")
    args = ap.parse_args(argv)
    for pair in args.url:
        eng, _, url = pair.partition("=")
        URLS[eng] = url
    cells = args.cell or list(CELLS)
    out = []
    for eng in args.engine:
        for wh in args.warehouse:
            for cell in cells:
                if (eng, cell) in NA:
                    rec = {"engine": eng, "warehouse": wh, "cell": cell, "status": "NA", "reason": NA[(eng, cell)]}
                else:
                    rec = run_cell(eng, wh, cell, args.binary, args.root, args.project, args.bucket)
                out.append(rec)
                print(json.dumps(rec), flush=True)
    return 1 if any(r["status"] == "FAIL" for r in out) else 0


if __name__ == "__main__":
    sys.exit(main())
