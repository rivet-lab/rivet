"""Rows the type ledger cannot name, graded by the load matrix at BigQuery: a text column declared `json`, a json override a PostgreSQL type refuses, a keyset key before year 1 and a stored cursor of another column or destination."""

from __future__ import annotations

import json
from pathlib import Path

from . import gcp
from . import property_no_silent_null as nsn
from . import type_edges as te
from . import type_matrix as tm
from .property_no_silent_null import Result
from .type_matrix import Chunk, Column

TABLE = "pm_tmd"
KEY_TABLE = "pm_tmk"
BC_TABLE = "pm_tmb"
KEYSET_PAGE = 3
PROBE = ".rivet_doctor_probe"
WIRE_CODE = "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH"
OUT_OF_RANGE = "refuse:RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE@load"
COMMANDS = (("check",), ("check", "--strict"), ("doctor",), ("plan",), ("run",))
DRIFTS = (("destination", "RIVET_STATE_CURSOR_DESTINATION_MISMATCH"), ("column", "RIVET_STATE_CURSOR_OWNER_MISMATCH"))
JSON_TEXTS = ["'{\"a\": [1, 2.5, null], \"b\": {\"c\": \"x\"}}'", "'[1, 2, 3]'", "'\"a string\"'", "'12.5'", "'true'", "'{}'", "'[]'"]
JSON_NATIVE = {"postgres": "TEXT", "mysql": "TEXT", "mssql": "NVARCHAR(MAX)", "oracle": "VARCHAR2(400)"}
NEVER_JSON = {"INET": "'10.0.0.1'", "CIDR": "'10.0.0.0/8'", "POINT": "'(1,2)'", "INT4RANGE": "'[1,5)'", "TSVECTOR": "'a b'"}


def _bc(lit: str, form: str, **by_target: str) -> dict:
    """An edge before year 1: its extract form and its load refusal at BigQuery."""
    return {"v": lit, "x": f"form:{form}", "bigquery": OUT_OF_RANGE, **by_target}


KEYSET_ROWS = {
    "postgres": {"native_type": "DATE", "delivery": "Date32", "bigquery": {"type": "DATE"}, "sample": ["'2024-03-15'"],
                 "edges": ["'0001-01-01'", "'1970-01-02'", "'2000-02-29'"]},
    "oracle": {"native_type": "DATE", "delivery": "Timestamp(µs)", "bigquery": {"type": "DATETIME"}, "sample": ["DATE '2024-03-15'"],
               "edges": ["DATE '1970-01-02'", "DATE '2000-02-29'"]},
}
BC_ROWS = {
    "postgres": {"native_type": "DATE", "delivery": "Date32", "bigquery": {"type": "DATE"}, "sample": ["'0003-01-01 BC'"],
                 "edges": [_bc("'0003-01-01 BC'", "0003-01-01 (BC)"), _bc("'0002-06-01 BC'", "0002-06-01 (BC)"), _bc("'0001-12-31 BC'", "0001-12-31 (BC)")]},
    "oracle": {"native_type": "DATE", "delivery": "Timestamp(µs)", "bigquery": {"type": "DATETIME"}, "sample": ["TO_DATE('-0003-01-01','SYYYY-MM-DD')"],
               "edges": [_bc("TO_DATE('-0003-01-01','SYYYY-MM-DD')", "0003-01-01 (BC) 00:00:00"), _bc("TO_DATE('-0002-06-01','SYYYY-MM-DD')", "0002-06-01 (BC) 00:00:00"),
                         _bc("TO_DATE('-0001-12-31','SYYYY-MM-DD')", "0001-12-31 (BC) 00:00:00")]},
}
ACCEPTED_TYPES = {
    ("postgres", "JSON[]"): ("ARRAY<STRUCT<item JSON>>", "2026-12-03: the offline guard derives the ledger leg from the delivery without the parquet element annotation, BigQuery builds JSON elements; closes when the ledger leg types JSON elements"),
    ("postgres", "JSONB[]"): ("ARRAY<STRUCT<item JSON>>", "2026-12-03: the offline guard derives the ledger leg from the delivery without the parquet element annotation, BigQuery builds JSON elements; closes when the ledger leg types JSON elements"),
}


def accepted_type(engine: str, col: Column) -> str:
    """The BigQuery column type a graded column must hold: the ledger's, or the dated exception that names what BigQuery builds."""
    return ACCEPTED_TYPES.get((engine, col.native), (col.bq_type, ""))[0]


def rows(engine: str) -> list[tuple[str, dict]]:
    """The declared rows of one engine, each with the shape that declares it, in ledger grammar."""
    out = []
    if engine in JSON_NATIVE:
        out.append(("json", {"native_type": JSON_NATIVE[engine], "delivery": "Utf8", "bigquery": {"type": "JSON"}, "sample": JSON_TEXTS[:1], "edges": JSON_TEXTS[1:]}))
    if engine == "postgres":
        out += [("json", {"native_type": n, "sample": [lit], "refuses": f"refuse:{WIRE_CODE}@extract"}) for n, lit in NEVER_JSON.items()]
    if engine in KEYSET_ROWS:
        out += [("keyset", KEYSET_ROWS[engine]), ("keyset", BC_ROWS[engine])]
    return out


def chunks(engine: str) -> list[Chunk]:
    """The declared rows of one engine as seed tables: every json override in one, each keyset key alone, so a keyset export reads exactly its own rows."""
    cols = [(kind, c) for k, (kind, r) in enumerate(rows(engine)) if (c := tm.column_of(engine, f"d{k:03d}", r, kind))]
    keys = [c for kind, c in cols if kind == "keyset"]
    out = [Chunk(TABLE, tuple(c for kind, c in cols if kind != "keyset"))]
    out += [Chunk(table, (c,)) for table, c in zip((KEY_TABLE, BC_TABLE), keys)]
    return [c for c in out if c.cols]


def export_keys(col: Column, fold, table: str) -> dict:
    """The export keys that declare a column: its `json` override, or a keyset over the table's own key paged small enough to cross the key's whole range."""
    if col.declared == "json":
        return {"columns": {fold(col.name): "json"}}
    if col.declared == "keyset":
        return {"table": table, "mode": "chunked", "chunk_by_key": fold(col.name), "chunk_size": KEYSET_PAGE}
    return {}


def key_statements(engine: str, table: str, col: Column) -> list[str]:
    """What makes a seeded column a keyset key the planner accepts: no NULL row, NOT NULL, a unique index."""
    not_null = f"ALTER TABLE {table} MODIFY ({col.name} NOT NULL)" if engine == "oracle" else f"ALTER TABLE {table} ALTER COLUMN {col.name} SET NOT NULL"
    return [f"DELETE FROM {table} WHERE {col.name} IS NULL", not_null, f"CREATE UNIQUE INDEX {table}_k ON {table} ({col.name})"]


def held_at(dest: dict) -> dict[str, bytes]:
    """The objects a local or GCS destination holds, each with its bytes where local; the doctor's probe is not one."""
    if dest["type"] == "local":
        found = {str(p.relative_to(dest["path"])): p.read_bytes() for p in Path(dest["path"]).rglob("*") if p.is_file()}
    else:
        found = {name: b"" for name in gcp.gcs_list(dest["bucket"], dest["prefix"])}
    return {name: body for name, body in found.items() if not name.endswith(PROBE)}


def stored_cursor(m, t, chunk: Chunk, col: Column) -> tuple[list[Result], list[dict]]:
    """A run's stored cursor, then a config for another destination and one for another column: every command refuses both by code with exit 5, the config that wrote it passes, and the destination the refused config names is left as it was."""
    fold = str.upper if m.engine == "oracle" else str
    name = f"stored_{m.run}"
    d = m.cwd("s")
    base = {"mode": "incremental", "cursor_column": fold("id")}
    local = {"type": "local", "path": str(d / "out")}
    env = {"RIVET_NSN_URL": m.url, **t.env()}
    results, seen = [], []

    def cfg(tag: str, dest: dict, keys: dict, load: dict | None) -> list[str]:
        (d / f"{tag}.yaml").write_text(m.config(chunk, col, (1, 2, 3), name, dest, load, keys))
        return ["-c", str(d / f"{tag}.yaml")]

    first = nsn.rivet(["run", *cfg("a", local, base, None)], env, d)
    if first.returncode != 0:
        return [Result(f"{m.engine}/stored-cursor->{t.name}", nsn.REFUSED, nsn.NOT_GRADED, f"the first run that stores the cursor stopped: exit {first.returncode}")], []
    same = nsn.rivet(["check", *cfg("a", local, base, None)], env, d)
    table = f"{'dbo.' if m.engine == 'mssql' else ''}{chunk.table}"
    other = {"cursor_column": fold("id2"), "query": f"SELECT id, id AS {fold('id2')}, {fold(col.name)} FROM {table} WHERE id IN (1, 2, 3)"}
    stage = m.staged(t, f"{m.run}/{name}")
    drifted = {"destination": (stage, {}, cfg("b", stage, base, t.load_block())), "column": (local, held_at(local), cfg("c", local, {**base, **other}, None))}
    for drift, code in DRIFTS:
        dest, before, argv = drifted[drift]
        where = dest.get("path") or f"gs://{dest['bucket']}/{dest['prefix']}"
        said = {" ".join(c): nsn.rivet([*c, *argv], env, d) for c in COMMANDS}
        bad = [f"{c}: exit {p.returncode}, code {(nsn.CODE.search(p.stderr + p.stdout) or [None, ''])[1] or 'none'}" for c, p in said.items()
               if p.returncode != 5 or code not in p.stderr + p.stdout]
        after = held_at(dest)
        held = sorted(name for name in before.keys() | after.keys() if before.get(name) != after.get(name))
        klass = (nsn.SPLIT if any(p.returncode == 0 for p in said.values()) else nsn.WRONG) if bad else (nsn.WRONG if held or same.returncode != 0 else "")
        detail = "; ".join(bad) or (f"the refused export changed {held} at {where}" if held else f"the config that wrote the cursor exits {same.returncode}" if same.returncode else f"every command refuses with {code}, exit 5, {where} unchanged")
        results.append(Result(f"{m.engine}/stored-cursor[{drift}]->{t.name}", nsn.REFUSED, klass, detail))
        seen.append({"engine": m.engine, "native": "stored cursor", "lit": drift, "id": 0, "target": t.name, "expected": f"refuse:{code}@exit 5 on {len(COMMANDS)} commands",
                     "observed": detail, "klass": klass, "ledger_type": "", "column_type": "", "read_back": "", "status": "FAIL" if klass else "PASS"})
    return results, seen


def write_verdicts(path: Path, seen: list[dict]) -> None:
    """The verdict table of one engine, written before its warehouse objects are dropped."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(seen, indent=1, ensure_ascii=False))
