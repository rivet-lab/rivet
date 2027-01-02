"""Upgrade continuity per load-mode family x engine x warehouse, graded by the independent oracle.

One row per arm of `load_mode_of` (crates/rivet-load/src/load_settings.rs), read from the code: the previous release's
`init` writes the config, the previous release runs and loads it, the source changes, this build
runs and loads the same config, and `rig_oracle.grade_load` compares the source with the warehouse
table in the one DuckDB session. A delta family loaded as an overwrite after the upgrade leaves the
warehouse holding the last delta only, which the oracle reports by row.

    RIVET_PREV_RELEASE_BIN=<old rivet> python -m dev.release_oracle.upgrade_matrix [engine,…] [target,…]
    python -m dev.release_oracle.upgrade_matrix --self-test
"""

from __future__ import annotations

import abc
import functools
import os
import re
import shutil
import sys
from pathlib import Path
from typing import Callable, ClassVar

from ..pytools.engines import Engine
from ..pytools.per_engine import PerEngine, SomeEngines
from .core import ROOT, Ledger, Proc, SkipCause, rivet_bin, run, run_lanes, server_of
from .engines import SOURCES
from .engines import sql as _sql

SCEN = "upgrade_continuity"
ENGINES = SOURCES
#: The primary key every seeded table declares, as the engine's catalog spells it.
KEY = {e: Engine.of(e).stored(Engine.of(e).row_key) for e in ENGINES}
CH_URL, CH_USER, CH_PASSWORD = "http://127.0.0.1:8123", "rivet", "rivet"
#: An arm's guard, by the identifier it calls, as the commented line `init` scaffolds for the
#: operator to switch it on (`None`: init emits no such line, so the row is a named SKIP).
OPT_IN = {
    ("Chunked", "keyset_incremental"): "keyset_incremental: true",
    ("Chunked", "continued_key"): "keyset_incremental: true",
    ("Full", "continued_key"): None,
}
#: Families this matrix does not build, with the reason the ledger prints.
NOT_HERE = {
    "Cdc": "CDC streams cross the upgrade in upgrade_cdc_load.cdc_load_cells (BigQuery only; "
           "no ClickHouse CDC upgrade cell exists)",
    "TimeWindow": "a time_window load holds the run's clock window and the oracle grades whole tables",
}


#: The shapes an older release's `init` refuses an arm it predates or its engine lacks in: a named SKIP, any other refusal a FAIL.
INIT_REFUSES = (
    r"unexpected argument '--(?:clickhouse|bigquery)-[\w-]+' found",
    r"RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED|source type '\w+' supports",
    r"Unsupported source URL scheme",
)


#: The first release that delivered a SQL Server DATETIME2(7) / DATETIMEOFFSET(7) at nanoseconds (#1361), and the first that delivers microseconds again.
UNIT_SINCE = (0, 34, 0)
UNIT_UNTIL = (0, 36, 0)
#: The last release whose init picks the partition column by the name of its catalog type.
PARTITION_BY_TYPE_NAME_UNTIL = (0, 34, 0)
#: The `columns:` that keep a recorded unit, by the shape of the cell's source table.
UNIT_REMEDY = {
    "us": {"batch": {"updated_at": "timestamp"}, "stream": {"created_at": "timestamp_tz"}},
    "ns": {"batch": {"updated_at": "timestamp_ns"}, "stream": {"created_at": "timestamp_tz_ns"}},
}
UNIT_REFUSAL = re.compile(
    r"export '([^']+)': an earlier run recorded(?:(?!an earlier run recorded).)*?declare under the export's `columns:` "
    r"(`[^`]+`(?:, `[^`]+`)*)", re.S)


def unit_remedy(returncode: int, stderr: str) -> dict[str, dict[str, str]]:
    """The `columns:` entries a RIVET_LOAD_COLUMN_UNIT_CHANGED refusal prints, by export; empty for any other result."""
    if returncode != 5 or "[RIVET_LOAD_COLUMN_UNIT_CHANGED]" not in stderr:
        return {}
    return {name: dict(re.findall(r"`([^`:]+): (\w+)`", entries)) for name, entries in UNIT_REFUSAL.findall(stderr)}


class Target(SomeEngines):
    """A warehouse the matrix loads: its database, what `init` is told of it and how it holds a recorded type."""

    password: ClassVar[str] = ""
    partitions_by_type: ClassVar[bool] = False

    @abc.abstractmethod
    def make(self, proj: str, db: str, location: str) -> str:
        """Create `db`; why the warehouse is not there, or ""."""

    @abc.abstractmethod
    def init_args(self, proj: str, db: str) -> list[str]:
        """The flags of `init`."""

    @abc.abstractmethod
    def drop(self, proj: str, db: str) -> None:
        """Drop `db`."""


class ClickHouseTarget(Target):
    """The stand's ClickHouse; a Full load creates the table anew."""

    engine = "clickhouse"
    password = CH_PASSWORD

    def make(self, proj: str, db: str, location: str) -> str:
        """One statement."""
        return "ClickHouse on :8123 is down" if _ch(f"CREATE DATABASE IF NOT EXISTS {db}") is None else ""

    def init_args(self, proj: str, db: str) -> list[str]:
        """Its URL, database and user."""
        return ["--clickhouse-url", CH_URL, "--clickhouse-database", db, "--clickhouse-user", CH_USER]

    def drop(self, proj: str, db: str) -> None:
        """One statement."""
        _ch(f"DROP DATABASE IF EXISTS {db}")


class BigQueryTarget(Target):
    """A dataset of the cell's own."""

    engine = "bigquery"
    partitions_by_type = True

    def make(self, proj: str, db: str, location: str) -> str:
        """Through the client."""
        from . import gcp

        gcp.bq_ensure_dataset(proj, db, location)
        return ""

    def init_args(self, proj: str, db: str) -> list[str]:
        """Its project and dataset."""
        return ["--bigquery-project", proj, "--bigquery-dataset", db]

    def drop(self, proj: str, db: str) -> None:
        """Through the client."""
        from . import gcp

        if not os.environ.get("RIVET_UPG_KEEP"):
            gcp.bq_delete_dataset(proj, db)


TARGETS = Target.keys()


def unit_of(version: tuple[int, ...] | None) -> str:
    """The unit the release `version`, or this build (None), delivers those columns at."""
    return "ns" if version and UNIT_SINCE <= version < UNIT_UNTIL else "us"


def unit_asked(engine: str, shape: str, wrote: tuple[int, ...], reads: tuple[int, ...] | None = None) -> dict[str, str] | None:
    """The `columns:` the release `reads`, or this build, must ask for over an incremental or CDC load's state the release `wrote` wrote; None when it delivers the recorded unit."""
    if not Source.of(engine).changed_unit or unit_of(wrote) == unit_of(reads):
        return None
    return UNIT_REMEDY[unit_of(wrote)][shape]


def declare_columns(cfg_path: Path, remedy: dict[str, dict[str, str]]) -> bool:
    """Add each export's printed `columns:` to that export of the config, as the operator does; False when the config has no such export."""
    import yaml

    cfg = yaml.safe_load(cfg_path.read_text())
    exports = {x.get("name"): x for x in cfg["exports"]}
    if not remedy or not set(remedy) <= set(exports):
        return False
    for name, columns in remedy.items():
        exports[name]["columns"] = {**(exports[name].get("columns") or {}), **columns}
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False))
    return True


def settle_unit(step: Callable[[], Proc], cfg_path: Path, expected: dict[str, str] | None) -> tuple[Proc, dict[str, str]]:
    """`step`, run again after each RIVET_LOAD_COLUMN_UNIT_CHANGED refusal whose every export prints exactly `expected`, declared as the operator does; (last result, columns declared)."""
    import yaml

    p, declared = step(), {}
    for _ in range(len(yaml.safe_load(cfg_path.read_text())["exports"]) + 1 if expected else 0):
        refused = unit_remedy(p.returncode, p.stderr)
        if not refused or any(cols != expected for cols in refused.values()) or not declare_columns(cfg_path, refused):
            break
        declared |= expected
        p = step()
    return p, declared


def partition_refusal_owed(engine: str, target: str, version: tuple[int, ...]) -> bool:
    """Whether the release `version` refuses the BigQuery partition its own init wrote on a bare SQL Server DATETIME2: it lands the column as INT64 nanoseconds, where an older one lands a DATETIME and partitions it."""
    return Source.of(engine).changed_unit and Target.of(target).partitions_by_type and UNIT_SINCE <= version <= PARTITION_BY_TYPE_NAME_UNTIL


def drop_partition(cfg_path: Path) -> bool:
    """Take `load.partition` out of every export of the config, as the operator does; False when none has one."""
    import yaml

    cfg = yaml.safe_load(cfg_path.read_text())
    dropped = [x["load"].pop("partition") for x in cfg["exports"] if "partition" in (x.get("load") or {})]
    for export in cfg["exports"]:
        if export.get("load") == {}:
            del export["load"]
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False))
    return bool(dropped)


def settle_partition(step: Callable[[], Proc], cfg_path: Path) -> tuple[Proc, bool]:
    """`step`, run again without the partition after RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED; (last result, whether it was dropped)."""
    p = step()
    if p.ok or "[RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED]" not in p.stderr or not drop_partition(cfg_path):
        return p, False
    return step(), True


def load_mode_arms(src: str) -> list[tuple[str, str, str]]:
    """(export mode, guard identifier or "", load mode) for every arm of `load_mode_of` in `src`."""
    m = re.search(r"pub fn load_mode_of\b.*?\bmatch export\.mode \{(.*?)\n    \}\n\}", src, re.S)
    if not m:
        raise ValueError("load_mode_of's match was not found in crates/rivet-load/src/load_settings.rs")
    body = re.sub(r"//[^\n]*", "", m.group(1))
    arms = []
    for pats, guard, load in re.findall(
            r"((?:(?:crate::config::)?ExportMode::\w+\s*\|?\s*)+)(?:if\s+(.+?))?=>\s*\{?\s*LoadMode::(\w+)", body, re.S):
        call = re.search(r"(\w+)\s*\(", guard)
        ident = call.group(1) if call else (re.findall(r"\w+", guard) or [""])[-1]
        for mode in re.findall(r"ExportMode::(\w+)", pats):
            arms.append((mode, ident, load))
    if not arms:
        raise ValueError("load_mode_of has no parsable arm")
    return arms


def rows() -> list[tuple[str, str, str]]:
    """The families of the tree under test, from its own `load_mode_of`."""
    return load_mode_arms((ROOT / "crates/rivet-load/src/load_settings.rs").read_text())


def _warehouse() -> tuple[str, str, str]:
    """(BigQuery project, GCS bucket, location): the BQ_ORACLE_* env a gate or RIVET_WAREHOUSE_LIVE fills, empty project and bucket otherwise."""
    from ..pytools import registry

    return os.environ.get("BQ_ORACLE_PROJECT", ""), os.environ.get("BQ_ORACLE_BUCKET", ""), registry.load()["bigquery"]["location"]


def _ch(sql: str) -> str | None:
    """One statement against the stand's ClickHouse; None on error."""
    from .perf import _ch as ch

    return ch(sql)


class Source(PerEngine):
    """The source table of a cell: how it is filled, changed and dropped."""

    changed_unit: ClassVar[bool] = False  # releases from UNIT_SINCE to UNIT_UNTIL delivered its times at nanoseconds

    def seed(self, url: str, table: str) -> bool:
        """Ids 1..ROWS with a cursor column."""
        from .upgrade import ROWS, _seed as seed_sql

        return seed_sql(self.engine, url, table, ROWS, with_cursor=True)

    def change(self, url: str, table: str, append_only: bool) -> bool:
        """300 new ids and (unless the family reads past its last key only) 50 changed values, each with a newer cursor."""
        from .upgrade import ROWS, _mutate

        if not append_only:
            return _mutate(self.engine, url, table)
        tmp = f"{table}_add"
        cols = "id, v, updated_at"
        from .upgrade import _seed as seed_sql

        ok = seed_sql(self.engine, url, tmp, ROWS + 300, with_cursor=True)
        ok = ok and _sql(self.engine, url, f"INSERT INTO {table} ({cols}) SELECT {cols} FROM {tmp} WHERE id > {ROWS}").ok
        self.drop(url, tmp)
        return ok

    def drop(self, url: str, table: str) -> None:
        """Drop the table."""
        _sql(self.engine, url, f"DROP TABLE IF EXISTS {table};")


class PostgresSource(Source):
    """The common SQL source."""

    engine = "postgres"


class MysqlSource(Source):
    """The common SQL source."""

    engine = "mysql"


class MssqlSource(Source):
    """Its DATETIME2 was recorded at microseconds."""

    engine = "mssql"
    changed_unit = True


class OracleSource(Source):
    """The common SQL source."""

    engine = "oracle"

    def drop(self, url: str, table: str) -> None:
        """Past the recycle bin."""
        _sql(self.engine, url, f"DROP TABLE {Engine.of(self.engine).stored(table)} PURGE")


class MongoSource(Source):
    """A collection."""

    engine = "mongo"

    def seed(self, url: str, table: str) -> bool:
        """The same ids as documents."""
        from .upgrade import ROWS

        return _sql(self.engine, url, (
            f"db.{table}.drop(); db.{table}.insertMany(Array.from({{length: {ROWS}}}, (_, i) => "
            f"({{_id: i + 1, v: i + 1, updated_at: new Date(Date.UTC(2026, 0, 1) + (i + 1) * 1000)}})))")).ok

    def change(self, url: str, table: str, append_only: bool) -> bool:
        """The same changes as documents."""
        from .upgrade import ROWS

        js = (f"db.{table}.insertMany(Array.from({{length: 300}}, (_, i) => ({{_id: {ROWS} + i + 1, v: {ROWS} + i + 1, "
              f"updated_at: new Date(Date.UTC(2026, 5, 1) + i * 1000)}})));")
        if not append_only:
            js += (f" db.{table}.updateMany({{_id: {{$lte: 50}}}}, [{{$set: {{v: {{$multiply: ['$v', -1]}}, "
                   "updated_at: new Date(Date.UTC(2026, 6, 1))}}]);")
        return _sql(self.engine, url, js).ok

    def drop(self, url: str, table: str) -> None:
        """Drop the collection."""
        _sql(self.engine, url, f"db.{table}.drop()")


def _seed(engine: str, url: str, table: str) -> bool:
    """The family's source table: ids 1..ROWS with a cursor column."""
    return Source.of(engine).seed(url, table)


def _change(engine: str, url: str, table: str, append_only: bool) -> bool:
    """300 new ids and (unless the family reads past its last key only) 50 changed values, each with a newer cursor."""
    return Source.of(engine).change(url, table, append_only)


def _drop(engine: str, url: str, table: str) -> None:
    """Drop the source table."""
    Source.of(engine).drop(url, table)


def opt_in(cfg_text: str, line: str) -> str | None:
    """`cfg_text` with init's commented `# <line>` switched on, or None when init did not scaffold it."""
    pat = re.compile(rf"^(\s*)#\s*{re.escape(line)}", re.M)
    return pat.sub(rf"\g<1>{line}", cfg_text, count=1) if pat.search(cfg_text) else None


def verdict_status(verdict: object) -> tuple[str, str]:
    """('skip'|'fail'|'pass', detail) from a grade_load verdict; any other shape is an oracle error."""
    if not isinstance(verdict, dict):
        raise TypeError(f"oracle verdict is not an object: {verdict!r}")
    if "skip" in verdict:
        if not isinstance(verdict["skip"], str):
            raise TypeError(f"oracle verdict `skip` is not a string: {verdict!r}")
        return "skip", verdict["skip"]
    fails = verdict.get("failures")
    if not isinstance(fails, list) or not all(isinstance(f, str) for f in fails):
        raise TypeError(f"oracle verdict has no `failures` list of strings: {verdict!r}")
    if fails:
        return "fail", " | ".join(fails)
    partial = verdict.get("partial")
    return "pass", f"{verdict.get('facts')}" + (f"; PARTIAL: {partial}" if partial else "")


def cell(led: Ledger, prev: Path, root: Path, engine: str, url: str, family: tuple[str, str, str],
         target: str, scen: str = SCEN, label: str = "upgrade", own_refusal_skips: bool = False) -> None:
    """One row: the previous release's init, run and load; a change; this build's run and load; graded.

    With `own_refusal_skips`, an old release that refuses the config its own init wrote is a named SKIP."""
    import yaml

    from . import gcp
    from .rig_oracle import grade_load, release_version
    from ..pytools.registry import bq_tmp

    mode, guard, load_mode = family
    name = f"{label}[{engine}/{mode}{'+' + guard if guard else ''}->{load_mode}/{target}]"
    store = f"load-{target}"
    if mode in NOT_HERE:
        return led.skipped(engine, "-", scen, store, f"{name}: {NOT_HERE[mode]}", "not here", cause=SkipCause.DESIGN)
    if guard and (mode, guard) not in OPT_IN:
        return led.failed(engine, "-", scen, store, f"{name}: load_mode_of has an arm this matrix cannot "
                          "build — add its shape to upgrade_matrix.OPT_IN", "unmapped arm")
    line = OPT_IN.get((mode, guard)) if guard else ""
    if line is None:
        return led.skipped(engine, "-", scen, store, f"{name}: `rivet init` scaffolds no line for this "
                           "arm's guard, so no generated config reaches it", "no init line", cause=SkipCause.DESIGN)
    proj, bucket, location = _warehouse()
    if not (proj and bucket):
        return led.skipped(engine, "-", scen, store, f"{name}: no BQ_ORACLE_PROJECT / BQ_ORACLE_BUCKET (the cell stages on GCS)", "no gcs", cause=SkipCause.ENV)
    tag = f"{engine[:2]}{mode[:2].lower()}{'k' if guard else ''}{target[:2]}_{os.getpid()}"
    from .upgrade import _case

    table = _case(engine, f"upgm_{tag}")
    d = root / f"matrix_{tag}"
    d.mkdir(parents=True)
    env = {"RIVET_UPG_URL": url, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": "",
           "CLICKHOUSE_PASSWORD": CH_PASSWORD}
    db, warehouse = bq_tmp(f"upgm_{tag}"), Target.of(target)
    try:
        if not _seed(engine, url, table):
            return led.failed(engine, "-", scen, store, f"{name}: seed failed", "seed")
        down = warehouse.make(proj, db, location)
        if down:
            return led.skipped(engine, "-", scen, store, f"{name}: {down}", f"no {target}", cause=SkipCause.ENV)
        init = run([str(prev), "init", "--source-env", "RIVET_UPG_URL", "--table", table, "--mode",
                    mode.lower(), "--gcs-bucket", bucket, *warehouse.init_args(proj, db),
                    "-o", "c.yaml"], env=env, cwd=d)
        if not init.ok and not any(re.search(p, init.why) for p in INIT_REFUSES):
            return led.failed(engine, "-", scen, store, f"{name}: the previous release's init failed in a shape "
                              f"no arm declares: {init.why}", "init failed")
        if not init.ok:
            return led.skipped(engine, "-", scen, store, f"{name}: the previous release's init refuses it: "
                               f"{init.why}", "init refused", cause=SkipCause.DESIGN)
        cfg_path = d / "c.yaml"
        if line:
            text = opt_in(cfg_path.read_text(), line)
            if text is None:
                return led.skipped(engine, "-", scen, store, f"{name}: the previous release's init scaffolds "
                                   f"no `# {line}` here", "no init line", cause=SkipCause.DESIGN)
            cfg_path.write_text(text)
        declared: dict[str, str] = {}
        owed = unit_asked(engine, "batch", release_version(str(prev))) if load_mode != "Full" else None
        for binary, step in ((prev, "run"), (prev, "load"), (None, "change"), (rivet_bin(), "run"),
                             (rivet_bin(), "load")):
            if binary is None:
                if not _change(engine, url, table, append_only=bool(guard)):
                    return led.failed(engine, "-", scen, store, f"{name}: the source change failed", "change")
                continue
            expected = owed if binary != prev and step == "run" else None
            unpartitions = binary == prev and step == "load" and partition_refusal_owed(engine, target, release_version(str(prev)))
            invoke = functools.partial(run, [str(binary), step, "-c", "c.yaml"], env=env, cwd=d, timeout=None)
            if unpartitions:
                (p, dropped), got = settle_partition(invoke, cfg_path), {}
            else:
                (p, got), dropped = settle_unit(invoke, cfg_path, expected), False
            declared |= got
            if not p.ok and binary == prev and own_refusal_skips and "Error: config file" in p.stderr:
                return led.skipped(engine, "-", scen, store, f"{name}: the old release refuses the config its own init "
                                   f"wrote: {p.why}", "own config refused", cause=SkipCause.DESIGN)
            if not p.ok:
                who = "previous" if binary == prev else "this"
                return led.failed(engine, "-", scen, store, f"{name}: {step} by {who} failed: "
                                  f"{p.why}", step)
            if unpartitions and not dropped:
                return led.failed(engine, "-", scen, store, f"{name}: the previous release loaded the partition its init wrote on "
                                  "DATETIME2: the refusal this cell walks past is gone", "partition")
            if expected and not got:
                return led.failed(engine, "-", scen, store, f"{name}: run of this build met the recorded {engine} columns without "
                                  "RIVET_LOAD_COLUMN_UNIT_CHANGED: the unit refusal this cell grades is gone", "unit")
        cfg = yaml.safe_load(cfg_path.read_text())
        export = cfg["exports"][0]
        spec = {"engine": engine, "url": url, "database": url.rsplit("/", 1)[-1].split("?")[0],
                "table": export.get("table"), "query": export.get("query"), "mode": "batch", "key": [KEY[engine]], "overrides": declared,
                "cursor_expr": None, "state": str(d / ".rivet_state.db"), "load": cfg["load"],
                "password": warehouse.password, "export": export["name"],
                "verb": "load", "delta": load_mode == "Incremental", "snapshot": False, "capture_instance": None,
                "released_by": [str(prev)]}
        try:
            status, detail = verdict_status(grade_load(spec))
        except Exception as e:  # noqa: BLE001 — an oracle error is a FAIL, never a pass
            return led.failed(engine, "-", scen, store, f"{name}: oracle error: {type(e).__name__}: {str(e)[:300]}",
                              "oracle error")
        if status == "skip":
            return led.skipped(engine, "-", scen, store, f"{name}: {detail}", status, cause=SkipCause.ENV)
        if declared:
            detail = f"after RIVET_LOAD_COLUMN_UNIT_CHANGED and its `columns:` {declared}: {detail}"
        {"fail": led.failed, "pass": led.passed}[status](engine, "-", scen, store, f"{name}: {detail}", status)
    finally:
        _drop(engine, url, table)
        warehouse.drop(proj, db)
        gcp.gcs_delete_prefix(bucket, f"exports/{table}/")
        shutil.rmtree(d, ignore_errors=True)


def matrix_lane_cells(prev: Path, root: Path, engines: tuple[str, ...] = ENGINES,
                      targets: tuple[str, ...] = TARGETS, families: list[tuple[str, str, str]] | None = None,
                      scen: str = SCEN, label: str = "upgrade",
                      own_refusal_skips: bool = False) -> list[tuple[object, object]]:
    """Every family of `load_mode_of` x every engine with a gate URL x every warehouse, as `(lane, fn)`: the lane is the source server."""
    cells: list[tuple[object, object]] = []
    for family in rows() if families is None else families:
        for engine in engines:
            uvar = f"RIVET_ORACLE_{engine.upper()}_URL"
            url = os.environ.get(uvar, "")
            for target in targets:
                if not url:
                    cells.append((None, lambda led, e=engine, f=family, t=target, v=uvar: led.skipped(
                        e, "-", scen, f"load-{t}", f"{label}[{e}/{f[0]}]: no {v}", "no url", cause=SkipCause.ENV)))
                    continue
                cells.append((server_of(url), lambda led, e=engine, u=url, f=family, t=target: cell(
                    led, prev, root, e, u, f, t, scen, label, own_refusal_skips)))
    return cells


def matrix_cells(led: Ledger, prev: Path, root: Path, engines: tuple[str, ...] = ENGINES,
                 targets: tuple[str, ...] = TARGETS) -> None:
    """The matrix alone: one lane per source server."""
    run_lanes(led, matrix_lane_cells(prev, root, engines, targets))


def _self_test() -> None:
    """The arm parser reads main's and the Mongo-resume branch's shapes; the opt-in and verdict readers are strict; no env names no warehouse."""
    import tempfile
    from unittest import mock

    import yaml

    with mock.patch.dict(os.environ, {"BQ_ORACLE_PROJECT": "", "BQ_ORACLE_BUCKET": ""}):
        assert _warehouse()[:2] == ("", ""), "the registry alone must never name the warehouse an upgrade cell writes to"
    with mock.patch.dict(os.environ, {"BQ_ORACLE_PROJECT": "p", "BQ_ORACLE_BUCKET": "b"}):
        assert _warehouse()[:2] == ("p", "b")
    main = """pub fn load_mode_of(export: &crate::config::ExportConfig) -> LoadMode {
    match export.mode {
        crate::config::ExportMode::Cdc => LoadMode::Cdc,
        crate::config::ExportMode::Full => LoadMode::Full, // whole result set
        // only the keys past the last run's: a delta, never the whole table
        crate::config::ExportMode::Chunked if export.keyset_incremental => LoadMode::Incremental,
        crate::config::ExportMode::Chunked => LoadMode::Full, // parallel full snapshot
    }
}"""
    assert load_mode_arms(main) == [("Cdc", "", "Cdc"), ("Full", "", "Full"),
                                    ("Chunked", "keyset_incremental", "Incremental"), ("Chunked", "", "Full")]
    branch = """pub fn load_mode_of(
    config: &crate::config::Config,
    export: &crate::config::ExportConfig,
) -> LoadMode {
    use crate::config::ExportMode;
    match export.mode {
        ExportMode::Incremental => LoadMode::Incremental,
        ExportMode::Full | ExportMode::Chunked
            if crate::plan::build::continued_key(config, export).is_some() =>
        {
            LoadMode::Incremental
        }
        ExportMode::TimeWindow => LoadMode::Full, // the current window, whole
    }
}"""
    assert load_mode_arms(branch) == [("Incremental", "", "Incremental"), ("Full", "continued_key", "Incremental"),
                                      ("Chunked", "continued_key", "Incremental"), ("TimeWindow", "", "Full")]
    tree = rows()
    assert {m for m, _, _ in tree} >= {"Full", "Incremental", "Chunked", "TimeWindow", "Cdc"}, tree
    assert all((m, g) in OPT_IN for m, g, _ in tree if g), f"an arm of this tree has no shape: {tree}"
    assert opt_in("x:\n    # keyset_incremental: true  # why\n", "keyset_incremental: true") == \
        "x:\n    keyset_incremental: true  # why\n"
    assert opt_in("x: 1\n", "keyset_incremental: true") is None
    one = ("Error: [RIVET_LOAD_COLUMN_UNIT_CHANGED] export '{}': an earlier run recorded ... To keep microseconds, declare under the "
           "export's `columns:` {} (the 100 ns digit is dropped, as in the recorded runs); a sealed plan is made again "
           "after the declaration. `time_ns` / `timestamp_ns` declares nanoseconds instead.")
    refusal = one.format("x", "`updated_at: timestamp`")
    assert unit_remedy(5, refusal) == {"x": UNIT_REMEDY["us"]["batch"]}
    assert unit_remedy(5, one.format("x", "`a.t: time`, `updated_at: timestamp`")) == {"x": {"a.t": "time", "updated_at": "timestamp"}}
    held = ("Error: [RIVET_LOAD_COLUMN_UNIT_CHANGED] export 'x': an earlier run recorded `updated_at` for the warehouse at nanoseconds ... declare under "
            "the export's `columns:` `updated_at: timestamp_ns`; a sealed plan is made again after the declaration. `timestamp` / `timestamp_tz` declares")
    assert unit_remedy(5, held) == {"x": UNIT_REMEDY["ns"]["batch"]}
    many = f"Error: [RIVET_LOAD_COLUMN_UNIT_CHANGED] 2 export(s) failed (also: {one.format('s_0', '`created_at: timestamp_tz`')[7:]}): {one.format('s_2', '`created_at: timestamp_tz`')[7:]}"
    assert unit_remedy(5, many) == {"s_0": UNIT_REMEDY["us"]["stream"], "s_2": UNIT_REMEDY["us"]["stream"]}, unit_remedy(5, many)
    warned = "[WARN rivet::types::policy] export 'x_cdc__snapshot_dbo.x': column 'created_at': fidelity=lossy\n" + one.format("x_cdc", "`created_at: timestamp_tz`")
    assert unit_remedy(5, warned) == {"x_cdc": UNIT_REMEDY["us"]["stream"]}, unit_remedy(5, warned)
    assert unit_remedy(1, refusal) == {} and unit_remedy(5, refusal.replace("UNIT_CHANGED", "OTHER")) == {}
    with tempfile.TemporaryDirectory() as tmp:
        c = Path(tmp) / "c.yaml"
        c.write_text("exports:\n- name: e\n  columns:\n    d: decimal(18,4)\n- name: f\n")
        assert declare_columns(c, {"e": UNIT_REMEDY["us"]["batch"]}) and not declare_columns(c, {"nope": UNIT_REMEDY["us"]["batch"]})
        assert yaml.safe_load(c.read_text())["exports"][0]["columns"] == {"d": "decimal(18,4)", **UNIT_REMEDY["us"]["batch"]}
        assert [x.get("columns") for x in yaml.safe_load(c.read_text())["exports"][1:]] == [None]
        c.write_text("exports:\n- name: s_0\n- name: s_2\n")
        st = UNIT_REMEDY["us"]["stream"]
        seen: list[bool] = []

        def refuses() -> Proc:
            cols = [x.get("columns") for x in yaml.safe_load(c.read_text())["exports"]]
            todo = [n for n, have in zip(("s_0", "s_2"), cols) if have != st]
            seen.append(bool(todo))
            return Proc([], 5, "", one.format(todo[0], "`created_at: timestamp_tz`")) if todo else Proc([], 0, "", "")

        p, got = settle_unit(refuses, c, st)
        assert p.ok and got == st and seen == [True, True, False], (p.returncode, got, seen)
        assert [x["columns"] for x in yaml.safe_load(c.read_text())["exports"]] == [st, st]
        c.write_text("exports:\n- name: s_0\n- name: s_2\n")
        p, got = settle_unit(refuses, c, UNIT_REMEDY["us"]["batch"])
        assert p.returncode == 5 and got == {}, "a refusal that prints another remedy than the cell's must stay a failure"
        p, got = settle_unit(refuses, c, None)
        assert p.returncode == 5 and got == {}, "a cell that expects no refusal must see it as one"
        assert settle_unit(lambda: Proc([], 0, "", ""), c, st)[1] == {}, "a step that was not refused declares nothing"
    for wrote, reads, unit in (((0, 33, 0), None, None), ((0, 33, 0), (0, 34, 0), "us"), ((0, 34, 0), (0, 35, 0), None),
                               ((0, 34, 0), None, "ns"), ((0, 35, 9), None, "ns"), ((0, 35, 0), (0, 36, 0), "ns"), ((0, 36, 0), None, None)):
        want = UNIT_REMEDY[unit] if unit else {}
        assert all(unit_asked("mssql", s, wrote, reads) == want.get(s) for s in ("batch", "stream")), (wrote, reads)
        assert unit_asked("postgres", "batch", wrote, reads) is None
    assert [(e, t) for e in ENGINES for t in TARGETS if partition_refusal_owed(e, t, (0, 34, 0))] == [("mssql", "bigquery")]
    assert not partition_refusal_owed("mssql", "bigquery", (0, 34, 1)), "a later release writes a partition its own load takes"
    assert not any(partition_refusal_owed("mssql", "bigquery", (0, v, 0)) for v in range(27, 34)), "a release before the nanosecond unit partitions its own DATETIME column"
    with tempfile.TemporaryDirectory() as tmp:
        c = Path(tmp) / "c.yaml"
        by_day = {"column": "updated_at", "granularity": "day"}

        def loads() -> Proc:
            held = any("partition" in (x.get("load") or {}) for x in yaml.safe_load(c.read_text())["exports"])
            return Proc([], 2, "", "Error: [RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED] export 'e'") if held else Proc([], 0, "", "")

        c.write_text(yaml.safe_dump({"exports": [{"name": "e", "load": {"partition": by_day, "cluster_by": ["id"]}},
                                                 {"name": "f", "load": {"partition": by_day}}]}))
        p, dropped = settle_partition(loads, c)
        assert p.ok and dropped, (p, dropped)
        assert yaml.safe_load(c.read_text())["exports"] == [{"name": "e", "load": {"cluster_by": ["id"]}}, {"name": "f"}]
        assert settle_partition(loads, c)[1] is False, "a load that was not refused drops nothing"
        c.write_text(yaml.safe_dump({"exports": [{"name": "e", "load": {"partition": by_day}}]}))
        p, dropped = settle_partition(lambda: Proc([], 2, "", "Error: [OTHER]"), c)
        assert not p.ok and not dropped and "partition" in c.read_text(), "another refusal keeps the partition and stays a failure"
    assert verdict_status({"failures": [], "facts": {"n": 1}})[0] == "pass"
    assert verdict_status({"failures": ["COUNT: 1 vs 2"]}) == ("fail", "COUNT: 1 vs 2")
    assert verdict_status({"skip": "no table"}) == ("skip", "no table")
    for bad in ({"failure": []}, {"failures": "x"}, {"failures": [{"x": 1}]}, {"skip": 1}, []):
        try:
            verdict_status(bad)
        except TypeError:
            continue
        raise AssertionError(f"an unknown verdict shape read as a verdict: {bad!r}")
    print("self-test ok: upgrade matrix families are read from load_mode_of; verdict shapes are strict")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        _self_test()
        raise SystemExit(0)
    import tempfile

    from .regression import _require_prev_binary

    _led = Ledger()
    _prev = _require_prev_binary(_led, "all", "-", SCEN, "warehouse", "upgrade matrix")
    if _prev is not None:
        _eng = tuple((sys.argv[1:2] or [",".join(ENGINES)])[0].split(","))
        _tgt = tuple((sys.argv[2:3] or [",".join(TARGETS)])[0].split(","))
        matrix_cells(_led, _prev, Path(tempfile.mkdtemp(prefix="rivet-oracle-upgm-")), _eng, _tgt)
    raise SystemExit(_led.report())
