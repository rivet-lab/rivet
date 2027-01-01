"""No silent NULL on the change stream: every snapshot, insert, update, delete and DDL leg delivers each non-NULL source value or refuses with a code."""

from __future__ import annotations

import concurrent.futures as cf
import contextlib
import itertools
import json
import os
import re
import shutil
import tempfile
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from unittest import mock

import yaml

from ..pytools import stand_lock
from ..pytools.engines import Engine
from ..pytools.per_engine import PerEngine
from . import cdc, core
from . import property_no_silent_null as nsn
from dev.pytools import registry

from .core import Ledger, SkipCause
from .engines import SOURCES
from . import type_edges as te
from .property_no_silent_null import CDC_DIFFERS, DELIVERED, EMPTY, IGNORED, NOT_GRADED, NULLED, REFUSED, WRONG, Col, Result

SCENARIO = "no_silent_null_cdc"
TABLE = "pm_no_silent_null_c"
TEXT_REPL = "max text repl size (B)"
STAND_DROPPED = re.compile(r"DPY-600[05]|Listener refused|Login timeout|Lost connection|Can't connect", re.I)
MONGO_LEGS = (("snapshot", ""), ("update", "update"), ("delete", "delete"), ("insert", "insert"))
MONGO_TOUCH = {"nsn_touched": 1}
GROUP = 8
WORKERS = 6
INSERT_AT, DDL_AT = 1000, 2000
DDL_KINDS = ("added", "type_changed", "removed")
WIDEN = registry.spelled("widen_column")


class Stream(PerEngine):
    """What the change-stream grid does on one engine: where it runs, how a table gets under capture and what its `cdc:` block holds.

    `dml_url` is the login that writes the tables where the capture user cannot, `ddl_stop` and `image_stop` the
    (code, remedy) the contract answers a DDL leg and a row image other than FULL with.
    """

    units_per_round = 64
    ddl_stop: tuple[str, str] | None = None
    image_stop: tuple[str, str] | None = None
    dml_url: str | None = None

    @property
    def url(self) -> str:
        """The stand database the stream reads."""
        return registry.database_url(registry.cdc_services()[self.engine])

    def add_column(self, table: str, column: str) -> str:
        """The DDL that adds an integer column."""
        return f"ALTER TABLE {nsn.Grid.of(self.engine).home}{table} ADD COLUMN {column} INT"

    def ddl(self, kind: str, table: str) -> str:
        """The DDL of one kind of `DDL_KINDS`."""
        if kind == "added":
            return self.add_column(table, "nsn_add")
        if kind == "removed":
            return f"ALTER TABLE {nsn.Grid.of(self.engine).home}{table} DROP COLUMN nsn_mid"
        return WIDEN[self.engine].replace("{c}", "nsn_mid").format(t=table)

    def capture_on(self, table: str) -> list[str]:
        """Statements that put a seeded table under capture."""
        return []

    def wait_capture(self, url: str, table: str) -> None:
        """Wait until the capture of a new table answers."""

    def wait_change(self, url: str, table: str, op: str, row_id: int) -> bool:
        """Wait until one change is in the stream; False when it never came."""
        return True

    def text_unlimited(self, url: str) -> contextlib.AbstractContextManager[None]:
        """A block in which the stream takes a text of any length."""
        return contextlib.nullcontext()

    def row_images(self, url: str) -> list[str]:
        """The row images besides the server's own that get a round."""
        return []

    def row_image(self, url: str, image: str) -> contextlib.AbstractContextManager[None]:
        """A block in which the server writes the row image `image`."""
        return contextlib.nullcontext()

    def drop(self, url: str, table: str, slots: list[str]) -> None:
        """Remove a round's table and what captured it."""
        nsn.sql(self.engine, self.dml_url or url, f"DROP TABLE IF EXISTS {table};")

    def position(self, work: Path, table: str, slot: str, server_id: int) -> dict[str, object]:
        """The `cdc:` keys that hold one unit's position."""
        return {"checkpoint": str(work / "cdc.ckpt")}

    def cdc_keys(self, work: Path, table: str, slot: str, server_id: int) -> dict[str, object]:
        """The `cdc:` keys of one unit."""
        return {"initial": "snapshot", "until_current": True, **self.position(work, table, slot, server_id)}

    def exported(self, table: str) -> str:
        """The table as the export names it."""
        return table


class PostgresStream(Stream):
    """PostgreSQL."""

    engine = "postgres"
    units_per_round = 8

    def capture_on(self, table: str) -> list[str]:
        """The whole old row."""
        return [f"ALTER TABLE {table} REPLICA IDENTITY FULL"]

    def drop(self, url: str, table: str, slots: list[str]) -> None:
        """The slots first."""
        for s in slots:
            cdc._psql(url, sql=f"SELECT pg_drop_replication_slot('{s}') FROM pg_replication_slots WHERE slot_name='{s}';")
        super().drop(url, table, slots)

    def position(self, work: Path, table: str, slot: str, server_id: int) -> dict[str, object]:
        """The slot."""
        return {"slot": slot}


class MySqlStream(Stream):
    """MySQL."""

    engine = "mysql"
    url = "mysql://root:rivet@127.0.0.1:3307/rivet"
    image_stop = ("RIVET_SOURCE_CDC_PREREQUISITE", "binlog_row_image = FULL")

    def row_images(self, url: str) -> list[str]:
        """Every documented image the server does not hold now."""
        default = nsn.sql(self.engine, url, "SELECT @@global.binlog_row_image;").out
        return [i for i in row_images() if i not in default]

    def row_image(self, url: str, image: str) -> contextlib.AbstractContextManager[None]:
        """The server's global `binlog_row_image`."""
        return row_image_global(self.engine, url, image) if image else contextlib.nullcontext()

    def position(self, work: Path, table: str, slot: str, server_id: int) -> dict[str, object]:
        """The checkpoint and the replica's own id."""
        return super().position(work, table, slot, server_id) | {"server_id": server_id}


class SqlServerStream(Stream):
    """SQL Server."""

    engine = "mssql"
    ddl_stop = ("RIVET_SOURCE_CDC_PREREQUISITE", "Re-enable the table with the full column list")

    def add_column(self, table: str, column: str) -> str:
        """T-SQL has no COLUMN here."""
        return f"ALTER TABLE dbo.{table} ADD {column} INT"

    def capture_on(self, table: str) -> list[str]:
        """The database, then the table."""
        return [cdc.MSSQL_ENABLE_DB, f"EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='{table}', @role_name=NULL, @capture_instance='dbo_{table}'"]

    def wait_capture(self, url: str, table: str) -> None:
        """Until the capture instance is queryable."""
        if not cdc.wait_until(lambda: "NULL" not in cdc._sqlcmd(
                url, q=f"SET NOCOUNT ON; SELECT ISNULL(CONVERT(varchar(64), sys.fn_cdc_get_min_lsn('dbo_{table}'), 1), 'NULL')").stdout, tries=30, delay=1.5):
            raise RuntimeError(f"mssql capture instance dbo_{table} never became queryable")

    def wait_change(self, url: str, table: str, op: str, row_id: int) -> bool:
        """The capture job copies the log on its own clock."""
        return cdc._wait_mssql_captured(url, f"dbo_{table}", op, row_id)

    def text_unlimited(self, url: str) -> contextlib.AbstractContextManager[None]:
        """`max text repl size` lifted."""
        return text_repl_unlimited(self.engine, url)

    def drop(self, url: str, table: str, slots: list[str]) -> None:
        """The capture instance and the table."""
        cdc.CdcStand.of(self.engine).drop(url, table)

    def position(self, work: Path, table: str, slot: str, server_id: int) -> dict[str, object]:
        """The capture instance and the checkpoint."""
        return {"capture_instance": f"dbo_{table}"} | super().position(work, table, slot, server_id)


class OracleStream(Stream):
    """Oracle: the capture user reads another user's tables."""

    engine = "oracle"
    url = "oracle://c%23%23rivetcdc:rivet@127.0.0.1:1521/FREEPDB1"
    dml_url = nsn.STAND["oracle"]

    def add_column(self, table: str, column: str) -> str:
        """Oracle brackets the column."""
        return f"ALTER TABLE {table} ADD ({column} NUMBER(9))"

    def capture_on(self, table: str) -> list[str]:
        """Every column logged, readable for the capture user."""
        return [f"ALTER TABLE {table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS", f"GRANT SELECT ON {table} TO c##rivetcdc"]

    def exported(self, table: str) -> str:
        """With its owner."""
        return f"RIVET.{table.upper()}"


class MongoStream(Stream):
    """MongoDB."""

    engine = "mongo"


CDC_STAND = {e: stream.url for e, stream in Stream.every().items()}

def change_ops() -> list[str]:
    """The change kinds the product writes into `__op`, read from `ChangeOp::as_str`."""
    text = (nsn.ROOT / "crates/rivet-source/src/source/cdc/mod.rs").read_text()
    ops = dict(re.findall(r"ChangeOp::(\w+) => \"(\w+)\"", text))
    variants = nsn._enum_variants("crates/rivet-source/src/source/cdc/mod.rs", "ChangeOp")
    if sorted(o.lower() for o in ops) != sorted(variants):
        raise AssertionError(f"ChangeOp variants {variants} and as_str arms {ops} differ: the leg axis cannot be read")
    return [ops[v] for v in sorted(ops)]


def ddl_kinds() -> list[str]:
    """The schema change kinds the product reports, read from the fields of `SchemaChangeEntry`; `removed` runs last."""
    text = (nsn.ROOT / "crates/rivet-pipeline/src/pipeline/report.rs").read_text()
    m = re.search(r"pub struct SchemaChangeEntry \{(.*?)\}", text, re.S)
    kinds = re.findall(r"pub (\w+):", m.group(1)) if m else []
    if set(kinds) != set(DDL_KINDS):
        raise AssertionError(f"SchemaChangeEntry fields {kinds} have no DDL in DDL_KINDS {sorted(DDL_KINDS)}")
    return sorted(kinds, key=lambda k: k == "removed")


def row_images(text: str | None = None) -> list[str]:
    """The `binlog_row_image` values the MySQL CDC doc block names."""
    text = text if text is not None else (nsn.ROOT / "crates/rivet-source-mysql/src/mysql/cdc_server.rs").read_text()
    block = text.split("`binlog_row_image` decides", 1)[-1].split("rivet's change stream", 1)[0]
    out = list(dict.fromkeys(re.findall(r"`([A-Z]{4,})`", block)))
    if "FULL" not in out or len(out) < 2:
        raise AssertionError(f"mysql/cdc_server.rs: row images {out}: the image axis cannot be read")
    return out


def legs() -> list[str]:
    """Snapshot, every change kind, then every DDL kind."""
    return ["snapshot", *change_ops(), *ddl_kinds()]


@dataclass(frozen=True)
class Unit:
    target: str
    col: Col | None
    fmt: str


def lit(col: Col, k: int) -> str:
    """The literal of value index k of a column, NULL past its edges."""
    return col.lits[k] if 0 <= k < len(col.lits) else "NULL"


DATA_LEGS = ("snapshot", "insert", "update", "delete")


def expected(leg: str, n: int) -> list[tuple[str, int, int]]:
    """(__op, id, value index) the leg must deliver for an n-row seed."""
    if leg == "snapshot":
        return [("", i, i - 1) for i in range(1, n + 1)]
    if leg == "insert":
        return [("insert", INSERT_AT + i, i - 1) for i in range(1, n + 1)]
    if leg == "update":
        return [("update", i, i) for i in range(1, n)] + [("update", INSERT_AT + i, i - 1) for i in range(1, n + 1)]
    if leg == "delete":
        return [("delete", i, i) for i in range(1, n + 1)]
    return [("insert", DDL_AT + 1 + ddl_kinds().index(leg), 0)]


def leg_run(leg: str) -> str:
    """The run that delivers a leg: the snapshot run, the stream run, or the run after that DDL."""
    return "snapshot" if leg == "snapshot" else leg if leg in DDL_KINDS else "stream"


def dml(engine: str, cols: list[Col], t: str, n: int) -> list[str]:
    """Insert n rows past the seed, rotate the seed values one row up, touch only nsn_mid of the new rows, delete the seed."""
    q = nsn.Grid.of(engine).home + t
    ins, _ = nsn.row_inserts(engine, cols, t, INSERT_AT)
    rot = [f"UPDATE {q} SET " + ", ".join(f"{c.name} = {lit(c, i)}" for c in cols) + f" WHERE id = {i}" for i in range(1, n)]
    return [*ins, *rot, f"UPDATE {q} SET nsn_mid = 1 WHERE id > {INSERT_AT}", f"DELETE FROM {q} WHERE id <= {n}"]


def ddl_insert(engine: str, cols: list[Col], t: str, kind: str) -> list[str]:
    """The DDL of one kind, then one row of value index 0."""
    ins, _ = nsn.row_inserts(engine, [Col(c.name, c.native, c.delivery, c.family, c.lits[:1]) for c in cols], t, DDL_AT + ddl_kinds().index(kind))
    return [Stream.of(engine).ddl(kind, t), ins[0]]


def sql(engine: str, url: str, stmt: str) -> core.Proc:
    """One source statement, asked again while the stand drops the connection."""
    for i in range(nsn.STAND_TRIES):
        p = nsn.sql(engine, url, stmt)
        if p.ok or not STAND_DROPPED.search(p.out):
            break
        time.sleep(1 + 2 * i)
    return p


def exec_all(engine: str, url: str, stmts: list[str], leg: str = "", t: str = "", n: int = 0) -> None:
    """Run statements on the source, then wait until the stream has the last write of `leg`; raises on the first refusal."""
    for s in stmts:
        p = sql(engine, url, s + ";")
        if not p.ok:
            raise RuntimeError(f"{engine} refused `{s[:160]}`: exit {p.returncode}: {p.out.strip()[:300]}")
    if leg:
        op, row_id, _ = expected(leg, n)[-1]
        if not Stream.of(engine).wait_change(url, t, op, row_id):
            raise RuntimeError(f"the capture job did not harvest the {leg} leg's last change ({op} id={row_id})")


class TextReplError(RuntimeError):
    """The stand's `max text repl size` could not be read or changed."""


@contextlib.contextmanager
def text_repl_unlimited(engine: str, url: str) -> Iterator[None]:
    """SQL Server: lift `max text repl size` for the whole grid under the server's exclusive stand lock, then put the stand's own value back."""
    container = cdc._container_for(url)
    if container is None:
        raise TextReplError(f"mssql `{TEXT_REPL}` could not be read: no container of this machine publishes the server")
    with stand_lock.hold(container, alone=True), _text_repl_lifted(engine, url):
        yield


@contextlib.contextmanager
def _text_repl_lifted(engine: str, url: str) -> Iterator[None]:
    """`max text repl size` at -1 for the block, then the value it had."""
    p = sql(engine, url, f"SET NOCOUNT ON; SELECT CONVERT(varchar(20), value_in_use) FROM sys.configurations WHERE name = '{TEXT_REPL}'")
    prev = next((x.strip() for x in p.out.splitlines() if re.fullmatch(r"-?\d+", x.strip())), None)
    if prev is None:
        raise TextReplError(f"mssql `{TEXT_REPL}` could not be read: {p.out.strip()[:200]}")
    try:
        if prev != "-1":
            set_text_repl(engine, url, "-1")
        yield
    except BaseException as e:
        if prev != "-1":
            try:
                set_text_repl(engine, url, prev)
            except TextReplError as r:
                e.add_note(f"restore failed, the stand may still hold `{TEXT_REPL}` = -1: {str(r)[:100]}")
        raise
    if prev != "-1":
        set_text_repl(engine, url, prev)


def set_text_repl(engine: str, url: str, value: str) -> None:
    """One `max text repl size` change, raised when the stand refuses it."""
    p = sql(engine, url, f"EXEC sys.sp_configure '{TEXT_REPL}', {value}; RECONFIGURE")
    if not p.ok:
        raise TextReplError(f"mssql refused `{TEXT_REPL}` = {value}: {p.out.strip()[:200]}")


def unit_config(engine: str, t: str, u: Unit, d: Path, slot: str, sid: int) -> str:
    """A CDC export of the whole round table, with one override when the unit has a target."""
    fold, stream = Engine.of(engine).stored, Stream.of(engine)
    exp = {"name": "nsn", "table": stream.exported(t), "mode": "cdc", "format": u.fmt,
           "cdc": stream.cdc_keys(d, t, slot, sid), "destination": {"type": "local", "path": str(d / "out")}}
    if u.target != "none":
        exp["columns"] = {fold(u.col.name): u.target}
    return yaml.safe_dump({"source": {"type": engine, "url_env": "RIVET_NSN_URL"}, "exports": [exp]}, sort_keys=False)


def zero_nulls_by_run(engine: str, c: Col, u: Unit, n: int, seen: dict) -> int:
    """How many MySQL zero or partial dates of column c the delivered rows hold as NULL, per run that delivered them."""
    counts: dict[str, int] = {}
    for leg in legs():
        for op, i, k in expected(leg, n):
            row = seen.get((op, i))
            if row is not None and nsn.is_zero_date_null(engine, lit(c, k), nsn.compare(engine, lit(c, k), c.family, u.target, row.get(c.name.lower()), u.fmt == "csv", c.native)):
                counts[leg_run(leg)] = counts.get(leg_run(leg), 0) + 1
    return counts


def judge_declared_stop(cell: str, code: str, remedy: str, p: core.Proc, stop: Result | None) -> Result:
    """A leg the engine's contract answers with a stop: the declared code with check refusing alike and the remedy named; a delivery, another code or a stop with no remedy is a CDC_VERDICT_DIFFERS."""
    if stop is None:
        return Result(cell, DELIVERED, CDC_DIFFERS, f"the contract is a stop with [{code}], the leg delivered")
    if stop.klass:
        return stop
    if stop.code != code:
        return Result(cell, REFUSED, CDC_DIFFERS, f"the contract is a stop with [{code}], the leg stopped with [{stop.code}]", stop.code)
    if remedy not in p.stderr + p.stdout:
        return Result(cell, REFUSED, CDC_DIFFERS, f"the stop with [{code}] names no remedy: `{remedy}` is missing", stop.code)
    return stop


def declared_stop(engine: str, leg: str, tag: str) -> tuple[str, str] | None:
    """The (code, remedy) the contract declares for a leg: every leg of a round under a non-default row image, and every DDL leg from `added` on, which run on one table that keeps `nsn_add` while an instance lacks it."""
    stream = Stream.of(engine)
    if tag and stream.image_stop:
        return stream.image_stop
    kinds = ddl_kinds()
    return stream.ddl_stop if leg in kinds[kinds.index("added"):] else None


@contextlib.contextmanager
def row_image_global(engine: str, url: str, image: str) -> Iterator[None]:
    """MySQL: hold the server's global `binlog_row_image` at `image` for one round under the server's exclusive stand lock, then put the stand's own value back."""
    with stand_lock.hold(cdc._container_for(url), alone=True), _row_image_set(engine, url, image):
        yield


@contextlib.contextmanager
def _row_image_set(engine: str, url: str, image: str) -> Iterator[None]:
    """`binlog_row_image` at `image` for the block, then the value it had."""
    p = sql(engine, url, "SELECT @@global.binlog_row_image;")
    prev = next((x.strip() for x in p.out.splitlines() if re.fullmatch(r"[A-Z]+", x.strip())), None)
    if prev is None:
        raise RuntimeError(f"mysql `binlog_row_image` could not be read: {p.out.strip()[:200]}")
    set_row_image(engine, url, image)
    try:
        yield
    finally:
        set_row_image(engine, url, prev)


def set_row_image(engine: str, url: str, value: str) -> None:
    """One global `binlog_row_image` change, raised when the stand refuses it."""
    p = sql(engine, url, f"SET GLOBAL binlog_row_image = {value};")
    if not p.ok:
        raise RuntimeError(f"mysql refused `binlog_row_image` = {value}: {p.out.strip()[:200]}")


def judge_stop(c: Col, u: Unit, cell: str, stop: Result | None, leg: str = "snapshot") -> Result | None:
    """The ledger's CDC verdict of column c against how a no-override leg stopped: `exact` never stops unless the row's `refuses` names that code (the snapshot export is batch's), `refuse:CODE` stops with that code, and a `cdc_delete` code stops every leg of the stream run, which carries the delete; a format refusal is the format's, not the change stream's."""
    if u.target != "none" or c.cdc is None:
        return stop
    want = te.Verdict(te.REFUSE, code=c.cdc_delete) if c.cdc_delete and leg != "snapshot" else c.cdc
    split = want.kind == te.REFUSE and stop is not None and stop.klass == nsn.SPLIT and stop.verdict == REFUSED
    if stop is not None and ((stop.klass and not split) or stop.code in nsn.TYPE_REFUSALS):
        return stop
    if want.kind == te.REFUSE:
        if stop is None:
            return Result(cell, DELIVERED, CDC_DIFFERS, f"the ledger says `cdc: refuse:{want.code}`, the leg delivered")
        if stop.code != want.code:
            return Result(cell, REFUSED, CDC_DIFFERS, f"the ledger says `cdc: refuse:{want.code}`, the leg stopped with [{stop.code}]", stop.code)
        return stop
    if stop is not None and not (c.refuses is not None and stop.code == c.refuses.code):
        return Result(cell, REFUSED, CDC_DIFFERS, f"the ledger says `cdc: exact`, the leg stopped with [{stop.code}]: {stop.detail}"[:300], stop.code)
    return stop


def foretold(c: Col, stop: Result | None, check: core.Proc, leg: str) -> Result | None:
    """A check/run split over a `cdc_delete` column on a stream leg is none when one line of the check's output names both the code and the column: a hard refusal would stop a table nobody deletes from, so check warns."""
    if stop is None or stop.klass != nsn.SPLIT or leg == "snapshot" or not c.cdc_delete or stop.code != c.cdc_delete:
        return stop
    told = any(c.cdc_delete in line and nsn.run_names_column(nsn._proc(0, line), c.name) for line in (check.stderr + "\n" + check.stdout).splitlines())
    return Result(stop.cell, REFUSED, "", f"check exit 0 warned that a delete stops the stream over `{c.name}` [{stop.code}]", stop.code) if told else stop


def agree_on_code(results: list[Result]) -> list[Result]:
    """One value, one verdict: a data leg of an override unit that delivered where its snapshot leg stopped, stopped where it delivered, or stopped with another code, is a CDC_VERDICT_DIFFERS, whatever check noted."""
    def settled(r: Result) -> bool:
        return r.klass in ("", nsn.SPLIT) and (r.verdict == DELIVERED or (r.verdict == REFUSED and bool(r.code)))

    def data_leg(r: Result) -> bool:
        return r.cell.split("/")[2].removeprefix("cdc-").split("@")[0] in DATA_LEGS

    ref = next((r for r in results if "/cdc-snapshot" in r.cell and settled(r)), None)
    if ref is None:
        return results

    def differs(r: Result) -> str:
        if r is ref or not data_leg(r) or not settled(r):
            return ""
        if (r.verdict == REFUSED) != (ref.verdict == REFUSED):
            return f"the snapshot leg {'stopped with [' + ref.code + ']' if ref.verdict == REFUSED else 'delivered'}, this leg {'stopped with [' + r.code + ']' if r.verdict == REFUSED else 'delivered'}"
        if r.verdict == REFUSED and r.code != ref.code:
            return f"the snapshot leg stopped with [{ref.code}], this leg with [{r.code}]"
        return ""

    return [Result(r.cell, r.verdict, CDC_DIFFERS, why, r.code) if (why := differs(r)) else r for r in results]


def grade_unit(engine: str, u: Unit, cols: list[Col], n: int, runs: dict[str, core.Proc], checks: dict[str, core.Proc], d: Path, tag: str, texts: dict[str, list[str | None] | None] | None = None) -> list[Result]:
    """Grade every leg of one unit from the whole output directory against the seed literals, or against the source's own text (`texts`) of a column delivered as that text; each run is held to the check made right before it."""
    graded = cols if u.target == "none" else [u.col]
    try:
        got = nsn.read_parts(d / "out", u.fmt, key="")
    except Exception as e:
        got, err = None, f"the second reader failed: {type(e).__name__}: {e}"[:300]
    else:
        err = ""
    desc, rows = (got[0], got[1]) if got else ({}, [])
    seen: dict[tuple[str, int], dict] = {}
    for r in rows:
        if r.get("id") is not None:
            seen[((r.get("__op") or ""), int(r["id"]))] = r
    out = []
    for leg in legs():
        exp = expected(leg, n)
        for c in graded:
            cell = f"{engine}/{c.native}->{u.target}/cdc-{leg}{tag}/{u.fmt}"
            p, check = runs.get(leg_run(leg)), checks.get(leg_run(leg), checks.get("snapshot"))
            stop = nsn.grade_stop(cell, p, check, c.name) if p is not None else Result(cell, REFUSED, NOT_GRADED, "the run of this leg never started")
            stop = foretold(c, stop, check, leg)
            declared = declared_stop(engine, leg, tag)
            if declared and p is not None:
                stop = judge_declared_stop(cell, *declared, p, stop)
            else:
                stop = judge_stop(c, u, cell, stop, leg)
            if stop:
                out.append(stop)
                continue
            if err:
                out.append(Result(cell, DELIVERED, NOT_GRADED, err))
                continue
            fid = nsn.fidelity_of(checks["snapshot"].stdout, c.name)
            key = c.name.lower()
            if u.fmt == "parquet" and u.target != "none" and not nsn.type_ok(u.target, desc.get(key, "?")):
                out.append(Result(cell, DELIVERED, IGNORED, f"declared {u.target}, delivered {desc.get(key)}", fidelity=fid))
                continue
            missing = [f"{op or 'snapshot'}:{i}" for op, i, _ in exp if (op, i) not in seen]
            if missing:
                out.append(Result(cell, DELIVERED, EMPTY, f"{len(missing)} of {len(exp)} change rows not delivered, e.g. {missing[:3]}"))
                continue
            as_text = nsn.cell_text_graded(engine, c, u.target)
            text = (texts or {}).get(c.name)
            if as_text and text is None:
                out.append(Result(cell, DELIVERED, NOT_GRADED, "the source's own text of the seeded values could not be read", fidelity=fid))
                continue
            nulled, wrong, wrong_vals = [], [], []
            run = leg_run(leg)
            zeros = 0
            for op, i, k in exp:
                v = nsn.server_text_verdict(text[k] if k < len(text) else None, seen[(op, i)].get(key), u.fmt == "csv") if as_text \
                    else nsn.compare(engine, lit(c, k), c.family, u.target, seen[(op, i)].get(key), u.fmt == "csv", c.native)
                if nsn.is_zero_date_null(engine, lit(c, k), v):
                    zeros += 1
                elif v == NULLED:
                    nulled.append(f"{op or 'snapshot'}:{i}:{lit(c, k)}")
                elif v == WRONG:
                    wrong.append(f"{op or 'snapshot'}:{i}:{lit(c, k)}->{seen[(op, i)].get(key)!r}")
                    wrong_vals.append((lit(c, k), seen[(op, i)].get(key)))
            if zeros:
                total = zero_nulls_by_run(engine, c, u, n, seen)[run]
                if unwarned := nsn.zero_date_unwarned(total, nsn.warned_counts(p.out).get(key, 0)):
                    nulled.append(unwarned)
            if nulled:
                out.append(Result(cell, DELIVERED, NULLED, f"{len(nulled)} non-NULL values delivered as NULL, e.g. {nulled[:3]}", fidelity=fid))
            elif wrong and not as_text and nsn.excused_by_fidelity(engine, wrong_vals, fid, c.native, u.target):
                out.append(Result(cell, nsn.DECLARED, "", f"{len(wrong)} values changed under fidelity {fid}", fidelity=fid))
            elif wrong:
                out.append(Result(cell, DELIVERED, WRONG, f"{len(wrong)} values changed under fidelity {fid or '?'}, e.g. {wrong[:3]}", fidelity=fid))
            else:
                out.append(Result(cell, DELIVERED, "", "", fidelity=fid))
    return out if u.target == "none" else agree_on_code(out)


def run_round(engine: str, r: int, cols: list[Col], units: list[Unit], image: str, work: Path) -> list[Result]:
    """Seed one round table, run every unit's snapshot, change and DDL legs, grade them and drop the round's objects."""
    stream, url = Stream.of(engine), CDC_STAND[engine]
    dml_url = stream.dml_url or url
    t = f"{TABLE}{r}"
    slots = [f"{t}_u{i}" for i in range(len(units))]
    tag = f"@{image}" if image else ""
    stream.drop(url, t, slots)
    try:
        stmts, n = nsn.seed_sql(engine, cols, t)
        for s in nsn.ledger_setup(engine):
            nsn.sql(engine, dml_url, s)
        exec_all(engine, dml_url, [stmts[0], stmts[1], stream.add_column(t, "nsn_mid"), *stmts[2:], *stream.capture_on(t)])
        stream.wait_capture(url, t)
    except RuntimeError as e:
        stream.drop(url, t, slots)
        return [Result(f"{engine}/{c.native}->{u.target}/cdc-*{tag}/{u.fmt}", REFUSED, NOT_GRADED, f"the round could not seed: {e}"[:300])
                for u in units for c in (cols if u.target == "none" else [u.col])]
    env = {"RIVET_NSN_URL": url}
    dirs, checks, runs = [], {i: {} for i in range(len(units))}, {i: {} for i in range(len(units))}
    for i, u in enumerate(units):
        d = work / f"r{r}{tag}-u{i}"
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir(parents=True)
        (d / "cfg.yaml").write_text(unit_config(engine, t, u, d, slots[i], 30000 + (r * 64 + i) % 30000))
        dirs.append(d)

    def go(i: int, leg: str) -> None:
        if leg in ("snapshot", *DDL_KINDS):
            checks[i][leg] = nsn.rivet(["check", "-c", str(dirs[i] / "cfg.yaml"), "--type-report", "--json"], env, dirs[i])
        runs[i][leg] = nsn.rivet(["run", "-c", str(dirs[i] / "cfg.yaml")], env, dirs[i])

    def each(leg: str) -> None:
        with cf.ThreadPoolExecutor(WORKERS) as ex:
            list(ex.map(lambda i: go(i, leg), range(len(units))))

    texts = {c.name: nsn.server_text_of(url, t, c.name, n) for c in cols if nsn.server_text_graded(engine, c.delivery)}
    try:
        each("snapshot")
        exec_all(engine, dml_url, dml(engine, cols, t, n), "delete", t, n)
        each("stream")
        for kind in ddl_kinds():
            exec_all(engine, dml_url, ddl_insert(engine, cols, t, kind), kind, t, n)
            each(kind)
    except RuntimeError as e:
        note = f"the round's source DML was refused: {e}"[:300]
        results = [Result(f"{engine}/*{tag}", REFUSED, NOT_GRADED, note)]
    else:
        results = []
    for i, u in enumerate(units):
        results += grade_unit(engine, u, cols, n, runs[i], checks[i], dirs[i], tag, texts)
        shutil.rmtree(dirs[i], ignore_errors=True)
    stream.drop(url, t, slots)
    return results


def stops_alone(c: Col) -> bool:
    """Whether the ledger says a run holding column c stops: the change stream refuses it (`cdc: refuse:CODE`, or `cdc_delete` on the stream run's delete) or its snapshot export is refused as batch refuses it (`refuses`)."""
    return c.refuses is not None or bool(c.cdc_delete) or (c.cdc is not None and c.cdc.kind == te.REFUSE)


def groups(cols: list[Col]) -> list[list[Col]]:
    """Column groups of one table: GROUP delivering columns together, each column whose run stops alone so its refusal cannot stop another's run."""
    whole = [c for c in cols if not stops_alone(c)]
    return [whole[g:g + GROUP] for g in range(0, len(whole), GROUP)] + [[c] for c in cols if c not in whole]


FINE_FRACTION = re.compile(r"^(DATETIME2|DATETIMEOFFSET)$|^TIMESTAMP\([789]\)")
FINE_TARGETS = ("timestamp", "timestamp_tz")


def rounds(engine: str, cols: list[Col]) -> list[tuple[list[Col], list[Unit], str]]:
    """(columns, units, row image) rounds: per column group the `none` units in every format and one override unit per family representative and target on Parquet, plus the timestamp and timestamp_tz units of every fine-fraction native type that is not a representative; MySQL adds every non-default row image; a column whose CDC verdict is a refusal is a round of its own."""
    ax = nsn.axes()
    cap = Stream.of(engine).units_per_round
    seen: set[str] = set()
    fine_seen: set[str] = set()
    out = []
    for group in groups(cols):
        units = [Unit("none", None, f) for f in ax["formats"]]
        for c in group:
            fine = FINE_FRACTION.search(c.native) is not None
            if c.family not in seen and not stops_alone(c):
                seen.add(c.family)
                fine_seen |= {c.native} if fine else set()
                units += [Unit(t, c, "parquet") for t in ax["targets"] if t != "none"]
            elif fine and c.native not in fine_seen and not stops_alone(c):
                fine_seen.add(c.native)
                units += [Unit(t, c, "parquet") for t in FINE_TARGETS if t in ax["targets"]]
        out += [(group, units[k:k + cap], "") for k in range(0, len(units), cap)]
    for image in Stream.of(engine).row_images(CDC_STAND[engine]):
        out += [(group, [Unit("none", None, "parquet")], image) for group in groups(cols)]
    return out


def shared_stop(group: list[Col], results: list[Result]) -> bool:
    """Whether a shared round was stopped by an `exact` column or by a format refusal: the stop is then every member's, and says nothing of which one caused it."""
    return len(group) > 1 and any(r.verdict == REFUSED and (r.klass == CDC_DIFFERS or r.code in nsn.TYPE_REFUSALS) for r in results)


def solo_units(units: list[Unit], c: Col) -> list[Unit]:
    """The units of a shared round that grade column c: every `none` unit and the override units c represents."""
    return [u for u in units if u.target == "none" or u.col == c]


def attributed(engine: str, r: int, group: list[Col], units: list[Unit], image: str, work: Path, results: list[Result], solo: Iterator[int]) -> list[Result]:
    """The round's results, or, when a shared stop hid whose it was, each column's own round so only the column that stops is red."""
    if not shared_stop(group, results):
        return results
    return [x for c in group for x in run_round(engine, next(solo), [c], solo_units(units, c), image, work)]


def mongo_leg_bad(op: str, rows: list[dict], n: int) -> list[tuple[str, str]]:
    """(class, detail) of one Mongo change-stream leg among all delivered rows: n changes of kind `op`, each `_id` once and carrying its own document, every `document` graded as batch grades it, an update's document carrying the write."""
    from . import type_matrix as tm

    mine = [r for r in rows if (r.get("__op") or "") == op]
    if len(mine) != n:
        return [(EMPTY, f"{len(mine)} of {n} `{op or 'snapshot'}` changes delivered")]
    bad: list[tuple[str, str]] = []
    n_of = {str(d["_id"]): d["n"] for d in (*tm.mongo_grid()[0], *tm.mongo_long()[0])}
    if len({r.get("_id") for r in mine}) != n:
        bad.append((WRONG, "an `_id` was delivered twice or not at all"))
    for r in mine if op != "delete" else []:
        try:
            doc = json.loads(r["document"]) if isinstance(r.get("document"), str) else None
        except ValueError:
            doc = None
        if not isinstance(doc, dict) or "n" not in doc:
            bad.append((NULLED, f"change {r.get('_id')} delivered a NULL, unreadable or n-less document"))
            continue
        if type(doc["n"]) is not int:
            bad.append((WRONG, f"change {r.get('_id')} delivered `n` as {doc['n']!r}, not the plain number batch delivers"))
            continue
        if n_of.get(str(r.get("_id"))) != doc["n"]:
            bad.append((WRONG, f"change {r.get('_id')} delivered the document of `n` {doc['n']}, not the grid's document for that `_id`"))
            continue
        if op == "update" and any(type(doc.get(k)) is not int or doc[k] != v for k, v in MONGO_TOUCH.items()):
            bad.append((WRONG, f"change {r.get('_id')} is an update whose document does not carry the write {MONGO_TOUCH}"))
        bad += tm.mongo_grid_verdict(r["document"], doc["n"], stream=True)
    return bad


def mongo_cdc_config(d: Path, fmt: str) -> str:
    """The Mongo change-stream export of the grid collection, its checkpoint and output beside the config."""
    exp = {"name": "nsn", "table": nsn.TABLE, "mode": "cdc", "format": fmt,
           "cdc": {"initial": "snapshot", "until_current": True, "checkpoint": str(d / "cdc.ckpt")},
           "destination": {"type": "local", "path": str(d / "out")}}
    return yaml.safe_dump({"source": {"type": "mongo", "url_env": "RIVET_NSN_URL"}, "exports": [exp]}, sort_keys=False)


def mongo_write(url: str, leg: str, docs: list[dict]) -> None:
    """The write a Mongo leg reads back: update every document, delete every document, insert `docs` (the snapshot leg adds the long ones to the seeded grid)."""
    from pymongo import MongoClient

    with MongoClient(url, serverSelectionTimeoutMS=5000) as client:
        coll = client.get_default_database()[nsn.TABLE]
        if leg == "update":
            coll.update_many({}, {"$set": MONGO_TOUCH})
        elif leg == "delete":
            coll.delete_many({})
        elif leg in ("snapshot", "insert") and docs:
            coll.insert_many(docs)


def run_mongo(work: Path, url: str) -> list[Result]:
    """The grid collection through the change stream: the snapshot, then an update, a delete and an insert of every document; each format's whole output is read once by the second reader and graded by change kind."""
    from . import type_matrix as tm

    longs = tm.mongo_long()[0]
    docs = [*tm.mongo_grid()[0], *longs]
    n = nsn.mongo_seed(url) + len(longs)
    mongo_write(url, "snapshot", longs)
    env = {"RIVET_NSN_URL": url}
    fmts = nsn.axes()["formats"]
    dirs, checks, runs = {}, {}, {}
    for fmt in fmts:
        dirs[fmt] = work / fmt
        shutil.rmtree(dirs[fmt], ignore_errors=True)
        dirs[fmt].mkdir(parents=True)
        (dirs[fmt] / f"{fmt}.yaml").write_text(mongo_cdc_config(dirs[fmt], fmt))
        checks[fmt] = nsn.rivet(["check", "-c", str(dirs[fmt] / f"{fmt}.yaml"), "--type-report", "--json"], env, dirs[fmt])
    for leg, _ in MONGO_LEGS:
        mongo_write(url, leg, docs if leg == "insert" else [])
        for fmt in fmts:
            runs[fmt, leg] = nsn.rivet(["run", "-c", str(dirs[fmt] / f"{fmt}.yaml")], env, dirs[fmt])
    out: list[Result] = []
    for fmt in fmts:
        try:
            got, err = nsn.READER(dirs[fmt] / "out", fmt, ""), ""
        except Exception as e:
            got, err = None, f"the second reader failed: {type(e).__name__}: {e}"[:300]
        rows = [] if got is None else got[1]
        for leg, op in MONGO_LEGS:
            out.append(grade_mongo_leg(f"mongo/document->none/cdc-{leg}/{fmt}", runs[fmt, leg], checks[fmt], rows, err, op, n))
        if stray := len(rows) - sum(len([r for r in rows if (r.get("__op") or "") == op]) for _, op in MONGO_LEGS):
            out.append(Result(f"mongo/document->none/cdc-stray/{fmt}", DELIVERED, WRONG, f"{stray} changes of a kind no leg wrote"))
    return out


def grade_mongo_leg(cell: str, p: core.Proc, check: core.Proc, rows: list[dict], err: str, op: str, n: int) -> Result:
    """One Mongo change-stream leg: a coded refusal, or `n` changes of kind `op` whose documents the second reader finds whole."""
    stop = nsn.grade_stop(cell, p, check, "document")
    if stop:
        return stop
    if err:
        return Result(cell, DELIVERED, NOT_GRADED, err)
    bad = mongo_leg_bad(op, rows, n)
    if bad:
        klass = EMPTY if any(k == EMPTY for k, _ in bad) else NULLED if any(k == NULLED for k, _ in bad) else WRONG
        return Result(cell, DELIVERED, klass, f"{len(bad)} faults: {[d for _, d in bad][:3]}")
    return Result(cell, DELIVERED, "")


def run_engine(engine: str, work: Path, progress=lambda s: None) -> list[Result]:
    """Every round of one engine; a Mongo stand that is down, or an mssql stand whose text setting cannot be driven, is NOT_GRADED with its reason."""
    untrusted = nsn.reader_trusted(nsn.READER)
    if untrusted:
        return [Result(f"{engine}/*/cdc-*", REFUSED, NOT_GRADED, untrusted)]
    if Engine.of(engine).documents:
        try:
            return run_mongo(work, CDC_STAND[engine])
        except Exception as e:
            return [Result("mongo/*/cdc-*", REFUSED, NOT_GRADED, f"the Mongo replica set could not be driven: {type(e).__name__}: {e}"[:300])]
        finally:
            with contextlib.suppress(Exception):
                mongo_write(CDC_STAND[engine], "delete", [])
    cols = nsn.columns(engine)
    results: list[Result] = []
    plan = rounds(engine, cols)
    solo = itertools.count(len(plan))
    try:
        with Stream.of(engine).text_unlimited(CDC_STAND[engine]):
            for r, (group, units, image) in enumerate(plan):
                with Stream.of(engine).row_image(CDC_STAND[engine], image):
                    results += attributed(engine, r, group, units, image, work, run_round(engine, r, group, units, image, work), solo)
                progress(f"{engine}: round {r + 1}/{len(plan)}, {len(results)} cells")
    except TextReplError as e:
        results.append(Result(f"{engine}/*/cdc-*", REFUSED, NOT_GRADED, " ".join([str(e)[:150], *getattr(e, "__notes__", [])])[:300]))
    return results


def verify_no_silent_null_cdc(led: Ledger) -> None:
    """Every engine's change stream: snapshot, change and DDL legs, override targets and MySQL row images."""
    work = Path(os.environ.get("RIVET_ORACLE_WORK") or tempfile.gettempdir()) / "no_silent_null_cdc"
    for engine in nsn.axes()["engines"]:
        t0 = time.time()
        results = run_engine(engine, work / engine, led.phase)
        nsn.record(led, engine, results, scenario=SCENARIO, cause=SkipCause.ENV if CDC_STAND.get(engine) else SkipCause.REDUCED,
                   target=CDC_STAND.get(engine) or engine)
        led.ok(f"{engine}: {len(results)} cdc cells in {time.time() - t0:.0f}s")


def mongo_self_test() -> bool:
    """Grade the Mongo leg grader: a faithful change passes, a lost field, a wrong op, a missing change, a repeated or foreign `_id`, a mistyped `n` and an update that did not land fail; False when bson is not installed."""
    exp = yaml.safe_load(mongo_cdc_config(Path("/x"), "csv"))["exports"][0]
    assert exp["mode"] == "cdc" and exp["cdc"]["checkpoint"] == "/x/cdc.ckpt" and exp["destination"]["path"] == "/x/out", exp
    try:
        from bson import json_util
    except ImportError:
        return False
    from . import type_matrix as tm

    docs = tm.mongo_grid()[0]
    wired = lambda d: json_util.dumps(d, json_options=json_util.RELAXED_JSON_OPTIONS)
    rows = [{"_id": str(d["_id"]), "__op": "insert", "document": wired(d)} for d in docs]
    assert mongo_leg_bad("insert", rows, len(docs)) == [], "a faithful change stream owes nothing"
    assert mongo_leg_bad("update", rows, len(docs))[0][0] == EMPTY, "the changes of another kind are no change of this one"
    assert mongo_leg_bad("insert", rows[1:], len(docs))[0][0] == EMPTY, "a missing change is EMPTY"
    assert mongo_leg_bad("insert", [rows[0], *rows[:-1]], len(docs)), "a repeated `_id` is wrong"
    first = docs[0]
    lost_name = sorted(k for k in first if k.startswith("c"))[0]
    dropped = [{**rows[0], "document": wired({k: v for k, v in first.items() if k != lost_name})}, *rows[1:]]
    assert any(k == NULLED for k, _ in mongo_leg_bad("insert", dropped, len(docs))), "a field the stream dropped is NULLED"
    assert any(k == NULLED for k, _ in mongo_leg_bad("insert", [{**rows[0], "document": None}, *rows[1:]], len(docs))), "a NULL document is NULLED"
    for odd in ({"$numberInt": "1"}, 987654, 1.0, True):
        moved = [{**rows[0], "document": wired({**first, "n": odd})}, *rows[1:]]
        assert any(k == WRONG for k, _ in mongo_leg_bad("insert", moved, len(docs))), f"an `n` of {odd!r} is no document the grid wrote"
    swapped = [{**rows[0], "document": rows[1]["document"]}, *rows[1:]]
    assert any(k == WRONG and "not the grid's document" in d for k, d in mongo_leg_bad("insert", swapped, len(docs))), "a document delivered under another document's `_id` is wrong"
    landed = [{**r, "__op": "update", "document": wired({**d, **MONGO_TOUCH})} for r, d in zip(rows, docs)]
    assert mongo_leg_bad("update", landed, len(docs)) == [], "an update that landed owes nothing"
    stale = [{**r, "__op": "update"} for r in rows]
    assert any(k == WRONG and "does not carry the write" in d for k, d in mongo_leg_bad("update", stale, len(docs))), "an update whose document is the pre-image did not land"
    gone = [{"_id": r["_id"], "__op": "delete", "document": None} for r in rows]
    assert mongo_leg_bad("delete", gone, len(docs)) == [], "a delete carries no document to grade"
    return True


@mock.patch.object(cdc, "_container_for", lambda _url: "self-test")
def self_test() -> None:
    """Grade the grader: the axes come from the product and every leg's expectation names the rows the DML wrote."""
    assert set(CDC_STAND) == set(nsn.axes()["engines"]), f"CDC_STAND {sorted(CDC_STAND)} must name every SourceType variant"
    assert change_ops() == ["delete", "insert", "update"], change_ops()
    assert ddl_kinds()[-1] == "removed" and set(ddl_kinds()) == {"added", "removed", "type_changed"}
    assert row_images("x `binlog_row_image` decides `FULL` ... `MINIMAL` and `NOBLOB` y rivet's change stream `ZZZZ`") == ["FULL", "MINIMAL", "NOBLOB"]
    assert set(row_images()) >= {"FULL", "MINIMAL"}
    assert expected("snapshot", 3) == [("", 1, 0), ("", 2, 1), ("", 3, 2)]
    assert expected("update", 3) == [("update", 1, 1), ("update", 2, 2), ("update", 1001, 0), ("update", 1002, 1), ("update", 1003, 2)]
    assert expected("delete", 2) == [("delete", 1, 1), ("delete", 2, 2)] and expected("removed", 9) == [("insert", 2003, 0)]
    assert [leg_run(x) for x in ("snapshot", "insert", "delete", "added")] == ["snapshot", "stream", "stream", "added"]
    c = Col("c00", "INT", "int32", "int", ("1", "2"))
    stmts = dml("mysql", [c], "t", 3)
    assert stmts[3] == "UPDATE t SET c00 = 2 WHERE id = 1" and stmts[4] == "UPDATE t SET c00 = NULL WHERE id = 2" and stmts[-1] == "DELETE FROM t WHERE id <= 3"
    assert ddl_insert("mssql", [c], "t", "added")[0] == "ALTER TABLE dbo.t ADD nsn_add INT"
    assert "VALUES (2001, 1," in ddl_insert("postgres", [c], "t", "added")[1]
    ok = nsn._proc(0)
    d = Path(tempfile.mkdtemp())
    rows = [{"id": 1, "c00": 1}, {"id": 2, "c00": 2}, {"id": 3, "c00": None}, {"id": 1001, "__op": "insert", "c00": 1}, {"id": 1002, "__op": "insert", "c00": 2},
            {"id": 1003, "__op": "insert", "c00": None}, {"id": 1, "__op": "update", "c00": 2}, {"id": 2, "__op": "update", "c00": None},
            {"id": 1001, "__op": "update", "c00": None}, {"id": 1002, "__op": "update", "c00": 2}, {"id": 1003, "__op": "update", "c00": None},
            {"id": 1, "__op": "delete", "c00": 2}, {"id": 2, "__op": "delete", "c00": None}, {"id": 3, "__op": "delete", "c00": None}]
    rows += [{"id": 2001 + k, "__op": "insert", "c00": 1} for k in range(3)]
    saved = nsn.read_parts
    nsn.read_parts = lambda out, fmt, key="": ({"id": "INTEGER", "c00": "INTEGER", "__op": "VARCHAR"}, rows, 1)
    try:
        rs = {x.cell: x for x in grade_unit("mysql", Unit("none", None, "parquet"), [c], 3, {k: ok for k in ("snapshot", "stream", *ddl_kinds())}, {"snapshot": ok}, d, "")}
    finally:
        nsn.read_parts = saved
    assert rs["mysql/INT->none/cdc-update/parquet"].klass == NULLED, rs["mysql/INT->none/cdc-update/parquet"]
    assert all(rs[f"mysql/INT->none/cdc-{x}/parquet"].klass == "" for x in ("snapshot", "insert", "delete", "added")), rs
    rs = grade_unit("mysql", Unit("none", None, "parquet"), [c], 3, {"snapshot": nsn._proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE]")}, {"snapshot": ok}, d, "@MINIMAL")
    assert rs[0].cell.endswith("cdc-snapshot@MINIMAL/parquet") and rs[0].verdict == REFUSED and rs[1].klass == NOT_GRADED
    logical = core.Proc(["rivet"], 0, json.dumps({"columns": [{"column": "p00", "fidelity": "logical_string"}]}) + "\n", "", gated=False)
    pair = Col("p00", "rivet_pair", "server_text", "other", ("ROW(NULL,NULL)", "ROW(1,'a')"))

    def paired(first: object, texts: dict | None) -> set[str]:
        """The classes of a composite column whose value index 0 was delivered as `first`."""
        held = [first, "(1,a)", None]
        rows = [{"id": i, "__op": op or None, "p00": held[k] if k < len(held) else None} for leg in legs() for op, i, k in expected(leg, 3)]
        nsn.read_parts = lambda out, fmt, key="": ({"id": "INTEGER", "p00": "VARCHAR", "__op": "VARCHAR"}, rows, 1)
        try:
            return {r.klass for r in grade_unit("postgres", Unit("none", None, "parquet"), [pair], 3, {k: ok for k in ("snapshot", "stream", *ddl_kinds())}, {"snapshot": logical}, d, "", texts)}
        finally:
            nsn.read_parts = saved

    served = {"p00": ["(,)", "(1,a)", None]}
    assert paired("(,)", served) == {""}, "a composite delivered as the source's own text is right on every leg"
    assert WRONG in paired("(1,zz)", served) and NULLED in paired(None, served), "a changed or nulled composite is red, whatever fidelity the column carries"
    assert paired("(,)", None) == paired("(,)", {"p00": None}) == {NOT_GRADED}, "a text that could not be read grades nothing"
    day = Col("d00", "DATE", "Date32", "date", ("'0000-00-00'",))
    zero_rows = [{"id": i, "__op": op or None, "d00": None} for leg in legs() for op, i, _ in expected(leg, 1)]
    nsn.read_parts = lambda out, fmt, key="": ({"id": "INTEGER", "d00": "DATE", "__op": "VARCHAR"}, zero_rows, 1)

    def warn(n: int):
        return nsn._proc(0, f"WARN column `d00`: {n} MySQL zero or partial date value(s) written as NULL")

    try:
        counted, miscounted = (grade_unit("mysql", Unit("none", None, "parquet"), [day], 1, {"snapshot": warn(1), "stream": warn(n), **{k: warn(1) for k in ddl_kinds()}}, {"snapshot": ok}, d, "")
                               for n in (2, 1))
    finally:
        nsn.read_parts = saved
    assert [r.klass for r in counted] == [""] * len(legs()), [(r.cell, r.klass, r.detail) for r in counted]
    assert {r.cell.split("/")[2] for r in miscounted if r.klass == NULLED} == {"cdc-insert", "cdc-update"}, [(r.cell, r.klass) for r in miscounted]
    seen: list[str] = []
    saved_sql = nsn.sql

    def stand(prev: str):
        def fake(engine: str, url: str, stmt: str) -> core.Proc:
            seen.append(stmt)
            return nsn._proc(0, f"{prev}\n" if "sys.configurations" in stmt else "")
        return fake

    nsn.sql = stand("65536")
    saved_round, saved_attr, saved_trust = globals()["run_round"], globals()["attributed"], nsn.reader_trusted
    try:
        try:
            with text_repl_unlimited("mssql", "u"):
                seen.append("BODY")
                raise ValueError
        except ValueError:
            pass
        assert [x.split("'")[-1].split(";")[0] if "sp_configure" in x else x[:4] for x in seen[1:]] == [", -1", "BODY", ", 65536"], seen
        seen.clear()
        nsn.sql = stand("-1")
        with text_repl_unlimited("mssql", "u"):
            pass
        assert len(seen) == 1 and "sys.configurations" in seen[0], "a stand already at -1 is neither changed nor restored"
        seen.clear()
        with Stream.of("postgres").text_unlimited("u"):
            pass
        assert not seen, "only SQL Server has the setting"
        globals()["run_round"], globals()["attributed"], nsn.reader_trusted = (lambda *a: []), (lambda *a: [Result("mssql/c->t/cdc-insert/parquet", DELIVERED, "")]), (lambda reader: "")

        def broken(read_ok: bool, set_ok: bool, restore_ok: bool):
            def fake(engine: str, url: str, stmt: str) -> core.Proc:
                if "sys.configurations" in stmt:
                    return nsn._proc(0, "65536\n") if read_ok else nsn._proc(1, "Login failed for user")
                ok = restore_ok if seen else set_ok
                seen.append(stmt)
                return nsn._proc(0 if ok else 1, "" if ok else "Msg 15123 refused")
            return fake

        for read_ok, set_ok, restore_ok, cells, why in ((False, True, True, 1, "could not be read"), (True, False, True, 1, "refused"), (True, True, False, None, "refused"), (True, False, False, 1, "may still hold")):
            seen.clear()
            nsn.sql = broken(read_ok, set_ok, restore_ok)
            rs = run_engine("mssql", Path("/x"))
            assert rs[-1].verdict == REFUSED and rs[-1].klass == NOT_GRADED and why in rs[-1].detail and rs[-1].cell == "mssql/*/cdc-*", (read_ok, set_ok, restore_ok, rs)
            assert cells is None or len(rs) == cells, "a stand that cannot be driven grades no round"
            assert cells == 1 or any(r.verdict == DELIVERED for r in rs), "a restore that fails keeps the graded rounds"
        for exc in (RuntimeError("round"), KeyboardInterrupt()):
            for restore_ok in (True, False):
                seen.clear()
                nsn.sql = broken(True, True, restore_ok)

                def boom(*a, exc=exc):
                    raise exc

                globals()["run_round"] = boom
                try:
                    run_engine("mssql", Path("/x"))
                except BaseException as e:
                    assert e is exc, f"the round's own {exc!r} is what escapes, got {e!r} (restore_ok={restore_ok})"
                    assert any("may still hold" in n for n in getattr(e, "__notes__", [])) is (not restore_ok), f"a failed restore is noted on the round's exception, a good one is not: {getattr(e, '__notes__', [])}"
                else:
                    raise AssertionError(f"a round that raised {exc!r} must not end as a NOT_GRADED row (restore_ok={restore_ok})")
        seen.clear()

        def interrupted(engine: str, url: str, stmt: str) -> core.Proc:
            if "sys.configurations" in stmt:
                return nsn._proc(0, "65536\n")
            seen.append(stmt)
            if len(seen) == 1:
                raise KeyboardInterrupt
            return nsn._proc(0, "")

        nsn.sql = interrupted
        try:
            with text_repl_unlimited("mssql", "u"):
                raise AssertionError("an interrupt while the setting is raised must not reach the body")
        except KeyboardInterrupt:
            pass
        assert len(seen) == 2 and seen[1].endswith("65536; RECONFIGURE"), f"an interrupt right after the raise still restores: {seen}"
    finally:
        nsn.sql = saved_sql
        globals()["run_round"], globals()["attributed"], nsn.reader_trusted = saved_round, saved_attr, saved_trust
    exact_c, gone_c = Col("e00", "INT", "Int32", "int", ("1",), cdc=te.EXACT_V), Col("g00", "XML", "Utf8", "text", ("'<a/>'",), cdc=te.parse_verdict("refuse:RIVET_X", te.EXTRACT))
    assert [[c.name for c in g] for g in groups([exact_c, gone_c, exact_c])] == [["e00", "e00"], ["g00"]], "a column the change stream refuses is its own round"
    batch_c = Col("b00", "NUMERIC", "Utf8", "text", ("'1'",), cdc=te.EXACT_V, refuses=te.parse_verdict("refuse:RIVET_X@extract", te.EXTRACT))
    assert [[c.name for c in g] for g in groups([exact_c, batch_c, exact_c])] == [["e00", "e00"], ["b00"]], "a column batch refuses is its own round"
    refused, none = nsn._proc(5, "[RIVET_X] no"), Unit("none", None, "parquet")
    stop = Result("cell", REFUSED, "", "", "RIVET_X")
    assert judge_stop(exact_c, none, "cell", None) is None and judge_stop(gone_c, none, "cell", stop) is stop
    assert judge_stop(exact_c, none, "cell", stop).klass == CDC_DIFFERS, "the ledger says exact, the leg stopped"
    assert judge_stop(batch_c, none, "cell", stop) is stop and judge_stop(batch_c, none, "cell", None) is None, "the snapshot export refuses as batch does"
    assert judge_stop(batch_c, none, "cell", Result("cell", REFUSED, "", "", "RIVET_Y")).klass == CDC_DIFFERS, "batch's refusal names another code"
    assert judge_stop(gone_c, none, "cell", None).klass == CDC_DIFFERS, "the ledger says refuse, the leg delivered"
    assert judge_stop(gone_c, none, "cell", Result("cell", REFUSED, "", "", "RIVET_Y")).klass == CDC_DIFFERS, "the ledger names another code"
    lob_c = Col("l00", "TEXT", "Utf8", "text", ("'a'",), cdc=te.EXACT_V, cdc_delete="RIVET_X")
    assert [[c.name for c in g] for g in groups([exact_c, lob_c, exact_c])] == [["e00", "e00"], ["l00"]], "a column whose delete refuses is its own round"
    assert judge_stop(lob_c, none, "cell", None, "snapshot") is None and judge_stop(lob_c, none, "cell", stop, "snapshot").klass == CDC_DIFFERS, "the snapshot leg of a cdc_delete column is exact"
    assert all(judge_stop(lob_c, none, "cell", stop, leg) is stop for leg in ("insert", "update", "delete")), "the stream run carries the delete, so its legs stop with the code"
    assert all(judge_stop(lob_c, none, "cell", None, leg).klass == CDC_DIFFERS for leg in ("insert", "update", "delete")), "a delete that delivers where the ledger says it refuses"
    assert judge_stop(lob_c, none, "cell", Result("cell", REFUSED, "", "", "RIVET_Y"), "delete").klass == CDC_DIFFERS, "the delete refuses with another code"
    split_x, split_y = Result("cell", REFUSED, nsn.SPLIT, "", "RIVET_X"), Result("cell", REFUSED, nsn.SPLIT, "", "RIVET_Y")
    assert all(judge_stop(lob_c, none, "cell", split_x, leg) is split_x for leg in ("insert", "update", "delete")), "a check/run split with the ledger's code stays a split until check foretells it"
    warned = nsn._proc(0, f"WARN the first delete in `dbo.t` stops the stream with RIVET_X: the legacy column(s) a, {lob_c.name}")
    assert foretold(lob_c, split_x, warned, "delete").klass == "" and foretold(lob_c, split_x, warned, "delete").code == "RIVET_X", "a stop check warned of by code and column is no split"
    for why, got in {"a silent check": foretold(lob_c, split_x, nsn._proc(0, ""), "delete"), "another column": foretold(lob_c, split_x, nsn._proc(0, "RIVET_X: l001"), "delete"),
                     "code and column on two lines": foretold(lob_c, split_x, nsn._proc(0, f"RIVET_X\n{lob_c.name}"), "delete"), "the snapshot leg": foretold(lob_c, split_x, warned, "snapshot"),
                     "a column with no cdc_delete": foretold(exact_c, split_x, warned, "delete")}.items():
        assert got is split_x, f"{why} keeps the split"
    assert foretold(lob_c, split_y, warned, "delete") is split_y and foretold(lob_c, None, warned, "delete") is None, "another code, and a leg that did not stop, are left as they are"
    assert all(judge_stop(lob_c, none, "cell", split_y, leg).klass == CDC_DIFFERS for leg in ("insert", "update", "delete")), "a split with another code than the ledger's is no longer absorbed by the split class"
    assert judge_stop(gone_c, none, "cell", split_y).klass == CDC_DIFFERS and judge_stop(exact_c, none, "cell", split_y) is split_y, "an exact column's split is unchanged"
    crash = Result("cell", REFUSED, nsn.CRASH, "", "")
    assert judge_stop(exact_c, none, "cell", crash) is crash and judge_stop(gone_c, none, "cell", crash) is crash, "a crash keeps its own class"
    assert judge_stop(exact_c, Unit("float8", exact_c, "parquet"), "cell", stop) is stop, "an override unit may refuse"
    fmt = Result("cell", REFUSED, "", "", nsn.TYPE_REFUSALS[0])
    assert judge_stop(exact_c, none, "cell", fmt) is fmt and judge_stop(gone_c, none, "cell", fmt) is fmt, "a format refusal is no verdict on the change stream"
    ddl_stop = Result("cell", REFUSED, "", "", "RIVET_SOURCE_CDC_PREREQUISITE")
    said = nsn._proc(5, "[RIVET_SOURCE_CDC_PREREQUISITE] " + Stream.of("mssql").ddl_stop[1])
    code, remedy = declared_stop("mssql", "added", "")
    assert judge_declared_stop("cell", code, remedy, said, ddl_stop) is ddl_stop, "the declared stop with its remedy is the contract"
    assert judge_declared_stop("cell", code, remedy, said, None).klass == CDC_DIFFERS, "a delivery where the contract stops"
    assert judge_declared_stop("cell", code, remedy, said, Result("cell", REFUSED, "", "", "RIVET_Y")).klass == CDC_DIFFERS, "another code"
    assert judge_declared_stop("cell", code, remedy, nsn._proc(5, "[RIVET_SOURCE_CDC_PREREQUISITE] no"), ddl_stop).klass == CDC_DIFFERS, "a stop with no remedy"
    split = Result("cell", REFUSED, nsn.SPLIT, "", "RIVET_SOURCE_CDC_PREREQUISITE")
    assert judge_declared_stop("cell", code, remedy, said, split) is split, "a check/run split keeps its class"
    assert declared_stop("mssql", "stream", "") is None and declared_stop("mysql", "stream", "") is None, "a leg no contract declares is graded by the ledger"
    assert declared_stop("mysql", "stream", "@MINIMAL") == Stream.of("mysql").image_stop and declared_stop("mssql", "stream", "@MINIMAL") is None, "every leg of an image round is the image contract's"
    img_said = nsn._proc(1, "[RIVET_SOURCE_CDC_PREREQUISITE] Set `binlog_row_image = FULL` and re-run")
    assert judge_declared_stop("cell", *Stream.of("mysql").image_stop, img_said, ddl_stop) is ddl_stop, "a stop under a non-default image that names the setting"
    assert judge_declared_stop("cell", *Stream.of("mysql").image_stop, img_said, split) is split, "a check that read FULL where the run refuses stays a split"
    assert judge_declared_stop("cell", *Stream.of("mysql").image_stop, nsn._proc(1, "[RIVET_SOURCE_CDC_PREREQUISITE] no"), ddl_stop).klass == CDC_DIFFERS, "a stop that does not name the setting"
    product = (nsn.ROOT / "crates/rivet-core/src/error.rs").read_text(), re.sub(r"\\\n\s*", "", (nsn.ROOT / "crates/rivet-source-mssql/src/mssql/cdc.rs").read_text())
    assert all(f'"{c}"' in product[0] for c, _ in (s.ddl_stop for s in Stream.every().values() if s.ddl_stop)), "a declared code is a product code"
    assert Stream.of("mssql").ddl_stop[1] in product[1], "the declared remedy is the product's text"
    assert all(f'"{c}"' in product[0] for c, _ in (s.image_stop for s in Stream.every().values() if s.image_stop)), "a declared image code is a product code"
    assert all("binlog_row_image" in (nsn.ROOT / "crates/rivet-source-mysql/src/mysql/cdc_server.rs").read_text() and r in (nsn.ROOT / "crates/rivet-source-mysql/src/mysql/cdc_server.rs").read_text() for _, r in (s.image_stop for s in Stream.every().values() if s.image_stop)), "the declared remedy is the product's text"
    assert [k for k in ddl_kinds() if declared_stop("mssql", k, "")] == ["added", "type_changed", "removed"], "every DDL leg from added on is the contract's stop, whatever order the legs run in"
    assert not any(declared_stop(e, k, "") for e in SOURCES if e != "mssql" for k in ddl_kinds()), "no other engine declares a DDL stop"
    rs = grade_unit("mysql", none, [exact_c], 1, {"snapshot": refused}, {"snapshot": nsn._proc(5, "[RIVET_X] no")}, d, "")
    assert rs[0].klass == CDC_DIFFERS and rs[0].verdict == REFUSED, rs[0]
    rs = grade_unit("mysql", none, [gone_c], 1, {"snapshot": refused}, {"snapshot": nsn._proc(5, "[RIVET_X] no")}, d, "")
    assert rs[0].klass == "" and rs[0].verdict == REFUSED, rs[0]
    snap, ins = (Result(f"e/c->t/cdc-{leg}/parquet", REFUSED, "", "", code) for leg, code in (("snapshot", "RIVET_A"), ("insert", "RIVET_B")))
    got = agree_on_code([snap, ins, Result("e/c->t/cdc-delete/parquet", REFUSED, "", "", "RIVET_A"), Result("e/c->t/cdc-update/parquet", DELIVERED, "", "")])
    assert [r.klass for r in got] == ["", CDC_DIFFERS, "", CDC_DIFFERS] and got[0] is snap, "a leg that stops with another code than the snapshot leg, or delivers where it stopped, differs, whatever check noted"
    assert agree_on_code([ins]) == [ins], "no snapshot leg, nothing to compare"
    ok_snap = Result(snap.cell, DELIVERED, "", "")
    assert agree_on_code([ok_snap, ins])[1].klass == CDC_DIFFERS, "a stream leg that stopped where the snapshot delivered differs"
    assert agree_on_code([ok_snap, Result("e/c->t/cdc-insert/parquet", DELIVERED, "", "")])[1].klass == "", "two delivering legs agree"
    ddl = Result("e/c->t/cdc-add_column/parquet", DELIVERED, "", "")
    assert agree_on_code([snap, ddl])[1] is ddl, "a DDL leg carries one value of its own and is not compared"
    held = Result("e/c->t/cdc-insert/parquet", DELIVERED, nsn.NULLED, "")
    assert agree_on_code([snap, held])[1] is held, "a leg that carries another class keeps it"
    split = Result(snap.cell, REFUSED, nsn.SPLIT, "", "RIVET_A")
    assert agree_on_code([split, ins])[1].klass == CDC_DIFFERS, "a snapshot leg graded a check split still fixes the code its stream legs must carry"
    fine = Col("t00", "DATETIME2", "Timestamp", "other", ("'2000-01-01 00:00:00.1234567'",))

    def report(fidelity: str) -> core.Proc:
        return core.Proc(["rivet"], 0, json.dumps({"columns": [{"column": "t00", "fidelity": fidelity}]}) + "\n", "", gated=False)

    def fine_graded(fidelity: str, delivered: str, target: str = "timestamp") -> list[Result]:
        rows = [{"id": i, "__op": op or None, "t00": delivered} for leg in legs() for op, i, _ in expected(leg, 1)]
        nsn.read_parts = lambda out, fmt, key="": ({"id": "INTEGER", "t00": "TIMESTAMP" if target == "timestamp" else "TIMESTAMP WITH TIME ZONE", "__op": "VARCHAR"}, rows, 1)
        try:
            stops = {k: Stream.of("mssql").ddl_stop for k in ddl_kinds() if declared_stop("mssql", k, "")}
            runs = {k: nsn._proc(5, f"[{stops[k][0]}] {stops[k][1]}") if k in stops else ok for k in ("snapshot", "stream", *ddl_kinds())}
            return grade_unit("mssql", Unit(target, fine, "parquet"), [fine], 1, runs, {"snapshot": report(fidelity)} | {k: nsn._proc(1, f"[{stops[k][0]}]") for k in stops}, d, "")
        finally:
            nsn.read_parts = saved

    honest = fine_graded("lossy", "2000-01-01 00:00:00.123456")
    assert nsn.DECLARED in {r.verdict for r in honest} and {r.klass for r in honest} == {""}, [(r.cell, r.verdict, r.klass) for r in honest]
    assert {r.klass for r in fine_graded("lossy", "2000-01-01 00:00:00.123456+00", "timestamp_tz")} == {""}, "the cut value read as a zoned instant is declared"
    for harm in ("2000-01-01 05:00:00.123456", "1999-01-01 00:00:00.123456", "1970-01-01 00:00:00", "2000-01-01 00:00:00.123457"):
        assert WRONG in {r.klass for r in fine_graded("lossy", harm)}, f"a lossy column does not excuse {harm}"
    assert WRONG in {r.klass for r in fine_graded("lossy", "2000-01-01 05:00:00.123456+00", "timestamp_tz")}, "a shifted zoned value is WRONG_VALUE under lossy"
    assert WRONG in {r.klass for r in fine_graded("exact", "2000-01-01 00:00:00.123456")} and not any(r.verdict == nsn.DECLARED for r in fine_graded("exact", "2000-01-01 00:00:00.123456")), "a truncated stream value under fidelity exact is WRONG_VALUE"
    date_c, ns9 = Col("t01", "DATE", "Timestamp", "other", ("DATE '2000-01-01'",)), Col("t02", "TIMESTAMP(9)", "Timestamp", "other", ("TIMESTAMP '2000-01-01 00:00:00.123456789'",))
    ns9z = Col("t03", "TIMESTAMP(9) WITH TIME ZONE", "Timestamp", "other", ("TIMESTAMP '2000-01-01 00:00:00.123456789 +00:00'",))
    reps = {(u.col.native, u.target) for _, units, _ in rounds("oracle", [date_c, ns9, ns9z]) for u in units if u.col is not None}
    assert {("TIMESTAMP(9)", "timestamp"), ("TIMESTAMP(9)", "timestamp_tz"), ("TIMESTAMP(9) WITH TIME ZONE", "timestamp"), ("TIMESTAMP(9) WITH TIME ZONE", "timestamp_tz"), ("DATE", "timestamp")} <= reps and ("TIMESTAMP(9)", "text") not in reps, reps
    value_stop = nsn._proc(5, "[RIVET_SOURCE_VALUE_UNREPRESENTABLE] column `e00` holds 1.1234567890123456789")
    for fid in ("exact", "lossy"):
        said = core.Proc(["rivet"], 0, json.dumps({"columns": [{"column": "E00", "fidelity": fid, "warnings": []}]}), "", gated=False)
        rs = grade_unit("mysql", Unit("float8", exact_c, "parquet"), [exact_c], 1, {"snapshot": value_stop}, {"snapshot": said}, d, "")
        assert rs[0].verdict == REFUSED and rs[0].klass == "", f"a value refusal of a column check calls {fid} is the run's decision, no split, on the change-stream legs too"
    prerequisite = nsn._proc(5, "[RIVET_SOURCE_CDC_PREREQUISITE] column `e00` row image")
    rs = grade_unit("mysql", Unit("float8", exact_c, "parquet"), [exact_c], 1, {"snapshot": prerequisite}, {"snapshot": nsn._proc(0)}, d, "")
    assert rs[0].klass == nsn.SPLIT, "a prerequisite the server decides is a split on the change-stream legs"
    other = Col("e01", "INT", "Int32", "int", ("1",), cdc=te.EXACT_V)
    stopped, fine = [Result("c", REFUSED, CDC_DIFFERS, "", "RIVET_X")], [Result("c", DELIVERED, "", "")]
    assert shared_stop([exact_c, other], stopped) and not shared_stop([exact_c], stopped) and not shared_stop([exact_c, other], fine)
    assert not shared_stop([exact_c, other], [Result("c", DELIVERED, CDC_DIFFERS, "")]), "only a stop is a shared stop"
    assert shared_stop([exact_c, other], [fmt]) and not shared_stop([exact_c], [fmt]), "a format refusal hides its column in a shared round"
    units = [none, Unit("float8", exact_c, "parquet"), Unit("float8", other, "parquet")]
    assert solo_units(units, other) == [none, units[2]]
    asked, saved_round = [], run_round
    globals()["run_round"] = lambda e, r, g, u, i, w: asked.append((r, [c.name for c in g], u)) or [Result(g[0].name, DELIVERED, "", "")]
    try:
        assert attributed("mysql", 0, [exact_c, other], units, "", d, fine, iter([7, 8])) is fine and not asked, "a round that did not stop is not re-run"
        solo = attributed("mysql", 0, [exact_c, other], units, "", d, stopped, iter([7, 8]))
    finally:
        globals()["run_round"] = saved_round
    assert asked == [(7, ["e00"], [none, units[1]]), (8, ["e01"], [none, units[2]])] and [x.cell for x in solo] == ["e00", "e01"], asked
    waits, real_wait, real_sql = [], cdc._wait_mssql_captured, globals()["sql"]
    cdc._wait_mssql_captured = lambda url, ci, op, row_id: waits.append((ci, op, row_id)) or bool(row_id != 2002)
    globals()["sql"] = lambda *_a, **_k: nsn._proc(0)
    try:
        exec_all("mssql", "u", ["x"], "removed", "t", 3)
        exec_all("mssql", "u", ["x"], "delete", "t", 3)
        exec_all("mssql", "u", ["x"])
        exec_all("postgres", "u", ["x"], "removed", "t", 3)
        asked_sql = []
        globals()["sql"] = lambda e, u, q: asked_sql.append(q) or nsn._proc(0, "FULL\n" if q.startswith("SELECT") else "")
        with row_image_global("mysql", "u", "MINIMAL"):
            asked_sql.append("round")
        try:
            with row_image_global("mysql", "u", "NOBLOB"):
                raise KeyError("round failed")
        except KeyError:
            pass
        with Stream.of("mysql").row_image("u", ""), Stream.of("mssql").row_image("u", "MINIMAL"):
            pass
        assert asked_sql == ["SELECT @@global.binlog_row_image;", "SET GLOBAL binlog_row_image = MINIMAL;", "round", "SET GLOBAL binlog_row_image = FULL;",
                             "SELECT @@global.binlog_row_image;", "SET GLOBAL binlog_row_image = NOBLOB;", "SET GLOBAL binlog_row_image = FULL;"], f"the global image is held for the round and put back, also when the round fails: {asked_sql}"
        globals()["sql"] = lambda *_a, **_k: nsn._proc(0)
        assert waits == [("dbo_t", "insert", 2003), ("dbo_t", "delete", 3)], f"a leg waits for the change row of its last write: {waits}"
        try:
            exec_all("mssql", "u", ["x"], "type_changed", "t", 3)
        except RuntimeError as e:
            assert "type_changed" in str(e), e
        else:
            raise AssertionError("a change row that never lands is a refusal, not a graded run")
    finally:
        cdc._wait_mssql_captured, globals()["sql"] = real_wait, real_sql
    mongo_ran = mongo_self_test()
    shutil.rmtree(d, ignore_errors=True)
    print(f"no_silent_null_cdc self-test ok: legs {legs()}, row images {row_images()}; mongo grader {'ran' if mongo_ran else 'NOT RUN (no pymongo)'}")


def main() -> int:
    """Developer entry: run one engine's change-stream grid against the stand."""
    import argparse

    ap = argparse.ArgumentParser(prog="no_silent_null_cdc")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--engine", default="mysql", help="one engine or `all`")
    ap.add_argument("--work", default=str(Path(tempfile.gettempdir()) / "no_silent_null_cdc"))
    ap.add_argument("--out", default="")
    ns = ap.parse_args()
    if ns.self_test:
        self_test()
        return 0
    print(nsn.binary_line(), flush=True)
    names = nsn.axes()["engines"] if ns.engine == "all" else [ns.engine]
    results: list[Result] = []
    for name in names:
        rs = run_engine(name, Path(ns.work) / name, lambda s: print(s, flush=True))
        results += rs
        for k, g in nsn.summary(name, rs).items():
            print(f"{name:9} {k or 'ok':18} {len(g)}")
        print("\n".join(nsn.known_red_lines(name, rs, SCENARIO)))
    lines = [nsn.verdict_line(r).replace(nsn.SCENARIO, SCENARIO, 1) for r in sorted(results, key=lambda r: r.cell)]
    print("\n".join([*lines, nsn.summary_line(results).replace(nsn.SCENARIO, SCENARIO, 1)]))
    if ns.out:
        Path(ns.out).write_text("\n".join(json.dumps(r.__dict__) for r in results))
    return nsn.exit_code(results)


if __name__ == "__main__":
    raise SystemExit(main())
