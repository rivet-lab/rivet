"""Captured tables of the `rivet_perf` shape and the CDC streams that read them: made, changed and dropped the same way on every engine."""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import tempfile
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

from ..pytools import registry
from . import perf_table
from .cdc import _wait_mssql_captured
from .core import run
from .engines import sql

#: The rows one drain carries: three measured drains together read as many as `rivet_perf` holds.
CHANGES = perf_table.row_count() // 3
NO_STATE = {"RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}


def must(engine: str, url: str, statements: list[str]) -> None:
    """Run `statements` on the source; a refusal raises."""
    if statements and (why := perf_table.run(engine, url, statements)):
        raise RuntimeError(f"{engine}: {statements[0][:80]}: {why[-300:]}")


def owner_url(engine: str, url: str) -> str:
    """The login that owns the tables: on Oracle the capture user owns none."""
    return os.environ.get("RIVET_ORACLE_ORACLE_URL", "") if engine == "oracle" else url


def streams(engine: str, tables: list[str], slot: str, owner: str = "", initial: str = "") -> dict[str, object]:
    """One stream over `tables`; SQL Server captures one table a stream."""
    source: dict[str, object] = {"type": engine, "url_env": "RIVET_PERF_URL"}
    if engine == "mssql":
        source["tls"] = {"accept_invalid_certs": True}
        found = [({"table": f"dbo.{t}"}, {"capture_instance": f"dbo_{t}", "checkpoint": f"./{t}.ckpt"}) for t in tables]
    else:
        login = re.search(r"//([^:]+):", owner)
        schema = {"postgres": "public.", "oracle": f"{login.group(1).upper()}." if login else ""}.get(engine, "")
        names = [schema + perf_table.native(engine, t) for t in tables]
        anchor: dict[str, object] = {"slot": slot} if engine == "postgres" else {"checkpoint": "./c.ckpt"}
        if engine == "mysql":
            anchor["server_id"] = 20000 + os.getpid() % 40000
        found = [({"tables": names} if len(names) > 1 else {"table": names[0]}, anchor)]
    more = {"initial": initial} if initial else {}
    return {"source": source, "exports": [
        {"name": f"s{i}", **what, "mode": "cdc", "format": "parquet", "cdc": {"until_current": True, **more, **anchor},
         "destination": {"type": "local", "path": f"./output/s{i}/"}} for i, (what, anchor) in enumerate(found)]}


@dataclass(frozen=True)
class Reader:
    """One stream over the tables: the directory its config is in, the environment its runs take and the name of its slot."""

    engine: str
    url: str
    work: Path
    env: dict[str, str]
    slot: str

    def run(self, binary: Path, *args: str, **env: str) -> None:
        """One run of `binary` that is not measured; a failed one raises."""
        p = run([str(binary), *(args or ("run",)), "-c", "c.yaml"], env={**self.env, **env}, cwd=self.work, timeout=None)
        if not p.ok:
            raise RuntimeError(p.why)

    def crash(self, binary: Path, at: str) -> None:
        """One run that dies at the fault point `at`; one that does not raises."""
        p = run([str(binary), "run", "-c", "c.yaml"], env={**self.env, "RIVET_TEST_PANIC_AT": at}, cwd=self.work, timeout=None)
        if p.ok:
            raise RuntimeError(f"the run did not crash at {at}")

    def delivered(self) -> int:
        """The distinct ids in the files the runs so far declare."""
        from .upgrade import _declared

        got = _declared(self.work / "output", f"SELECT count(DISTINCT {perf_table.key(self.engine)}) FROM {{parts}}")
        return got[0][0] if got else 0

    def close(self) -> None:
        """Remove the directory and the slot; a second call finds nothing."""
        if self.engine == "postgres":
            sql(self.engine, self.url, f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{self.slot}' AND NOT active; "
                                       f"DROP PUBLICATION IF EXISTS {self.slot};")
        shutil.rmtree(self.work, ignore_errors=True)


@dataclass(frozen=True)
class Stream:
    """Captured tables that several readers can stream, so every binary reads the same changes."""

    engine: str
    owner: str
    url: str
    tables: list[str]
    readers: list[Reader] = field(default_factory=list)

    @property
    def own(self) -> str:
        """What a statement that reads one of the tables names."""
        return os.path.commonprefix(self.tables)

    def reader(self, url: str = "", initial: str = "", edit: Callable[[dict], object] = lambda config: None) -> Reader:
        """A new stream that connects to `url`, its config changed by `edit`."""
        slot = registry.mint("pstream")
        config = streams(self.engine, self.tables, slot, self.owner, initial)
        edit(config)
        work = Path(tempfile.mkdtemp(prefix="rivet-oracle-perf-stream-"))
        (work / "c.yaml").write_text(json.dumps(config))
        self.readers.append(Reader(self.engine, self.owner, work, {"RIVET_PERF_URL": url or self.url, **NO_STATE}, slot))
        return self.readers[-1]

    def change(self, lo: int, count: int) -> None:
        """Insert ids `lo` to `lo + count - 1`, an equal share in each table, then update every tenth and delete every seventeenth."""
        each = count // len(self.tables)
        spans = [(t, lo + i * each, lo + (i + 1) * each - 1) for i, t in enumerate(self.tables)]
        must(self.engine, self.owner, [s for t, a, b in spans for s in (
            *perf_table.append(self.engine, t, a, b, captured=True), *perf_table.changes(self.engine, t, a, b))])
        for t, _, b in spans if self.engine == "mssql" else ():
            if not _wait_mssql_captured(self.url, f"dbo_{t}", "delete", b - b % 17):
                raise RuntimeError(f"{t}: the capture job never took the changes up to id {b}")

    def fresh(self) -> None:
        """Make the next reader the first one of the changes, as far as the server's caches go."""
        must(self.engine, self.owner, [s for t in self.tables for s in perf_table.fresh(self.engine, t)])


@contextlib.contextmanager
def stream(engine: str, url: str, tables: int = 1, rows: int = 0) -> Iterator[Stream]:
    """`tables` captured tables of `rows` rows each, dropped on exit with every reader."""
    owner = owner_url(engine, url)
    s = Stream(engine, owner, url, [registry.mint("pstream") for _ in range(tables)])
    try:
        must(engine, owner, [c for t in s.tables for c in perf_table.create(engine, t, rows, captured=True)])
        yield s
    finally:
        for reader in s.readers:
            reader.close()
        for t in s.tables:
            perf_table.run(engine, owner, perf_table.released(engine, t))
            sql(engine, owner, perf_table.drop(engine, t))
