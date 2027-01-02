"""Captured tables of the `rivet_perf` shape and the CDC streams that read them: made, changed and dropped the same way on every engine."""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import tempfile
import threading
import zlib
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

from ..pytools import registry
from ..pytools.engines import Engine
from ..pytools.per_engine import PerEngine
from . import perf_table
from .cdc import _wait_mssql_captured
from .core import run
from .engines import sql

#: The rows one drain carries: three measured drains together read as many as `rivet_perf` holds.
CHANGES = perf_table.row_count() // 3
#: SQL Server refuses two sessions that turn the capture of a database on at once.
_CREATING = threading.Lock()
NO_STATE = {"RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}


def source(engine: str) -> dict[str, object]:
    """The source block of a config the harness writes."""
    tls = Engine.of(engine).tls
    return {"type": engine, "url_env": "RIVET_PERF_URL", **({"tls": dict(tls)} if tls else {})}


class Feed(PerEngine):
    """What one engine's change stream needs of the harness; the defaults are those of one stream that keeps its position in a file."""

    def owner_url(self, url: str) -> str:
        """The login that owns the tables."""
        return url

    def schema(self, owner: str) -> str:
        """What a table's name in a config starts with."""
        return ""

    def anchor(self, slot: str) -> dict[str, object]:
        """The `cdc:` keys that hold the stream's position."""
        return {"checkpoint": "./c.ckpt"}

    def exports(self, tables: list[str], slot: str, owner: str) -> list[tuple[dict[str, object], dict[str, object]]]:
        """What each export reads and the `cdc:` keys that hold its position."""
        names = [self.schema(owner) + perf_table.native(self.engine, t) for t in tables]
        return [({"tables": names} if len(names) > 1 else {"table": names[0]}, self.anchor(slot))]

    def settle(self, url: str, table: str, last: int) -> None:
        """Wait until the changes of `table` up to id `last` can be read."""

    def forget(self, url: str, slot: str) -> None:
        """Remove what the stream left on the server."""

    def awake(self, url: str) -> contextlib.AbstractContextManager[None]:
        """Keep the server's log moving where a stream over a silent server waits for it to."""
        return contextlib.nullcontext()


class PostgresFeed(Feed):
    """A replication slot holds the position."""

    engine = "postgres"

    def schema(self, owner: str) -> str:
        """The public schema."""
        return "public."

    def anchor(self, slot: str) -> dict[str, object]:
        """The slot."""
        return {"slot": slot}

    def forget(self, url: str, slot: str) -> None:
        """The slot and its publication."""
        sql(self.engine, url, f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{slot}' AND NOT active; "
                              f"DROP PUBLICATION IF EXISTS {slot};")


class MySqlFeed(Feed):
    """A replica of the server, with an id of its own."""

    engine = "mysql"

    def anchor(self, slot: str) -> dict[str, object]:
        """The replica's id beside the file, one a slot: the server ends the older of two streams with one id."""
        return {**super().anchor(slot), "server_id": 20000 + zlib.crc32(slot.encode()) % 4_000_000_000}


class SqlServerFeed(Feed):
    """One captured table a stream, filled by a job of the server."""

    engine = "mssql"

    def exports(self, tables: list[str], slot: str, owner: str) -> list[tuple[dict[str, object], dict[str, object]]]:
        """One stream a table."""
        return [({"table": f"dbo.{t}"}, {"capture_instance": f"dbo_{t}", "checkpoint": f"./{t}.ckpt"}) for t in tables]

    def settle(self, url: str, table: str, last: int) -> None:
        """The job's last delete."""
        if not _wait_mssql_captured(url, f"dbo_{table}", "delete", last - last % 17):
            raise RuntimeError(f"{table}: the capture job never took the changes up to id {last}")


class OracleFeed(Feed):
    """The capture user owns no table."""

    engine = "oracle"

    def owner_url(self, url: str) -> str:
        """The batch login."""
        return os.environ.get("RIVET_ORACLE_ORACLE_URL", "")

    def schema(self, owner: str) -> str:
        """The owner's schema."""
        login = re.search(r"//([^:]+):", owner)
        return f"{login.group(1).upper()}." if login else ""


class MongoFeed(Feed):
    """A stream ends at the first write after its start, and a silent server writes one in 10 seconds."""

    engine = "mongo"

    @contextlib.contextmanager
    def awake(self, url: str) -> Iterator[None]:
        """Five writes a second to a collection of its own."""
        import pymongo

        stop, name = threading.Event(), registry.mint("awake")
        with pymongo.MongoClient(url) as client:
            collection = client.get_default_database("rivet")[name]

            def write() -> None:
                """Until the end."""
                while not stop.wait(0.2):
                    collection.update_one({"_id": 1}, {"$inc": {"n": 1}}, upsert=True)

            writer = threading.Thread(target=write, daemon=True)
            writer.start()
            try:
                yield
            finally:
                stop.set()
                writer.join()
                collection.drop()


def must(engine: str, url: str, statements: list[str]) -> None:
    """Run `statements` on the source; a refusal raises."""
    if statements and (why := perf_table.run(engine, url, statements)):
        raise RuntimeError(f"{engine}: {statements[0][:80]}: {why[-300:]}")


def owner_url(engine: str, url: str) -> str:
    """The login that owns the tables: on Oracle the capture user owns none."""
    return Feed.of(engine).owner_url(url)


def streams(engine: str, tables: list[str], slot: str, owner: str = "", initial: str = "") -> dict[str, object]:
    """The config of one stream over `tables`, or of one stream a table."""
    found = Feed.of(engine).exports(tables, slot, owner)
    more = {"initial": initial} if initial else {}
    return {"source": source(engine), "exports": [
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
        Feed.of(self.engine).forget(self.url, self.slot)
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
        for t, _, b in spans:
            Feed.of(self.engine).settle(self.url, t, b)

    def fresh(self) -> None:
        """Make the next reader the first one of the changes, as far as the server's caches go."""
        must(self.engine, self.owner, [s for t in self.tables for s in perf_table.fresh(self.engine, t)])


@contextlib.contextmanager
def stream(engine: str, url: str, tables: int = 1, rows: int = 0) -> Iterator[Stream]:
    """`tables` captured tables of `rows` rows each, dropped on exit with every reader."""
    owner = owner_url(engine, url)
    s = Stream(engine, owner, url, [registry.mint("pstream") for _ in range(tables)])
    try:
        with _CREATING:
            must(engine, owner, [c for t in s.tables for c in perf_table.create(engine, t, rows, captured=True)])
        yield s
    finally:
        for reader in s.readers:
            reader.close()
        for t in s.tables:
            perf_table.run(engine, owner, perf_table.released(engine, t))
            sql(engine, owner, perf_table.drop(engine, t))
