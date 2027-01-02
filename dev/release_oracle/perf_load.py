"""What `rivet load` into ClickHouse costs, per source engine: `rivet_perf` whole, a delta of a quarter of it, and a change stream's files."""

from __future__ import annotations

import json
import shutil
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass, replace
from pathlib import Path

from ..pytools import registry
from ..pytools.e2e import s3_make_bucket
from . import perf_matrix, perf_stream, perf_table
from .core import Ledger, container_for_port, docker_exec, run
from .perf import CH_AUTH, CH_URL, DELTA, REPS, ROWS, Sample, _best, _cells, _ch, _CountingProxy, _failed, _grade_all, _sql, _timed, binaries, measured_reps
from .perf_reference import proxied
from .scenarios import MINIO_ACCESS_KEY, MINIO_SECRET_KEY

BUCKET, STORE = "rivet-oracle", registry.stand_entries()["minio"]
FULL, LATER, CHANGED = perf_matrix.GROUPS["load"]


@dataclass(frozen=True)
class Target:
    """One binary's own ClickHouse database and MinIO prefix, each behind a proxy that counts its requests."""

    database: str
    store: _CountingProxy
    store_url: str
    warehouse: _CountingProxy
    warehouse_url: str

    def point(self, config: dict, key: str) -> None:
        """Send the exports of `config` to the prefix and load them into the database."""
        for export in config["exports"]:
            export["destination"] = {"type": "s3", "bucket": BUCKET, "prefix": f"{self.database}/", "region": "us-east-1", "endpoint": self.store_url,
                                     "access_key_env": "MINIO_ACCESS_KEY", "secret_key_env": "MINIO_SECRET_KEY"}
        config["load"] = {"target": "clickhouse", "url": self.warehouse_url, "database": self.database, "user": CH_AUTH[0],
                          "password_env": "CLICKHOUSE_PASSWORD", "pk": [key]}

    def empty(self) -> None:
        """The database anew, without a table."""
        for statement in (f"DROP DATABASE IF EXISTS {self.database} SYNC", f"CREATE DATABASE {self.database}"):
            if _ch(statement) is None:
                raise RuntimeError(f"ClickHouse refused: {statement}")

    def held(self, key: str) -> int:
        """The live rows of the one loaded table; -1 when an id is there twice or there is no such table."""
        names = [n for n in (_ch(f"SHOW TABLES FROM {self.database}") or "").split() if "__" not in n]
        cell = (_ch(f"SELECT count(), uniqExact({key}) FROM {self.database}.{names[0]} WHERE NOT __is_deleted") or _ch(
            f"SELECT count(), uniqExact({key}) FROM {self.database}.{names[0]}") or "") if len(names) == 1 else ""
        n = [int(v) for v in cell.split()]
        return n[0] if len(n) == 2 and n[0] == n[1] else -1

    def close(self) -> None:
        """Drop the database and the staged files."""
        _ch(f"DROP DATABASE IF EXISTS {self.database} SYNC")
        if minio := container_for_port(STORE["host_port"]):
            docker_exec(minio, "sh", "-c", f"mc alias set s {STORE['url']} {MINIO_ACCESS_KEY} {MINIO_SECRET_KEY} >/dev/null && mc rm --recursive --force s/{BUCKET}/{self.database}/")
        self.store.close()
        self.warehouse.close()


def target() -> Target:
    """A new target."""
    return Target(registry.mint("perf_load"), *proxied("", STORE["url"]), *proxied("", CH_URL))


@dataclass(frozen=True)
class Side:
    """A binary, the directory it runs in and its target."""

    binary: Path
    work: Path
    env: dict[str, str]
    to: Target
    key: str

    def run(self) -> None:
        """One export run; a failed one raises."""
        p = run([str(self.binary), "run", "-c", "c.yaml"], env=self.env, cwd=self.work, timeout=None)
        if not p.ok:
            raise RuntimeError(p.why)

    def keep(self, name: str) -> None:
        """Copy the state to `name`."""
        (self.work / name).mkdir()
        for f in self.work.glob(".rivet_state.db*"):
            shutil.copy2(f, self.work / name)

    def restore(self, name: str) -> None:
        """Put back the state kept as `name`."""
        for f in self.work.glob(".rivet_state.db*"):
            f.unlink()
        shutil.copytree(self.work / name, self.work, dirs_exist_ok=True)

    def load(self, want: int) -> Sample:
        """One measured load; the table then has to hold `want` live rows."""
        before = self.to.store.requests, self.to.warehouse.requests
        s = _timed(self.binary, self.work, self.env, "load", "-c", "c.yaml")
        if s.ok and (held := self.to.held(self.key)) != want:
            return _failed(f"the table holds {held} of {want} live rows")
        return replace(s, harm={}, asked={"store requests": self.to.store.requests - before[0], "ClickHouse requests": self.to.warehouse.requests - before[1]})


def _repeated(sides: dict[str, Side], want: int) -> dict[str, Sample | None]:
    """The best load of each side's staged files into an empty database, over the measured turns after a warm-up; the last one stays loaded."""
    for side in sides.values():
        side.keep("staged")
    taken: dict[str, list[Sample]] = {name: [] for name in sides}
    reps, turn = REPS, -1
    while (turn := turn + 1) <= reps:
        for name, side in sides.items():
            side.to.empty()
            side.restore("staged")
            s = side.load(want)
            taken[name] += [s] if turn or not s.ok else []
            reps = reps if turn else max(reps, measured_reps(s.wall))
    return {name: _best(samples) for name, samples in taken.items()}


def config(engine: str, table: str) -> dict[str, object]:
    """One export of `table`, by its cursor where the engine has an incremental mode."""
    source: dict[str, object] = {"type": engine, "url_env": "RIVET_PERF_URL"}
    if engine == "mssql":
        source["tls"] = {"accept_invalid_certs": True}
    whole = (LATER, engine) in perf_matrix.NO_PATH
    mode = {"mode": "full"} if whole else {"mode": "incremental", "cursor_column": perf_table.native(engine, "updated_at")}
    return {"source": source, "exports": [{"name": "perf", "table": table, **mode, "format": "parquet"}]}


def _env(url: str) -> dict[str, str]:
    """What a run and a load read."""
    return {"RIVET_PERF_URL": url, "CLICKHOUSE_PASSWORD": CH_AUTH[1], "MINIO_ACCESS_KEY": MINIO_ACCESS_KEY, "MINIO_SECRET_KEY": MINIO_SECRET_KEY, **perf_stream.NO_STATE}


def key(engine: str) -> str:
    """The id column as the loaded table names it."""
    return "_id" if engine == "mongo" else perf_table.native(engine, "id")


def _deltas(engine: str, url: str, table: str, sides: dict[str, Side]) -> dict[str, Sample | None]:
    """The best load of DELTA new rows by each side, over REPS turns after a warm-up; every turn appends, exports and loads its own rows."""
    taken: dict[str, list[Sample]] = {name: [] for name in sides}
    for turn in range(REPS + 1):
        lo = ROWS + turn * DELTA
        perf_stream.must(engine, url, perf_table.append(engine, table, lo + 1, lo + DELTA))
        for name, side in sides.items():
            side.run()
            s = side.load(lo + DELTA)
            taken[name] += [s] if turn or not s.ok else []
    return {name: _best(samples) for name, samples in taken.items()}


def batch(engine: str, url: str, builds: dict[str, Path]) -> Iterator[tuple[str, dict[str, Sample | None]]]:
    """The full load and, where the engine has one, the delta load of every binary, over one copy of `rivet_perf`."""
    table, sides = registry.mint("perf"), {}
    try:
        perf_stream.must(engine, url, perf_table.create(engine, table, ROWS))
        for name, binary in builds.items():
            sides[name] = side = Side(binary, Path(tempfile.mkdtemp(prefix="rivet-oracle-perf-load-")), _env(url), target(), key(engine))
            written = config(engine, perf_table.native(engine, table))
            side.to.point(written, side.key)
            (side.work / "c.yaml").write_text(json.dumps(written))
            side.run()
        yield FULL, _repeated(sides, ROWS)
        if (LATER, engine) not in perf_matrix.NO_PATH:
            yield LATER, _deltas(engine, url, table, sides)
    finally:
        _sql(engine, url, perf_table.drop(engine, table))
        for side in sides.values():
            side.to.close()
            shutil.rmtree(side.work, ignore_errors=True)


def changes(engine: str, url: str, builds: dict[str, Path]) -> Iterator[tuple[str, dict[str, Sample | None]]]:
    """The load of one change set by every binary, each from its own stream over the same table."""
    sides: dict[str, Side] = {}
    count = perf_stream.CHANGES
    try:
        with perf_stream.stream(engine, url) as s:
            for name, binary in builds.items():
                to = target()
                sides[name] = Side(binary, s.reader(edit=lambda config: to.point(config, key(engine))).work, _env(url), to, key(engine))
                sides[name].run()
            s.change(1, count)
            for side in sides.values():
                side.run()
            yield CHANGED, _repeated(sides, count - count // 17)
    finally:
        for side in sides.values():
            side.to.close()


def verify(led: Ledger, olds: dict[str, Path]) -> None:
    """Every load stage of every source engine, this binary against the earlier releases."""
    s3_make_bucket(STORE["url"], BUCKET, MINIO_ACCESS_KEY, MINIO_SECRET_KEY)
    builds, later = binaries(olds), dict(_cells(led, LATER))
    for first, measure in ((FULL, batch), (CHANGED, changes)):
        for engine, url in _cells(led, first):
            waiting = [first, *([LATER] if first == FULL and engine in later else [])]
            try:
                for stage, samples in measure(engine, url, builds):
                    _grade_all(led, engine, stage, samples, source=False)
                    waiting.remove(stage)
            except RuntimeError as e:
                for stage in waiting:
                    _grade_all(led, engine, stage, dict.fromkeys(builds, _failed(str(e))), source=False)
