"""How many connections and requests each rivet command sends to its source, its state store, the warehouse and the file store, held to docs/bench/request-counts.yaml.

    python -m dev.release_oracle.request_counts ENGINE BINARY                    exit 1 when a command sends more than its limit
    python -m dev.release_oracle.request_counts ENGINE BINARY --write [RELEASED]  record the counts of BINARY as the limits, beside those of the released binary where they are higher

ENGINE is a source engine or `all`. The counts are exact on every engine: a loopback proxy stands in front of each server and every command runs on tables and a PostgreSQL state store of its own.
"""

from __future__ import annotations

import contextlib
import functools
import json
import os
import re
import shutil
import sys
import tempfile
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from ..pytools import registry
from ..pytools.e2e import s3_make_bucket
from . import perf_load, perf_matrix, perf_stream, perf_table, property_no_silent_null, property_no_silent_null_cdc
from .core import ROOT, container_for_port, docker_exec, read_yaml, run
from .live_owners import SOURCE_ENGINES
from .perf import _CountingProxy, _MongoRequests
from .perf_reference import proxied

RECORD = ROOT / "docs" / "bench" / "request-counts.yaml"
RELEASED = "0.35.0"
WHAT = ("source connections", "source connections at once", "source requests", "state connections", "state connections at once", "state requests", "warehouse requests", "store requests")
#: The step of ADR-0044's amendment that brings each count down to the release's.
LOWERED_BY = (2, 2, 2, 3, 3, 3, 3, 3)
ROWS, MORE, CHANGES, WORKERS, REPEATS = 2_000, 100, 400, 4, 3
CUT = 100_000


@dataclass(frozen=True)
class Step:
    """One counted command; `adds` changes the source before it, `cut` ends its first connection that brought so many bytes."""

    name: str
    args: str
    adds: bool = False
    cut: int = 0
    exit: int = 0


@dataclass(frozen=True)
class Case:
    """Commands that run one after the other over one config, every one of them counted."""

    steps: tuple[Step, ...]
    export: dict[str, object] = field(default_factory=dict)
    source: dict[str, object] = field(default_factory=dict)
    tables: int = 1
    loads: bool = False
    stream: bool = False
    initial: str = ""
    pk: str = ""


RUN, LOAD = "run -c c.yaml", "load -c c.yaml"
CHANGED = (Step("first", RUN), Step("more rows", RUN, adds=True), Step("nothing new", RUN))
WAITING = (Step("run", RUN), Step("first", LOAD), Step("run changes", RUN, adds=True), Step("one run", LOAD), Step("run again", RUN, adds=True), Step("run more changes", RUN, adds=True), Step("two runs", LOAD))
PLANNED = (Step("check", "check -c c.yaml"), Step("plan", "plan -c c.yaml --format json --output p.json"), Step("apply", "apply p.json"))
RANGE = {"mode": "chunked", "chunk_column": "{id}", "chunk_size": 700, "chunk_checkpoint": True}
CURSOR = {"mode": "incremental", "cursor_column": "{updated_at}"}
QUERY = {"table": None, "query": "SELECT * FROM {table}"}
CASES = {
    "full": Case((*CHANGED[:2], *PLANNED, Step("doctor", "doctor -c c.yaml"), Step("type report", "check --type-report -c c.yaml"), Step("run and validate", f"{RUN} --validate --reconcile"),
                  Step("validate", "validate -c c.yaml"), Step("state show", "state show -c c.yaml"), Step("metrics", "metrics -c c.yaml"), Step("journal", "journal -e e0 -c c.yaml"))),
    "init": Case((Step("table", "init --source-env RIVET_PERF_URL --table {table} -o i.yaml"), Step("discover", "init --source-env RIVET_PERF_URL --table {table} --discover -o i.json"),
                  Step("three tables", "init --source-env RIVET_PERF_URL --include {tables} -o i3.yaml")), tables=3),
    "six tables": Case((Step("run", RUN), Step("parallel", f"{RUN} --parallel-exports"), Step("processes", f"{RUN} --parallel-export-processes"), Step("apply pool", "apply c.yaml --pool 3"),
                        Step("check", "check -c c.yaml"), Step("doctor", "doctor -c c.yaml"), Step("plan", "plan -c c.yaml")), tables=6),
    "query": Case((Step("run", RUN),), QUERY),
    "incremental": Case((*CHANGED, *PLANNED), CURSOR),
    "incremental query": Case(CHANGED, CURSOR | QUERY),
    "keyset": Case((Step("run", RUN),), {"mode": "chunked", "chunk_by_key": "{id}", "chunk_size": 700}),
    "keyset, 3 workers": Case((Step("run", RUN),), {"mode": "chunked", "chunk_by_key": "{id}", "chunk_size": 300, "parallel": 3}),
    "range": Case((Step("run", RUN), Step("reconcile", "reconcile -e e0 -c c.yaml"), Step("repair", "repair -e e0 --execute -c c.yaml"), *PLANNED), RANGE),
    "range, 3 workers": Case((Step("run", RUN),), RANGE | {"chunk_size": 300, "parallel": 3, "chunk_checkpoint": False}),
    "range, governed": Case((Step("run", RUN),), RANGE | {"chunk_size": 300, "parallel": 3, "chunk_checkpoint": False, "tuning": {"adaptive": True}}),
    "time window": Case((Step("run", RUN),), {"mode": "time_window", "time_column": "{updated_at}", "days_window": 4000}),
    "partitions": Case((Step("run", RUN),), {"partition_by": "{updated_at}", "partition_granularity": "month", "destination": {"type": "local", "path": "./out/e0/{partition}"}}),
    "lost connection": Case((Step("full", RUN, cut=CUT),)),
    "lost connection, range": Case((Step("run", RUN, cut=CUT),), RANGE),
    "resume": Case((Step("stopped", RUN, cut=CUT, exit=2), Step("resumed", f"{RUN} --resume")), RANGE, {"tuning": {"max_retries": 0}}),
    "load full": Case((Step("run", RUN), Step("first", LOAD), Step("run again", RUN), Step("again", LOAD)), loads=True),
    "load incremental": Case((Step("run", RUN), Step("first", LOAD), Step("run more rows", RUN, adds=True), Step("more rows", LOAD), Step("run nothing new", RUN), Step("nothing new", LOAD), Step("no new run", LOAD)),
                             CURSOR, loads=True),
    "cdc": Case((*CHANGED, Step("check", "check -c c.yaml"), Step("doctor", "doctor -c c.yaml")), stream=True),
    "cdc, 5 tables": Case(CHANGED, tables=5, stream=True),
    "cdc snapshot": Case(CHANGED[:2], stream=True, initial="snapshot"),
    "cdc load": Case((Step("run", RUN), Step("run changes", RUN, adds=True), Step("first", LOAD), Step("run more changes", RUN, adds=True), Step("changes", LOAD), Step("compact", "compact -c c.yaml"),
                      Step("no new run", LOAD)), stream=True, loads=True),
    "cdc snapshot load": Case(WAITING, stream=True, loads=True, initial="snapshot"),
    "cdc snapshot load, key from the source": Case(WAITING, stream=True, loads=True, initial="snapshot", pk="auto"),
}


class CuttingProxy(_CountingProxy):
    """A counting proxy that, once `cut` is set, ends the first connection that brings so many bytes from the server."""

    cut = 0

    def _pipe(self, a, b, client: bool, counter) -> None:
        """Copy and count as the parent does, with the cut on the server's side."""
        super()._pipe(a if client else _Cut(a, self), b, client, counter)


class _Cut:
    """The server's socket of one proxied connection."""

    def __init__(self, sock, proxy: CuttingProxy) -> None:
        self.sock, self.proxy, self.got = sock, proxy, 0

    def recv(self, size: int) -> bytes:
        """The server's bytes, none once the cut is reached."""
        data = self.sock.recv(size)
        self.got += len(data)
        with self.proxy._lock:
            if 0 < self.proxy.cut <= self.got:
                self.proxy.cut = 0
                return b""
        return data

    def shutdown(self, how: int) -> None:
        """Pass on to the socket."""
        self.sock.shutdown(how)


def _state_sql(statement: str) -> None:
    """Run `statement` on the stand's state server; a refusal raises."""
    server = registry.stand_entries()["postgres-state"]
    url = urlsplit(server["url"])
    if not (p := docker_exec(container_for_port(server["host_port"]) or server["container"], "psql", "-qU", url.username or "", "-d", url.path[1:], "-c", statement)).ok:
        raise RuntimeError(f"{statement}: {p.why}")


@functools.cache
def _migrated(binary: Path) -> str:
    """The name of a state database `binary` has migrated, the template of every case's own."""
    name = registry.mint("counts")
    _state_sql(f"CREATE DATABASE {name}")
    with tempfile.TemporaryDirectory() as d:
        (Path(d) / "c.yaml").write_text(json.dumps({"source": {"type": "postgres", "url": _state_url(name)}, "exports": [
            {"name": "e", "table": "t", "format": "parquet", "destination": {"type": "local", "path": "./out/"}}]}))
        if not (p := run([str(binary), "state", "show", "-c", "c.yaml"], cwd=Path(d), env={"RIVET_STATE_URL": _state_url(name)})).ok:
            raise RuntimeError(f"no state store: {p.why}")
    return name


def _state_url(database: str) -> str:
    """The URL of `database` on the state server."""
    return urlsplit(registry.stand_entries()["postgres-state"]["url"])._replace(path=f"/{database}").geturl()


def _filled(value: object, names: dict[str, str]) -> object:
    """`value` with each `{name}` of `names` in its strings replaced."""
    return json.loads(re.sub(r"\{(" + "|".join(names) + r")\}", lambda m: names[m[1]], json.dumps(value)))


@contextlib.contextmanager
def _source(engine: str, case: Case) -> Iterator[tuple[dict, str, list[str], object]]:
    """The config of `case` over tables of its own, the URL it reads, the tables' names and what changes them."""
    if case.stream:
        with perf_stream.stream(engine, os.environ[perf_matrix.url_var("cdc", engine)], case.tables, MORE if case.initial else 0) as s, perf_stream.Feed.of(engine).awake(s.url):
            reader = s.reader(initial=case.initial)
            yield json.loads((reader.work / "c.yaml").read_text()), s.url, s.tables, lambda i: s.change(1 + (i + 1) * 10 * CHANGES, CHANGES)
        return
    url = os.environ[perf_matrix.url_var("batch", engine)]
    tables = [perf_table.native(engine, registry.mint("counts")) for _ in range(case.tables)]
    try:
        perf_stream.must(engine, url, [s for t in tables for s in perf_table.create(engine, t, ROWS)])
        exports = [{"name": f"e{i}", "table": t, "mode": "full", "format": "parquet", "destination": {"type": "local", "path": f"./out/e{i}/"}} | case.export for i, t in enumerate(tables)]
        config = {"source": perf_stream.source(engine) | case.source, "exports": [{k: v for k, v in e.items() if v is not None} for e in exports]}
        yield config, url, tables, lambda i: perf_stream.must(engine, url, perf_table.append(engine, tables[0], ROWS + i * MORE + 1, ROWS + (i + 1) * MORE))
    finally:
        perf_table.run(engine, url, [perf_table.drop(engine, t).rstrip(";") for t in tables])


def count(binary: Path, engine: str, case: Case) -> dict[str, list[int]] | None:
    """What each step of `case` sent, in the order of `WHAT`; None when the engine has no such mode, which the first command says before it connects."""
    with _source(engine, case) as (config, url, tables, change):
        work, database, target = Path(tempfile.mkdtemp(prefix="rivet-oracle-counts-")), registry.mint("counts"), None
        _state_sql(f"CREATE DATABASE {database} TEMPLATE {_migrated(binary)}")
        source, via = proxied(engine, url, CuttingProxy, exact=True)
        state, state_via = proxied("postgres", _state_url(database))
        try:
            if case.loads:
                target = perf_load.target()
                target.empty()
                target.point(config, perf_load.key(engine))
                config["load"]["pk"] = case.pk or config["load"]["pk"]
            names = {"id": perf_table.native(engine, "id"), "updated_at": perf_table.native(engine, "updated_at"), "table": tables[0], "tables": " ".join(tables)}
            (work / "c.yaml").write_text(json.dumps(_filled(config, names)))
            env = {**perf_load._env(via), "RIVET_STATE_URL": state_via}
            out: dict[str, list[int]] = {}

            def asked(start: bool = False) -> list[int]:
                """Every count so far; the connections alive at once are counted anew from a `start`."""
                for proxy in (source, state) if start else ():
                    proxy.peak = 0
                return [source.accepted, source.peak, source.requests, state.accepted, state.peak, state.requests, *((target.warehouse.requests, target.store.requests) if target else ())]

            for i, step in enumerate(case.steps):
                if step.adds:
                    change(i)
                source.cut, before = step.cut, asked(start=True)
                p = run([str(binary), *str(_filled(step.args, names)).split()], cwd=work, env=env, timeout=120)
                sent = [b - a for a, b in zip(before, asked())]
                if p.returncode and not any(sent) and not i:
                    return None
                if p.returncode != step.exit or source.cut:
                    raise RuntimeError(f"`rivet {step.args}` ended with {p.returncode}, {step.exit} expected{', its connection was not cut' if source.cut else ''}: {p.why[-500:]}")
                out[step.name] = sent
            return out
        finally:
            source.close()
            state.close()
            if target:
                target.close()
            _state_sql(f"DROP DATABASE {database} WITH (FORCE)")
            shutil.rmtree(work, ignore_errors=True)


def counted(binary: Path, engine: str, cases: list[str]) -> dict[str, list[int]]:
    """`case: step` → what it sent, for every one of `cases` the engine has."""
    _migrated(binary)
    with ThreadPoolExecutor(WORKERS) as pool:
        found = pool.map(lambda name: (name, count(binary, engine, CASES[name])), cases)
        return {f"{name}: {step}": sent for name, steps in found for step, sent in (steps or {}).items()}


def over(limits: dict[str, dict], now: dict[str, list[int]]) -> dict[str, list[str]]:
    """`case: step` → every count above its limit; a step that only the run or only the record has is there too."""
    out = {k: ["it has no recorded limit"] for k in now if k not in limits} | {k: ["it was not counted"] for k in limits if k not in now}
    for key in now.keys() & limits.keys():
        if worse := [f"{n} {what}, the limit is {top}" for n, top, what in zip(now[key], limits[key]["limit"], WHAT) if n > top]:
            out[key] = worse
    return out


def above_release(row: dict) -> list[str]:
    """Each count whose limit is still above the release's, with the step that lowers it."""
    return [f"{what} {top}, {RELEASED} sends {old} (step {step})" for what, top, old, step in zip(WHAT, row["limit"], row.get(RELEASED, row["limit"]), LOWERED_BY) if top > old]


def check(binary: Path, engine: str) -> int:
    """Count every case and print what is above its limit; a case over its limit is counted again, and only what is over every time fails."""
    limits = read_yaml(RECORD)[engine]
    now = counted(binary, engine, list(CASES))
    for _ in range(REPEATS - 1):
        if again := {k.partition(": ")[0] for k in over(limits, now) if k in now}:
            for key, sent in counted(binary, engine, sorted(again)).items():
                now[key] = [min(a, b) for a, b in zip(now.get(key, sent), sent)]
    worse = over(limits, now)
    lower = {k: sent for k, sent in now.items() if k in limits and any(n < top for n, top in zip(sent, limits[k]["limit"]))}
    print(f"{engine}: {len(now)} commands counted, {len(worse)} over the limit, {len(lower)} below it, {sum(1 for r in limits.values() if above_release(r))} limits still above {RELEASED}")
    for key, why in sorted(worse.items()):
        print(f"  {engine}, {key}: {'; '.join(why)}")
    for key, sent in lower.items():
        print(f"  {engine}, {key}: {sent}, recorded {limits[key]['limit']}: lower it with --write")
    return 1 if worse else 0


def _usual(binary: Path, engine: str) -> dict[str, list[int]]:
    """The highest of `REPEATS` counts of every case: the exports of one pool meet at the state store in no fixed order, which is one request more or less."""
    runs = [counted(binary, engine, list(CASES)) for _ in range(REPEATS)]
    return {k: [max(v) for v in zip(*(r[k] for r in runs))] for k in runs[0]}


def write(binary: Path, engines: tuple[str, ...], released: Path | None) -> None:
    """Record the counts of `binary`; where one is above the release's, the release's stay beside it."""
    record = read_yaml(RECORD) if RECORD.exists() else {}
    with ThreadPoolExecutor() as pool:
        new, old = (list(pool.map(functools.partial(_usual, b), engines)) if b else [] for b in (binary, released))
    for i, engine in enumerate(engines):
        then = old[i] if old else {k: r[RELEASED] for k, r in record[engine].items() if RELEASED in r}
        rows = {k: {"limit": sent, RELEASED: then.get(k, sent)} for k, sent in new[i].items()}
        record[engine] = {k: r if above_release(r) else {"limit": r["limit"]} for k, r in rows.items()}
    lines = [f"# {', '.join(WHAT)} of each command, the last two where it loads; `{RELEASED}` stands beside a limit that is above that release.",
             "# Written by python -m dev.release_oracle.request_counts ENGINE BINARY --write; read by the jobs `Tests (check equals run, ENGINE)`."]
    for name in (e for e in SOURCE_ENGINES if e in record):
        lines += [f"{name}:", *(f"  {json.dumps(k)}: {json.dumps(r)}" for k, r in record[name].items())]
    RECORD.write_text("\n".join(lines) + "\n")


def _stand() -> None:
    """Name the stand's servers where the environment does not."""
    for var, url in {**{f"RIVET_ORACLE_{e.upper()}_URL": u for e, u in property_no_silent_null.STAND.items()},
                     **{perf_matrix.url_var("cdc", e): u for e, u in property_no_silent_null_cdc.CDC_STAND.items()}}.items():
        os.environ.setdefault(var, url)
    s3_make_bucket(perf_load.STORE["url"], perf_load.BUCKET, perf_load.MINIO_ACCESS_KEY, perf_load.MINIO_SECRET_KEY)


def self_test() -> None:
    """A count above its limit, a command without a limit and one that was not counted are each found; the record holds every engine and case, and its numbers are the written ones."""
    limits = {"a: run": {"limit": [1, 1, 20, 3, 3, 100]}, "b: run": {"limit": [1, 1, 5, 1, 1, 9], RELEASED: [1, 1, 5, 1, 1, 7]}}
    same = {"a: run": [1, 1, 20, 3, 3, 100], "b: run": [1, 1, 5, 1, 1, 9]}
    assert over(limits, same) == {} and over(limits, same | {"a: run": [0, 0, 19, 3, 3, 100]}) == {}
    assert over(limits, same | {"a: run": [1, 2, 20, 3, 3, 101]}) == {"a: run": ["2 source connections at once, the limit is 1", "101 state requests, the limit is 100"]}
    assert set(over(limits, {"a: run": [1, 1, 20, 3, 3, 100], "c: run": [1] * 6})) == {"b: run", "c: run"}
    assert above_release(limits["b: run"]) == [f"state requests 9, {RELEASED} sends 7 (step 3)"] and not above_release(limits["a: run"])
    ask = [b"\0" * 12 + (2013).to_bytes(4, "little") + b"\0" * 10 + name + b"\0" for name in (b"hello", b"find", b"getMore")]
    wire, counter = b"".join((len(m) + 4).to_bytes(4, "little") + m[4:] + b"\0" * 4 for m in ask), _MongoRequests()
    assert sum(counter.client(wire[i:i + 7]) for i in range(0, len(wire), 7)) == 2, "two commands beside a `hello`, however the bytes arrive"
    proxied("", "http://127.0.0.1:1")[0].close()
    record = read_yaml(RECORD)
    assert tuple(record) == SOURCE_ENGINES, f"{RECORD.name} holds {tuple(record)}"
    counted_cases = {k.partition(": ")[0] for rows in record.values() for k in rows}
    assert counted_cases == set(CASES), f"{counted_cases ^ set(CASES)} is a case without a limit or a limit without a case"
    for engine, rows in record.items():
        for key, row in rows.items():
            assert len(row["limit"]) == (len(WHAT) if CASES[key.partition(": ")[0]].loads else len(WHAT) - 2), f"{engine}, {key}: {row}"
            assert (RELEASED in row) == bool(above_release(row)), f"{engine}, {key}: {RELEASED} stands beside a limit that is not above it"


def main(argv: list[str]) -> int:
    """Count one engine or all of them, against the record or into it."""
    if argv == ["--self-test"]:
        self_test()
        return 0
    engines = SOURCE_ENGINES if argv[0] == "all" else (argv[0],)
    binary, more = Path(argv[1]).resolve(), argv[2:]
    _stand()
    for b in (binary, *map(Path, more[1:])):
        _migrated(b.resolve())
    try:
        if more[:1] == ["--write"]:
            write(binary, engines, Path(more[1]).resolve() if more[1:] else None)
            return 0
        with ThreadPoolExecutor() as pool:
            return max(pool.map(functools.partial(check, binary), engines))
    finally:
        for b in {binary, *(Path(m).resolve() for m in more[1:])}:
            _state_sql(f"DROP DATABASE IF EXISTS {_migrated(b)} WITH (FORCE)")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
