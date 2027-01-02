"""What one run of this binary costs its source and its own memory, held to the values recorded in docs/bench/perf-reference.json."""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import urllib.parse
from collections.abc import Callable
from pathlib import Path

from ..pytools import registry
from ..pytools.engines import Engine
from ..pytools.per_engine import PerEngine
from . import perf_matrix, perf_stream, perf_table
from .core import ROOT, Ledger, rivet_bin
from .live_owners import SOURCE_ENGINES
from .perf import MIB, REPS, ROWS, Sample, _best, _cells, _CountingProxy, _MongoRequests, _PgRequestsButIdle, _PgRequests, _timed, _tolerance, _Turns, harness_read
from .regression import HARM_GRADED

RECORD = ROOT / "docs" / "bench" / "perf-reference.json"
SMALL_TABLES, SMALL_ROWS = 20, 2_000
EXACT = ("connections", "at_once", "requests")
MANY = f"full-{SMALL_TABLES}-tables"
PATHS = {"reference": ("full", MANY, "keyset"), "cdc-reference": ("cdc",)}


class Steady(PerEngine):
    """How steady equal runs are on one engine, by path: the further `requests` a run may send and the metrics that say nothing; `requests` counts them on the wire, `exact` without what a driver sends on a timer."""

    requests: type[_Turns] | type[_PgRequests] = _Turns
    exact: type[_Turns] | type[_PgRequests] | type[_MongoRequests] = _Turns
    request_slack: dict[str, int] = {}
    unstable: dict[str, tuple[str, ...]] = {}


class PostgresSteady(Steady):
    """Its wire protocol names a request."""

    engine = "postgres"
    requests, exact = _PgRequests, _PgRequestsButIdle


class MySqlSteady(Steady):
    """Equal runs are equal."""

    engine = "mysql"


class SqlServerSteady(Steady):
    """Equal runs are equal."""

    engine = "mssql"


class OracleSteady(Steady):
    """LogMiner and the parsing of many tables read a different number of blocks each time."""

    engine = "oracle"
    request_slack = {"cdc": 5}
    unstable = dict.fromkeys(("cdc", MANY), ("oracle_logical_reads",))


class MongoSteady(Steady):
    """The driver checks its servers on a timer."""

    engine = "mongo"
    exact = _MongoRequests
    request_slack = dict.fromkeys(("full", MANY, "cdc"), 5)


def _key(engine: str) -> str:
    """The key column as the exported files name it."""
    return perf_table.native(engine, Engine.of(engine).row_key)


def proxied[P: _CountingProxy](engine: str, url: str, kind: type[P] = _CountingProxy, exact: bool = False) -> tuple[P, str]:
    """A counting proxy of `kind` in front of `url`, and `url` through it; `engine` is empty for a server that is no source."""
    u = urllib.parse.urlsplit(url)
    steady = Steady.of(engine) if engine else Steady
    proxy = kind((u.hostname or "127.0.0.1", u.port or 0), steady.exact if exact else steady.requests)
    login = u.netloc.rpartition("@")[0]
    return proxy, urllib.parse.urlunsplit(u._replace(netloc=(f"{login}@" if login else "") + f"127.0.0.1:{proxy.port}"))


def config(engine: str, tables: list[str], keyset: bool) -> dict[str, object]:
    """One export a table, read whole or by its key."""
    mode = {"mode": "chunked", "chunk_by_key": _key(engine)} if keyset else {"mode": "full"}
    return {"source": perf_stream.source(engine), "exports": [
        {"name": f"e{i}", "table": t, **mode, "format": "parquet", "destination": {"type": "local", "path": f"./output/e{i}/"}}
        for i, t in enumerate(tables)]}


def _costs(engine: str, samples: list[Sample], counted: list[dict[str, int]]) -> dict[str, int]:
    """The smallest value of each metric over the measured runs, leaving out a run whose cursors Oracle dropped before they were read; a failed run raises."""
    best = _best(samples)
    if best is None or not best.ok:
        raise RuntimeError(f"a run failed: {best.why if best else 'none measured'}")
    most = max(s.harm.get("oracle_rows_processed", 0) for s in samples)
    whole = [s for s in samples if s.harm.get("oracle_rows_processed", 0) >= 0.9 * most]
    return {m: min(c[m] for c in counted) for m in EXACT} | {
        m: min(s.harm[m] for s in whole) for m in best.harm if m in HARM_GRADED.get(engine, ())} | {"peak_rss_mb": best.rss // MIB}


def _counted(proxy: _CountingProxy, work: Callable[[], Sample]) -> tuple[Sample, dict[str, int]]:
    """`work`, and what it sent through `proxy`."""
    before = proxy.accepted, proxy.requests
    proxy.peak = 0
    sample = work()
    return sample, {"connections": proxy.accepted - before[0], "at_once": proxy.peak, "requests": proxy.requests - before[1]}


def _batch(binary: Path, engine: str, url: str, path: str) -> dict[str, int]:
    """The costs of one plain export path; the last run has to hold every row."""
    from .upgrade import _declared

    many = path.endswith("-tables")
    names = [registry.mint("perfref") for _ in range(SMALL_TABLES)] if many else [perf_table.native(engine, perf_table.table())]
    rows = SMALL_ROWS if many else ROWS
    proxy, via = proxied(engine, url)
    work = Path(tempfile.mkdtemp(prefix="rivet-oracle-reference-"))
    try:
        statements = [s for t in names for s in perf_table.create(engine, t, rows)] if many else []
        if why := perf_table.run(engine, url, statements) if many else perf_table.unfit(engine, url):
            raise RuntimeError(why)
        (work / "c.yaml").write_text(json.dumps(config(engine, names, path == "keyset")))
        runs = []
        for _ in range(REPS + 1):
            shutil.rmtree(work / "output", ignore_errors=True)
            for f in work.glob(".rivet_state.db*"):
                f.unlink()
            runs.append(_counted(proxy, lambda: _timed(binary, work, {"RIVET_PERF_URL": via, **perf_stream.NO_STATE}, "run", "-c", "c.yaml",
                                                       probe=harness_read(engine, url), own="perfref" if many else names[0])))
        costs = _costs(engine, [s for s, _ in runs[1:]], [c for _, c in runs[1:]])
        key = _key(engine)
        for i in range(len(names)):
            got = _declared(work / "output" / f"e{i}", f"SELECT count(DISTINCT {key}) FROM {{parts}}")
            if not got or got[0][0] != rows:
                raise RuntimeError(f"{path}: export {i} delivered {got[0][0] if got else 0} of {rows} rows")
        return costs
    finally:
        proxy.close()
        shutil.rmtree(work, ignore_errors=True)
        if many:
            perf_table.run(engine, url, [perf_table.drop(engine, t).rstrip(";") for t in names])


def _cdc(binary: Path, engine: str, url: str) -> dict[str, int]:
    """The costs of one steady CDC run over a set of changes; every inserted row has to be delivered."""
    each, runs = perf_stream.CHANGES, []
    proxy, via = proxied(engine, url)
    try:
        with perf_stream.stream(engine, url) as s:
            reader = s.reader(via)
            reader.run(binary)
            for i in range(REPS + 1):
                s.change(1 + i * each, each)
                s.fresh()
                runs.append(_counted(proxy, lambda: _timed(binary, reader.work, reader.env, "run", "-c", "c.yaml", probe=harness_read(engine, url), own=s.own)))
            if (held := reader.delivered()) != (REPS + 1) * each:
                raise RuntimeError(f"cdc delivered {held} of {(REPS + 1) * each} inserted rows")
            return _costs(engine, [s for s, _ in runs[1:]], [c for _, c in runs[1:]])
    finally:
        proxy.close()


def measure(binary: Path, engine: str, url: str, path: str) -> dict[str, int]:
    """The costs of `path` on `engine`, without a counter that moves many times over between equal runs."""
    costs = _cdc(binary, engine, url) if path == "cdc" else _batch(binary, engine, url, path)
    return {m: v for m, v in costs.items() if m not in Steady.of(engine).unstable.get(path, ())}


def bound(engine: str, path: str, metric: str, recorded: int) -> int:
    """The most a run may show against `recorded`: nothing more for a count (5 requests more on MongoDB, whose driver checks its servers on a timer, and on Oracle CDC, where equal runs differ by one), the perf stage's tolerance for the rest."""
    if metric in EXACT:
        return recorded + (Steady.of(engine).request_slack.get(path, 0) if metric == "requests" else 0)
    if metric == "peak_rss_mb":
        return int(recorded * _tolerance(os.environ.get("RIVET_PERF_RSS_TOL") or "1.3")) + 16
    return int(recorded * _tolerance(os.environ.get("RIVET_HARM_TOL") or "1.25")) + int(os.environ.get("RIVET_HARM_SLACK") or "200")


def verdict(engine: str, path: str, recorded: dict[str, int], now: dict[str, int]) -> list[str]:
    """Every metric above its bound, and every one that only one side has."""
    return [f"{m} {now[m]} > {bound(engine, path, m, v)} (recorded {v})" for m, v in recorded.items() if m in now and now[m] > bound(engine, path, m, v)] + [
        f"{m} {now[m]} has no recorded value" for m in now if m not in recorded] + [
        f"{m} was not measured (recorded {v})" for m, v in recorded.items() if m not in now]


def _missing(engine: str, path: str) -> str:
    """Why `engine` has no `path`; empty when it has one."""
    gap = perf_matrix.NO_PATH.get((path, engine))
    return gap.reason if gap else ""


def verify_perf_reference(led: Ledger) -> None:
    """Every path of every engine against its recorded costs."""
    led.phase("Perf reference: connections, requests, reads and memory of this binary against the recorded values")
    recorded = json.loads(RECORD.read_text())["engines"]
    scenario = perf_matrix.SCENARIO
    for stage, engine, url, path in ((s, e, u, p) for s, paths in PATHS.items() for e, u in _cells(led, s) for p in paths):
        cell, label = f"{stage}-{path}", f"perf reference[{engine}/{path}]"
        if reason := _missing(engine, path):
            led.not_applicable(engine, "-", scenario, cell, reason)
            continue
        try:
            now = measure(rivet_bin(), engine, url, path)
            worse = verdict(engine, path, recorded.get(engine, {}).get(path, {}), now)
        except RuntimeError as e:
            now, worse = {}, [str(e)]
        shown = " ".join(f"{m} {v}/{recorded.get(engine, {}).get(path, {}).get(m, '-')}" for m, v in now.items())
        if worse:
            led.failed(engine, "-", scenario, cell, f"{label}: {'; '.join(worse)}", shown)
        else:
            led.passed(engine, "-", scenario, cell, f"{label}: this/recorded {shown}", shown)


def main(argv: list[str]) -> int:
    """`perf_reference BINARY [ENGINE…]`: measure the paths and write them to the record."""
    whole = json.loads(RECORD.read_text()) if RECORD.exists() else {"engines": {}}
    for engine in argv[1:] or SOURCE_ENGINES:
        for stage, path in ((s, p) for s, paths in PATHS.items() for p in paths if not _missing(engine, p)):
            costs = measure(Path(argv[0]).resolve(), engine, os.environ[perf_matrix.url_var(stage, engine)], path)
            print(engine, path, costs, flush=True)
            whole["engines"].setdefault(engine, {})[path] = costs
    RECORD.write_text(json.dumps(whole, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
