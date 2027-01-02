"""Performance and resources, this binary against the PREVIOUS release, off the happy path too.

`release_regression` times one PostgreSQL keyset export; `harm_regression` compares what a
batch export costs the source. Neither sees CDC, an incremental delta, a crash resume or
any engine but the one. A 3× slower CDC drain, or a resume that re-reads the table, would
ship through every correctness check.

Per path, each binary runs from its own directory and state: one warm-up, then three
measured runs; the MINIMUM of each metric is compared (other activity only ever adds).
A batch path whose warm-up took under a second gets nine: its wall has two modes about
0.1 s apart on either binary, the slow one in 6 to 9 runs of 10 (measured, v0.31.0
against itself), so one side's minimum can be the slow mode beside the other's fast one.
That is also why the wall has a second bound: a best run no slower than the previous
release's MEDIAN run did not reach its floor, and is not a regression.

  wall   seconds                  ≤ prev × RIVET_PERF_WALL_TOL (1.5) + 0.1 s, or ≤ prev's median run
  cpu    user + sys seconds       ≤ prev × RIVET_PERF_CPU_TOL (1.3) + 0.05 s
  rss    peak resident bytes      ≤ prev × RIVET_PERF_RSS_TOL (1.3) + 16 MiB
  harm   the engine's graded      ≤ prev × RIVET_HARM_TOL (1.25) + RIVET_HARM_SLACK (200)
         source counters
  loss   a worked harm metric      ≥ prev / RIVET_LOSS_RATIO (4), else the counter is read as having lost the run

`batch-conns-full` / `batch-conns-keyset` do the same for one batch run on the previous
release's init config.

`cdc-conns` counts the connections one steady-state CDC run opens on the source, through
a loopback proxy the harness owns (a server counter also counts the stand's healthchecks):
at most what CdcConnections says, and never more than the previous release.

`cdc-conns-tables` counts them over one table and over four, each with a binary column: a
further table opens no more connections than it did in the previous release.

`cdc-snapshot`: a first CDC run with `initial: snapshot` over a captured table of as many rows as
`rivet_perf`, each repetition on a fresh stream; complete when it holds every id.

`load` / `load-delta` / `compact`: BigQuery, the previous init's incremental config, both
binaries; the compacted base must hold every source id.

`load-clickhouse`, `-delta`, `-cdc` (perf_load.py): `rivet load` from MinIO into ClickHouse, per
source engine. A load is mostly waiting, so the requests to the store and to ClickHouse are
counted too, and may not exceed those of an earlier release.

`parallel-exports-8`: the previous release's init over eight tables, run with
`--parallel-exports` — the concurrency a generated config offers (init never writes
`parallel:` for a keyset table, so the per-export parallel runners are unreachable from it).

Paths: batch `full`, keyset (`chunked`), an incremental delta of a quarter of the table and a
crash→resume over `rivet_perf` (perf_table.py) per source engine whose `init` writes the mode;
per source engine a CDC drain of 100,000 changed rows of the same shape (perf_stream.py), the
same drain with the transaction buffer capped so it spills, a resume after a crash between flush
and ack, and the same changes spread over twenty tables. Configs for batch come from the oldest
compared release's `rivet init`.

Every path but the connection counts and BigQuery is also compared, with the same tolerances, with
one PINNED release (RIVET_PERF_PINNED_BIN): a cost that grows a little in each release stays within
the previous one's tolerance for ever, and turns red against the pinned one.
"""

from __future__ import annotations

import abc
import os
import re
import shutil
import statistics
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import NamedTuple

from ..pytools import registry
from ..pytools.per_engine import PerEngine
from .core import Ledger, SkipCause, port_of, rivet_bin, run
from .live_owners import SOURCE_ENGINES
from .regression import (
    C_LOCALE,
    HARM_GRADED,
    _TIME_BIN,
    _is_bsd_time,
    _last_run_harm,
    _parse_rss,
    _parse_wall,
    _require_prev_binary,
    _tolerance,
    absent_release_binary,
)
from . import perf_matrix, perf_stream, perf_table
from .engines import sql as _sql
from .upgrade import _declared, _seed

__all__ = ["verify_perf_regression"]

SCEN = perf_matrix.SCENARIO
ROWS = perf_table.row_count()
DELTA = ROWS // 4
CDC_CHANGES = 20_000
REPS = 3
SHORT_WALL = 1.0
SHORT_REPS = 9
MIB = 1024 * 1024
# ratchet-pin: cdc-connection-ceiling (review 2027-02-01) sum
class CdcConnections(PerEngine):
    """The connections a bounded CDC run may open: one for metadata and the change stream."""

    most = 2


class PostgresConnections(CdcConnections):
    """The default."""

    engine = "postgres"


class MySqlConnections(CdcConnections):
    """One more asks for the charset of a table with a binary column."""

    engine = "mysql"
    most = 3


class SqlServerConnections(CdcConnections):
    """The default."""

    engine = "mssql"


class OracleConnections(CdcConnections):
    """The default."""

    engine = "oracle"


class MongoConnections(CdcConnections):
    """Each client of the driver adds its own monitoring connections."""

    engine = "mongo"
    most = 6
# ratchet-pin: end


# A batch run needs one metadata connection plus the data read; the chunk planner probes on the first.
BATCH_CONN_CEILING = {  # ratchet-pin: batch-connection-ceiling (review 2027-02-01) sum
    "full": 2, "chunked": 2,
}  # ratchet-pin: end


@dataclass(frozen=True)
class Sample:
    """One measured run, or the per-metric minimum of several with their median wall as `typical`."""

    ok: bool
    wall: float
    cpu: float
    rss: int
    harm: dict[str, int]
    typical: float = 0.0
    why: str = ""
    asked: dict[str, int] = field(default_factory=dict)


def _cpu(text: str) -> float | None:
    """user + sys seconds from either `/usr/bin/time` dialect; None for a report without them."""
    m = re.search(r"([\d.]+) real\s+([\d.]+) user\s+([\d.]+) sys", text)
    if m:
        return float(m.group(2)) + float(m.group(3))
    u = re.search(r"User time \(seconds\): (\d+\.\d+)$", text, re.M)
    s = re.search(r"System time \(seconds\): (\d+\.\d+)$", text, re.M)
    return float(u.group(1)) + float(s.group(1)) if u and s else None


def _pg_counters(url: str) -> dict[str, int] | None:
    """The source's own harm counters, read by the harness, never rivet's report; the tuples are summed over its tables without pg_description, which the stand's own healthcheck scans every few seconds."""
    from .cdc import _psql

    time.sleep(1.1)  # a backend's statistics are published up to a second after it idles
    p = _psql(url, sql="SELECT (SELECT sum(seq_tup_read) FROM pg_stat_all_tables WHERE relname <> 'pg_description') + (SELECT sum(idx_tup_read) FROM pg_stat_all_indexes), "
                       "(SELECT sum(idx_tup_fetch) FROM pg_stat_all_tables), temp_files FROM pg_stat_database WHERE datname = current_database();")
    vals = [v for v in (p.stdout or "").replace("|", " ").split() if v.lstrip("-").isdigit()]
    if not p.ok or len(vals) < 3:
        return None
    return dict(zip(("pg_tup_returned", "pg_tup_fetched", "pg_temp_files"), map(int, vals[-3:])))




def _mysql_counters(url: str) -> dict[str, int] | None:
    """The MySQL server's own `SHOW GLOBAL STATUS` harm counters, read by the harness; None when it did not answer."""
    from .cdc import _mysql

    names = {"Innodb_rows_read": "mysql_innodb_rows_read", "Handler_read_rnd_next": "mysql_handler_read_rnd_next",
             "Created_tmp_disk_tables": "mysql_created_tmp_disk_tables"}
    quoted = ", ".join(f"'{n}'" for n in names)
    p = _mysql(url, f"SHOW GLOBAL STATUS WHERE Variable_name IN ({quoted});")
    got = {names[k]: int(v) for k, v in (line.split() for line in (p.stdout or "").splitlines() if len(line.split()) == 2)
           if k in names and v.isdigit()}
    return got if p.ok and len(got) == len(names) else None


def _mongo_counters(url: str) -> dict[str, int] | None:
    """The MongoDB server's own `serverStatus` scan counters, read by the harness; None when it did not answer."""
    from .cdc import _mongosh

    p = _mongosh(url, "const q = db.serverStatus().metrics.queryExecutor; "
                      "print('~' + Number(q.scannedObjects) + '~' + Number(q.scanned));")
    cells = [line.split("~") for line in (p.stdout or "").splitlines() if line.startswith("~")]
    if not p.ok or not cells or len(cells[-1]) != 3 or not all(c.isdigit() for c in cells[-1][1:]):
        return None
    return {"mongo_docs_scanned": int(cells[-1][1]), "mongo_keys_scanned": int(cells[-1][2])}


def _mssql_reads(url: str, own: str) -> dict[str, int] | None:
    """Logical reads of each cached statement whose text names `own`, keyed by plan, offset and compilation; None when the DMV did not answer."""
    from .cdc import _sqlcmd

    p = _sqlcmd(url, q=(
        "SET NOCOUNT ON; SELECT CONCAT('~', CONVERT(varchar(130), qs.plan_handle, 1), '/', "
        "qs.statement_start_offset, '/', CONVERT(varchar(23), qs.creation_time, 121), '~', qs.total_logical_reads) FROM sys.dm_exec_query_stats qs "
        f"CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) t WHERE t.text LIKE '%{own}%' "
        "AND t.text NOT LIKE '%dm_exec_query_stats%'"))
    if not p.ok:
        return None
    cells = (line.strip().split("~") for line in (p.stdout or "").splitlines())
    return {c[1]: int(c[2]) for c in cells if len(c) == 3 and c[2].isdigit()}


def _oracle_reads(url: str, user: str) -> dict[str, int] | None:
    """Logical reads, disk reads and rows of every cursor `user` parsed, in any container, as CDB$ROOT's V$SQL holds them (LogMiner's queries run there), keyed by cursor and load; None when the view did not answer."""
    from .value_diff import _oracle_cursor

    if not user:
        return None
    try:
        with _oracle_cursor(url) as cur:
            cur.execute("ALTER SESSION SET CONTAINER = CDB$ROOT")
            cur.execute("SELECT con_id, sql_id, child_number, loads, last_load_time, buffer_gets, disk_reads, rows_processed FROM v$sql "
                        "WHERE parsing_schema_name = :u", u=user)
            fetched = cur.fetchall()
    except Exception:
        return None
    return {f"{metric}@{con_id}/{sql_id}/{child}/{loads}/{loaded}": int(v)
            for con_id, sql_id, child, loads, loaded, *vals in fetched for metric, v in zip(ORACLE_METRICS, vals)}


ORACLE_METRICS = ("oracle_logical_reads", "oracle_disk_reads", "oracle_rows_processed")


def _grown(before: dict[str, int], after: dict[str, int]):
    """Each cached statement's growth between two readings: a statement gone from `after` takes nothing away, and one whose counter went down was compiled again and restarted at zero, so its growth is its total."""
    return ((k, v - before.get(k, 0) if v >= before.get(k, 0) else v) for k, v in after.items())


def _mssql_delta(before: dict[str, int], after: dict[str, int], reported: dict[str, int]) -> dict[str, int]:
    """Rivet's report with its SQL Server logical reads replaced by the plan cache's growth."""
    return reported | {"mssql_logical_reads": sum(g for _, g in _grown(before, after))}


def _oracle_delta(before: dict[str, int], after: dict[str, int], reported: dict[str, int]) -> dict[str, int]:
    """The V$SQL growth of every cursor the login parsed, summed per metric."""
    out = dict.fromkeys(ORACLE_METRICS, 0)
    for k, g in _grown(before, after):
        out[k.split("@", 1)[0]] += g
    return out


def _login(url: str) -> str:
    """The upper-cased login of a database URL, as Oracle names a parsing schema."""
    from urllib.parse import unquote, urlparse

    return unquote(urlparse(url).username or "").upper()


class Counter(PerEngine):
    """How the harness reads one engine's own count of rivet's reads: where, what, and how two readings become a harm.

    `cached` metrics come from a server cache that evicts, so a reading can lose a run's growth;
    `worked` are the cached metrics a run that read the source must raise (not disk reads: a warm
    buffer cache reads none); `session_connections` are those the driver opens for one session of rivet,
    and `steady_snapshot` says that the wall of a first CDC run can be compared.
    """

    cached: frozenset[str] = frozenset()
    worked: tuple[str, ...] = ()
    session_connections = 1
    steady_snapshot = True

    @property
    def metrics(self) -> tuple[str, ...]:
        """The metrics a measured run carries."""
        return HARM_GRADED[self.engine]

    def url(self, url: str) -> str:
        """Where the counters of the database behind `url` are read."""
        return url

    def user(self, url: str) -> str:
        """The login rivet connects as, for a counter scoped by it."""
        return ""

    @abc.abstractmethod
    def read(self, url: str, own: str, user: str) -> dict[str, int] | None:
        """One reading; None when the server did not answer."""

    def delta(self, before: dict[str, int], after: dict[str, int], reported: dict[str, int]) -> dict[str, int]:
        """The harm between two readings of a run that `reported` its own."""
        return {k: after[k] - before[k] for k in after}


class PostgresCounter(Counter):
    """The statistics of the database."""

    engine = "postgres"

    def url(self, url: str) -> str:
        """Past toxiproxy."""
        return upstream_url(url)

    def read(self, url: str, own: str, user: str) -> dict[str, int] | None:
        """The whole server's."""
        return _pg_counters(url)


class MySqlCounter(Counter):
    """The server's status."""

    engine = "mysql"

    def read(self, url: str, own: str, user: str) -> dict[str, int] | None:
        """The whole server's."""
        return _mysql_counters(url)


class SqlServerCounter(Counter):
    """The plan cache, which holds the logical reads of each statement."""

    engine = "mssql"
    metrics = worked = ("mssql_logical_reads",)
    cached = frozenset(metrics)

    def url(self, url: str) -> str:
        """Past toxiproxy."""
        return upstream_url(url)

    def read(self, url: str, own: str, user: str) -> dict[str, int] | None:
        """The statements that name `own`."""
        return _mssql_reads(url, own)

    def delta(self, before: dict[str, int], after: dict[str, int], reported: dict[str, int]) -> dict[str, int]:
        """The cache's growth in place of rivet's own count."""
        return _mssql_delta(before, after, reported)


class OracleCounter(Counter):
    """V$SQL, read as SYSTEM."""

    engine = "oracle"
    cached = frozenset(ORACLE_METRICS)
    worked = HARM_GRADED["oracle"]

    def url(self, url: str) -> str:
        """The administrator's login."""
        return os.environ.get("RIVET_ORACLE_SYSTEM_URL", "")

    def user(self, url: str) -> str:
        """The schema that parses rivet's statements."""
        return _login(url)

    def read(self, url: str, own: str, user: str) -> dict[str, int] | None:
        """The cursors `user` parsed."""
        return _oracle_reads(url, user)

    def delta(self, before: dict[str, int], after: dict[str, int], reported: dict[str, int]) -> dict[str, int]:
        """The growth of every cursor."""
        return _oracle_delta(before, after, reported)


class MongoCounter(Counter):
    """The server's status; the driver opens two monitoring connections beside the one that reads."""

    engine = "mongo"
    session_connections = 3
    steady_snapshot = False

    def read(self, url: str, own: str, user: str) -> dict[str, int] | None:
        """The whole server's."""
        return _mongo_counters(url)


COUNTERS = Counter.every()


class Probe(NamedTuple):
    """The engine whose counter the harness reads, the URL it reads it at and the login rivet connects as."""

    engine: str
    url: str
    user: str = ""


def harness_read(engine: str, url: str) -> Probe | None:
    """The probe that reads this engine's harm counters, None when rivet's own report grades (an engine with no `COUNTERS` entry)."""
    counter = COUNTERS.get(engine)
    return Probe(engine, counter.url(url), counter.user(url)) if counter else None


def upstream_url(url: str) -> str:
    """`url` with toxiproxy's listen port swapped for the database's: the counters live upstream, and the proxy container runs no client."""
    from .failure import PG_TOXI_UPSTREAM, PG_TOXI_URL

    if port_of(url) != port_of(PG_TOXI_URL):
        return url
    return re.sub(rf":{port_of(url)}(?=/|$)", f":{PG_TOXI_UPSTREAM.rsplit(':', 1)[1]}", url, count=1)


def source_counters(probe: Probe | None, own: str) -> dict[str, int] | None:
    """The source's own harm counters behind `probe`, scoped by `own` or the probe's login where the counter is; None when it did not answer or there is no probe."""
    return COUNTERS[probe.engine].read(probe.url, own, probe.user) if probe and probe.url else None


def measured_harm(probe: Probe | None, before: dict[str, int] | None, after: dict[str, int] | None,
                  reported: dict[str, int]) -> dict[str, int] | None:
    """The run's harm from two `source_counters` readings; rivet's own report only without a probe, and None when a reading did not answer, saw nothing, or counted no work on a `worked` metric."""
    if probe is None:
        return reported
    if before is None or not after:
        return None
    counter = COUNTERS[probe.engine]
    harm = counter.delta(before, after, reported)
    return None if any(harm.get(m, 0) <= 0 for m in counter.worked) else harm


CACHED_HARM = frozenset().union(*(c.cached for c in COUNTERS.values()))


def _timed(binary: Path, cwd: Path, env: dict[str, str], *args: str, probe: Probe | None = None,
           own: str = "") -> Sample:
    """`binary args…` under `/usr/bin/time` in `cwd`: wall, CPU, peak RSS and the run's harm.

    With a `probe` URL the harm is the source's own counter delta over the run
    (`source_counters`); rivet's self-report changed meaning between releases (#312) and its
    SQL Server reads are a clamped server-wide sum, so neither can be compared.
    """
    flag = "-l" if _is_bsd_time() else "-v"
    before = source_counters(probe, own)
    p = run([str(_TIME_BIN), flag, str(binary), *args], timeout=None, env={**env, **C_LOCALE}, cwd=cwd)
    harm = measured_harm(probe, before, source_counters(probe, own), _last_run_harm(cwd))
    why = (f"exit {p.returncode}" if p.returncode else
           "" if harm is not None else f"harm not measured: no counters from {probe.url.rsplit('@', 1)[-1] or probe.engine}")
    return sample_of(p.stderr, why, harm)


def sample_of(report: str, why: str, harm: dict[str, int] | None) -> Sample:
    """The sample one `/usr/bin/time` report gives; a report without a wall, a CPU time or a peak RSS is a failed sample."""
    wall, cpu, rss = _parse_wall(report), _cpu(report), _parse_rss(report)
    lost = [n for n, v in (("wall", wall), ("CPU", cpu), ("RSS", rss or None)) if v is None]
    why = why or (f"no {', '.join(lost)} in the report of {_TIME_BIN}" if lost else "")
    return Sample(not why, wall[1] if wall else 0.0, cpu or 0.0, rss, harm or {}, why=why)


def measured_reps(warm_up_wall: float) -> int:
    """How many measured runs follow a warm-up of this wall: SHORT_REPS under SHORT_WALL, else REPS."""
    return SHORT_REPS if warm_up_wall < SHORT_WALL else REPS


def _ran(s: Sample | None) -> bool:
    """A sample that measured a run; a failed one carries its `why`."""
    return s is not None and s.ok


def _best(samples: list[Sample]) -> Sample | None:
    """The per-metric minimum over successful samples, the median for the plan-cache metric; the first failed sample (with its `why`) when any run failed, None when there are none."""
    if not samples:
        return None
    if not all(s.ok for s in samples):
        return next(s for s in samples if not s.ok)
    keys = set.intersection(*(set(s.harm) for s in samples)) if samples else set()
    harm = {k: (statistics.median_low if k in CACHED_HARM else min)(s.harm[k] for s in samples) for k in keys}
    return Sample(True, min(s.wall for s in samples), min(s.cpu for s in samples),
                  min(s.rss for s in samples), harm, statistics.median(s.wall for s in samples),
                  asked={k: min(s.asked[k] for s in samples) for k in samples[0].asked})


def perf_verdict(engine: str, prev: Sample, cur: Sample) -> list[str]:
    """The metrics on which `cur` regressed past `prev`'s tolerance (empty = none)."""
    wt = _tolerance(os.environ.get("RIVET_PERF_WALL_TOL") or "1.5")
    ct = _tolerance(os.environ.get("RIVET_PERF_CPU_TOL") or "1.3")
    rt = _tolerance(os.environ.get("RIVET_PERF_RSS_TOL") or "1.3")
    ht = _tolerance(os.environ.get("RIVET_HARM_TOL") or "1.25")
    hs = int(os.environ.get("RIVET_HARM_SLACK") or "200")
    worse = []
    # Absolute slack under the ratio: a 0.02 s CPU reading moves by a scheduler tick.
    if cur.wall > max(prev.wall * wt + 0.1, prev.typical):
        worse.append(f"wall {cur.wall:.2f}s > {prev.wall:.2f}s×{wt} and its median {prev.typical:.2f}s")
    if cur.cpu > prev.cpu * ct + 0.05:
        worse.append(f"cpu {cur.cpu:.2f}s > {prev.cpu:.2f}s×{ct}")
    if cur.rss > prev.rss * rt + 16 * MIB:
        worse.append(f"rss {cur.rss // MIB}MB > {prev.rss // MIB}MB×{rt}+16")
    for m in HARM_GRADED.get(engine, ()):
        if m in prev.harm and m in cur.harm and cur.harm[m] > prev.harm[m] * ht + hs:
            worse.append(f"{m} {cur.harm[m]} > {prev.harm[m]}×{ht}+{hs}")
    return worse + [f"{n} {cur.asked.get(n)} > {asked}" for n, asked in prev.asked.items() if cur.asked.get(n, asked + 1) > asked]


def implausibly_low(engine: str, prev: dict[str, int], cur: dict[str, int], floor: float = 0.0) -> list[str]:
    """The `worked` metrics on which `cur` is under 1/max(RIVET_LOSS_RATIO, floor) of `prev`: no measurement, never a pass."""
    raw = os.environ.get("RIVET_LOSS_RATIO") or "4"
    knob = _tolerance(raw)
    if not knob > 0 or knob == float("inf"):
        return [f"RIVET_LOSS_RATIO {raw!r} does not parse as a finite ratio above 0"]
    ratio = max(knob, floor)
    return [f"{m} {cur[m]} < {prev[m]}/{ratio:g}: either the counter lost the run's cursors or the run improved more than {ratio:g}x; "
            f"run again, and when the reading holds raise RIVET_LOSS_RATIO above {ratio:g}"
            for m in (COUNTERS[engine].worked if engine in COUNTERS else ())
            if m in prev and m in cur and cur[m] * ratio < prev[m]]


def unmeasured(engine: str, prev: Sample, cur: Sample, floor: float = 0.0) -> list[str]:
    """What the engine's harness counter did not carry: a metric a side lacks, or a worked one far under the previous release's, is no measurement, never a pass."""
    return [f"{m} not measured on {side}" for m in (COUNTERS[engine].metrics if engine in COUNTERS else ())
            for side, s in (("prev", prev), ("this", cur)) if m not in s.harm] + (
        implausibly_low(engine, prev.harm, cur.harm, floor))


def _grade(led: Ledger, engine: str, path: str, prev: Sample | None, cur: Sample | None,
           wall: bool = True, source: bool = True, pinned: dict[str, Sample | None] | None = None) -> None:
    """Record one path's verdict against the previous release and every `pinned` one; `wall=False` only shows the wall, `source=False` is a command that reads no source."""
    olds = {"prev": prev, **(pinned or {})}
    if not (_ran(cur) and all(map(_ran, olds.values()))):
        why = [f"{side} {'ok' if _ran(s) else (s.why if s is not None and s.why else 'failed')}"
               for side, s in (*olds.items(), ("this", cur))]
        led.failed(engine, "-", SCEN, path, f"perf[{engine}/{path}]: a run failed ({', '.join(why)})",
                   ", ".join(why))
        return
    worse = [f"{'' if name == 'prev' else f'against {name}: '}{w}" for name, old in olds.items() for w in (
        *(w for w in perf_verdict(engine, old, cur) if wall or not w.startswith("wall")),
        *(unmeasured(engine, old, cur, 0.0 if name == "prev" else float("inf")) if source else ()))]
    shown = "; ".join(f"{'' if name == 'prev' else f'{name}: '}{_shown(engine, old, cur)}" for name, old in olds.items())
    if worse:
        led.failed(engine, "-", SCEN, path, f"perf[{engine}/{path}]: {'; '.join(worse)}", shown)
    else:
        led.passed(engine, "-", SCEN, path, f"perf[{engine}/{path}]: this/prev {shown}", shown)


def _shown(engine: str, old: Sample, cur: Sample) -> str:
    """Every metric of the two samples, this one first."""
    counts = [f"{m} {cur.harm[m]}/{old.harm[m]}" for m in HARM_GRADED.get(engine, ()) if m in cur.harm and m in old.harm]
    counts += [f"{n} {cur.asked.get(n)}/{v}" for n, v in old.asked.items()]
    return " ".join([f"wall {cur.wall:.2f}/{old.wall:.2f}s cpu {cur.cpu:.2f}/{old.cpu:.2f}s rss {cur.rss // MIB}/{old.rss // MIB}MB", *counts])


def _grade_all(led: Ledger, engine: str, path: str, samples: dict[str, Sample | None], wall: bool = True, source: bool = True) -> None:
    """Grade the sample of "this" against every other, as `binaries` names them."""
    pinned = {name: s for name, s in samples.items() if name not in ("prev", "this")}
    _grade(led, engine, path, samples["prev"], samples["this"], wall, source, pinned)


def releases(led: Ledger, prev: Path) -> dict[str, Path]:
    """The releases this binary is compared with: the previous one, and the pinned one that stops a cost growing a little in each release; one when they are the same."""
    raw = os.environ.get("RIVET_PERF_PINNED_BIN", "")
    if not raw or not os.access(raw, os.X_OK):
        absent_release_binary(led, "all", "-", SCEN, "pinned release", "perf against the pinned release", f"RIVET_PERF_PINNED_BIN={raw!r} is not an executable file")
        return {"prev": prev}
    was, pinned = (run([str(b), "--version"]).stdout.strip() for b in (prev, Path(raw)))
    return {"prev": prev} if was == pinned else {"prev": prev, pinned: Path(raw).resolve()}


def binaries(olds: dict[str, Path]) -> dict[str, Path]:
    """The earlier releases and this binary, by the name a verdict calls them."""
    return {**olds, "this": rivet_bin()}


def _oldest(olds: dict[str, Path]) -> Path:
    """The release whose `init` writes the config every binary then runs."""
    return list(olds.values())[-1]


def _init_dir(prev: Path, root: Path, tag: str, url: str, table: str, mode: str) -> Path | None:
    """A directory holding the previous release's `init` config for `table` in `mode`."""
    d = root / tag
    d.mkdir(parents=True)
    p = run([str(prev), "init", "--source-env", "RIVET_PERF_URL", "--table", table, "--mode", mode,
             "-o", "c.yaml"], env={"RIVET_PERF_URL": url, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}, cwd=d)
    return d if p.ok else None


def _fresh(d: Path) -> None:
    """Drop a directory's output and state, keeping its config."""
    shutil.rmtree(d / "output", ignore_errors=True)
    for f in d.glob(".rivet_state.db*"):
        f.unlink()


def _batch_path(binary: Path, d: Path, url: str, engine: str, table: str, path: str) -> Sample | None:
    """Warm up, then the minimum of `measured_reps` measured runs of one batch path; every `incremental` run reads the same appended rows, from the state its `_baseline` kept."""
    env = {"RIVET_PERF_URL": url, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}
    samples: list[Sample] = []
    reps, i = REPS, -1
    while (i := i + 1) <= reps:
        _fresh(d)
        if path == "incremental":
            shutil.copytree(d / "before", d, dirs_exist_ok=True)
        if path == "resume":
            run([str(binary), "run", "-c", "c.yaml"], cwd=d, timeout=None,
                env={**env, "RIVET_TEST_PANIC_AT": "after_keyset_page:0"})
        s = _timed(binary, d, env, "run", "-c", "c.yaml", probe=harness_read(engine, url), own=table)
        if i:
            samples.append(s)
        else:
            reps = measured_reps(s.wall)
    # A fast run that read nothing is not a measurement: the last output holds every row.
    got, want = _declared(d / "output", f"SELECT count(DISTINCT {perf_table.key(engine)}) FROM {{parts}}"), DELTA if path == "incremental" else ROWS
    if not got or got[0][0] != want:
        return _failed(f"{got[0][0] if got else 0} of {want} ids delivered")
    return _best(samples)


def _baseline(binary: Path, d: Path, url: str) -> bool:
    """The first incremental run of `binary`, its state kept beside the config as `before`."""
    ok = run([str(binary), "run", "-c", "c.yaml"], env={"RIVET_PERF_URL": url, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}, cwd=d, timeout=None).ok
    (d / "before").mkdir()
    for f in d.glob(".rivet_state.db*"):
        shutil.copy2(f, d / "before")
    return ok


def _cells(led: Ledger, stage: str, matrix: dict[str, dict[str, perf_matrix.Cell]] | None = None):
    """The (engine, url) cells of `stage` to measure; every other cell is recorded: an unset URL as an env skip, a declared N/A as N/A, an engine the matrix lacks as a failure."""
    matrix = perf_matrix.PERF_MATRIX if matrix is None else matrix
    scen, store = perf_matrix.key(stage)
    for engine in SOURCE_ENGINES:
        if engine not in matrix.get(stage, {}):
            led.failed(engine, "-", scen, store, f"perf[{engine}/{stage}]: {perf_matrix.MISSING}", perf_matrix.MISSING)
            continue
        cell = matrix[stage][engine]
        if isinstance(cell, perf_matrix.NotApplicable):
            led.not_applicable(engine, "-", scen, store, cell.reason)
        elif url := os.environ.get(var := perf_matrix.url_var(stage, engine), ""):
            yield engine, url
        else:
            led.skipped(engine, "-", scen, store, f"perf[{engine}/{stage}]: no {var}", "no url", cause=SkipCause.ENV)


#: The `init` mode each batch path runs.
MODE = {"full": "full", "keyset": "chunked", "incremental": "incremental", "resume": "chunked"}


def _batch(led: Ledger, olds: dict[str, Path], root: Path) -> None:
    """The batch paths over `rivet_perf`, one loop per path over the matrix's engines."""
    for path in perf_matrix.GROUPS["batch"]:
        for engine, url in _cells(led, path):
            if why := perf_table.unfit(engine, url):
                led.failed(engine, "-", SCEN, path, f"perf[{engine}/{path}]: {why}", "perf table")
            elif path != "incremental":
                _pair(led, olds, root, engine, url, path, path)
            else:
                clone = registry.mint("perf")
                try:
                    if why := perf_table.run(engine, url, perf_table.create(engine, clone, ROWS)):
                        led.failed(engine, "-", SCEN, path, f"perf[{engine}/{path}]: seed failed: {why}", "seed")
                    else:
                        _pair(led, olds, root, engine, url, path, path, table=clone)
                finally:
                    _sql(engine, url, perf_table.drop(engine, clone))


def _pair(led: Ledger, olds: dict[str, Path], root: Path, engine: str, url: str, path: str, label: str, table: str = "") -> None:
    """Grade one path: the oldest release's init config, run by every binary; an incremental path's rows are appended once, after all read the table."""
    table = perf_table.native(engine, table or perf_table.table())
    written = _init_dir(_oldest(olds), root, f"{engine}_{label}_init".replace("@", "_"), url, table, MODE[path])
    if written is None:
        led.failed(engine, "-", SCEN, label, f"perf[{engine}/{label}]: the earlier release's init failed", "init")
        return
    sides = {name: (binary, root / f"{engine}_{label}_{i}".replace("@", "_")) for i, (name, binary) in enumerate(binaries(olds).items())}
    for _, d in sides.values():
        d.mkdir()
        shutil.copy(written / "c.yaml", d / "c.yaml")
    if path == "incremental":
        why = [f"{n} first run failed" for n, side in sides.items() if not _baseline(*side, url)]
        why = why or [w for w in [perf_table.run(engine, url, perf_table.append(engine, table, ROWS + 1, ROWS + DELTA))] if w]
        if why:
            led.failed(engine, "-", SCEN, label, f"perf[{engine}/{label}]: {'; '.join(why)}", "first run")
            return
    _grade_all(led, engine, label, {n: _batch_path(binary, d, url, engine, table, path) for n, (binary, d) in sides.items()})


MULTI_TABLES = 8


def _multi_side(binary: Path, prev: Path, root: Path, url: str, tag: str, pre: str) -> Sample | None:
    """The previous init over the tables named `pre`1..MULTI_TABLES, run by `binary` with `--parallel-exports`:
    the minimum of REPS timed runs after a warm-up. None when any table came back short."""
    d = root / f"multi_{tag}"
    d.mkdir()
    env = {"RIVET_PERF_URL": url, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}
    p = run([str(prev), "init", "--source-env", "RIVET_PERF_URL", "--include", f"{pre}*",
             "--mode", "full", "-o", "c.yaml"], env=env, cwd=d)
    if not p.ok:
        return None
    samples = []
    for i in range(REPS + 1):
        _fresh(d)
        s = _timed(binary, d, env, "run", "-c", "c.yaml", "--parallel-exports", probe=harness_read("postgres", url))
        if i:
            samples.append(s)
    for t in range(1, MULTI_TABLES + 1):
        got = _declared(d / "output" / f"{pre}{t}", "SELECT count(DISTINCT id) FROM {parts}")
        if not got or got[0][0] != ROWS // MULTI_TABLES:
            return None
    return _best(samples)


def _multi(led: Ledger, olds: dict[str, Path], root: Path, url: str) -> None:
    """The parallelism an operator gets from a generated config: many exports at once, together as many rows as `rivet_perf`."""
    pre = registry.mint("pmulti") + "_"
    names = [f"{pre}{i}" for i in range(1, MULTI_TABLES + 1)]
    try:
        if why := perf_table.run("postgres", url, [s for t in names for s in perf_table.create("postgres", t, ROWS // MULTI_TABLES)]):
            led.failed("postgres", "-", SCEN, "parallel-exports-8", f"perf[postgres/parallel-exports-8]: seed failed: {why}", "seed")
            return
        _grade_all(led, "postgres", "parallel-exports-8", {
            n: _multi_side(b, _oldest(olds), root, url, str(i), pre) for i, (n, b) in enumerate(binaries(olds).items())})
    finally:
        _sql("postgres", url, "".join(perf_table.drop("postgres", t) for t in names))


def _load_side(binary: Path, prev: Path, root: Path, url: str, tag: str) -> dict[str, Sample] | None:
    """`rivet load` (first and delta) and `rivet compact` by `binary` on the previous release's
    init config into BigQuery: per step, the minimum over REPS fresh datasets. None on any
    failure or when the compacted base does not hold every source id."""
    from . import gcp
    from .bigquery import _bq_json
    from .upgrade import ROWS as LOAD_ROWS, _mutate
    from ..pytools.registry import bq_tmp

    proj, bucket = os.environ.get("BQ_ORACLE_PROJECT", ""), os.environ.get("BQ_ORACLE_BUCKET", "")
    got: dict[str, list[Sample]] = {"load": [], "load-delta": [], "compact": []}
    for i in range(REPS):
        table, dset = f"perf_ld_{os.getpid()}_{tag}_{i}", bq_tmp(f"perf_{os.getpid()}_{tag}_{i}")
        d = root / f"load_{tag}_{i}"
        d.mkdir()
        env = {"RIVET_PERF_URL": url, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}
        try:
            if not _seed("postgres", url, table, LOAD_ROWS, with_cursor=True):
                return None
            gcp.bq_ensure_dataset(proj, dset)
            if not run([str(prev), "init", "--source-env", "RIVET_PERF_URL", "--table", table, "--mode",
                        "incremental", "--gcs-bucket", bucket, "--bigquery-project", proj,
                        "--bigquery-dataset", dset, "-o", "c.yaml"], env=env, cwd=d).ok:
                return None
            for step, cmd in (("run", "run"), ("load", "load"), ("delta", None), ("run", "run"),
                              ("load-delta", "load"), ("compact", "compact")):
                if cmd is None:
                    if not _mutate("postgres", url, table):
                        return None
                    continue
                s = _timed(binary, d, env, cmd, "-c", "c.yaml")
                if not s.ok:
                    return None
                if step in got:
                    got[step].append(s)
            want = LOAD_ROWS + 300
            n = _bq_json(proj, f"SELECT count(DISTINCT id) n FROM `{proj}.{dset}.{table}`")
            if not n or int(n[0]["n"]) != want:
                return None
        finally:
            _sql("postgres", url, f"DROP TABLE IF EXISTS {table};")
            gcp.bq_delete_dataset(proj, dset)
            gcp.gcs_delete_prefix(bucket, f"exports/{table}/")
    return {k: _best(v) for k, v in got.items()}


def _load(led: Ledger, prev: Path, root: Path) -> None:
    """BigQuery load and compact, this binary against the previous release. Wall carries the
    warehouse's own queueing, so it gets RIVET_PERF_BQ_WALL_TOL (2.0) + 5 s; CPU and RSS are
    rivet's and use the common tolerances."""
    url = os.environ.get("RIVET_ORACLE_POSTGRES_URL", "")
    if not url or not os.environ.get("BQ_ORACLE_PROJECT") or not os.environ.get("BQ_ORACLE_BUCKET"):
        led.skipped("bigquery", "-", SCEN, "load", "perf[bigquery/load]: no postgres URL or "
                    "BQ_ORACLE_PROJECT / BQ_ORACLE_BUCKET", "no bigquery", cause=SkipCause.ENV)
        return
    p, c = _load_side(prev, prev, root, url, "prev"), _load_side(rivet_bin(), prev, root, url, "cur")
    wt = _tolerance(os.environ.get("RIVET_PERF_BQ_WALL_TOL") or "2.0")
    for step in ("load", "load-delta", "compact"):
        ps, cs = (p or {}).get(step), (c or {}).get(step)
        if not (_ran(ps) and _ran(cs)):
            _grade(led, "bigquery", step, ps, cs)
            continue
        worse = [w for w in perf_verdict("bigquery", ps, cs) if not w.startswith("wall")]
        if cs.wall > ps.wall * wt + 5:
            worse.append(f"wall {cs.wall:.2f}s > {ps.wall:.2f}s×{wt}+5")
        shown = f"wall {cs.wall:.2f}/{ps.wall:.2f}s cpu {cs.cpu:.2f}/{ps.cpu:.2f}s rss {cs.rss // MIB}/{ps.rss // MIB}MB"
        if worse:
            led.failed("bigquery", "-", SCEN, step, f"perf[bigquery/{step}]: {'; '.join(worse)}", shown)
        else:
            led.passed("bigquery", "-", SCEN, step, f"perf[bigquery/{step}]: this/prev {shown}", shown)


def _off_happy_path(led: Ledger, olds: dict[str, Path], root: Path) -> None:
    """A 50 ms link and eight exports at once: the paths a lab never sees."""
    from .failure import PG_TOXI_UPSTREAM, PG_TOXI_URL, TOXI_PROXY, _toxi, _toxi_lock

    url = os.environ.get("RIVET_ORACLE_POSTGRES_URL", "")
    if not url:
        return
    with _toxi_lock():
        _toxi("POST", "/proxies", {"name": TOXI_PROXY, "listen": "0.0.0.0:15432",
                                   "upstream": PG_TOXI_UPSTREAM, "enabled": True})
        code = _toxi("POST", f"/proxies/{TOXI_PROXY}/toxics",
                     {"name": "perf_latency", "type": "latency", "stream": "downstream",
                      "attributes": {"latency": 50}})
        try:
            if code != 200:
                led.failed("postgres", "-", SCEN, "latency", f"perf[postgres/@50ms]: "
                           f"toxiproxy refused the latency toxic (HTTP {code})", "toxi")
            else:
                for path in ("full", "keyset"):
                    _pair(led, olds, root, "postgres", PG_TOXI_URL, path, f"{path}@50ms")
        finally:
            _toxi("DELETE", f"/proxies/{TOXI_PROXY}/toxics/perf_latency")
    _multi(led, olds, root, url)


class Burst(PerEngine):
    """The one change set of the upgrade walk's CDC legs, in each engine's own words."""

    @abc.abstractmethod
    def write(self, url: str, lo: int, hi: int) -> None:
        """Insert ids `lo`..`hi` in one big transaction, then update and delete some of them."""


class PostgresBurst(Burst):
    """psql."""

    engine = "postgres"

    def write(self, url: str, lo: int, hi: int) -> None:
        """Three statements."""
        from .cdc import _psql

        _psql(url, sql=(f"INSERT INTO orc_cdc_probe SELECT g, g, jsonb_build_object('k', g) "
                        f"FROM generate_series({lo}, {hi}) g;\n"
                        f"UPDATE orc_cdc_probe SET amount = amount + 1 WHERE id BETWEEN {lo} AND {hi} AND id % 10 = 0;\n"
                        f"DELETE FROM orc_cdc_probe WHERE id BETWEEN {lo} AND {hi} AND id % 17 = 0;\n"))


class MySqlBurst(Burst):
    """The mysql client."""

    engine = "mysql"

    def write(self, url: str, lo: int, hi: int) -> None:
        """Four statements."""
        from .cdc import _mysql

        _mysql(url, ("SET SESSION cte_max_recursion_depth = 1000000; "
                     f"INSERT INTO orc_cdc_probe WITH RECURSIVE g(n) AS (SELECT {lo} UNION ALL SELECT n + 1 FROM g "
                     f"WHERE n < {hi}) SELECT n, n, JSON_OBJECT('k', n) FROM g; "
                     f"UPDATE orc_cdc_probe SET amount = amount + 1 WHERE id BETWEEN {lo} AND {hi} AND id % 10 = 0; "
                     f"DELETE FROM orc_cdc_probe WHERE id BETWEEN {lo} AND {hi} AND id % 17 = 0;"))


class SqlServerBurst(Burst):
    """sqlcmd."""

    engine = "mssql"

    def write(self, url: str, lo: int, hi: int) -> None:
        """Until the capture job took the last delete."""
        from .cdc import _sqlcmd, _wait_mssql_captured

        _sqlcmd(url, sql=(f"INSERT INTO dbo.orc_cdc_probe SELECT n, n, CONCAT('{{\"k\":', n, '}}') FROM "
                          f"(SELECT TOP ({CDC_CHANGES}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) + {lo - 1} AS n "
                          "FROM sys.all_objects a CROSS JOIN sys.all_objects b) q;\n"
                          f"UPDATE dbo.orc_cdc_probe SET amount = amount + 1 WHERE id BETWEEN {lo} AND {hi} AND id % 10 = 0;\n"
                          f"DELETE FROM dbo.orc_cdc_probe WHERE id BETWEEN {lo} AND {hi} AND id % 17 = 0;\n"))
        _wait_mssql_captured(url, "dbo_orc_cdc_probe", "delete", hi - hi % 17)


class OracleBurst(Burst):
    """The upgrade walk's own table, written by its owner."""

    engine = "oracle"

    def write(self, url: str, lo: int, hi: int) -> None:
        """Three statements."""
        from .upgrade import _oracle_cdc_changes

        _oracle_cdc_changes(url, lo)


class MongoBurst(Burst):
    """mongosh."""

    engine = "mongo"

    def write(self, url: str, lo: int, hi: int) -> None:
        """Three statements."""
        from .cdc import _mongosh

        _mongosh(url, (f"db.orc_cdc_probe.insertMany(Array.from({{length: {CDC_CHANGES}}}, "
                       f"(_, i) => ({{_id: {lo} + i, amount: i, meta: {{k: i}}}}))); "
                       f"db.orc_cdc_probe.updateMany({{_id: {{$gte: {lo}, $lte: {hi}}}, amount: {{$mod: [10, 0]}}}}, "
                       "{$inc: {amount: 1}}); "
                       f"db.orc_cdc_probe.deleteMany({{_id: {{$gte: {lo}, $lte: {hi}}}, amount: {{$mod: [17, 0]}}}});"))


def _cdc_changes(engine: str, url: str, lo: int) -> None:
    """CDC_CHANGES changes from id `lo`: one big transaction of inserts, then updates and deletes."""
    Burst.of(engine).write(url, lo, lo + CDC_CHANGES - 1)


class _Turns:
    """Counts requests on any protocol: client bytes that follow the server's are one."""

    def __init__(self) -> None:
        self.asking = False

    def client(self, data: bytes) -> int:
        """The requests `data` begins."""
        begun = not self.asking
        self.asking = True
        return int(begun)

    def server(self) -> None:
        """The server answered."""
        self.asking = False


class _PgRequests:
    """Counts requests on an unencrypted PostgreSQL connection by its own messages, whose number does not depend on timing."""

    def __init__(self) -> None:
        self.rest, self.started, self.last = b"", False, b""

    def client(self, data: bytes) -> int:
        """The startup packets and the Query, Sync and password messages that `data` completes; a Sync after a Close is not one, the client does not wait for it."""
        self.rest += data
        asked = 0
        while len(self.rest) >= (head := 5 if self.started else 4):
            size = int.from_bytes(self.rest[head - 4:head], "big") + head - 4
            if len(self.rest) < size:
                break
            message, self.rest = self.rest[:size], self.rest[size:]
            if self.started:
                asked += message[:1] in (b"Q", b"p") or message[:1] == b"S" and self.last != b"C"
                self.last = message[:1]
            else:
                asked += 1
                self.started = message[4:8] == b"\x00\x03\x00\x00"
        return asked

    def server(self) -> None:
        """The server's bytes do not matter here."""


class _PgRequestsButIdle(_PgRequests):
    """The same but for the empty query rivet asks a session that was idle for a second, whose number follows the speed of the machine."""

    IDLE, EMPTY = 0.9, b"Q\0\0\0\5\0"

    def __init__(self) -> None:
        super().__init__()
        self.at = time.monotonic()

    def client(self, data: bytes) -> int:
        """What `data` completes, an empty query after a wait left out; the end of an earlier statement may come before it and is no request."""
        asked, waited = super().client(data), time.monotonic() - self.at
        self.at += waited if asked else 0
        return asked - (self.EMPTY in data and waited >= self.IDLE)


class _MongoRequests:
    """Counts the commands of an unencrypted MongoDB connection but for `hello`, which the driver sends on a timer."""

    def __init__(self) -> None:
        self.rest = b""

    def client(self, data: bytes) -> int:
        """The commands `data` completes: in an OP_MSG (2013) the name is the first key of the document after 26 bytes."""
        self.rest += data
        asked = 0
        while len(self.rest) >= 16 and len(self.rest) >= (size := int.from_bytes(self.rest[:4], "little")):
            message, self.rest = self.rest[:size], self.rest[size:]
            asked += int.from_bytes(message[12:16], "little") == 2013 and message[26:].partition(b"\0")[0] != b"hello"
        return asked

    def server(self) -> None:
        """The server's bytes do not matter here."""


def _hung_up(sock) -> bool:
    """Whether the other side has closed `sock`, also while its last bytes are still unread."""
    import select

    poll = select.poll()
    poll.register(sock, getattr(select, "POLLRDHUP", 0))
    return bool(poll.poll(0))


class _CountingProxy:
    """A loopback TCP forwarder to `target` that counts the connections it accepts and the requests they send."""

    def __init__(self, target: tuple[str, int], counter: type[_Turns] | type[_PgRequests] = _Turns) -> None:
        import socket
        import threading

        self._counter = counter
        self.accepted = 0
        self.requests = 0
        self.peak = 0
        self._open: list[socket.socket] = []
        self._lock = threading.Lock()
        self._target = target
        self._srv = socket.create_server(("127.0.0.1", 0))
        self.port = self._srv.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        """Accept, count, and pipe both directions until the listener closes."""
        import socket
        import threading

        while True:
            try:
                down, _ = self._srv.accept()
            except OSError:
                return
            self.accepted += 1
            try:
                up = socket.create_connection(self._target)
            except OSError:
                down.close()
                continue
            for sock in (down, up):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            counter = self._counter()
            with self._lock:
                self._open = [s for s in self._open if not _hung_up(s)] + [down]
                self.peak = max(self.peak, len(self._open))
            for a, b, client in ((down, up, True), (up, down, False)):
                threading.Thread(target=self._pipe, args=(a, b, client, counter), daemon=True).start()

    def _pipe(self, a, b, client: bool, counter) -> None:
        """Copy `a` to `b`; `counter` reads the requests out of the client's bytes; when either side ends, end both."""
        import socket

        try:
            while data := a.recv(65536):
                if client:
                    with self._lock:
                        self.requests += counter.client(data)
                else:
                    counter.server()
                b.sendall(data)
        except OSError:
            pass
        if client:
            with self._lock:
                self._open = [s for s in self._open if s is not a]
        for sock in (a, b):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close(self) -> None:
        """Stop accepting."""
        self._srv.close()


def conns_verdict(ceiling: int, prev: int, cur: int) -> list[str]:
    """How `cur` connections per run broke the ceiling or the previous release (empty = none)."""
    worse = []
    if cur > ceiling:
        worse.append(f"{cur} connections > ceiling {ceiling}")
    if cur > prev:
        worse.append(f"{cur} connections > {prev} for the previous release")
    return worse


def _grade_conns(led: Ledger, engine: str, label: str, ceiling: int, p: int | None, c: int | None) -> None:
    """Record one connection count: under `ceiling` and never above the previous release."""
    if p is None or c is None:
        led.failed(engine, "-", SCEN, label, f"perf[{engine}/{label}]: a run failed or "
                   f"captured nothing (prev={p}, this={c})", "run failed")
        return
    worse = conns_verdict(ceiling, p, c)
    shown = f"connections this/prev {c}/{p}, ceiling {ceiling}"
    if worse:
        led.failed(engine, "-", SCEN, label, f"perf[{engine}/{label}]: {'; '.join(worse)}", shown)
    else:
        led.passed(engine, "-", SCEN, label, f"perf[{engine}/{label}]: {shown}", shown)


def _conns(led: Ledger, prev: Path) -> None:
    """Source connections per steady-state CDC run, per engine."""
    from .perf_conns import connections

    for engine, url in _cells(led, "cdc-conns"):
        counted = []
        for binary in (prev, rivet_bin()):
            try:
                counted.append(connections(binary, engine, url, 1, CDC_CHANGES))
            except RuntimeError as why:
                print(f"perf[{engine}/cdc-conns]: {why}", file=sys.stderr)
                counted.append(None)
        _grade_conns(led, engine, "cdc-conns", CdcConnections.of(engine).most, *counted)


def _batch_conns_side(binary: Path, prev: Path, root: Path, engine: str, url: str, mode: str,
                      tag: str) -> int | None:
    """Connections ONE batch run of `binary` over `rivet_perf` opens on the previous release's init config,
    counted through a proxy after a warm-up run. None when a run failed."""
    from .perf_reference import proxied

    proxy, via = proxied(engine, url)
    try:
        d = _init_dir(prev, root, f"bconns_{engine}_{mode}_{tag}", via, perf_table.native(engine, perf_table.table()), mode)
        if d is None:
            return None
        env = {"RIVET_PERF_URL": via, "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""}
        if run([str(binary), "run", "-c", "c.yaml"], env=env, cwd=d, timeout=None).returncode:
            return None
        _fresh(d)
        before = proxy.accepted
        if run([str(binary), "run", "-c", "c.yaml"], env=env, cwd=d, timeout=None).returncode:
            return None
        return proxy.accepted - before
    finally:
        proxy.close()


def _batch_conns(led: Ledger, prev: Path, root: Path) -> None:
    """Source connections per batch run, per mode and engine: ceiling, and never above prev."""
    for label in perf_matrix.GROUPS["batch-conns"]:
        mode = MODE[label.removeprefix("batch-conns-")]
        for engine, url in _cells(led, label):
            _grade_conns(led, engine, label, BATCH_CONN_CEILING[mode] * COUNTERS[engine].session_connections, _batch_conns_side(prev, prev, root, engine, url, mode, "prev"),
                         _batch_conns_side(rivet_bin(), prev, root, engine, url, mode, "cur"))


def _failed(why: str) -> Sample:
    """A failed sample that names what went wrong, so the verdict carries the cause."""
    return Sample(False, 0.0, 0.0, 0, {}, why=why)


CDC_TABLES = 20


def _drains(engine: str, url: str, stage: str, sides: dict[str, Path]) -> dict[str, Sample | None]:
    """The best of REPS measured drains of one change set by each binary, after an anchor run and a warm-up; the binaries read the same changes, in turns.

    `cdc-spill` caps the transaction buffer so the big transaction spills to disk; `cdc-resume` crashes each drain after
    its flush and times the run that resumes it; `cdc-20-tables` spreads the changes over twenty tables.
    """
    each = perf_stream.CHANGES
    more = {"RIVET_CDC_MAX_TX_ROWS": str(each // 20), "RIVET_CDC_SPILL_DIR": "1"} if stage == "cdc-spill" else {}
    try:
        with perf_stream.stream(engine, url, tables=CDC_TABLES if stage == "cdc-20-tables" else 1) as s:
            readers = {name: s.reader() for name in sides}
            for name, reader in readers.items():
                reader.run(sides[name], **more)
            taken: dict[str, list[Sample]] = {name: [] for name in sides}
            for turn in range(REPS + 1):
                s.change(1 + turn * each, each)
                for name in list(sides)[::-1 if turn % 2 else 1]:
                    reader = readers[name]
                    if stage == "cdc-resume":
                        reader.crash(sides[name], "cdc_after_flush_before_ack")
                    s.fresh()
                    sample = _timed(sides[name], reader.work, {**reader.env, **more}, "run", "-c", "c.yaml", probe=harness_read(engine, url), own=s.own)
                    taken[name] += [sample] if turn or not sample.ok else []
            want = (REPS + 1) * each
            held = {name: reader.delivered() for name, reader in readers.items()}
            return {name: _best(taken[name]) if held[name] == want else _first_failure(taken[name]) or _failed(f"{held[name]} of {want} ids delivered") for name in sides}
    except RuntimeError as why:
        return dict.fromkeys(sides, _failed(str(why)))


def _first_failure(samples: list[Sample]) -> Sample | None:
    """The first sample that carries a failed run."""
    return next((s for s in samples if not s.ok), None)


def _snapshots(engine: str, url: str, sides: dict[str, Path]) -> dict[str, Sample | None]:
    """The best of REPS first runs with `initial: snapshot` by each binary over one captured table of ROWS rows, each on a new stream, after a warm-up."""
    taken: dict[str, list[Sample]] = {name: [] for name in sides}
    try:
        with perf_stream.stream(engine, url, rows=ROWS) as s:
            time.sleep(1.1)
            for turn in range(REPS + 1):
                for name in list(sides)[::-1 if turn % 2 else 1]:
                    reader = s.reader(initial="snapshot")
                    sample = _timed(sides[name], reader.work, reader.env, "run", "-c", "c.yaml", probe=harness_read(engine, url), own=s.own)
                    if sample.ok and (held := reader.delivered()) != ROWS:
                        sample = _failed(f"{held} of {ROWS} ids in the snapshot")
                    reader.close()
                    taken[name] += [sample] if turn or not sample.ok else []
        return {name: _best(samples) for name, samples in taken.items()}
    except RuntimeError as why:
        return dict.fromkeys(sides, _failed(str(why)))


def _cdc(led: Ledger, olds: dict[str, Path]) -> None:
    """The CDC stages: one loop per stage over the matrix's engines."""
    for stage in perf_matrix.GROUPS["cdc"]:
        for engine, url in _cells(led, stage):
            first = stage == "cdc-snapshot"
            _grade_all(led, engine, stage, _snapshots(engine, url, binaries(olds)) if first else _drains(engine, url, stage, binaries(olds)),
                       wall=not first or COUNTERS[engine].steady_snapshot)


def _aa(led: Ledger, prev: Path, root: Path) -> None:
    """A/A: the previous release against ITSELF must pass these tolerances, or this machine is
    too noisy for them and a red here would blame the product for the bench."""
    url = os.environ.get("RIVET_ORACLE_POSTGRES_URL", "")
    cdc_url = os.environ.get("RIVET_CDC_POSTGRES_URL", "")
    if not url or not cdc_url:
        led.skipped("postgres", "-", SCEN, "a/a", "perf A/A: no postgres URLs", "no url", cause=SkipCause.ENV)
        return
    table = perf_table.table()
    d = _init_dir(prev, root, "aa_full", url, table, "full")
    pairs = [("full", *(_batch_path(prev, d, url, "postgres", table, "full") if d else None for _ in range(2))),
             ("cdc", *_drains("postgres", cdc_url, "cdc", {"once": prev, "again": prev}).values())]
    for path, a, b in pairs:
        if not (_ran(a) and _ran(b)):
            led.failed("postgres", "-", SCEN, "a/a", f"perf A/A[{path}]: a run failed", "run failed")
            continue
        noise = perf_verdict("postgres", a, b) + perf_verdict("postgres", b, a)
        if noise:
            led.failed("postgres", "-", SCEN, "a/a", f"perf A/A[{path}]: the previous release differs "
                       f"from ITSELF past the tolerances ({'; '.join(noise)}) — this machine is too "
                       "noisy for them; a perf verdict here would measure the bench", "noisy")
        else:
            led.passed("postgres", "-", SCEN, "a/a", f"perf A/A[{path}]: the previous release matches "
                       f"itself within the tolerances (wall {a.wall:.2f}/{b.wall:.2f}s)", "a/a")


CH_URL, CH_AUTH = "http://127.0.0.1:8123", ("rivet", "rivet")


def _ch(sql: str) -> str | None:
    """One statement against the stand's ClickHouse over HTTP; the response text, None on error."""
    import base64
    import urllib.request

    req = urllib.request.Request(CH_URL, data=sql.encode(), method="POST")
    req.add_header("Authorization", "Basic " + base64.b64encode(":".join(CH_AUTH).encode()).decode())
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.read().decode()
    except OSError:
        return None


def verify_perf_regression(led: Ledger) -> None:
    """Wall, CPU, peak RSS and source harm per path, this binary against the previous release."""
    prev = _require_prev_binary(led, "all", "-", SCEN, "local", "perf regression")
    if prev is None:
        return
    led.phase("Perf regression vs prev — batch paths and CDC drains: wall, CPU, RSS, source harm")
    root = Path(tempfile.mkdtemp(prefix="rivet-oracle-perf-"))
    from . import perf_conns, perf_load

    for engine, stage, what in perf_matrix.problems():
        if what != perf_matrix.MISSING:
            led.failed(engine, "-", SCEN, stage, f"perf[{engine}/{stage}]: {what}", what)
    olds = releases(led, prev)
    sections = {
        "aa": lambda: _aa(led, prev, root), "batch": lambda: _batch(led, olds, root),
        "off happy path": lambda: _off_happy_path(led, olds, root), "cdc": lambda: _cdc(led, olds),
        "conns": lambda: _conns(led, prev), "conns tables": lambda: perf_conns.verify(led, prev),
        "batch conns": lambda: _batch_conns(led, prev, root),
        "load": lambda: _load(led, prev, root), "ch load": lambda: perf_load.verify(led, olds),
    }
    for name, run in sections.items():
        with led.split(f"perf {name}"):
            run()
