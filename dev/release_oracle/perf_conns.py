"""The source connections of one steady CDC run, and how they grow with its tables."""

from __future__ import annotations

from pathlib import Path

from . import perf_matrix, perf_stream
from .core import Ledger, rivet_bin
from .perf import _cells
from .perf_reference import proxied

STAGE = "cdc-conns-tables"
TABLES = 4
ROWS = 20


def connections(binary: Path, engine: str, url: str, tables: int, rows: int) -> int:
    """Connections one steady run of `binary` over `tables` tables of `rows` changed rows each opens; a run that failed or missed a row raises."""
    proxy, via = proxied(engine, url)
    try:
        with perf_stream.stream(engine, url, tables) as s:
            reader = s.reader(via)
            opened = []
            for turn in range(3):
                before = proxy.accepted
                reader.run(binary)
                opened.append(proxy.accepted - before)
                if turn < 2:
                    s.change(1 + turn * tables * rows, tables * rows)
            if (held := reader.delivered()) != 2 * tables * rows:
                raise RuntimeError(f"{held} of {2 * tables * rows} rows delivered over {tables} table(s)")
            return opened[-1]
    finally:
        proxy.close()


def growth_verdict(prev: tuple[int, int], cur: tuple[int, int]) -> list[str]:
    """How `cur`, the connections over one table and over TABLES, grows faster than the previous release (empty = it does not)."""
    grown, was = cur[1] - cur[0], prev[1] - prev[0]
    return [f"{TABLES - 1} more tables open {grown} more connections, {was} on the previous release"] if grown > was else []


def verify(led: Ledger, prev: Path) -> None:
    """Connections of a steady CDC run over 1 and over TABLES tables, per engine: no more per added table than prev."""
    scenario = perf_matrix.SCENARIO
    for engine, url in _cells(led, STAGE):
        try:
            p, c = ((connections(b, engine, url, 1, ROWS), connections(b, engine, url, TABLES, ROWS)) for b in (prev, rivet_bin()))
        except RuntimeError as e:
            led.failed(engine, "-", scenario, STAGE, f"perf[{engine}/{STAGE}]: {e}", "run failed")
            continue
        shown = f"connections over 1 and {TABLES} tables: this {c[0]} and {c[1]}, prev {p[0]} and {p[1]}"
        worse = growth_verdict(p, c)
        if worse:
            led.failed(engine, "-", scenario, STAGE, f"perf[{engine}/{STAGE}]: {'; '.join(worse)}", shown)
        else:
            led.passed(engine, "-", scenario, STAGE, f"perf[{engine}/{STAGE}]: {shown}", shown)
