"""The perf stage x source engine matrix: the one table every perf loop, the excuse ledger and the census read."""

from __future__ import annotations

from dataclasses import dataclass

from . import perf_table
from .live_owners import SOURCE_ENGINES

SCENARIO = "perf_regression"


@dataclass(frozen=True)
class NotApplicable:
    """A cell the product has no path for."""

    reason: str


Cell = None | NotApplicable

MISSING = "no cell in PERF_MATRIX"

GROUPS: dict[str, tuple[str, ...]] = {
    "batch": ("full", "keyset", "incremental", "resume"),
    "batch-conns": ("batch-conns-full", "batch-conns-keyset"),
    "cdc": ("cdc", "cdc-spill", "cdc-resume", "cdc-snapshot", "cdc-20-tables"),
    "cdc-conns": ("cdc-conns",),
    "cdc-conns-tables": ("cdc-conns-tables",),
    "load": ("load-clickhouse", "load-clickhouse-delta", "load-clickhouse-cdc"),
    "harm": ("harm",),
    "reference": ("reference", "cdc-reference"),
}
KEYS: dict[str, tuple[str, str]] = {"harm": ("harm_regression", "local")}

_NO_BUFFER = NotApplicable("the engine has no transaction buffer to spill: it refuses at the transaction cap")
_ONE_TABLE = NotApplicable("a change stream of the engine reads one table: twenty tables are twenty streams, which `cdc` and `cdc-conns-tables` measure")
_ONE_SCAN = NotApplicable("the engine has no SQL: `init` refuses every batch mode but `full`")

#: The cells the product has no path for; every other (stage, source engine) pair runs.
NO_PATH: dict[tuple[str, str], NotApplicable] = {
    **{(stage, "mongo"): _ONE_SCAN for stage in ("keyset", "incremental", "resume", "batch-conns-keyset", "load-clickhouse-delta")},
    **{("cdc-20-tables", e): _ONE_TABLE for e in SOURCE_ENGINES if not perf_table.streams_many(e)},
    ("cdc-spill", "oracle"): _NO_BUFFER,
    ("cdc-spill", "mongo"): _NO_BUFFER,
}
PERF_MATRIX: dict[str, dict[str, Cell]] = {
    stage: {e: NO_PATH.get((stage, e)) for e in SOURCE_ENGINES} for group in GROUPS.values() for stage in group
}

#: The batch modes an engine refuses.
MODES_NA: dict[tuple[str, str], str] = {("mongo", mode): _ONE_SCAN.reason for mode in ("chunked", "incremental")}

CDC_URL_VARS = {"oracle": "RIVET_UPG_ORACLE_CDC_URL"}


def key(stage: str) -> tuple[str, str]:
    """The (scenario, store) a ledger row of `stage` is recorded under."""
    return KEYS.get(stage, (SCENARIO, stage))


def url_var(stage: str, engine: str) -> str:
    """The environment variable that names the database `stage` measures `engine` on."""
    if "cdc" in stage:
        return CDC_URL_VARS.get(engine, f"RIVET_CDC_{engine.upper()}_URL")
    return f"RIVET_ORACLE_{engine.upper()}_URL"


def problems(matrix: dict[str, dict[str, Cell]] = PERF_MATRIX, engines: tuple[str, ...] = SOURCE_ENGINES) -> list[tuple[str, str, str]]:
    """(engine, stage, what) for every way `matrix` fails to hold one cell per (stage, source engine) of the stages the loops run."""
    out = []
    stages = {s for group in GROUPS.values() for s in group}
    out += [("-", s, "no row in PERF_MATRIX") for s in sorted(stages - set(matrix))]
    out += [("-", s, "PERF_MATRIX row that no loop runs (GROUPS)") for s in sorted(set(matrix) - stages)]
    for stage, row in matrix.items():
        out += [(e, stage, MISSING) for e in engines if e not in row]
        out += [(e, stage, "not a source engine of the gate") for e in row if e not in engines]
    return out
