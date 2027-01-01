"""The perf stage x source engine matrix: the one table every perf loop, the excuse ledger and the census read."""

from __future__ import annotations

from dataclasses import dataclass

from .live_owners import SOURCE_ENGINES

SCENARIO = "perf_regression"
_ON = "2026-12-04 on main 078ddf02"


@dataclass(frozen=True)
class Gap:
    """A cell the gate does not measure yet: why, and what closes it."""

    reason: str
    closes: str

    def text(self) -> str:
        """The dated reason an excuse and a skip row carry."""
        return f"not measured, recorded {_ON}: {self.reason}; closes when {self.closes}"


@dataclass(frozen=True)
class NotApplicable:
    """A cell the product has no path for."""

    reason: str


Cell = None | Gap | NotApplicable

MISSING = "no cell in PERF_MATRIX"

GROUPS: dict[str, tuple[str, ...]] = {
    "batch": ("batch",),
    "batch-conns": ("batch-conns",),
    "cdc": ("cdc", "cdc-spill", "cdc-resume", "cdc-snapshot"),
    "cdc-conns": ("cdc-conns",),
    "harm": ("harm",),
}
KEYS: dict[str, tuple[str, str]] = {"harm": ("harm_regression", "local")}

_BATCH_ORACLE = Gap("the batch cells grow their table through perf._grow_sql, which has no Oracle arm",
                    "_grow_sql gains the Oracle arm and the cells run (0.34.1)")
_BATCH_MONGO = Gap("Mongo is graded in the off-happy-path full pair only; keyset, incremental and resume have no Mongo cell",
                   "a Mongo batch cell set is added (0.34.1)")
_CONNS_BATCH = Gap("the batch connection cells seed through upgrade._seed, which has no Mongo arm and no Oracle int-key chunk cell",
                   "the batch connection cell seeds and inits both engines (0.34.1)")
_HARM_ORACLE = Gap("the harm fixture (harm_probe) has no Oracle seed, so one export cannot be graded against the previous release",
                   "_harm_seed gains the Oracle arm and the cell runs (0.34.1)")
_NO_BUFFER = NotApplicable("the engine has no transaction buffer to spill: it refuses at the transaction cap")

#: The cells the gate does not measure; every other (stage, source engine) pair runs.
UNMEASURED: dict[tuple[str, str], Gap | NotApplicable] = {
    ("batch", "oracle"): _BATCH_ORACLE,
    ("batch", "mongo"): _BATCH_MONGO,
    ("batch-conns", "oracle"): _CONNS_BATCH,
    ("batch-conns", "mongo"): _CONNS_BATCH,
    ("cdc-spill", "oracle"): _NO_BUFFER,
    ("cdc-spill", "mongo"): _NO_BUFFER,
    ("harm", "oracle"): _HARM_ORACLE,
}
PERF_MATRIX: dict[str, dict[str, Cell]] = {
    stage: {e: UNMEASURED.get((stage, e)) for e in SOURCE_ENGINES} for group in GROUPS.values() for stage in group
}

CDC_URL_VARS = {"oracle": "RIVET_UPG_ORACLE_CDC_URL"}


def key(stage: str) -> tuple[str, str]:
    """The (scenario, store) a ledger row of `stage` is recorded under."""
    return KEYS.get(stage, (SCENARIO, stage))


def url_var(stage: str, engine: str) -> str:
    """The environment variable that names the database `stage` measures `engine` on."""
    if stage.startswith("cdc"):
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


def excuses() -> list[tuple[str, str, str, str]]:
    """(scenario, engine, store, text) of every gap: what `skip_allow` excuses."""
    return [(key(stage)[0], e, key(stage)[1], cell.text())
            for stage, row in PERF_MATRIX.items() for e, cell in row.items() if isinstance(cell, Gap)]
