"""Excused env skips: a full gate grades every ENV-caused SKIP as INFRA unless a dated entry here names it.

An entry is keyed by (cell id, cause, engine): the skipped cell's scenario and store, the `SkipCause` it was skipped for,
and its engine, a `SourceEngine` of `SourceType::ALL` or a `Scope` for a cell that names none or spans all; no pattern
matches more than one key, and a misspelled engine fails where the entry is written. It carries a dated reason and what
closes it, and stops excusing on its expiry day, at the gate and again at the tag.
"""

from __future__ import annotations

import ast
import datetime as _dt
import functools
import re
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from .core import SkipCause
from .known_red import RENEWED
from .red_axes import SourceEngine


class Scope(Enum):
    """The engine column of a skipped cell that names no source engine: none (`-`) or every engine at once (`all`)."""

    NONE = "-"
    ALL = "all"


@dataclass(frozen=True)
class Excuse:
    """One excused env skip: its cell (scenario, store), the engine or scope it names, its dated reason, its expiry and the cause it excuses."""

    scenario: str
    engine: SourceEngine | Scope
    store: str
    reason: str
    expires: str
    cause: SkipCause = SkipCause.ENV

    def __post_init__(self) -> None:
        """Refuse an engine that is no `SourceEngine` or `Scope`, a cause that is no `SkipCause`, and a store or scenario that is a pattern."""
        if not isinstance(self.engine, (SourceEngine, Scope)):
            raise TypeError(f"{self.scenario}: engine {self.engine!r} is no SourceEngine or Scope")
        if not isinstance(self.cause, SkipCause):
            raise TypeError(f"{self.scenario}: cause {self.cause!r} is no SkipCause")
        if "*" in self.scenario or "*" in self.store:
            raise ValueError(f"{self.scenario}/{self.store}: an excuse names one cell, never a pattern")


def engine_of(text: str) -> SourceEngine | Scope | None:
    """The engine column a ledger row records, typed; None for a value no excuse can name."""
    for axis in (SourceEngine, Scope):
        try:
            return axis(text)
        except ValueError:
            continue
    return None


_EXPIRES = "2027-01-31"
_REVIEWED = "2026-11-22"
_MAIN = "14cd46ab"


def _reviewed(text: str) -> str:
    """A reason that says on which main it was reviewed and that the ledger is renewed until the architecture work closes."""
    return f"reviewed {_REVIEWED} on main {_MAIN}: {text}; {RENEWED}"


BY_DESIGN_SKIPS = (
    ("gcp-secret-resolved", "the Secret Manager endpoint is a const https URL (crates/rivet-config/src/config/gcp_secret.rs) with no mock seam; the fetch-fail and token paths are graded",
     "the endpoint becomes overridable for a stub"),
    ("warehouse-load-snowflake", "the Snowflake API endpoint is built from the account name (crates/rivet-load-snowflake/src/snowflake_rest.rs) with no override and the cloud quota is never touched, so the Snowflake load error path after staging is not graded; the clickhouse and BigQuery paths are",
     "the Snowflake endpoint becomes overridable for a stub"),
)

STAND_SKIPS = (
    ("no_secret_in_output/success-path", Scope.NONE, "the stand holds no provisioned canary users, so the right-password success path of the source engines is not graded",
     "the seed provisions a canary user per source engine"),
    ("no_secret_in_output/state-tls-success", Scope.NONE, "the stand postgres and the cdc primary run ssl=off (`show ssl`), so state over TLS success is not graded; the sslmode=require error path is",
     "the stand postgres serves TLS"),
    ("no_secret_in_output/oracle-cdc-events", Scope.NONE, "the stage has no cell that drives Oracle CDC with events although the stand runs Oracle, so it is not graded; "
     "re-read 2026-11-26 on main 9dfb85d9: the stage still records this skip with no cell behind it",
     "a cell drives an Oracle CDC run with events"),
    *((f"no_secret_in_output/slot-reach/{sl}", Scope.NONE, f"no command connects to the {sl} credential slot on the stand, so its cells are clean but ungraded",
       f"a stub or cloud account answers the {sl} slot") for sl in ("ambient", "snowflake")),
    ("cloud_legs", Scope.NONE, "the gate host has no cloud credentials or bucket, so the cloud tier (no_silent_null_cloud, no_secret_in_output_cloud, no_debris_after_stop_cloud) is not graded",
     "the gate host is given a test project and bucket"),
)

EXCUSES: tuple[Excuse, ...] = (
    *(Excuse(f"no_secret_in_output/{name}", Scope.NONE, "-", _reviewed(f"{why}; closes when {closes}"), _EXPIRES)
      for name, why, closes in BY_DESIGN_SKIPS),
    *(Excuse(scenario, engine, "-", _reviewed(f"{why}; closes when {closes}"), _EXPIRES)
      for scenario, engine, why, closes in STAND_SKIPS),
)


@functools.cache
def _spellings() -> dict[str, tuple[frozenset[str], tuple[re.Pattern[str], ...]]]:
    """Per module of the gate that records a skip: the strings it spells, and its f-strings as patterns whose holes are groups."""
    out = {}
    for path in sorted(Path(__file__).resolve().parent.glob("*.py")):
        text = path.read_text()
        if ".skipped(" not in text or path.stem in ("skip_allow", "known_red", "__main__"):
            continue
        nodes = list(ast.walk(ast.parse(text)))
        words = frozenset(n.value for n in nodes if isinstance(n, ast.Constant) and isinstance(n.value, str))
        forms = ("".join(re.escape(v.value) if isinstance(v, ast.Constant) else "(.+)" for v in n.values) for n in nodes if isinstance(n, ast.JoinedStr))
        out[path.stem] = (words, tuple(re.compile(f) for f in sorted(set(forms)) if f.replace("(.+)", "")))
    return out


def recorded(scenario: str, store: str) -> bool:
    """Whether one module of the gate that records skips spells both names: as a string, or as an f-string whose every hole is a string it spells."""
    def spelled(name: str, words: frozenset[str], forms: tuple[re.Pattern[str], ...]) -> bool:
        """`name` as the module can print it."""
        return name in words or any(m and set(m.groups()) <= words for m in (f.fullmatch(name) for f in forms))
    return any(spelled(scenario, *spells) and spelled(store, *spells) for spells in _spellings().values())


def unrecorded(entries: tuple[Excuse, ...] | None = None) -> list[str]:
    """The entries whose cell no stage of the gate can record: a renamed or deleted stage leaves its excuse behind."""
    return [f"{a.scenario}/{a.store}: no module of the gate records a skip of this cell" for a in (EXCUSES if entries is None else entries) if not recorded(a.scenario, a.store)]


def excused(scenario: str, engine: str, store: str, today: _dt.date | None = None, cause: SkipCause = SkipCause.ENV) -> Excuse | None:
    """The entry keyed by exactly this cell, cause and engine that excuses its skip today, if any."""
    today = today or _dt.date.today()
    key = (scenario, store, cause, engine_of(engine))
    for a in EXCUSES:
        if (a.scenario, a.store, a.cause, a.engine) == key and today <= _dt.date.fromisoformat(a.expires):
            return a
    return None
