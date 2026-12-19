"""Known reds: gate failures acknowledged with a reason and an expiry, so a red gate on main
is red ONLY for recorded reasons. A matching failure is reported as KNOWN, not blocking; an
expired entry blocks again; an entry that a FULL run on its platform owes and that no failure
matched blocks too (fixed, re-keyed or run again).
An entry is keyed by (cell id, code, engine, side): its cell (stage, engine, cell, tier) and the typed
code its red carries (`code_of`: the shape, the product `Code`s of `codes::ALL`, the shape's own
fields such as a step, an exit, counts or a no-silent-null class, and for a live cell the panic
kind or the `Leftover` the rig oracle names, and the `Side` (batch, stream or an explicit none) and exit the harness's `side=<leg> refused[CODE exit N]` token prints), never the wording around them. The entry names that
code as its pin (a `Code`, `Leftover`, `Panic`, `Verdict` or `Shape` member), keeps the red line it
was recorded from, and a recorded line that does not carry the pin is refused where it is written;
a code the product no longer declares fails at import. Only a line that carries nothing typed is
compared by its words (a timing, a source location or a temp path differing only where the
recorded line has one of the same kind), and no ledger entry may be such a line. Its typed
`Cause`, expiry and renewal: the expiry reaches at most `HORIZON` past its typed `written` date,
or past the reviewed date of its own `Renewal`; a renewal reason two entries share is refused.

An open product defect is pinned by a live_suite cell that asserts the CORRECT behaviour and so
fails until the fix lands: the cell is named `open_defect_*` and marked `live+gate-only` (CI has no
such ledger and would only go red), and its entry here is `<module>::<fn>` with the typed code of
its first panic line, the defect's own symptom. The fix PR deletes the entry; the cell stays as the regression guard.
"""

from __future__ import annotations

import datetime as _dt
import importlib.util
import os
import re
import sys
from dataclasses import dataclass, field, replace
from enum import Enum
from unittest import mock

from . import red_heads
from .live_owners import ROOT, SOURCE_ENGINES, Engine
from .perf_matrix import SCENARIO as PERF_SCENARIO
from .property_no_silent_null import FAIL_CLASSES
from .red_axes import REFUSAL_FORMS, SIDE_FORMS, Code, Leftover, Side, SourceEngine, codes_in


def key_forms() -> tuple[str, ...]:
    """Every line the producers' key-forming functions print over their own axes: the lines whose head a template interpolates."""
    from . import cloud_legs, memory_within_budget
    from . import property_no_silent_null as nsn
    from . import property_no_silent_null_cdc as nsn_cdc
    from . import property_no_silent_null_load as nsn_load

    lines = [cloud_legs.ledger_message(prop, tier, "CAUSE", []) for prop in cloud_legs.PROPS for tier in cloud_legs.TIERS]
    lines += [nsn.failure_message(engine, "CAUSE", [], scenario, tier) for engine in SOURCE_ENGINES
              for scenario in (nsn.SCENARIO, nsn_cdc.SCENARIO, nsn_load.SCENARIO, nsn_load.CLOUD_SCENARIO) for tier in ("", "smoke", "full")]
    lines += [memory_within_budget.message(e, leg.name, memory_within_budget.OVER) for e in memory_within_budget.ENGINES for leg in memory_within_budget.legs(e)]
    return tuple(lines)


def producer_lines() -> tuple[tuple[str, str], ...]:
    """Every (where, text) a producer prints with a stage head: each template text and each key-form line, an unknown part read as `{}`."""
    out = [(t.where, x) for t in red_heads.templates() for x in t.texts if red_heads.HEAD.match(x)]
    return (*out, *(("key_forms", x) for x in key_forms()))


def _stage_axes() -> tuple[dict[str, str], frozenset[str]]:
    """Every stage head the producers print, by member name, and the heads whose every literal first bracket segment is an engine."""
    lines = [x for _, x in producer_lines()] + [nightly_key("m", "k", "c")]
    seen: dict[str, set[str]] = {}
    for x in lines:
        head = red_heads.HEAD.match(x)["head"]
        first = x[len(head):]
        seg = first[1:].partition("]")[0].partition("/")[0] if first.startswith("[") else ""
        seen.setdefault(head, set()).update({seg} if seg and red_heads.HOLE not in seg else set())
    engines = {e.value for e in Engine}
    names: dict[str, str] = {"LIVE": "live"}
    for head in sorted(seen):
        name = next(n for n in (re.sub(r"\W+", "_", head).strip("_").upper(), re.sub(r"\W+", "_", head).strip("_"), f"{head.upper()}_") if n not in names)
        names[name] = head
    return names, frozenset(h for h, segs in seen.items() if segs and segs <= engines)


def nightly_key(matrix: str, kind: str, cause: str) -> str:
    """The class of a nightly red: the matrix, the engine or kind its cell names, and the first word of its cause."""
    return f"nightly[{matrix}|{kind}] {cause}"


_STAGES, _ENGINE_STAGES = _stage_axes()
Stage = Enum("Stage", _STAGES)
Stage.__doc__ = "The head of a red line: every stage, matrix or ledger head a producer prints."
_LONGEST_FIRST = tuple(sorted(Stage, key=lambda s: -len(s.value)))
_LIVE_CELL = re.compile(r"^[A-Za-z_]\w*::\w[\w:]*$")
_TIER = re.compile(r"^[a-z]+$")
_LIVE_LINE = re.compile(r"^(?P<cell>[A-Za-z_]\w*::\w[\w:]*) — (?P<detail>.+)$", re.S)
_NIGHTLY_LINE = re.compile(r"^nightly\[(?P<cell>[^\]]+)\] (?P<detail>.+)$", re.S)
_REST = re.compile(r"^(?:\[(?P<bracket>[^\]]*)\])?(?:(?: (?P<tier>[a-z]+))?: (?P<detail>.*)|(?P<raw>(?<=\]).*))$", re.S)


@dataclass(frozen=True)
class RedKey:
    """One red line as typed axes: the stage that prints it, the engine and cell it names, its tier and the rest of the line (after `: `, or verbatim after the bracket when `sep` is empty)."""

    stage: Stage
    engine: Engine | None
    cell: str | None
    detail: str
    tier: str | None = None
    sep: str = ": "
    seen: str = field(default="", compare=False, repr=False)
    pin: object = field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        """Refuse an axis value the stage cannot print, so a misspelled key fails where it is written."""
        if not isinstance(self.stage, Stage):
            raise TypeError(f"stage {self.stage!r} is not a Stage")
        if self.engine is not None and not isinstance(self.engine, Engine):
            raise TypeError(f"{self.stage.value}: engine {self.engine!r} is not an Engine")
        if self.stage in (Stage.LIVE, Stage.NIGHTLY) and self.engine is not None:
            raise ValueError(f"{self.stage.value} names no engine, got {self.engine!r}")
        if self.stage.value in _ENGINE_STAGES and self.engine is None:
            raise TypeError(f"{self.stage.value} names an Engine first in its bracket, got none")
        if self.cell is not None and (not self.cell or "]" in self.cell):
            raise ValueError(f"{self.stage.value}: cell {self.cell!r} is empty or closes the bracket")
        if self.engine is None and self.cell and self.cell.partition("/")[0] in {e.value for e in Engine}:
            raise ValueError(f"{self.stage.value}: cell {self.cell!r} opens with an engine; name it as Engine.{self.cell.partition('/')[0].upper()}")
        if self.stage is Stage.LIVE and not _LIVE_CELL.match(self.cell or ""):
            raise ValueError(f"live cell {self.cell!r} is not `module::fn`")
        if self.stage is Stage.NIGHTLY and "|" not in (self.cell or ""):
            raise ValueError(f"nightly cell {self.cell!r} is not `matrix|kind`")
        if self.tier is not None and not _TIER.match(self.tier):
            raise ValueError(f"tier {self.tier!r} is not a lowercase word")
        if self.sep not in (": ", "") or (not self.sep and (self.tier or not (self.engine or self.cell))):
            raise ValueError(f"{self.stage.value}: separator {self.sep!r} needs a bracket and no tier")

    @property
    def recorded(self) -> RedKey:
        """The red line this entry key was written from: its cell with the detail as recorded (the pin itself when none was)."""
        return replace(self, detail=self.seen or self.detail, seen="")

    @property
    def text(self) -> str:
        """The whole line the stage prints for this key."""
        if self.stage is Stage.LIVE:
            return f"{self.cell} — {self.detail}"
        if self.stage is Stage.NIGHTLY:
            return f"{self.stage.value}[{self.cell}] {self.detail}"
        bracket = "/".join(x for x in (self.engine and self.engine.value, self.cell) if x)
        head = f"{self.stage.value}[{bracket}]" if bracket else self.stage.value
        return f"{head}{f' {self.tier}' if self.tier else ''}{self.sep}{self.detail}"

    @classmethod
    def parse(cls, line: str) -> RedKey:
        """The key of a line a stage prints; a ValueError when the line names an unknown stage or engine or does not read back whole."""
        if m := _LIVE_LINE.match(line):
            key = cls(Stage.LIVE, None, m["cell"], m["detail"])
        elif m := _NIGHTLY_LINE.match(line):
            key = cls(Stage.NIGHTLY, None, m["cell"], m["detail"])
        else:
            stage, m = next(((s, m) for s in _LONGEST_FIRST if line.startswith(s.value) and (m := _REST.match(line[len(s.value):]))), (None, None))
            if stage is None:
                raise ValueError(f"{line!r} is no red line of a known stage")
            first, _, rest = (m["bracket"] or "").partition("/")
            if stage.value in _ENGINE_STAGES or first in {e.value for e in Engine}:
                engine, cell = Engine(first), rest or None
            else:
                engine, cell = None, m["bracket"]
            colon = m["raw"] is None
            key = cls(stage, engine, cell, m["detail"] if colon else m["raw"], m["tier"], ": " if colon else "")
        if key.text != line:
            raise ValueError(f"{line!r} reads back as {key.text!r}")
        return key


class Cause(str, Enum):
    """Why an acknowledged cell is red: the product is wrong, the harness grades it wrongly, the stand, a flake, or the infrastructure."""

    PRODUCT = "product"
    HARNESS = "harness"
    STAND = "stand"
    FLAKE = "flake"
    INFRA = "infra"


class Shape(Enum):
    """The kind of cause a red line states, read once from its detail."""

    EXIT = "a step's exit code and refusal"
    REFUSAL = "a coded refusal"
    PANIC = "a live cell's first panic line"
    DIFFERS = "the fields an A/B diff names"
    SCHEMA = "the two schemas that differ"
    PARTS = "parts that differ in bytes"
    COUNT = "the scenarios a count row names"
    CLASS = "the leading cause word of a gate class"
    PERF = "counters and their directions"
    NIGHTLY = "a nightly class word"
    STATED = "any other stated cause"


@dataclass(frozen=True)
class CauseClass:
    """The cause a red line states: its shape and the fields of that shape."""

    shape: Shape
    what: tuple[str, ...]


_SHAPES: tuple[tuple[Shape, re.Pattern[str]], ...] = (
    (Shape.EXIT, re.compile(r"^(?P<step>\S+): (?P<who>\w+) exit (?P<exit>\d+) \[(?P<code>[A-Z_]+)\](?P<rest>.*)$", re.S)),
    (Shape.DIFFERS, re.compile(r"^DIFFERS from the previous release in (?P<fields>.+?) — (?P<rest>.*)$", re.S)),
    (Shape.SCHEMA, re.compile(r"^the schemas differ: previous (?P<prev>.+), this (?P<this>.+)$", re.S)),
    (Shape.PARTS, re.compile(r"^(?P<differ>\d+) of (?P<total>\d+) parts differ in (?P<what>bytes)$")),
    (Shape.COUNT, re.compile(r"^(?P<compared>\d+) scenarios compared, (?P<differ>\d+) DIFFER \((?P<names>[^)]*)\)(?P<rest>.*)$", re.S)),
    (Shape.CLASS, re.compile(r"^(?P<cause>[A-Z_]+) over \d+ [^#]+ #[0-9a-f]+$")),
)
_CODED = re.compile(r"\[RIVET_[A-Z_]+")
_PERF_CUT = re.compile(r"^\w+ [<>](?:; \w+ [<>])*$")
_DRIFT = (
    re.compile(r" at [\w.\-/]+\.rs:\d+(?::\d+)?"),
    re.compile(r" after \d+(?:\.\d+)?m?s\b"),
    re.compile(r"\(\d+(?:\.\d+)?m?s\)"),
    re.compile(r"(?:/tmp|/private/var/folders|/var/folders)(?:/[\w.\-]+)+|(?:/[\w.\-]+)*/\.claude/worktrees(?:/[\w.\-]+)+"),
)
_DRIFT_ANY = re.compile("|".join(f"(?:{d.pattern})" for d in _DRIFT))


def same(text: str, recorded: str) -> bool:
    """Whether `text` is `recorded` word for word, a timing, a source location or a temp or worktree path differing only where `recorded` has one of the same kind."""
    parts, pos = [], 0
    for m in _DRIFT_ANY.finditer(recorded):
        kind = next(d for d in _DRIFT if d.fullmatch(m.group(0)))
        parts += [re.escape(recorded[pos:m.start()]), f"(?:{kind.pattern})"]
        pos = m.end()
    parts.append(re.escape(recorded[pos:]))
    return re.fullmatch("".join(parts), text, re.S) is not None


def cause_of(line: RedKey) -> CauseClass:
    """The cause class of one red line: its shape and that shape's fields as printed."""
    if line.stage is Stage.NIGHTLY:
        return CauseClass(Shape.NIGHTLY, (line.detail,))
    if line.stage is Stage.PERF:
        cut = perf_key(line.text)
        body = RedKey.parse(cut).detail if cut else line.detail if _PERF_CUT.match(line.detail) else None
        if body is not None:
            return CauseClass(Shape.PERF, (body,))
    for shape, rx in _SHAPES:
        if m := rx.match(line.detail):
            return CauseClass(shape, tuple(m.groupdict().values()))
    if _CODED.search(line.detail):
        return CauseClass(Shape.REFUSAL, (line.detail,))
    return CauseClass(Shape.PANIC if line.stage is Stage.LIVE else Shape.STATED, (line.detail,))


Verdict = Enum("Verdict", {c: c for c in FAIL_CLASSES})
Verdict.__doc__ = "The failure class a no-silent-null cell set prints, from the producer's own `FAIL_CLASSES`."


class Panic(Enum):
    """How a live cell's first panic line opens: a std assertion, an unwrap, or any other panic."""

    ASSERT_EQ = "assertion `left == right` failed"
    ASSERT_NE = "assertion `left != right` failed"
    ASSERT = "assertion failed: "
    UNWRAP = "called `"
    PANIC = ""


_ORACLE_LEFTOVER = re.compile(r"^rig oracle: (?P<slug>[a-z-]+): ")
_FIELDS = {Shape.EXIT: ("step", "who", "exit"), Shape.DIFFERS: ("fields",), Shape.SCHEMA: ("prev", "this"),
           Shape.PARTS: ("differ", "total", "what"), Shape.COUNT: ("compared", "differ", "names"), Shape.CLASS: ("cause",)}
_UNTYPED = (Panic.PANIC, Panic.UNWRAP)


_REFUSED = re.compile(rf"(?:(?<!\S)side=(?P<side>{'|'.join(SIDE_FORMS)}) )?refused\[(?P<code>\w+) exit (?P<exit>-?\d+|signal)\]")


def refusal_of(detail: str) -> tuple[Side, tuple[tuple[str | None, int | None], ...]]:
    """The side and the `(code, exit)` of each `refused[CODE exit N]` token the harness prints (`refusal`, `Side::refused`), `None` for an uncoded code or a signal: the one `side=<leg>` token adjacent to a refusal, `Side.NONE` when there is none, `Side.AMBIGUOUS` when there are several or a `side=` stands anywhere else."""
    found = list(_REFUSED.finditer(detail))
    sides = [m["side"] for m in found if m["side"]]
    side = Side.AMBIGUOUS if len(sides) > 1 or detail.count("side=") != len(sides) else Side(sides[0]) if sides else Side.NONE
    return side, tuple((None if m["code"] == "uncoded" else m["code"], None if m["exit"] == "signal" else int(m["exit"])) for m in found)


@dataclass(frozen=True)
class RedCode:
    """The typed code of a red line: its shape, the `RIVET_*` codes it carries, the shape's own fields, the `Side` that refused and the `(code, exit)` of each refusal token; `words` only for a line that carries nothing typed."""

    shape: Shape
    codes: frozenset = frozenset()
    fields: tuple = ()
    words: str | None = None
    side: Side = Side.NONE
    refusals: tuple[tuple[str | None, int | None], ...] = ()

    def members(self) -> frozenset:
        """Every typed member an entry may name as its pin."""
        return frozenset({self.shape, *self.codes, *(f for f in self.fields if isinstance(f, Enum))})


def panic_kind(detail: str) -> Panic | Leftover:
    """The leftover a rig-oracle line names, else the std form the panic line opens with."""
    if (m := _ORACLE_LEFTOVER.match(detail)) and m["slug"] in {x.value for x in Leftover}:
        return Leftover(m["slug"])
    return next(p for p in Panic if detail.startswith(p.value))


def code_of(line: RedKey) -> RedCode:
    """The typed code of one red line, read once from its detail; the words are kept only when no product code, shape field or assertion types it."""
    if line.stage in (Stage.NIGHTLY, Stage.PERF) and (c := cause_of(line)).shape in (Shape.NIGHTLY, Shape.PERF):
        return RedCode(c.shape, fields=c.what) if c.shape is Shape.PERF else RedCode(c.shape, words=line.detail)
    codes = codes_in(line.detail)
    typed = any(isinstance(c, Code) for c in codes)
    for shape, rx in _SHAPES:
        if m := rx.match(line.detail):
            fields = tuple(m[f] for f in _FIELDS[shape])
            if shape is Shape.DIFFERS:
                fields = tuple(sorted(fields[0].split(", ")))
            elif shape is Shape.CLASS:
                fields = (Verdict[fields[0]] if fields[0] in Verdict.__members__ else fields[0],)
            return RedCode(shape, codes, fields, None if typed or shape is not Shape.EXIT else line.detail, *refusal_of(line.detail))
    if line.stage is Stage.LIVE:
        kind = panic_kind(line.detail)
        return RedCode(Shape.PANIC, codes, (kind,), None if typed or kind not in _UNTYPED else line.detail, *refusal_of(line.detail))
    return RedCode(Shape.REFUSAL if typed else Shape.STATED, codes, (), None if typed else line.detail, *refusal_of(line.detail))


def agrees(line: RedCode, recorded: RedCode) -> bool:
    """Whether a line's code is the recorded one: shape, codes, fields, side and each refusal's `(code, exit)` equal, and the words, when untyped, equal up to the drift `same` allows."""
    return (line.shape, line.codes, line.fields, line.side, line.refusals) == (recorded.shape, recorded.codes, recorded.fields, recorded.side, recorded.refusals) \
        and (line.words is None) == (recorded.words is None) and (line.words is None or same(line.words, recorded.words))


def label(pin: object) -> str:
    """The text a typed pin is named by in the entry's key line."""
    if isinstance(pin, (Code, Leftover, Verdict)):
        return pin.value
    if isinstance(pin, (Panic, Shape)):
        return pin.name
    raise TypeError(f"pin {pin!r} is no typed code (Code, Leftover, Panic, Verdict or Shape)")


@dataclass(frozen=True)
class Renewal:
    """One extension of an entry's expiry: the date the entry was reviewed and a one-line reason of its own."""

    reviewed: str
    why: str


@dataclass(frozen=True)
class KnownRed:
    """One acknowledged defect: the cell it excuses with the fragment its failure carries, its cause, its dated reason, its expiry, the date it was written, the other cells it may print in and its renewal."""

    key: RedKey
    cause: Cause
    reason: str
    expires: str
    written: _dt.date
    alt: tuple[RedKey, ...] = ()
    platform: str | None = None
    renewed: Renewal | None = None

    @property
    def match(self) -> str:
        """The entry's own key as one line: its cell and its pin."""
        return self.key.text

    def keys(self) -> tuple[str, ...]:
        """Every key line of this one defect."""
        return tuple(k.text for k in (self.key, *self.alt))

    def cells(self) -> frozenset[tuple]:
        """The identity of every cell this defect may print in."""
        return frozenset(cell_id(k) for k in (self.key, *self.alt))


def cell_id(key: RedKey) -> tuple:
    """The identity of the cell a key names, its detail left out: the stage, the engine, the cell and the tier."""
    return (key.stage, key.engine, key.cell, key.tier)


def read(msg: str) -> RedKey | None:
    """The typed key of a failure or pass line (a live-cell frame unwrapped), else None when no stage prints it."""
    try:
        return RedKey.parse(unframed(msg))
    except ValueError:
        return None


def pinned(line: RedKey, pin: RedKey) -> bool:
    """Whether `line` carries the pin of the entry key `pin`: a perf line by its counters and directions, numbers cut; any other by the fragment as a whole word run."""
    if line.stage is Stage.PERF:
        return cause_of(line) == CauseClass(Shape.PERF, (pin.detail,))
    return re.search(rf"(?<!\w){re.escape(pin.detail)}(?!\w)", line.detail) is not None


def holds(line: RedKey, key: RedKey) -> bool:
    """Whether `line` is the red `key` was written for: the same cell (and so engine) and the typed code of its recorded line."""
    return cell_id(line) == cell_id(key) and agrees(code_of(line), code_of(key.recorded)) and (key.pin is not None or pinned(line, key))


def held(line: str, pin: object) -> RedKey:
    """The entry key of a recorded red line, named by the typed code it carries; a ValueError when the line does not carry it or names its side ambiguously."""
    key = RedKey.parse(line)
    if pin not in code_of(key).members():
        raise ValueError(f"{line[:100]!r} does not carry {pin!r}: its code is {code_of(key)}")
    if code_of(key).side is Side.AMBIGUOUS:
        raise ValueError(f"{line[:100]!r} names its side ambiguously: one `side=<leg> refused[...]` token or none")
    return replace(key, detail=label(pin), seen=key.detail, pin=pin)


_EXPIRES = "2027-01-31"
HORIZON = _dt.timedelta(days=92)
MAX_PIN_LEN = 48
RENEWED = "renewed 2026-12-16 without re-review by owner decision: the ledgers are re-reviewed on the live stand when the ADR-0042/0043/0044 architecture work closes"
GATE, ISLAND, OFFLINE, NIGHTLY = "gate", "island", "offline", "nightly"
NO_ISLAND = re.compile(r"(?!)")
_OFFLINE_TIER = re.compile(r"\[offline\]: ")
_NIGHTLY_KEY = re.compile(r"^nightly\[")
_GATE_CLASS = re.compile(r"^(?P<matrix>[a-z_]+)\[(?P<kind>[a-z_]+)\](?: (?P<tier>[a-z]+))?: (?P<cause>[A-Z_]+)(?: over |$)")
_CELL = re.compile(r"^(?P<cell>[A-Za-z_]\w*::\w[\w:]*) — ")
_PERF_LINE = re.compile(r"^perf\[(?P<engine>[^\]/]+)/(?P<cell>[^\]]+)\]: (?P<body>.+)$", re.S)
_PERF_RATIO = r"[\d.e+\-]+"
_PERF_ITEM = re.compile(
    rf"(?P<counter>[A-Za-z]\w*) -?\d+ (?:(?P<gt>>) -?\d+×{_PERF_RATIO}\+-?\d+"
    rf"|(?P<lt><) -?\d+/{_PERF_RATIO}: either the counter lost the run's cursors or the run improved more than {_PERF_RATIO}x; "
    rf"run again, and when the reading holds raise RIVET_LOSS_RATIO above {_PERF_RATIO})"
)
_PERF_RED = re.compile(r"^\s*✗ (?P<msg>perf\[.*)$")
_DATED = re.compile(r"\b20\d\d-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])\b")
_LOAD_BLOCK = "cycle1/load: prev exit 1 [RIVET_LOAD_BLOCK_MISSING]: Error: [RIVET_LOAD_BLOCK_MISSING] config has no top-level `load:` block — add `load: { target, ... }` to load into a warehouse"
_MSSQL_NS = ("the schemas differ: previous [('id', 'BIGINT'), ('v', 'BIGINT'), ('updated_at', 'TIMESTAMP'), ('_rivet_exported_at', 'TIMESTAMP WITH TIME ZONE'), ('_rivet_row_hash', 'BIGINT')], "
             "this [('id', 'BIGINT'), ('v', 'BIGINT'), ('updated_at', 'TIMESTAMP_NS'), ('_rivet_exported_at', 'TIMESTAMP WITH TIME ZONE'), ('_rivet_row_hash', 'BIGINT')]")
_ORACLE_CDC_LOAD = (
    "Oracle CDC does not load yet (ADR-0037; the Oracle GA work). The previous release's `rivet init --mode cdc` writes no `load:` block, and this cell still drives the previous release through `load`, which refuses. `upgrade[oracle/cdc-load/init=this]` grades what the scaffold does promise (the baseline Parquet equals the source). The cycle stays unsupported until Oracle CDC loads. Pinned 2026-11-01 to the whole refusal line; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; reviewed 2026-11-22: unverified on stand, the cell was not run; by source the loader still refuses an Oracle CDC stream on main and in v0.33.0 (the CDC-load refusal, now the engine capability seam Capability::CdcLoad), so the previous release still scaffolds no load block; closes when Oracle CDC loads (ADR-0037, Oracle GA); reviewed 2026-11-25: both lines printed again by the devbox gate run of main 235c5181, still red; reviewed 2026-11-28 on main cfefd496: the upgrade stage on the live stand against the v0.33.0 binary printed both lines again and upgrade[oracle/cdc-load/init=this] passed, still red; " + RENEWED
)


def host() -> str:
    """The platform of this gate run, as the seeded recall names it: `linux` or `macos`."""
    from dev.seeded.recall import host_platform

    return host_platform()


def here(k: KnownRed) -> bool:
    """Whether `k` holds on this host: an entry that names no platform holds on every one."""
    return k.platform is None or k.platform == host()


def nightly_red(matrix: str, kind: str, cause: str) -> RedKey:
    """The typed key of a nightly red class: the matrix, the engine or kind its cell names, and the first word of its cause."""
    return RedKey(Stage.NIGHTLY, None, f"{matrix}|{kind}", cause)


def perf_key(msg: str) -> str | None:
    """`perf[engine/cell]: counter op; ...` of a perf line whose every finding is a whole counter reading, numbers cut; None when any text is left over."""
    m = _PERF_LINE.match(msg)
    if not m:
        return None
    body, pos, reads = m["body"], 0, []
    while item := _PERF_ITEM.match(body, pos):
        reads.append(f"{item['counter']} {'>' if item['gt'] else '<'}")
        pos = item.end()
        if pos == len(body):
            return f"perf[{m['engine']}/{m['cell']}]: " + "; ".join(reads)
        if not body.startswith("; ", pos):
            return None
        pos += 2
    return None


def perf_class(msg: str) -> str | None:
    """The nightly class of a perf line or key: the cell it names and its counters with their direction (the whole text when none is read); None for no perf line."""
    m = _PERF_LINE.match(perf_key(msg) or msg)
    return m and nightly_key("gate", f"{m['engine']}/{PERF_SCENARIO}/{m['cell']}", f"PERF {m['body']}")


def perf_red(line: str) -> str | None:
    """The class of a `✗ perf[...]` line of a gate log, else None."""
    m = _PERF_RED.match(line)
    return perf_class(m["msg"]) if m else None


def _open(cell: str, panic: str, pin: object, cause: Cause, written: _dt.date, reason: str) -> KnownRed:
    """The entry of one `open_defect_*` live cell: its test path, the first line of its panic as recorded and the typed code it carries."""
    return KnownRed(held(f"{cell} — {panic}", pin), cause, reason, _EXPIRES, written)



KNOWN_RED: tuple[KnownRed, ...] = (
    KnownRed(held(f"upgrade[oracle/cdc-load]: {_LOAD_BLOCK}", Code.RIVET_LOAD_BLOCK_MISSING), Cause.PRODUCT,
             _ORACLE_CDC_LOAD,
             _EXPIRES, _dt.date(2026, 11, 1)),
    KnownRed(held(f"upgrade[oracle/cdc-load/tz=Asia/Tokyo]: {_LOAD_BLOCK}", Code.RIVET_LOAD_BLOCK_MISSING), Cause.PRODUCT,
             _ORACLE_CDC_LOAD,
             _EXPIRES, _dt.date(2026, 11, 1)),
    KnownRed(held("no_silent_null_cdc[mssql]: CHECK_RUN_SPLIT over 3 source->override pairs #1d290db3", Verdict.CHECK_RUN_SPLIT), Cause.PRODUCT,
             "2026-11-19: CDC leg, PR-PRECHECK: check exits 0 and run refuses RIVET_SOURCE_VALUE_UNREPRESENTABLE (exit 5) because check reads no values; open, closes when check decides the remaining refusal or the owner accepts it; accepted 2026-11-12: 0.33 ships it as a known issue, 0.34 closes it; re-keyed 2026-11-21 from two release-binary runs on 4b389582 over the pairs left once the grid stopped grading group-mates of a refused column and format refusals as stream failures; reviewed 2026-11-22 on main 1606571b: cdc stage on the live stand printed this exact key (35 pairs), still red; reviewed 2026-11-28 on main cfefd496: the cdc stage on the live stand printed this exact key (35 pairs), still red; re-measured 2026-11-28 on the PR build (live stand, release binary of 8ee7cb4a, product code unchanged): 40 pairs over 138 cells, every cell CHECK_RUN_SPLIT; main with the same binary reads 38 pairs over 134 cells, and the two added pairs are the DATETIMEOFFSET to timestamp and timestamp_tz fine-fraction units on the added and type_changed legs (4 cells, RIVET_SOURCE_CDC_PREREQUISITE, the same refusal as every other unit on those legs); closes with the same check decision; re-review 2026-12-15; keyed by class 2026-11-29: the delivered columns add pairs on the added and type_changed legs, so the pair count grows with the ledger, same cause; measured on the live stand with the release binary of 388d352a1: 72 pairs #8d01f621 over 264 CHECK_RUN_SPLIT cells and the 6 SILENT_NULL cells of the entry below; re-keyed 2026-11-30 from 72 to 2 pairs #04533e41 over 10 CHECK_RUN_SPLIT cells, all RIVET_SOURCE_VALUE_UNREPRESENTABLE (BIGINT to decimal(18,4) and decimal(9,2) on the data legs, a value refusal that belongs to the run): check and doctor now ask the stream's prerequisites the run asks, so the 250 RIVET_SOURCE_CDC_PREREQUISITE cells on the added and type_changed legs are a stop check reports alike, graded by the grid as the contract (a capture instance keeps the columns it was enabled over; the stop names the re-enable remedy); measured on the live stand with the release binary of the PR build; re-keyed 2026-12-02 from 2 to 5 pairs #80330756 over 26 CHECK_RUN_SPLIT cells on the merged head 8d51a80f (PASS 1787, SILENT_NULL 0, CDC_VERDICT_DIFFERS 0): the 8 cells of the 2 BIGINT pairs, and the 18 cells of TEXT, NTEXT and IMAGE (system_type_id 35, 99, 34; every stream leg in csv and parquet) where check exits 0 and run exits 1 RIVET_SOURCE_CDC_PREREQUISITE: since #1295 the run refuses a delete row whose columns include text, ntext or image (refuse_legacy_lob_delete, crates/rivet-source/src/source/mssql/cdc.rs), so the refusal comes only when a delete row arrives and check does not signal it yet (the 6 SILENT_NULL cells of the deleted #1d290db3 entry are these refusals now); the removed DDL leg is the contract stop like added and type_changed, since the grid's legs share one table that keeps nsn_add; closes with a check-side WARN or coded report line for these columns, not a hard refusal, so insert-only tables are not over-refused; re-keyed 2026-12-03 from 5 to 3 pairs #1d290db3 over 18 CHECK_RUN_SPLIT cells on the release binary of 214d252d (live stand, PASS all other cells, SILENT_NULL 0): only TEXT, NTEXT and IMAGE remain red, the BIGINT pairs no longer split; the no_silent_null_cdc[mysql] entry is deleted, its cell measured RED=0 over 3325 PASS; " + RENEWED,
             _EXPIRES, _dt.date(2026, 11, 19)),
    KnownRed(held("ab-diff[keyset_parallel]: DIFFERS from the previous release in files, manifest.fingerp, manifest.part_co, manifest.fingerprints[len], "
                  "manifest.fingerprints[0], manifest.part_count — an observable behaviour change; it needs a verdict (intended and changelogged, or a regression)",
                  Shape.DIFFERS), Cause.PRODUCT,
             "2026-11-24: ab-diff against the previous release: the parallel keyset export (chunk_by_key, chunk_size 5000, parallel 4, 50000 rows) writes 64 parts where 0.33.0 wrote 12; rows read back by DuckDB are identical (50000), exit 0 on both; the cause is the recut of #1125 (an integer or uuid key takes the seek and recut path at any table size, so the ranges are cut by density instead of by exact row percentiles), changelogged in changelog.d/keyset-uuid-recut.md; a run crashed by the previous release is resumed by this build with no duplicate and no lost row (50000 rows, 50000 distinct ids, manifest success), as it is by each release alone, measured 2026-11-24 on the live stand; intended by #1125, recorded 2026-11-24; closes when 0.34.0 is the previous release the ab-diff compares against, or when the part count is graded as intended; reviewed 2026-11-28 on main cfefd496: the ab-diff stage on the live stand against the v0.33.0 binary printed this exact key, still red; " + RENEWED,
             _EXPIRES, _dt.date(2026, 11, 24)),
    KnownRed(held("ab-diff: 8 scenarios compared, 1 DIFFER (keyset_parallel) — see the rows above", Shape.COUNT), Cause.PRODUCT,
             "2026-11-24: the count row of the ab-diff stage that reports the keyset_parallel part-count difference of the entry above; closes with it; reviewed 2026-11-28 on main cfefd496: the ab-diff stage on the live stand against the v0.33.0 binary printed this exact count row, still red; " + RENEWED,
             _EXPIRES, _dt.date(2026, 11, 24)),
    KnownRed(held("byte-identical[mysql/full]: 1 of 1 parts differ in bytes", Shape.PARTS), Cause.PRODUCT,
             "2026-11-24: v0.33.0 against this binary, same rows, same init config: the part's bytes differ and nothing else does; the Arrow field metadata of every MySQL date, datetime and timestamp column reads rivet.fidelity compatible where v0.33.0 wrote exact (#1084, see #994, changelog.d/fix-994-zero-date-fidelity-and-counts.md, a declared Behaviour change); the rows, the Parquet schema and the column statistics are equal, which is why the stamped cells pass; measured 2026-11-24 on a v0.33.0 release binary and a debug build of main 65586b63 over the gate's own 250000-row seed; open, closes when the release the gate grades against carries #1084: the cell passes and the entry is removed; reviewed 2026-11-28 on main cfefd496: the bytes stage on the live stand against the v0.33.0 binary printed both keys (full 1 of 1, chunked 3 of 3), still red; " + RENEWED,
             _EXPIRES, _dt.date(2026, 11, 24),
             alt=(held("byte-identical[mysql/chunked]: 3 of 3 parts differ in bytes", Shape.PARTS),)),
    KnownRed(held("byte-identical[mssql/full]: 1 of 1 parts differ in bytes", Shape.PARTS), Cause.PRODUCT,
             "2026-11-24: v0.33.0 against this binary, same rows, same init config: a DATETIME2(7) column is Timestamp(ns) where v0.33.0 wrote Timestamp(us), so the part's bytes differ and the stamped cells read updated_at as TIMESTAMP_NS against TIMESTAMP (#1083, ADR-0038 CP1, changelog.d/mssql-datetime2-7-nanoseconds.md, a declared Behaviour change that keeps the 100 ns tick the old type dropped); datetime2(0..6), datetime and smalldatetime are unchanged; measured 2026-11-24 on a v0.33.0 release binary and a debug build of main 65586b63 over the gate's own 250000-row seed; open, closes when the release the gate grades against carries #1083: the cells pass and the entry is removed; reviewed 2026-11-28 on main cfefd496: the bytes stage on the live stand against the v0.33.0 binary printed all four keys, still red; " + RENEWED,
             _EXPIRES, _dt.date(2026, 11, 24),
             alt=(held("byte-identical[mssql/chunked]: 3 of 3 parts differ in bytes", Shape.PARTS),
                  held(f"byte-identical[mssql/full_as_init_writes_it]: {_MSSQL_NS}", Shape.SCHEMA),
                  held(f"byte-identical[mssql/chunked_as_init_writes_it]: {_MSSQL_NS}", Shape.SCHEMA))),
    KnownRed(held("byte-identical[mongo/full]: 1 of 1 parts differ in bytes", Shape.PARTS), Cause.PRODUCT,
             "2026-11-24: v0.33.0 against this binary, same documents, same init config: the part's bytes differ and nothing else does; the flat _id column of a collection holding int keys is labelled rivet.native_type number (int, long, double or decimal) with rivet.fidelity logical_string where v0.33.0 wrote objectid and exact (#1045, see #996, changelog.d/fix-996-mongo-flat-id-label.md, a declared Behaviour change); the value of every cell and the column's Arrow type are unchanged, which is why the stamped cell passes; measured 2026-11-24 on a v0.33.0 release binary and a debug build of main 65586b63 over the gate's own 250000-document seed; open, closes when the release the gate grades against carries #1045: the cell passes and the entry is removed; reviewed 2026-11-28 on main cfefd496: the bytes stage on the live stand against the v0.33.0 binary printed this exact key, still red; " + RENEWED,
             _EXPIRES, _dt.date(2026, 11, 24)),
    KnownRed(RedKey(Stage.PERF, Engine.ORACLE, "cdc", "oracle_logical_reads >"), Cause.PRODUCT,
             "2026-12-06: accepted by the owner for 0.34.0; oracle_logical_reads 8994 > 6497×1.25+200 (run 47638128909 on 007aa0ae); first reading of a cell added by #1377; scoped to linux 2026-12-07: the devbox (macos) reads 454-531 against 453 and the cell passes there, so the entry excuses and is owed on linux only; closes with #1407",
             _EXPIRES, _dt.date(2026, 12, 6),
             platform="linux"),
    KnownRed(RedKey(Stage.PERF, Engine.MSSQL, "incremental", "mssql_logical_reads <"), Cause.PRODUCT,
             "2026-12-06: accepted by the owner for 0.34.0; mssql_logical_reads 126 < 1359/4 (run 47638128909 on 007aa0ae); first reading of a cell added by #1377; closes with #1408",
             _EXPIRES, _dt.date(2026, 12, 6)),
    KnownRed(nightly_red("refusal_names_true_cause", "source", "named"), Cause.PRODUCT,
             "2026-11-14: #917, the nightly refusal-names-true-cause part: refusals stay uncoded, name the wrong cause or a remedy flag that does not exist; open, closes with the fix of #917; reviewed 2026-11-28 on main cfefd496: nightly run 46123315079 printed exactly these 4 red classes (Gate parts verdict refusal-names-true-cause KNOWN 4, new 0): source|named (21 source/RIVET_VERIFY_* named in src and in neither errors.md nor codes::ALL), reader|the (metrics, metrics_json and journal name RIVET_SOURCE_CONNECT_FAILED, SOURCE_TABLE_NOT_FOUND or SOURCE_COLLECTION_NOT_FOUND where the reader does not, 15 rows offline and 15 live), word|printed (mysql max_execution_time prints RIVET_SOURCE_STATEMENT_TIMEOUT where TABLE_NOT_FOUND was injected), wording|remedy (RIVET_STATE_CHUNK_CHECKPOINT_GONE leads with a bare retry on exit 5); the 8 classes this entry held before (cause|uncoded, cmd|printed, cmd|uncoded, decoy|uncoded, field|uncoded, guard|printed, remedy|remedy, site|remedy) printed green and are removed so that a regression in them is a new red; " + RENEWED,
             _EXPIRES, _dt.date(2026, 11, 14),
             alt=tuple(nightly_red("refusal_names_true_cause", kind, cause) for kind, cause in (
                 ("reader", "the"), ("word", "printed"), ("wording", "remedy")))),
    _open("live_cdc::open_defect_a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream",
          "batch and the stream disagree on a timestamp declared text: batch delivered, stream side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
          Code.RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH, Cause.PRODUCT, _dt.date(2026, 11, 25),
          "2026-11-25: a PostgreSQL timestamp declared `text` is delivered by batch as the server's text (2024-02-29 13:14:15.5) while the stream writes chrono's text (2024-02-29 13:14:15.500); every CDC export (a pending baseline, a baseline already done and a stream-only export) refuses the declaration by RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH so one `__changes` never holds both spellings, while batch still delivers; closes when the stream writes the server's text; found in #1162, narrowed by the value-refusal text remedy; the ledger horizon is shared, so the entry is renewed with it; reviewed 2026-11-30 on the #1275 branch: the open-defects grader ran the cell on the live stand, printed this symptom, 1 as recorded; re-keyed 2026-12-18 to the side token run_cells now prints (Side::refused), derived from the cell's code, not re-run on the stand; " + RENEWED),
    _open("live_cdc::open_defect_a_mysql_zero_datetime_declared_text_is_the_batch_text_on_the_stream",
          "assertion `left == right` failed: a zero datetime declared text reads differently on the stream and on batch",
          Panic.ASSERT_EQ, Cause.PRODUCT, _dt.date(2026, 11, 22),
          "2026-11-22: a MySQL `0000-00-00 00:00:00` declared `text` is `0000-00-00 00:00:00.000000` on batch and NULL on the stream; closes when the stream writes the batch text; found in #1162, not fixed there; the ledger horizon is shared, so the entry is renewed with it; reviewed 2026-11-28 on main cfefd496: make open-defects on the live stand ran the cell and printed this symptom, still red; " + RENEWED),
    _open("live_cdc_oracledb::open_defect_an_oracle_julian_date_declared_text_is_delivered_by_the_stream_as_batch_delivers_it",
          "stream was refused: side=stream refused[RIVET_SOURCE_CDC_CELL_UNSUPPORTED exit 5]",
          Code.RIVET_SOURCE_CDC_CELL_UNSUPPORTED, Cause.PRODUCT, _dt.date(2026, 11, 22),
          "2026-11-22: an Oracle DATE only the Julian calendar holds (1500-02-29) declared `text` is delivered by batch and refused by the stream; closes when the stream delivers the text batch delivers; found in #1162, not fixed there; the ledger horizon is shared, so the entry is renewed with it; reviewed 2026-11-28 on main cfefd496: make open-defects on the live stand ran the cell and printed this symptom, still red; re-keyed 2026-12-18 to the side token run_cells now prints (Side::refused), derived from the cell's code, not re-run on the stand; " + RENEWED),
    _open("live_partition_cloud::open_defect_gcs_anonymous_partition_names",
          "rig oracle: success-marker: created_at=2023-01-01/{export}/_SUCCESS added (22 bytes)",
          Leftover.SUCCESS_MARKER, Cause.PRODUCT, _dt.date(2026, 12, 5),
          "2026-12-05: GCS anonymous write double-encodes object names (opendal 0.55); closes with #1388; " + RENEWED),
    _open("check_override_wire::open_defect_a_mysql_null_literal_column_is_refused_by_check_like_the_run",
          "refusal contract: the invocation ended with success (exit 0), expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]",
          Code.RIVET_TYPE_UNSAFE_MAPPING, Cause.PRODUCT, _dt.date(2026, 11, 24),
          "2026-11-24: `SELECT NULL AS g` reads as binary through check's derived-table probe and as wire type NULL through the run, which refuses RIVET_TYPE_UNSAFE_MAPPING; closes when check reads the wire type the run reads; found in the MySQL spatial change, not fixed there; the ledger horizon is shared, so the entry is renewed with it; reviewed 2026-11-28 on main cfefd496: make open-defects on the live stand ran the cell and printed this symptom, still red; re-keyed 2026-12-18 to the refusal token remedy.rs now prints for the expected refusal (`refusal`), derived from the cell's code, not re-run on the stand; " + RENEWED),
)


def cells(entries: tuple[KnownRed, ...] | None = None) -> dict[str, KnownRed]:
    """The live-cell entries of the ledger (or of `entries`) by cell (`module::test`)."""
    return {c: k for k in (KNOWN_RED if entries is None else entries) if (c := cell_of(k.match))}


def nightly_classes(entries: tuple[KnownRed, ...] | None = None) -> dict[str, KnownRed]:
    """Every red class the ledger (or `entries`) acknowledges: its live cells by name, its own `nightly[...]` entries and the per-cell-set entries of the gate, cut to (matrix, engine, cause)."""
    entries = KNOWN_RED if entries is None else entries
    out: dict[str, KnownRed] = dict(cells(entries))
    for k in entries:
        for key in k.keys():
            if _NIGHTLY_KEY.match(key):
                out[key] = k
            elif m := _GATE_CLASS.match(key):
                out[nightly_key(m["matrix"], m["kind"], m["cause"])] = k
            elif cls := perf_class(key):
                out[cls] = k
    return out


def lane_of(key: str, island: re.Pattern[str]) -> str:
    """The run that grades a failure message: the nightly workflow for a `nightly[...]` class, the weekly island for what the gate table's measured stages print (`island`) and the full tier, the offline CLI test for the offline tier, else the per-run gate."""
    if _NIGHTLY_KEY.match(key):
        return NIGHTLY
    if island.search(key):
        return ISLAND
    return OFFLINE if _OFFLINE_TIER.search(key) else GATE


def in_lane(k: KnownRed, lane: str, island: re.Pattern[str]) -> bool:
    """Whether one of the entry's cells is graded by `lane`, on any platform."""
    return any(lane_of(key, island) == lane for key in k.keys())


def owed_by(k: KnownRed, lane: str, island: re.Pattern[str]) -> bool:
    """Whether a full run of `lane` on this host may owe this entry: it is scoped here and one of its cells is graded by that lane."""
    return here(k) and in_lane(k, lane, island)


def unframed(msg: str) -> str:
    """The failure text of a live-cell message `<label> FAILED · <cell> — <why> (see <log>)`, else `msg`."""
    head, sep, rest = msg.partition(" FAILED · ")
    return rest.rpartition(" (see ")[0] or rest if sep else msg


def cell_of(line: str) -> str | None:
    """The `module::test` of a live-cell failure line or ledger message (`<label> FAILED · <cell> — <why>`), else None; the head of `<why>` is never read."""
    m = _CELL.match(unframed(line).strip())
    return m["cell"] if m else None


def cell_key(msg: str) -> str:
    """The identity of a red message across runs and slices: its live cell, else the message cut before ` over ` (its count and digest change per run)."""
    return cell_of(msg) or msg.partition(" over ")[0]


def of_cell(msg: str) -> tuple[KnownRed, ...]:
    """Every entry naming the cell a line names, on any platform and whatever the line's detail: the entries whose cell ran when the line was printed."""
    line = read(msg)
    return () if line is None else tuple(k for k in KNOWN_RED if cell_id(line) in k.cells())


def match(msg: str, today: _dt.date | None = None) -> tuple[KnownRed | None, bool]:
    """The entry of this platform that holds `msg` (its cell, its cause class and its pin), and whether it is still in date."""
    today = today or _dt.date.today()
    line = read(msg)
    if line is None:
        return None, False
    for k in filter(here, KNOWN_RED):
        if any(holds(line, key) for key in (k.key, *k.alt)):
            return k, today <= _dt.date.fromisoformat(k.expires)
    return None, False


def _date(text: str) -> _dt.date | None:
    """`text` as an ISO date, else None."""
    try:
        return _dt.date.fromisoformat(text)
    except ValueError:
        return None


def renewal_problems(entries: tuple[KnownRed, ...]) -> list[str]:
    """Entries whose expiry reaches past `HORIZON` from their written date with no renewal of their own, whose renewal is not a reviewed date and one line, or whose renewal reason another entry shares."""
    out = []
    shared: dict[str, int] = {}
    for k in entries:
        if k.renewed is not None:
            shared[k.renewed.why.strip()] = shared.get(k.renewed.why.strip(), 0) + 1
    for k in entries:
        name, until, base = k.match[:80], _date(k.expires), k.written if isinstance(k.written, _dt.date) else None
        if k.renewed is not None:
            why, reviewed = k.renewed.why.strip(), _date(k.renewed.reviewed)
            if reviewed is None:
                out.append(f"{name}: renewal reviewed date {k.renewed.reviewed!r} is not a date")
            elif base is not None and reviewed < base:
                out.append(f"{name}: renewal reviewed {reviewed} before the entry was written {base}")
            if not why or "\n" in why or len(why) > 200:
                out.append(f"{name}: a renewal carries one line of reason of its own (at most 200 characters)")
            if shared.get(why, 0) > 1:
                out.append(f"{name}: blanket renewal: {shared[why]} entries share the renewal reason {why[:60]!r}; renew each entry on its own review")
            base = reviewed or base
        if until is not None and base is not None and until > base + HORIZON:
            out.append(f"{name}: expires {until}, past {base + HORIZON} ({HORIZON.days} days from {'its renewal review' if k.renewed else 'its written date'}): "
                       "an extension carries a Renewal(reviewed, why) of its own")
    return out


def _typed(key: RedKey) -> bool:
    """Whether a key names a typed code: a typed pin its recorded line carries, a perf counter reading, or a nightly class (its matrix prints free text)."""
    if key.stage is Stage.PERF and code_of(key).shape is Shape.PERF:
        return True
    return key.stage is Stage.NIGHTLY or (key.pin is not None and key.pin in code_of(key.recorded).members() and label(key.pin) == key.detail)


def problems(entries: tuple[KnownRed, ...] | None = None) -> list[str]:
    """Entries keyed on a fragment of text instead of a typed code, with an empty or long pin, a pin its recorded line does not carry, an engine no `SourceType` names, an untyped cause, a reason that carries no ISO date or not its written date, an expiry that is not a date, a platform the seeded recall does not name, a key two entries hold, or a renewal `renewal_problems` refuses."""
    from dev.seeded.recall import PLATFORMS

    entries = KNOWN_RED if entries is None else entries
    out = []
    held: dict[tuple, int] = {}
    for i, k in enumerate(entries):
        name = k.match[:80] or "<empty match>"
        for key in (k.key, *k.alt):
            if not key.detail.strip():
                out.append(f"{key.text[:80]}: empty pin")
            elif len(key.detail) > MAX_PIN_LEN:
                out.append(f"{key.text[:80]}: the pin is {len(key.detail)} characters, over {MAX_PIN_LEN}: pin a short stable fragment (an error code, a counter), never the whole message")
            if held.setdefault((cell_id(key), key.detail), i) != i:
                out.append(f"{key.text[:80]}: two entries hold one cell and pin")
            if not _typed(key):
                out.append(f"{key.text[:80]}: keyed on a fragment of printed text; name the typed code its line carries (a Code, Leftover, Panic, Verdict or Shape)")
            if code_of(key.recorded).side is Side.AMBIGUOUS:
                out.append(f"{key.text[:80]}: the recorded line names its side ambiguously; record one `side=<leg> refused[...]` token or none")
            if key.engine is not None and key.engine.value in SOURCE_ENGINES and key.engine.value not in {e.value for e in SourceEngine}:
                out.append(f"{key.text[:80]}: engine {key.engine.value} is no SourceType")
        if not isinstance(k.cause, Cause):
            out.append(f"{name}: cause {k.cause!r} is not a Cause")
        if not _DATED.search(k.reason):
            out.append(f"{name}: the reason carries no date (YYYY-MM-DD)")
        if not isinstance(k.written, _dt.date):
            out.append(f"{name}: written {k.written!r} is not a date")
        elif k.written.isoformat() not in k.reason:
            out.append(f"{name}: the reason does not carry its written date {k.written}")
        for key in (k.key, *k.alt):
            if key.pin is None and not pinned(key.recorded, key):
                out.append(f"{key.text[:80]}: the recorded line does not carry the pin")
        if k.platform is not None and k.platform not in PLATFORMS:
            out.append(f"{name}: platform {k.platform!r} is not one of {list(PLATFORMS)}")
        if _date(k.expires) is None:
            out.append(f"{name}: expiry {k.expires!r} is not a date")
    return out + renewal_problems(entries)


def _firsts() -> dict[str, frozenset[str]]:
    """The literal first bracket segment of every line each stage head prints."""
    seen: dict[str, set[str]] = {}
    for _, x in producer_lines():
        head = red_heads.HEAD.match(x)["head"]
        rest = x[len(head):]
        seg = rest[1:].partition("]")[0].partition("/")[0] if rest.startswith("[") else ""
        seen.setdefault(head, set()).update({seg} if seg and red_heads.HOLE not in seg else set())
    return {h: frozenset(s) for h, s in seen.items()}


def stale_cells(entries: tuple[KnownRed, ...] | None = None) -> list[str]:
    """Keys that would match nothing: a live `module::fn` with no test fn in tests/live/<module>.rs, or a first bracket segment that is neither an engine nor a cell its stage prints first."""
    out, firsts, engines = [], _firsts(), {e.value for e in Engine}
    for k in KNOWN_RED if entries is None else entries:
        for key in (k.key, *k.alt):
            first = (key.cell or "").partition("/")[0]
            if key.engine is None and key.cell and key.stage not in (Stage.LIVE, Stage.NIGHTLY) \
                    and firsts.get(key.stage.value, frozenset()) & engines and first not in firsts[key.stage.value]:
                out.append(f"{key.text[:80]}: {first!r} is no engine and no cell {key.stage.value} prints first")
            if key.stage is Stage.LIVE:
                module, _, fn = (key.cell or "").partition("::")
                path = ROOT / "tests" / "live" / f"{module}.rs"
                text = path.read_text(encoding="utf-8") if path.is_file() else ""
                if not re.search(rf"^\s*(?:pub )?fn {re.escape(fn)}\(", text, re.MULTILINE):
                    out.append(f"{key.text[:80]}: no fn {fn} in tests/live/{module}.rs: a renamed cell renames its entry, a fixed one deletes it")
    return out


def _entry(key: RedKey, reason: str, expires: str, **kw) -> KnownRed:
    """A product entry of the self-tests, written on the first date its reason carries."""
    first = _DATED.search(reason)
    return KnownRed(key, Cause.PRODUCT, reason, expires, _date(first.group(0)) if first else _dt.date(2026, 1, 1), **kw)


def self_test() -> int:
    """Run every rule's self-test with the host read as each platform the seeded recall names."""
    from dev.seeded.recall import PLATFORMS

    for this in PLATFORMS:
        with mock.patch.object(sys.modules[__name__], "host", lambda: this):
            _self_test()
    print(f"known_red self-test: ok on {', '.join(PLATFORMS)}")
    return 0


def _self_test() -> None:
    """Each rule of [`problems`] goes RED on the entry it exists for and stays green on a dated one."""
    coded = f"refused[{Code.RIVET_TYPE_UNSAFE_MAPPING.value} exit 1]"
    t = held(f"m::t — {coded}", Code.RIVET_TYPE_UNSAFE_MAPPING)
    ok = _entry(held(f"m::open_defect_x — {coded}", Code.RIVET_TYPE_UNSAFE_MAPPING), "X-1 (2026-11-04): why; closes with fix/x", "2026-11-15")
    assert problems((ok,)) == [], problems((ok,))
    assert problems((_entry(t, "why; closes with fix/x", "2026-11-15"),)), "an undated reason must fail"
    assert problems((_entry(t, "opened 2026-13-40", "2026-11-15"),)), "a date that is no date must fail"
    assert problems((_entry(RedKey(Stage.LIVE, None, "m::t", " "), "2026-11-04 why", "2026-11-15"),)), "an empty pin must fail"
    assert problems((_entry(RedKey(Stage.LIVE, None, "m::t", "x" * (MAX_PIN_LEN + 1)), "2026-11-04 why", "2026-11-15"),)), "a whole message as the pin must fail"
    assert any("fragment of printed text" in p for p in problems((_entry(RedKey.parse("m::t — boom"), "2026-11-04 why", "2026-11-15"),))), "a key on words must fail"
    assert any("fragment of printed text" in p for p in problems((_entry(replace(t, pin=Code.RIVET_SOURCE_CONNECT_FAILED), "2026-11-04 why", "2026-11-15"),))), "a pin its line does not carry must fail"
    assert stale_cells((ok,)) and not stale_cells(tuple(k for k in KNOWN_RED)), "a live key naming no test fn must fail; the ledger names real ones"
    _typo_and_stale_keys_fail_loudly()
    assert problems((_entry(t, "2026-11-04 why", "soon"),)), "an expiry that is no date must fail"
    assert problems((KnownRed(t, "product", "2026-11-04 why", "2026-11-15", _dt.date(2026, 11, 4)),)), "a cause that is no Cause must fail"
    assert problems((KnownRed(t, Cause.PRODUCT, "2026-11-04 why", "2026-11-15", "2026-11-04"),)), "a written date that is no date must fail"
    assert problems((KnownRed(t, Cause.PRODUCT, "2026-11-04 why", "2026-11-15", _dt.date(2026, 11, 5)),)), "a reason that does not carry its written date must fail"
    for line, pin in (("m::t — boom here", "bang"), ("m::t — boom here", Code.RIVET_TYPE_UNSAFE_MAPPING), (f"m::t — {coded}", Code.RIVET_SOURCE_CONNECT_FAILED)):
        try:
            held(line, pin)
        except ValueError:
            continue
        raise AssertionError(f"a pin its recorded line does not carry is accepted: {line} {pin!r}")
    assert problems((_entry(t, "2026-11-04 why", "2026-11-15"), _entry(t, "2026-11-05 why", "2026-11-15"))), "two entries on one cell and pin must fail"
    assert problems() == [], "the ledger itself must be clean"
    _keys_are_typed()
    _producer_lines_parse()
    _drift_in_numbers_and_paths_stays_known()
    _blanket_renewal_is_refused()
    day = _dt.date(2026, 11, 21)
    cls = _entry(held("no_silent_null_cdc[mysql]: CHECK_RUN_SPLIT over 4 source->override pairs #aa", Verdict.CHECK_RUN_SPLIT), "2026-11-21: x", "2026-11-22")
    with mock.patch.object(sys.modules[__name__], "KNOWN_RED", (cls,)):
        for other in ("no_silent_null_cdc[mysql]: CHECK_RUN_SPLIT over 9 source->override pairs #bb", "no_silent_null_cdc[mysql]: CHECK_RUN_SPLIT over 4 source->override pairs #aa"):
            assert match(other, day)[0] is cls, f"a class entry matches any pair count and digest of its class: {other}"
        for near in ("no_silent_null_cdc[postgres]: CHECK_RUN_SPLIT over 9 pairs #bb", "no_silent_null_cdc[mysql]: WRONG_VALUE over 9 pairs #bb",
                     "no_silent_null[mysql] full: CHECK_RUN_SPLIT over 9 pairs #bb", "no_silent_null_cdc[mysql]: NOT_CHECK_RUN_SPLIT_X over 9 pairs #bb",
                     "no_silent_null_cdc[mysql]: CHECK_RUN_SPLIT", "no_silent_null_cdc[mysql]: CHECK_RUN_SPLIT over 9 pairs #bb; SILENT_NULL over 2 pairs #ab"):
            assert match(near, day)[0] is None, f"a class entry never covers another engine, cause or scenario: {near}"
    mssql_cdc = "no_silent_null_cdc[mssql]: CHECK_RUN_SPLIT over {} source->override pairs #{}"
    assert match(mssql_cdc.format(3, "1d290db3"), day)[1] and match(mssql_cdc.format(3, "deadbeef"), day)[1], "the mssql CDC class holds whatever pair set a run reports"
    mysql_cdc = "no_silent_null_cdc[mysql]: CHECK_RUN_SPLIT over {} source->override pairs #{}"
    assert match(mysql_cdc.format(2, "748fc529"), day)[0] is None, "the mysql CDC ledger row is gone: any such key is a new red"
    own = nightly_key("refusal_names_true_cause", "source", "named")
    nightly = _entry(nightly_red("refusal_names_true_cause", "source", "named"), "2026-11-19: x", _EXPIRES)
    assert lane_of(own, NO_ISLAND) == NIGHTLY and not any(owed_by(nightly, lane, NO_ISLAND) for lane in (GATE, ISLAND, OFFLINE)), \
        "a nightly class is owed by no gate run: a full gate would block on it"
    cut = nightly_classes((_entry(RedKey.parse("no_silent_null[mysql] smoke: CHECK_RUN_SPLIT"), "2026-11-19: x", _EXPIRES), _entry(RedKey.parse("no_silent_null[oracle] full: CHECK_RUN_SPLIT"), "2026-11-19: x", _EXPIRES)))
    assert nightly_key("no_silent_null", "mysql", "CHECK_RUN_SPLIT") in cut and nightly_key("no_silent_null", "oracle", "CHECK_RUN_SPLIT") in cut, \
        "a gate entry is cut to its (matrix, engine, cause) class"
    from .property_no_silent_null import Result, failure_message
    rs = [Result("mysql/a->b/full/parquet", "x")]
    for scenario, tier in (("no_silent_null", "smoke"), ("no_silent_null", "full"), ("no_silent_null_load", ""), ("no_silent_null_cdc", ""), ("no_silent_null_load_cloud", "")):
        msg = failure_message("mysql", "CHECK_RUN_SPLIT", rs, scenario, tier)
        assert nightly_key(scenario, "mysql", "CHECK_RUN_SPLIT") in nightly_classes((_entry(RedKey.parse(msg), "2026-11-19: x", _EXPIRES),)), f"a producer line is cut to its class: {msg}"
    assert all(nightly_classes((k,)) for k in KNOWN_RED if _GATE_CLASS.match(k.match)), "every per-cell-set entry of the ledger is cut to a class"
    one = _entry(RedKey.parse("m::open_defect_x — boom"), "2026-11-16: why", "2026-11-22")
    assert cells((one,)) == {"m::open_defect_x": one} == nightly_classes((one,)), "a live-cell entry is held under its cell"
    framed = "audit suspects FAILED · m::t — [2026-11-16T00:13:32Z WARN rivet::config::source] inline `url:` plaintext password (see log)"
    assert cell_of(framed) == "m::t" == cell_of("m::t — boom") == cell_key(framed), "the cell is read before the head, whatever warning heads it"
    assert cell_of("no_silent_null[mysql] smoke: SILENT_NULL over 3 pairs #ab") is None and cell_of("x FAILED · no cell here") is None
    assert cell_key("no_silent_null[mysql] smoke: SILENT_NULL over 3 pairs #ab") == cell_key("no_silent_null[mysql] smoke: SILENT_NULL over 9 pairs #cd"), \
        "a gate class keeps its key when its count and digest change"
    _byte_identical_keys_are_the_stage_messages()
    _class_entries_hold_the_stage_messages()
    with mock.patch.object(sys.modules[__name__], "host", lambda: "linux"):
        _perf_entries_hold_the_stage_messages()
    _platform_entries_are_owed_where_measured()
    _skipped_cell_still_owes_its_entry()
    _red_without_entry_blocks()
    _memory_entries_hold_the_stage_messages()
    _other_cause_in_a_held_cell_blocks()
    _no_entry_accepts_what_the_recorded_lines_reject()
    _the_side_is_part_of_the_key()
    _none_is_a_side_of_its_own()
    _the_exit_is_part_of_the_key()
    _bulk_dated_renewal_is_refused()


def _keys_are_typed() -> None:
    """Every ledger key reads back from its own line, and a key naming an unknown stage, engine or cell shape fails where it is written."""
    for k in KNOWN_RED:
        for key in (k.key, *k.alt):
            assert RedKey.parse(key.text) == key, f"a ledger key does not read back from its line: {key.text}"
    assert nightly_red("m", "k", "c").text == nightly_key("m", "k", "c"), "a nightly key prints the nightly class"
    assert RedKey.parse("upgrade[way-back]: x").engine is None and RedKey.parse("upgrade[oracle/cdc-load]: x").engine is Engine.ORACLE, "a stage that prints a non-engine bracket reads an engine only when one is named"
    for line in ("perf[orcle/cdc]: x", "perf[mssqll/incremental]: x", "upgrades[oracle/cdc-load]: x", "ab-diff[]: x", "no line at all"):
        try:
            RedKey.parse(line)
        except ValueError:
            continue
        raise AssertionError(f"a misspelled key is accepted: {line}")
    for args in ((Stage.UPGRADE, "oracle", "cdc-load", "x"), (Stage.PERF, None, "cdc", "x"), (Stage.UPGRADE, None, "oracle/cdc-load", "x"), (Stage.LIVE, Engine.ORACLE, "m::t", "x"),
                 (Stage.LIVE, None, "not a cell", "x"), (Stage.NIGHTLY, None, "no_kind", "x"), ("upgrade", Engine.ORACLE, None, "x"), (Stage.AB_DIFF, None, None, "x", None, "")):
        try:
            RedKey(*args)
        except (TypeError, ValueError):
            continue
        raise AssertionError(f"an untyped axis is accepted: {args}")


def _typo_and_stale_keys_fail_loudly() -> None:
    """A misspelled code, engine or live cell, and a code the product no longer declares, fail where the key is written; none matches nothing quietly."""
    for bad in (lambda: Code.RIVET_LOAD_BLOCK_MISSING_X, lambda: RedKey.parse("perf[oracel/cdc]: x"), lambda: Leftover.SUCCESS_MARKR):
        try:
            bad()
        except (AttributeError, ValueError):
            continue
        raise AssertionError("a misspelled key part is accepted")
    typo = replace(KNOWN_RED[-1], key=replace(KNOWN_RED[-1].key, cell=KNOWN_RED[-1].key.cell + "_x"))
    assert stale_cells((typo,)), "a misspelled live cell is accepted"
    engine_typo = replace(KNOWN_RED[0], key=held(KNOWN_RED[0].key.recorded.text.replace("[oracle/", "[oracel/"), Code.RIVET_LOAD_BLOCK_MISSING), alt=())
    assert engine_typo.key.engine is None and stale_cells((engine_typo,)), "a misspelled engine in a stage that prints engines first is accepted"
    from . import red_axes

    gone = Enum("Code", {c.value: c.value for c in Code if c is not Code.RIVET_LOAD_BLOCK_MISSING})
    spec = importlib.util.spec_from_file_location(f"{__package__}._known_red_without_a_code", __file__)
    try:
        with mock.patch.object(red_axes, "Code", gone):
            spec.loader.exec_module(importlib.util.module_from_spec(spec))
    except AttributeError:
        return
    raise AssertionError("a ledger whose code the product no longer declares still loads")


def filled(text: str) -> str:
    """A producer text with each unknown part filled: a source engine first in the bracket, `x` elsewhere."""
    m = re.match(r"^([^\[]*\[)\{\}", text)
    text = f"{m[1]}{SOURCE_ENGINES[0]}{text[m.end():]}" if m else text
    return text.replace(red_heads.HOLE, "x")


def _producer_lines_parse() -> None:
    """Every line a producer prints with a stage head reads back whole as a typed key, so a producer printing a line no key can hold fails offline."""
    lines = producer_lines()
    bad = []
    for where, text in lines:
        try:
            RedKey.parse(line := filled(text))
        except ValueError as e:
            bad.append(f"{where}: {line[:100]!r}: {e}")
    assert not bad, "a producer prints a line no RedKey can hold:\n  " + "\n  ".join(bad)
    headless = sum(1 for t in red_heads.templates() if not t.heads())
    print(f"known_red self-test: {len(lines)} producer lines over {len(Stage)} stages read back as typed keys; {headless} templates carry no stage head (free text, not keyable)")


def _byte_identical_keys_are_the_stage_messages() -> None:
    """Every `byte-identical[...]` key of the ledger names an engine and cell the stage grades and a line its own graders print."""
    from .guarantees import STAMPED, Stamped, _modes, parts_differ, stamped_differ

    cols = [("id", "BIGINT"), ("v", "BIGINT"), ("updated_at", "TIMESTAMP"), ("_rivet_exported_at", "TIMESTAMP WITH TIME ZONE"), ("_rivet_row_hash", "BIGINT")]
    now = [(n, "TIMESTAMP_NS" if n == "updated_at" else t) for n, t in cols]
    why = stamped_differ(Stamped((1, 1), ((cols, []), (now, [])), (250000, 250000), None, None, None), 250000)
    kept = [k for e in KNOWN_RED for k in (e.key, *e.alt) if k.stage is Stage.BYTE_IDENTICAL]
    assert kept, "the ledger holds byte-identical keys"
    for k in kept:
        mode, stamped, _ = (k.cell or "").partition(f"_{STAMPED}")
        assert mode in _modes(k.engine.value)[:2] and k.cell in (mode, f"{mode}_{STAMPED}"), f"the stage grades no cell {k.text}"
        n = int(k.recorded.detail.split()[0]) if not stamped else 0
        printed = why if stamped else parts_differ(["a"] * n, ["b"] * n)
        assert holds(replace(k, detail=printed, seen=""), k), f"the stage's graders print no line this entry holds: {k.text}"
    assert match("byte-identical[postgres/full]: 1 of 1 parts differ in bytes", _dt.date(2026, 11, 24))[0] is None, "an entry holds its own engine and cell only"
    assert match("byte-identical[mysql/full]: 1 of 1 parts differ in bytes", _dt.date(2026, 11, 24))[0] is not None, "an entry holds its own recorded line"
    for moved in ("2 of 2", "1 of 2", "7 of 9"):
        assert match(f"byte-identical[mysql/full]: {moved} parts differ in bytes", _dt.date(2026, 11, 24))[0] is None, f"a part count other than the recorded one is a new red: {moved}"


def _class_entries_hold_the_stage_messages() -> None:
    """Every per-cell-set entry holds the message `failure_message` prints for any pair set of its own scenario, engine, tier and cause."""
    from .property_no_silent_null import Result, failure_message

    day = _dt.date(2026, 11, 24)
    for k in KNOWN_RED:
        if not (m := _GATE_CLASS.match(k.match)):
            continue
        for n in (1, 7, 9):
            rs = [Result(f"{m['kind']}/p{i}->none/full/parquet", "x") for i in range(n)]
            msg = failure_message(m["kind"], m["cause"], rs, m["matrix"], m["tier"] or "")
            assert match(msg, day)[0] is k, f"the class entry {k.match} does not hold the stage message {msg}"


def _memory_entries_hold_the_stage_messages() -> None:
    """Every `memory_within_budget[...]` key of the ledger is the line the stage prints for a leg's peak over its bound, and nothing else."""
    from . import memory_within_budget as m

    kept = [k for e in KNOWN_RED for k in (e.key, *e.alt) if k.text.startswith(f"{m.SCEN}[")]
    legs = [(e, leg.name) for e in m.ENGINES for leg in m.legs(e)]
    printed = {m.message(e, leg, m.OVER) for e, leg in legs}
    assert all(any(holds(RedKey.parse(p), k) for p in printed) for k in kept), f"the ledger holds a key the stage does not print: {kept}"
    day = _dt.date(2026, 12, 8)
    for e, leg in legs:
        over = RedKey.parse(m.message(e, leg, m.OVER))
        assert (match(over.text, day)[0] is None) == (not any(cell_id(k) == cell_id(over) for k in kept)), f"{e}/{leg}: the entry holds the stage line or none does"
        assert match(m.message(e, leg, "the run failed"), day)[0] is None and match(m.message(e, leg, "the delivered rows differ from the source"), day)[0] is None, \
            f"{e}/{leg}: a failed run or a wrong delivery is never an accepted red"


def _perf_entries_hold_the_stage_messages() -> None:
    """Each perf entry holds the lines `_grade` prints for its cell, counter and direction whatever the numbers, and no other perf line."""
    from .perf import Sample, _grade

    class Recorder:
        """A ledger that keeps the failure messages `_grade` records."""

        def __init__(self) -> None:
            self.msgs: list[str] = []

        def failed(self, engine, version, scenario, store, msg, detail="") -> None:
            """Keep the message of a failed cell."""
            self.msgs.append(msg)

        def passed(self, engine, version, scenario, store, msg, detail="") -> None:
            """A passed cell prints no failure."""

    def printed(engine: str, path: str, prev: dict[str, int], cur: dict[str, int], wall: float = 1.0, **env: str) -> str:
        """The failure line of one graded cell, whatever its counters, under the given RIVET_* settings."""
        led = Recorder()
        before = {k: os.environ.get(k) for k in env}
        os.environ.update(env)
        try:
            _grade(led, engine, path, Sample(True, 1.0, 0.1, 0, prev), Sample(True, wall, 0.1, 0, cur))
        finally:
            for k, v in before.items():
                os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)
        assert len(led.msgs) == 1, led.msgs
        return led.msgs[0]

    day = _dt.date(2026, 12, 6)
    held = lambda msg: (m := match(msg, day)[0]) and m.match  # noqa: E731
    ora = lambda lr, rp=100: {"oracle_logical_reads": lr, "oracle_rows_processed": rp}  # noqa: E731
    oracle = "perf[oracle/cdc]: oracle_logical_reads >"
    mssql = "perf[mssql/incremental]: mssql_logical_reads <"
    for prev, cur in ((6497, 8994), (6600, 9500), (100, 4000)):
        assert held(printed("oracle", "cdc", ora(prev), ora(cur))) == oracle, "the oracle cdc entry holds its counter whatever the numbers"
    for prev, cur in ((1359, 126), (1400, 140), (5000, 1)):
        assert held(printed("mssql", "incremental", {"mssql_logical_reads": prev}, {"mssql_logical_reads": cur})) == mssql, "the mssql incremental entry holds its counter whatever the numbers"
    for engine, path, prev, cur, why in (
        ("oracle", "batch", ora(6497), ora(8994), "another cell of the engine with the same counter"),
        ("oracle", "cdc-snapshot", ora(6497), ora(8994), "another cell of the engine with the same counter"),
        ("oracle", "cdc", ora(6497, 100), ora(6497, 9000), "the same cell with another counter"),
        ("oracle", "cdc", ora(6497, 100), ora(9000, 9000), "the same cell with the held counter and another one"),
        ("oracle", "cdc", ora(6497), ora(100), "the same cell and counter in the other direction"),
        ("mssql", "cdc", {"mssql_logical_reads": 1359}, {"mssql_logical_reads": 126}, "another cell of the engine with the same counter"),
        ("mssql", "incremental", {"mssql_logical_reads": 126}, {"mssql_logical_reads": 4000}, "the same cell and counter in the other direction"),
    ):
        assert held(printed(engine, path, prev, cur)) is None, f"a perf line stays red: {why}"
    assert held(printed("oracle", "cdc", ora(6497), ora(8994), wall=9.0)) is None, "a second regression on the cell keeps the line red"
    lone = {"oracle_logical_reads": 8994}
    full = {"oracle_logical_reads": 6497, "oracle_disk_reads": 5, "oracle_rows_processed": 100}
    for prev, cur, side in ((full, dict(full, oracle_logical_reads=8994), ""), (full, lone, "this"), (lone, dict(full, oracle_logical_reads=8994), "prev")):
        line = printed("oracle", "cdc", prev, cur)
        assert (f"not measured on {side}" in line) == bool(side), line
        assert held(line) == (None if side else oracle) and (perf_key(line) is None) == bool(side), f"a counter reading beside a not-measured finding stays red: {line}"
    bad = printed("oracle", "cdc", ora(6497), ora(8994), RIVET_LOSS_RATIO="abc")
    assert "does not parse as a finite ratio" in bad and held(bad) is None and perf_key(bad) is None, f"a counter reading beside the loss-ratio refusal stays red: {bad}"
    signed = printed("oracle", "cdc", ora(6497), ora(8994), RIVET_HARM_SLACK="-5")
    assert "×1.25+-5" in signed and held(signed) == oracle, f"a negative harm slack is a whole counter reading: {signed}"
    for mark in ("✓", "⊘"):
        assert perf_red(f"  {mark} perf[oracle/cdc]: oracle_logical_reads 8994 > 6497×1.25+200") is None, "a passed or skipped perf line is never a red class"
    failed = "perf[oracle/cdc]: oracle_logical_reads 8994 > 6497×1.25+200; harm not measured: no counters from host"
    assert held(failed) is None and perf_key(failed) is None, "a counter reading beside any leftover text stays red"
    assert held(failed.replace("; harm not measured: no counters from host", "; ")) is None, "a trailing separator is leftover text"
    assert held("perf[oracle/cdc]: a run failed (prev ok, this failed)") is None and perf_key("perf[oracle/cdc]: a run failed (prev ok, this failed)") is None
    assert held("perf[oracle/cdc]: oracle_logical_reads") is None and perf_key("byte-identical[mysql/full]: 1 of 1 parts differ in bytes") is None
    assert all(perf_class(k.match) in nightly_classes() for k in KNOWN_RED if k.match.startswith("perf[")), "a perf entry is a nightly class"
    assert held("byte-identical[mysql/full]: 1 of 1 parts differ in bytes; oracle_logical_reads 9 > 3") is None, "a line with text its cause class does not hold is held by no entry, perf or its own cell's"


def _closed(entries: tuple[KnownRed, ...], this: str, feed) -> list[tuple[str, str]]:
    """The (status, detail) of every known_red row a full island run on host `this` closes with, after `feed` wrote the run's cells to the ledger."""
    from . import known_red as kr
    from .core import Ledger

    with mock.patch.object(kr, "KNOWN_RED", entries), mock.patch.object(kr, "host", lambda: this):
        led = Ledger(colour=False)
        led._buf = []
        feed(led)
        led.close_known_red(ISLAND, re.compile(r"^perf\["))
        return [(c.status.value, c.detail) for c in led.cells if c.scenario == "known_red"]


def _platform_entries_are_owed_where_measured() -> None:
    """An entry scoped to a platform excuses and is owed there only, and no full run on another host grades it; an unscoped entry whose cell passed fails the full run."""
    from . import known_red as kr

    stale = _entry(RedKey(Stage.PERF, Engine.MSSQL, "incremental", "mssql_logical_reads <"), "2026-12-07: x", _EXPIRES)
    scoped = _entry(RedKey(Stage.PERF, Engine.ORACLE, "cdc", "oracle_logical_reads >"), "2026-12-07: x", _EXPIRES, platform="linux")
    line = "perf[oracle/cdc]: oracle_logical_reads 8994 > 6497×1.25+200"
    day = _dt.date(2026, 12, 6)
    assert problems((scoped,)) == [] and problems((_entry(RedKey.parse("m::t — boom"), "2026-12-07: x", _EXPIRES, platform="plan9"),)), "a platform the seeded recall does not name is refused"

    def ran(led) -> None:
        """Both perf cells ran and passed."""
        led.passed("oracle", "-", "perf", "cdc", "perf[oracle/cdc]: this/prev 1.0x")
        led.passed("mssql", "-", "perf", "incremental", "perf[mssql/incremental]: this/prev 1.0x")

    for this, on_linux in (("linux", True), ("macos", False)):
        with mock.patch.object(kr, "KNOWN_RED", (stale, scoped)), mock.patch.object(kr, "host", lambda: this):
            assert (kr.match(line, day)[0] is scoped) == on_linux, f"a scoped entry excuses the cell on {on_linux and 'its own' or 'another'} platform only: {this}"
        rows = _closed((stale, scoped), this, ran)
        failed = [d for st, d in rows if st == "FAIL"]
        assert any(stale.match in d and "PASSED" in d for d in failed), f"an unscoped entry whose cell passed fails the full run: {rows}"
        assert any(scoped.match in d for d in failed) == on_linux, f"a scoped entry is owed on its own platform only: {rows}"
        assert not any(scoped.match in d for st, d in rows if st != "FAIL"), f"a scoped entry is FAIL or not graded, never another status: {rows}"


def _skipped_cell_still_owes_its_entry() -> None:
    """An entry whose cell did not run in a full run is FAIL as on main, and so is one whose cell ran red for another cause."""
    from .core import SkipCause

    entry = _entry(RedKey(Stage.PERF, Engine.MSSQL, "incremental", "mssql_logical_reads <"), "2026-12-07: x", _EXPIRES)

    def skipped(led) -> None:
        """The cell's leg did not run: its engine was down."""
        led.skipped("mssql", "-", "perf", "incremental", "perf[mssql/incremental]: mssql is not reachable", cause=SkipCause.ENV)

    rows = _closed((entry,), "linux", skipped)
    assert [st for st, _ in rows] == ["FAIL"] and "no cell this run exercised it" in rows[0][1], f"a skipped cell's entry is FAIL: {rows}"

    def other(led) -> None:
        """The cell ran and failed on another counter."""
        led.failed("mssql", "-", "perf", "incremental", "perf[mssql/incremental]: mssql_physical_reads 900 > 100×1.25+200")

    rows = _closed((entry,), "linux", other)
    assert [st for st, _ in rows] == ["FAIL"] and "failed without this entry's pin" in rows[0][1], f"an entry whose cell ran red for another cause is stale: {rows}"


_DRIFT_LINE = RedKey.parse("m::open_defect_drift — refused[RIVET_X exit 1] at src/a.rs:10 after 3.2s reading /tmp/rivet-a81f/rivet.yaml (12.4s)")
_DRIFTED = _entry(replace(_DRIFT_LINE, detail="src/a.rs", seen=_DRIFT_LINE.detail),
                  "2026-12-16: an untyped line (RIVET_X is no product code) whose recorded words carry a location, timings and a temp path", _EXPIRES)


def _drift_in_numbers_and_paths_stays_known() -> None:
    """A red line that differs from its recorded line only by a gate class's count and digest, a perf reading, a live frame, or a token of the kind and at the place the recorded line has one, is KNOWN; a token where the recorded line has none is FAIL."""
    from . import known_red as kr
    from .core import Ledger, Status

    day = _dt.date(2026, 12, 16)
    known = (
        "no_silent_null_cdc[mssql]: CHECK_RUN_SPLIT over 41 source->override pairs #0badf00d",
        "perf[mssql/incremental]: mssql_logical_reads 90 < 1359/4: either the counter lost the run's cursors or the run improved more than 4x; run again, and when the reading holds raise RIVET_LOSS_RATIO above 4",
        "live FAILED · live_cdc::open_defect_a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream — batch and the stream disagree on a timestamp declared text: batch delivered, stream side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1] (see /tmp/gate-77/live.log)",
        "m::open_defect_drift — refused[RIVET_X exit 1] at src/a.rs:812:9 after 600s reading /private/var/folders/xy/T/rivet-9/rivet.yaml (0.3s)",
        "m::open_defect_drift — refused[RIVET_X exit 1] at src/a.rs:10 after 41ms reading /home/u/rivet/.claude/worktrees/agent-1/rivet.yaml (7ms)",
    )
    blocked = (
        "m::open_defect_drift — refused[RIVET_X exit 1] at src/a.rs:10 after 3.2s reading /etc/rivet/rivet.yaml (12.4s)",
        "m::open_defect_drift — refused[RIVET_X exit 1] at src/a.rs:10 after 3.2s reading /tmp/rivet-a81f/rivet.yaml (12.4s) /and/then/RIVET_STATE_CORRUPT",
        "m::open_defect_drift — refused[RIVET_X exit 1] at src/a.rs:10 after 3.2s reading /tmp/rivet-a81f/rivet.yaml (12.4s) at src/b.rs:1",
        "m::open_defect_drift — refused[RIVET_X exit 1] /tmp/x at src/a.rs:10 after 3.2s reading /tmp/rivet-a81f/rivet.yaml (12.4s)",
        "m::open_defect_drift — refused[RIVET_Y exit 1] at src/a.rs:10 after 3.2s reading /tmp/rivet-a81f/rivet.yaml (12.4s)",
        "m::open_defect_drift — refused[RIVET_X exit 1] at src/a.rs:10 after 3.2s reading /tmp/rivet-a81f/rivet.yaml",
    )
    with mock.patch.object(kr, "KNOWN_RED", (*KNOWN_RED, _DRIFTED)):
        for line in known + blocked:
            led = Ledger(colour=False)
            led._buf = []
            led.failed("-", "-", "s", "-", line)
            want = Status.KNOWN if line in known else Status.FAIL
            assert led.cells[-1].status is want and (match(line, day)[0] is not None) == (line in known), f"the gate reads it {want.value}: {line}"


def _blanket_renewal_is_refused() -> None:
    """An expiry extended past the horizon needs a Renewal of the entry's own: a missing one, an undated one, a multi-line one and one reason shared by many entries are each refused."""
    keys = [held(f"m::open_defect_{n} — refused[{Code.RIVET_TYPE_UNSAFE_MAPPING.value} exit 1]", Code.RIVET_TYPE_UNSAFE_MAPPING) for n in "abc"]
    plain = [_entry(k, "2026-05-01: why", "2026-07-31") for k in keys]
    assert problems(tuple(plain)) == [], "an expiry inside the horizon of its written date needs no renewal"
    far = [_entry(k, "2026-05-01: why; renewed 2026-06-16 by owner decision", "2026-12-30") for k in keys]
    assert len([p for p in problems(tuple(far)) if "Renewal(reviewed, why)" in p]) == 3, "an expiry pushed out with no Renewal of the entry's own is refused"
    shared = Renewal("2026-06-16", "renewed by owner decision")
    blanket = [_entry(k, "2026-05-01: why", "2026-08-31", renewed=shared) for k in keys]
    assert len([p for p in problems(tuple(blanket)) if "blanket renewal" in p]) == 3, "one renewal reason shared by many entries is refused"
    own = [_entry(k, "2026-05-01: why", "2026-08-31", renewed=Renewal("2026-06-16", f"re-run on the stand, {k.cell} still red")) for k in keys]
    assert problems(tuple(own)) == [], problems(tuple(own))
    for bad, why in ((Renewal("soon", "x"), "an undated renewal"), (Renewal("2026-06-16", ""), "a renewal with no reason"),
                     (Renewal("2026-06-16", "one\ntwo"), "a renewal of two lines"), (Renewal("2026-04-01", "x"), "a renewal reviewed before the entry was written")):
        assert problems((_entry(keys[0], "2026-05-01: why", "2026-07-31", renewed=bad),)), f"{why} is refused"
    assert problems((_entry(keys[0], "2026-05-01: why", "2026-10-30", renewed=Renewal("2026-06-16", "x")),)), "a renewal reaches the horizon of its own review only"


def _red_without_entry_blocks(accepts=None) -> None:
    """A red line no entry holds (another cell, another cause on a held cell, free text) is FAIL and the verdict NOT RELEASABLE; a matcher that accepts everything goes RED here."""
    from . import known_red as kr
    from .core import Ledger, Status

    if accepts is None:
        try:
            _red_without_entry_blocks(lambda msg, today=None: (KNOWN_RED[0], True))
        except AssertionError:
            pass
        else:
            raise AssertionError("the no-entry guard stays green under a matcher that accepts everything")
    reds = ("upgrade[oracle/cdc-load]: cycle1/load: prev exit 2 [RIVET_STATE_CORRUPT]: Error: state is corrupt",
            "upgrade[postgres/cdc-load]: cycle1/load: prev exit 1 [RIVET_LOAD_BLOCK_MISSING]: Error: no load block",
            "byte-identical[postgres/full]: 1 of 1 parts differ in bytes",
            "live FAILED · live_cdc::a_regular_cell — assertion failed (see /tmp/x.log)",
            "something broke that no stage head names")
    with mock.patch.object(kr, "match", accepts or kr.match):
        for line in reds:
            led = Ledger(colour=False)
            led._buf = []
            led.failed("-", "-", "s", "-", line)
            assert led.cells[-1].status is Status.FAIL and led.verdict() == "NOT RELEASABLE", f"a red no entry holds is NOT RELEASABLE: {line}"


PROBE = (
    "ab-diff[keyset_parallel]: DIFFERS from the previous release in rows, DuckDB readback — an observable behaviour change; it needs a verdict (intended and changelogged, or a regression)",
    "ab-diff[keyset_parallel]: DIFFERS from the previous release in exit — an observable behaviour change; it needs a verdict (intended and changelogged, or a regression)",
    "byte-identical[mssql/full_as_init_writes_it]: schema lost columns (TIMESTAMP_NS present)",
    "upgrade[oracle/cdc-load]: cycle4/load: THIS exit 1 [RIVET_LOAD_BLOCK_MISSING]",
    "check_override_wire::open_defect_a_mysql_null_literal_column_is_refused_by_check_like_the_run — ended with [RIVET_SOURCE_CONNECT_FAILED] (exit 3), expected [RIVET_TYPE_UNSAFE_MAPPING]",
    "live_partition_cloud::open_defect_gcs_anonymous_partition_names — success-marker: missing; 0 of 12 partitions written",
    "no_silent_null_cdc[mssql]: SILENT_NULL over 2 pairs #ab (was CHECK_RUN_SPLIT)",
    "live_cdc::open_defect_a_mysql_zero_datetime_declared_text_is_the_batch_text_on_the_stream — panicked: batch export crashed before the zero datetime declared text was read",
)


_PG_TS = "live_cdc::open_defect_a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream — "
_CHECK = "check_override_wire::open_defect_a_mysql_null_literal_column_is_refused_by_check_like_the_run — refusal contract: the invocation ended with "


REJECTED = (
    f"upgrade[oracle/cdc-load]: {_LOAD_BLOCK} /and/then/RIVET_STATE_CORRUPT",
    "ab-diff: 1 scenarios compared, 1 DIFFER (keyset_parallel) — see the rows above",
    "byte-identical[mysql/full]: 7 of 9 parts differ in bytes",
    "no_silent_null_cdc[mssql]: CHECK_RUN_SPLIT",
    " no_silent_null_cdc[mssql]: CHECK_RUN_SPLIT over 3 source->override pairs #1d290db3",
    "m::open_defect_drift — refused[RIVET_X exit 1] at src/b.rs:10 after 3.2s reading /tmp/rivet-a81f/rivet.yaml (12.4s)",
    "live_cdc::open_defect_a_mysql_zero_datetime_declared_text_is_the_batch_text_on_the_stream — called `Result::unwrap()` on an `Err` value: a zero datetime declared text",
    "live_partition_cloud::open_defect_gcs_anonymous_partition_names — rig oracle: orphan-part: created_at=2023-01-01/{export}/part-0.parquet added (22 bytes)",
    f"upgrade[oracle/cdc-load]: {_LOAD_BLOCK.replace('prev exit 1', 'this exit 1')}",
    f"upgrade[oracle/cdc-load]: {_LOAD_BLOCK.replace('cycle1/', 'cycle2/')}",
    f"upgrade[oracle/cdc-load]: {_LOAD_BLOCK} [RIVET_SOURCE_CONNECT_FAILED]",
    "ab-diff[keyset_parallel]: DIFFERS from the previous release in rows, files — an observable behaviour change; it needs a verdict (intended and changelogged, or a regression)",
    "live_cdc::open_defect_a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream — BATCH refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH] (batch regressed)",
    *(f"{_PG_TS}{d}" for d in (
        "batch and the stream both refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "batch regressed too; stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "BATCH at /tmp/stream/x refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1] (batch regressed)",
        "batch refused on value 'stream' refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "batch regressed: stream-compatible text refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "batch disagrees: side=batch refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1], stream delivered",
        "batch refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1], stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "batch and the stream disagree on a timestamp declared text: side=batch refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1], stream side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "batch and the stream disagree on a timestamp declared text: batch delivered, stream side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1] side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "batch and the stream disagree on a timestamp declared text: batch delivered, stream /tmp/side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "batch and the stream disagree on a timestamp declared text: batch delivered, stream side=STREAM refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
        "batch and the stream disagree on a timestamp declared text: batch delivered, stream side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 5]",
        "batch and the stream disagree on a timestamp declared text: batch delivered, stream side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit signal]",
        "batch and the stream disagree on a timestamp declared text: batch delivered, stream side=stream refused[uncoded exit 1] (RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH)",
    )),
    *(f"{_CHECK}{d}, expected [RIVET_TYPE_UNSAFE_MAPPING] (exit 1)" for d in (
        "no RIVET_* code (exit 2)", "no RIVET_* code (exit 101)", "no RIVET_* code (a signal)",
        "[RIVET_TYPE_UNSAFE_MAPPING] (exit 5)", "[RIVET_TYPE_UNSAFE_MAPPING] (exit 3)",
    )),
    f"{_CHECK}success (exit 0), expected [RIVET_TYPE_UNSAFE_MAPPING] (exit 5)",
    *(f"{_CHECK}{d}" for d in (
        "refused[uncoded exit 2], expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]",
        "refused[uncoded exit 101], expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]",
        "refused[uncoded exit signal], expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]",
        "refused[RIVET_TYPE_UNSAFE_MAPPING exit 5], expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]",
        "refused[RIVET_TYPE_UNSAFE_MAPPING exit 3], expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]",
        "refused[RIVET_TYPE_UNSAFE_MAPPING exit signal], expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1]",
        "success (exit 0), expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 5]",
        "success (exit 0), expected refused[uncoded exit 1], a known defect (RIVET_TYPE_UNSAFE_MAPPING)",
    )),
    "check_override_wire::open_defect_a_mysql_null_literal_column_is_refused_by_check_like_the_run — refusal contract: "
    "known defect now passes: cycle 1 ended with refused[RIVET_TYPE_UNSAFE_MAPPING exit 5]; expect the refusal by code",
)


REWORDED = (
    ("live_cdc::open_defect_a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream — batch and stream give two verdicts for a timestamp declared text: "
     "the stream side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1], batch delivered"),
    "live_cdc::open_defect_a_mysql_zero_datetime_declared_text_is_the_batch_text_on_the_stream — assertion `left == right` failed: the stream and batch read a zero datetime declared text apart",
)


BENIGN = (
    f"upgrade[oracle/cdc-load]: {_LOAD_BLOCK} at crates/rivet-state/src/state/migrate.rs:77",
    f"upgrade[oracle/cdc-load]: {_LOAD_BLOCK} after 600s",
    f"upgrade[oracle/cdc-load]: {_LOAD_BLOCK.replace(' config ', ' config /tmp/r/rivet.yaml ')} (12.4s)",
    "ab-diff[keyset_parallel]: DIFFERS from the previous release in files, manifest.fingerp, manifest.part_co, manifest.fingerprints[len], "
    "manifest.fingerprints[0], manifest.part_count — an observable behaviour change; it needs a verdict (intended and changelogged, or a regression) /rows/lost",
    "live_partition_cloud::open_defect_gcs_anonymous_partition_names — rig oracle: success-marker: created_at=2023-01-01/{export}/_SUCCESS added (22 bytes) /permission-denied",
    f"{_CHECK}success (exit 0), expected refused[RIVET_TYPE_UNSAFE_MAPPING exit 1] at src/check.rs:1",
    "live_cdc::open_defect_a_pg_timestamp_declared_text_is_one_verdict_on_batch_and_the_stream — batch and the stream disagree on a timestamp declared text: "
    "batch delivered, stream /refused/elsewhere side=stream refused[RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH exit 1]",
)


def _no_entry_accepts_what_the_recorded_lines_reject() -> None:
    """On every platform, over every held cell crossed with every recorded detail, the probe and the rejected lines, an entry accepts a line only when it is a recorded line, each entry of the platform accepts its own recorded line, and every reworded line of the same cell and code stays held."""
    from dev.seeded.recall import PLATFORMS

    day = _dt.date(2026, 12, 16)
    entries = (*KNOWN_RED, _DRIFTED)
    keys = [key for k in entries for key in (k.key, *k.alt)]
    recorded = {key.recorded.text for key in keys}
    lines = {replace(c.recorded, detail=d.recorded.detail).text for c in keys for d in keys} | set(PROBE) | set(REJECTED)
    for this in PLATFORMS:
        with mock.patch.object(sys.modules[__name__], "KNOWN_RED", entries), mock.patch.object(sys.modules[__name__], "host", lambda: this):
            for k in filter(here, entries):
                for key in (k.key, *k.alt):
                    assert match(key.recorded.text, day)[0] is not None, f"{this}: an entry no longer accepts its own recorded line: {key.recorded.text[:100]}"
            wider = sorted(line[:100] for line in lines if match(line, day)[0] is not None and line not in recorded)
            lost = sorted(line[:100] for line in REWORDED + BENIGN if match(line, day)[0] is None)
        assert not wider, f"{this}: an entry accepts a line the recorded lines reject:\n  " + "\n  ".join(wider)
        assert not lost, f"{this}: a known red reworded around the same cell and code is no longer held:\n  " + "\n  ".join(lost)


def _the_side_is_part_of_the_key() -> None:
    """A batch-side regression is refused by the stream-side entry, the stream-side red and its benign rewordings stay held, and the side and each refusal's code and exit are read only from the harness's own token, whose forms the view `Side::refused` and `refusal` print."""
    day = _dt.date(2026, 12, 16)
    entry = next(k for k in KNOWN_RED if k.key.cell == _PG_TS.partition(" — ")[0])
    wire = Code.RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH.value
    stream, batch = (RedKey.parse(f"{_PG_TS}{d}") for d in (entry.key.recorded.detail, f"BATCH refused[{wire}] (batch regressed)"))
    assert (code_of(stream).side, code_of(batch).side) == (Side.STREAM, Side.NONE), (code_of(stream), code_of(batch))
    assert not holds(batch, entry.key) and holds(stream, entry.key), "the batch regression is refused by the stream entry, the stream red is held"
    assert match(batch.text, day)[0] is None and match(stream.text, day)[0] is entry, "match reads the same key as holds"
    assert all(match(line, day)[0] is not None for line in BENIGN), "an appended location, timing, temp path or word stays held"
    for slug, form in SIDE_FORMS.items():
        assert refusal_of(f"x: {form}, y") == (Side(slug), (("RIVET_CODE", 1),)), f"the form Side::refused prints is read back: {form}"
    for code, exit_, form in REFUSAL_FORMS:
        assert refusal_of(f"x: {form}, y") == (Side.NONE, ((code, exit_),)), f"the form `refusal` prints is read back as its code and exit: {form}"
    for detail in ("the stream refused[X exit 1]", "batch and the stream both refused[X exit 1]", "BATCH at /tmp/stream/x refused[X exit 1]", "refused[X exit 1]"):
        assert refusal_of(detail)[0] is Side.NONE, f"a leg named in words is no side: {detail}"
    for detail in ("side=batch refused[X exit 1], side=stream refused[X exit 1]", "side=stream refused[X exit 1] side=stream refused[X exit 1]",
                   "/tmp/side=stream refused[X exit 1]", "side=STREAM refused[X exit 1]", "side=stream refused[X]", "side=stream ok, refused[X exit 1]"):
        assert refusal_of(detail)[0] is Side.AMBIGUOUS, f"several or a malformed side token is ambiguous: {detail}"
    for bad in (f"{_PG_TS}side=batch refused[{wire} exit 1], side=stream refused[{wire} exit 1]", f"{_PG_TS}/tmp/side=stream refused[{wire} exit 1]"):
        try:
            held(bad, Code.RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH)
        except ValueError:
            continue
        raise AssertionError(f"an entry may not record an ambiguous side: {bad}")


def _none_is_a_side_of_its_own() -> None:
    """A line with no side token is refused by a sided entry and a sided line by an entry recorded with none; neither side is a wildcard."""
    day = _dt.date(2026, 12, 18)
    wire = Code.RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH
    line = {s: f"m::open_defect_side — {f'side={s.value} ' if s in (Side.BATCH, Side.STREAM) else ''}refused[{wire.value} exit 1]" for s in (Side.NONE, Side.STREAM, Side.BATCH)}
    for recorded in line:
        entry = _entry(held(line[recorded], wire), f"2026-12-18: an entry recorded with side {recorded.value}", _EXPIRES)
        with mock.patch.object(sys.modules[__name__], "KNOWN_RED", (entry,)):
            got = {s: match(text, day)[0] is entry for s, text in line.items()}
        assert got == {s: s is recorded for s in line}, f"an entry recorded with side {recorded.value} holds only that side: {got}"


def _the_exit_is_part_of_the_key() -> None:
    """A refusal of the same cell and code with another exit is a new red, unless the entry records each exit it holds as a key of its own."""
    day = _dt.date(2026, 12, 18)
    wire = Code.RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH
    line = {n: f"m::open_defect_exit — side=stream refused[{wire.value} exit {n}]" for n in (1, 5, 2)}
    one = _entry(held(line[1], wire), "2026-12-18: an entry recorded with exit 1", _EXPIRES)
    both = replace(one, alt=(held(line[5], wire),))
    for entry, holds_exit in ((one, {1}), (both, {1, 5})):
        with mock.patch.object(sys.modules[__name__], "KNOWN_RED", (entry,)):
            got = {n for n, text in line.items() if match(text, day)[0] is entry}
        assert got == holds_exit, f"an entry holds exactly the exits it records {sorted(holds_exit)}: {sorted(got)}"
    assert problems((both,)) == [], problems((both,))


def _other_cause_in_a_held_cell_blocks() -> None:
    """On every platform, a red of another cause class in a held cell, carrying the entry's pin, and each line the verifier found accepted, is FAIL and NOT RELEASABLE."""
    from dev.seeded.recall import PLATFORMS

    from .core import Ledger, Status

    for this in PLATFORMS:
        known = []
        with mock.patch.object(sys.modules[__name__], "KNOWN_RED", (*KNOWN_RED, _DRIFTED)), mock.patch.object(sys.modules[__name__], "host", lambda: this):
            for line in PROBE + REJECTED:
                led = Ledger(colour=False)
                led._buf = []
                led.failed("-", "-", "s", "-", line)
                if led.cells[-1].status is not Status.FAIL or led.verdict() != "NOT RELEASABLE":
                    known.append((line.partition(" — ")[2] or line)[:130])
        assert not known, f"{this}: {len(known)} of {len(PROBE + REJECTED)} reds of another cause in a held cell pass as KNOWN:\n  " + "\n  ".join(known)


def _bulk_dated_renewal_is_refused() -> None:
    """A fresh date prepended to every reason with every expiry pushed out and no Renewal is refused for each entry."""
    bulk = tuple(replace(k, reason="2026-12-16: renewed by owner decision without re-review; " + k.reason, expires=str(_dt.date.fromisoformat(_EXPIRES) + _dt.timedelta(days=45))) for k in KNOWN_RED)
    refused = [p for p in problems(bulk) if "Renewal(reviewed, why)" in p]
    assert len(refused) == len(KNOWN_RED), f"a bulk-prepended date renews {len(KNOWN_RED) - len(refused)} of {len(KNOWN_RED)} entries with no Renewal"


def main() -> int:
    """Print the entry count when every entry is well formed, else the problems and exit 1; `--keys` prints every key the ledger holds, one line each."""
    if sys.argv[1:] == ["--keys"]:
        print("\n".join(key for k in KNOWN_RED for key in k.keys()))
        return 0
    if sys.argv[1:] == ["--self-test"]:
        from . import known_red
        from .core import cleared_rivet_env

        with cleared_rivet_env():
            return known_red.self_test()
    bad = problems() + stale_cells()
    for b in bad:
        print(f"known_red: {b}", file=sys.stderr)
    if not bad:
        print(f"known_red: {len(KNOWN_RED)} entries, every reason dated")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
