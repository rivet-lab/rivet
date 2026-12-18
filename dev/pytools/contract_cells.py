"""The engine cells of a scenario matrix, generated from its rows (ADR-0042 D8, ADR-0043 H9)."""

from __future__ import annotations

import functools
import json
import re
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import NamedTuple

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools import registry  # noqa: E402
from dev.pytools.engine_keys import ENGINE_TABLE, KEY_ARM  # noqa: E402

MATRICES = ("docs/operator-contract-matrix.yaml", "docs/mode-transition-matrix.yaml")
BEGIN = "// @generated begin: python3 -m dev.pytools.contract_cells --write"
END = "// @generated end"
REASON = "live: requires docker compose stand"
MAX_WIDTH = 100
FN_CALL_WIDTH = 60
ENGINE_PARAM = re.compile(r"(&\s*)?(?:'\w+\s+)?(?:\w+::)*(\w+)")
ENUM_DEF = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?enum\s+(\w+)[^{;(]*\{", re.M)
CONST_DEF = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?const\s+([A-Za-z_]\w*)\s*:([^=;]*)=", re.M)
ALIAS_DEF = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?type\s+(\w+)\s*=([^;]+);", re.M)
WORD = re.compile(r"\w+")
UNIT_VARIANT = re.compile(r"\s*(?:#\[[^\]]*\]\s*)*([A-Za-z_]\w*)(?:\s*=[^,]*)?\s*")
SQL_BINDER = re.compile(r"\bfn sql\(\s*\w+:\s*(\w+)\s*\)\s*->\s*(\w+)")
CALLED = re.compile(r"(\w+)\(")
SECOND_ARM = re.compile(r'SqlEngine::(\w+)\s*=>\s*Some\(\(\s*"([^"]*)"\s*,\s*(?:\w+::)*(\w+)\s*\)\)')
SOURCE_ARM = re.compile(r"SourceType::(\w+)\s*=>\s*LiveSource::Sql\(SqlEngine::(\w+)\)")
KEY_OWNER = re.compile(r"impl\s+(\w+)\s*\{")
SECOND_DATABASES = "tests/common/sql_engine.rs"
TEST_FN = re.compile(r"^#\[test\]\n(?:#\[[^\n]*\]\n)*(?:pub(?:\(crate\))? )?fn (\w+)\(", re.M)


class MatrixError(ValueError):
    """A matrix row the generator cannot turn into cells."""


class Cell(NamedTuple):
    """One generated cell: its test name, body and call arguments, ignore reason and feature gate."""

    name: str
    body: str
    args: tuple[str, ...]
    reason: str
    feature: str | None

    def render(self) -> str:
        """The cell as rustfmt writes it."""
        gate = f'#[cfg(feature = "{self.feature}")]\n' if self.feature else ""
        inline = ", ".join(self.args)
        call = f"    {self.body}({inline})"
        if len(call) > MAX_WIDTH or len(inline) > FN_CALL_WIDTH:
            call = f"    {self.body}(\n" + "".join(f"        {a},\n" for a in self.args) + "    )"
        head = f"fn {self.name}() {{" if len(f"fn {self.name}() {{") <= MAX_WIDTH else f"fn {self.name}()\n{{"
        return f'{gate}#[test]\n#[ignore = "{self.reason}"]\n{head}\n{call}\n}}\n'


def engines(root: Path) -> list[tuple[str, str]]:
    """`(variant, key)` of every `SourceType`, read from the product's `key_name` table."""
    text = (root / ENGINE_TABLE).read_text()
    start = text.find("fn key_name")
    return KEY_ARM.findall(text[start : text.find("\n    }\n", start)])


def features(root: Path) -> set[str]:
    """The cargo features of the root package."""
    return set(tomllib.loads((root / "Cargo.toml").read_text()).get("features", {}))


def services() -> dict[str, str]:
    """The compose service of each engine key: the stand entry that is the engine's primary source."""
    return {e["subject"]["engine"]: name for name, e in registry.stand_entries().items() if e.get("primary_source")}


def second_databases(root: Path) -> list[tuple[str, str, str]]:
    """`(SourceType variant, compose service, URL accessor)` of each `Some((service, accessor))` arm of `SqlEngine::second_service`, the variant being the `SourceType` whose `LiveSource::of` arm names that `SqlEngine`."""
    text = (root / SECOND_DATABASES).read_text()
    if "fn second_service(self)" not in text:
        raise MatrixError(f"{SECOND_DATABASES}: no `fn second_service(self)`")
    arms = text.split("fn second_service(self)", 1)[1].split("\n        }\n", 1)[0]
    rows = SECOND_ARM.findall(arms)
    if not rows or len(rows) != arms.count("Some(("):
        raise MatrixError(f"{SECOND_DATABASES}: `second_service` arms are `SqlEngine::X => Some((service, accessor))`: {arms.strip()}")
    source_of = {sql: source for source, sql in SOURCE_ARM.findall(text)}
    unpaired = [sql for sql, _, _ in rows if sql not in source_of]
    if unpaired:
        raise MatrixError(f"{SECOND_DATABASES}: `LiveSource::of` has no `SourceType::.. => LiveSource::Sql(SqlEngine::X)` arm for {unpaired}")
    return [(source_of[sql], service, accessor) for sql, service, accessor in rows]


def reason(matrix: dict, row: dict, key: str, served: dict[str, str], second: str | None) -> str:
    """A cell's ignore reason: its own `ignore:`, else gate-only on the second database its body reaches, else the stand, or under `ignore_reason: service` the engine's service and the row's `state:`."""
    if "ignore" in row[key]:
        return row[key]["ignore"]
    if second:
        return f"live+gate-only: requires the {second} service"
    style = matrix.get("ignore_reason", "stand")
    if style not in ("stand", "service"):
        raise MatrixError(f"`ignore_reason: {style}` is neither stand nor service")
    if style == "stand":
        if "state" in row:
            raise MatrixError(f"row {row['id']}: a `state:` row needs `ignore_reason: service` to name it")
        return REASON
    if key not in served:
        raise MatrixError(f"row {row['id']}: engine {key} has no primary service in the stand registry")
    state = row.get("state")
    return f"live: requires {served[key]} + {state}" if state else f"live: requires docker compose {served[key]}"


def fn_head(body: str) -> re.Pattern[str]:
    """The line that opens `fn <body>(`."""
    return re.compile(rf"^(?:pub(?:\(crate\))? )?fn {body}\(", re.M)


def body_files(root: Path, body: str) -> list[Path]:
    """The files under tests/ that define `fn <body>(`."""
    return sorted(p for p in (root / "tests").rglob("*.rs") if fn_head(body).search(p.read_text()))


def param_types(text: str, body: str) -> list[str]:
    """The parameter types of `fn <body>(..)` in `text`, split where no `<>`, `()` or `[]` is open."""
    start = fn_head(body).search(text).end()
    params, depth, here = [], 1, ""
    prev = ""
    for ch in text[start:]:
        depth += (ch in "(<[") - (ch in ")>]" and prev != "-")
        prev = ch
        if depth == 0:
            break
        if ch == "," and depth == 1:
            params.append(here)
            here = ""
        else:
            here += ch
    params.append(here)
    return [p.split(":", 1)[1].strip() for p in params if p.strip()]


@functools.lru_cache(maxsize=None)
def fn_graph(text: str) -> tuple[dict[str, str], dict[str, list[str]]]:
    """Every top-level `fn` of `text` with its text up to the next top-level `fn`, and the fns of `text` each calls, as the skip-policy guard reads them."""
    out: list[tuple[str, str]] = []
    for line in text.splitlines():
        head = line.removeprefix("pub ")
        if head.startswith("fn "):
            out.append((re.match(r"\w*", head[3:])[0], ""))
        if out:
            out[-1] = (out[-1][0], out[-1][1] + line + "\n")
    bodies = dict(out)
    return bodies, {n: [c for c in set(CALLED.findall(b)) if c in bodies] for n, b in bodies.items()}


def reached(text: str, start: str) -> list[str]:
    """The text of fn `start` and of every fn of `text` it calls, transitively: the reach the skip-policy guard grades."""
    bodies, callees = fn_graph(text)
    seen, todo, out = set(), [start], []
    while todo:
        name = todo.pop()
        if name in bodies and name not in seen:
            seen.add(name)
            out.append(bodies[name])
            todo += callees[name]
    return out


def second_service(seconds: list[tuple[str, str, str]], text: str, body: str, variant: str) -> str | None:
    """The compose service of the second database a cell of `variant` reaches through `body`, by the skip-policy guard's rule, or None."""
    texts = reached(text, body)
    found = sorted({service for v, service, accessor in seconds if (v == variant and any(".second_database(" in t for t in texts)) or any(f"{accessor}(" in t for t in texts)})
    if len(found) > 1:
        raise MatrixError(f"`{body}` reaches the second databases of {found}; a cell names one service")
    return found[0] if found else None


def definition(text: str, at: int) -> str:
    """The text of a braced definition from the `{` at `at` to the matching `}`, without line comments."""
    depth = 0
    for end in range(at, len(text)):
        depth += (text[end] == "{") - (text[end] == "}")
        if depth == 0:
            break
    return re.sub(r"//[^\n]*", "", text[at + 1 : end])


class Own(NamedTuple):
    """What a body's own file defines at its top level: its consts, its unit variants per enum, and the consts of an engine type."""

    consts: set[str]
    units: dict[str, set[str]]
    engine_consts: set[str]


def own_values(text: str, words: frozenset[str]) -> Own:
    """The top-level consts and the unit variants of each top-level enum that `text` defines itself; a const or an enum of an engine type in `words` is set apart."""
    consts, engine_consts = set(), set()
    for name, ty in CONST_DEF.findall(text):
        (engine_consts if words & set(WORD.findall(ty)) else consts).add(name)
    units: dict[str, set[str]] = {}
    for m in ENUM_DEF.finditer(text):
        if m[1] in words:
            continue
        variants, depth, here = [], 0, ""
        for ch in definition(text, m.end() - 1):
            depth += (ch in "([{") - (ch in ")]}")
            if ch == "," and depth == 0:
                variants.append(here)
                here = ""
            else:
                here += ch
        units[m[1]] = {u[1] for v in variants + [here] if (u := UNIT_VARIANT.fullmatch(v))}
    return Own(consts, units, engine_consts)


@functools.lru_cache(maxsize=None)
def engine_owner(root: Path) -> str:
    """The enum that owns `key_name`: the engine type the product keys its tables by."""
    text = (root / ENGINE_TABLE).read_text()
    owners = KEY_OWNER.findall(text[: text.find("fn key_name")])
    if not owners:
        raise MatrixError(f"{ENGINE_TABLE}: `fn key_name` sits in no `impl <type> {{`")
    return owners[-1]


def engine_binders(root: Path, corpus: list[str]) -> dict[str, str]:
    """The engine types bound through a seam fn: the return type of `fn sql(kind: <owner>) -> <type>` as `sql(<owner>::<variant>)`."""
    owner = engine_owner(root)
    return {ret: f"sql({owner}::{{variant}})" for text in corpus for arg, ret in SQL_BINDER.findall(text) if arg == owner}


@functools.lru_cache(maxsize=None)
def binders_for(root: Path, text: str) -> dict[str, str]:
    """The engine types the generator binds: the `SourceType` owner itself, and each return type of `fn sql(kind: <owner>)` in tests/common or the body file `text`."""
    corpus = [text] + [p.read_text() for p in sorted((root / "tests/common").rglob("*.rs"))]
    owner = engine_owner(root)
    return {owner: f"{owner}::{{variant}}", **engine_binders(root, corpus)}


@functools.lru_cache(maxsize=None)
def engine_words(root: Path, text: str) -> frozenset[str]:
    """Every name that is an engine type or an alias of one, in the body file `text` or any file under tests/."""
    words = set(binders_for(root, text))
    aliases = [a for t in [text] + [p.read_text() for p in sorted((root / "tests").rglob("*.rs"))] for a in ALIAS_DEF.findall(t)]
    grown = True
    while grown:
        grown = False
        for name, target in aliases:
            if name not in words and words & set(WORD.findall(target)):
                words.add(name)
                grown = True
    return frozenset(words)


def rust_arg(rel: str, value: object, own: Own) -> str:
    """One fixed arg of a body call as Rust: a bool, an int, `None`, a const or an `Enum::Unit` variant the body's own file defines, `{ str: text }` or `{ some: arg }`; anything else, an imported path included, is refused."""
    consts, units, engine_consts = own
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        head, _, tail = value.partition("::")
        if value in engine_consts:
            raise MatrixError(f"{rel}: the arg `{value}` is a const of an engine type; an engine is bound only as the whole first parameter")
        if value == "None" or (not tail and value in consts) or (tail and tail in units.get(head, ())):
            return value
        raise MatrixError(f"{rel}: the arg `{value}` is not a literal, a const or an `Enum::Variant` of a unit variant defined in the body's own file; a path imported from elsewhere is refused")
    if isinstance(value, dict) and set(value) == {"str"} and isinstance(value["str"], str) and not re.search(r'["\\\x00-\x1f\x7f]', value["str"]):
        return f'"{value["str"]}"'
    if isinstance(value, dict) and set(value) == {"some"}:
        return f"Some({rust_arg(rel, value['some'], own)})"
    raise MatrixError(f"{rel}: an arg of type {type(value).__name__} is not a bool, int, own path, `str` or `some`: {value!r}")


def engine_expr(rel: str, body: str, index: int, ty: str, binders: dict[str, str], words: frozenset[str], variant: str) -> str | None:
    """The engine argument for parameter `index` of type `ty`: its binder when `ty` is a bound engine type, whole and first; None for a type with no engine in it (a fixed arg slot); a type that is or wraps any other engine type or alias is refused."""
    m = ENGINE_PARAM.fullmatch(ty.strip())
    if m and m[2] in binders:
        if index:
            raise MatrixError(f"{rel}: `{body}` parameter {index + 1} is `{ty}`; an engine type is bound only as the whole first parameter, by value or `&`")
        return ("&" if m[1] else "") + binders[m[2]].format(variant=variant)
    if words & set(WORD.findall(ty)):
        raise MatrixError(f"{rel}: `{body}` parameter {index + 1} is `{ty}`, an engine type the generator does not bind; an engine type is bound only as the whole first parameter, by value or `&`")
    return None


def call_args(root: Path, rel: str, row: dict, cell: dict, variant: str, text: str, graded: int, binders: dict[str, str]) -> tuple[str, tuple[str, ...]]:
    """The body a cell calls and its arguments: the engine its first parameter takes, then the fixed `args:`; a row of two or more engines needs a body that takes the engine."""
    body = cell.get("body", row["body"])
    where = f"{rel} row {row['id']}"
    if not fn_head(body).search(text):
        raise MatrixError(f"{where}: `fn {body}(` is not defined in the file of the row's body")
    types = param_types(text, body)
    words = engine_words(root, text)
    exprs = [engine_expr(where, body, i, t, binders, words, variant) for i, t in enumerate(types)]
    engine = [exprs[0]] if exprs and exprs[0] else []
    if graded >= 2 and not engine:
        raise MatrixError(f"{where}: `{body}` takes no engine as its first parameter, so its cell for {variant} is not bound to the engine it runs")
    own = own_values(text, words)
    args = [rust_arg(where, a, own) for a in cell.get("args", row.get("args", []))]
    if len(types) != len(engine) + len(args):
        raise MatrixError(f"{where}: `{body}` takes {len(types)} parameters, the cell passes {len(engine) + len(args)}")
    return body, tuple(engine + args)


def row_cells(root: Path, rel: str, matrix: dict, row: dict, keyed: list[tuple[str, str]], gated: set[str], served: dict[str, str]) -> list[Cell]:
    """The cells of one row: every engine whose cell is a `test:` named `<name>_<engine>`; a row of two or more engines without a body is refused."""
    tests = {k: c for k, c in row.items() if isinstance(c, dict) and "test" in c}
    own = sorted(k for k, c in row.items() if isinstance(c, dict) and "ignore" in c)
    if own and not matrix.get("own_ignore_reasons"):
        raise MatrixError(f"{rel} row {row['id']}: the {own} cells carry an `ignore:`; this matrix derives every reason (only a matrix with `own_ignore_reasons: true` takes one)")
    body = row.get("body")
    if body is None:
        if len(tests) >= 2:
            raise MatrixError(f"{rel} row {row['id']}: grades {len(tests)} engines by hand cells; name its `body:`")
        return []
    unknown = set(tests) - {k for _, k in keyed}
    if unknown:
        raise MatrixError(f"{rel} row {row['id']}: cells of no SourceType: {sorted(unknown)}")
    homes = body_files(root, body)
    if len(homes) != 1:
        raise MatrixError(f"{rel} row {row['id']}: `fn {body}(` is defined in {len(homes)} files under tests/")
    text = homes[0].read_text()
    seconds = second_databases(root)
    binders = binders_for(root, text)
    cells = []
    for variant, key in keyed:
        if key not in row and not row.get("needs"):
            raise MatrixError(f"{rel} row {row['id']}: no cell for engine {key}; give it a test, na or gap")
        if key not in tests:
            continue
        name = tests[key]["test"]
        if not name.endswith(f"_{key}"):
            raise MatrixError(f"{rel} row {row['id']}: the {key} cell is `{name}`, a generated cell is named `<name>_{key}`")
        called, args = call_args(root, rel, row, tests[key], variant, text, len(tests), binders)
        second = second_service(seconds, text, called, variant)
        cells.append(Cell(name, called, args, reason(matrix, row, key, served, second), key if key in gated else None))
    return cells


def generated(root: Path = ROOT) -> dict[Path, str]:
    """Each body file and the region the matrices generate into it."""
    keyed, gated, served = engines(root), features(root), services()
    out: dict[Path, list[str]] = {}
    made: dict[str, str] = {}
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        if "hand_rows" in matrix:
            raise MatrixError(f"{rel}: `hand_rows` is gone; a row of two or more engines names its `body:`")
        for row in matrix["scenarios"]:
            cells = row_cells(root, rel, matrix, row, keyed, gated, served)
            for c in cells:
                if c.name in made:
                    raise MatrixError(f"{rel} row {row['id']}: the cell `{c.name}` is also generated by {made[c.name]}")
                made[c.name] = f"{rel} row {row['id']}"
            if cells:
                out.setdefault(body_files(root, row["body"])[0], []).extend(c.render() for c in cells)
    return {path: "\n".join(cells) for path, cells in out.items()}


def region(text: str) -> str | None:
    """The generated region of a file's text, or None when it has none."""
    if BEGIN not in text:
        return None
    return text.split(BEGIN + "\n", 1)[1].split(END, 1)[0].strip("\n") + "\n"


def with_region(text: str, cells: str | None) -> str:
    """`text` with its region replaced by `cells`, appended at the end when absent, or removed when `cells` is None."""
    head = text.split(BEGIN, 1)[0].rstrip("\n") + "\n"
    tail = text.split(END + "\n", 1)[1] if END + "\n" in text else ""
    if cells is None:
        return head + tail
    return f"{head}\n{BEGIN}\n\n{cells}\n{END}\n{tail}"


def stale(root: Path = ROOT) -> list[str]:
    """Every file whose region differs from the generator's output."""
    want = generated(root)
    have = {p for p in (root / "tests").rglob("*.rs") if BEGIN in p.read_text()}
    return sorted(str(p.relative_to(root)) for p in want.keys() | have if region(p.read_text()) != want.get(p))


def write(root: Path = ROOT) -> None:
    """Rewrite every region to the generator's output."""
    want = generated(root)
    for path in want.keys() | {p for p in (root / "tests").rglob("*.rs") if BEGIN in p.read_text()}:
        text = path.read_text()
        new = with_region(text, want.get(path))
        if new != text:
            path.write_text(new)


def hand(root: Path = ROOT) -> list[str]:
    """The `#[test]` fns outside a generated region that a row grading two or more engines names."""
    names = set()
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        for row in matrix["scenarios"]:
            tests = {c["test"] for c in row.values() if isinstance(c, dict) and "test" in c}
            if len(tests) >= 2:
                names |= tests
    found = []
    for path in sorted((root / "tests").rglob("*.rs")):
        text = path.read_text()
        outside = with_region(text, None) if BEGIN in text else text
        found += [f"{path.relative_to(root)}::{n}" for n in TEST_FN.findall(outside) if n in names]
    return found


def counts(root: Path = ROOT) -> dict[str, int]:
    """The generated cells, the rows that generate them and the hand cells."""
    want = generated(root)
    cells = sum(len(TEST_FN.findall(text)) for text in want.values())
    rows = 0
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        rows += sum(1 for row in matrix["scenarios"] if row.get("body"))
    return {"generated_cells": cells, "body_rows": rows, "hand_cells": len(hand(root))}


FIXTURE_RS = """use crate::common::*;

/// A body.
fn holds(kind: SourceType) {
    let _ = kind;
}

/// A body that takes a SQL engine and a fixed arg.
fn takes(engine: SqlEngine, remedy: Remedy) {
    let _ = (engine, remedy);
}

/// A body that takes the engine and fixed args.
fn bare(kind: SourceType, flag: bool, name: Option<&str>) {
    let _ = (kind, flag, name);
}

/// A body that takes no engine.
fn loose(flag: bool, name: Option<&str>) {
    let _ = (flag, name);
}

/// A body that takes the engine by a path.
fn qualified(engine: crate::common::SqlEngine, make: impl Fn(u8) -> u8) {
    let _ = (engine, make);
}

/// A body that borrows the engine.
fn borrowed(engine: &SqlEngine) {
    let _ = engine;
}

/// A body with the engine after another parameter.
fn late(flag: bool, engine: SqlEngine) {
    let _ = (flag, engine);
}

/// A body that borrows the engine mutably.
fn mutable(engine: &mut SqlEngine) {
    let _ = engine;
}

/// A body that takes a second engine.
fn twice(kind: SourceType, other: SqlEngine) {
    let _ = (kind, other);
}

/// A body that wraps the engine.
fn maybe(engine: Option<SourceType>) {
    let _ = engine;
}

/// A body that reaches a second database.
fn twin(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

/// A helper that reaches a second database.
fn helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

/// A body that reaches a second database through a helper.
fn through(engine: SqlEngine) {
    helper(engine);
}

/// A body that reads the URL of a second database.
fn by_url(engine: SqlEngine) {
    let _ = (engine, oracle_latin1_url());
}

/// A body that takes a type holding an engine as its first parameter.
fn sourced(source: LiveSource) {
    let _ = source;
}

/// A body that takes a type holding an engine after the engine.
fn held(engine: SqlEngine, holder: Holder) {
    let _ = (engine, holder);
}

/// A body that takes an alias of the engine after the engine.
fn aliased(kind: SourceType, other: Eng) {
    let _ = (kind, other);
}

/// A body that takes an optional engine after the engine.
fn optional(kind: SourceType, other: Option<SourceType>) {
    let _ = (kind, other);
}

/// A body that takes a generic engine after the engine.
fn generic(kind: SourceType, other: impl Into<SourceType>) {
    let _ = (kind, other);
}

/// A body that borrows a second engine.
fn lent(kind: SourceType, other: &SqlEngine) {
    let _ = (kind, other);
}

/// A body that takes an alias of the engine first.
fn aliased_first(engine: Eng) {
    let _ = engine;
}

enum Remedy {
    Reset,
    Wrapped(u8),
}

const DOUBLE: u8 = 2;
const HELD: SqlEngine = SqlEngine::Pg;
const WRAPPED: Option<SourceType> = None;

mod inner {
    pub const NESTED: u8 = 1;

    pub enum Hidden {
        Unit,
    }
}

fn scoped() {
    enum Local {
        Unit,
    }
    const LOCALC: u8 = 3;
}
"""

SECOND_RS = (
    "pub enum SqlEngine {\n    Pg,\n    Oracle,\n}\npub enum LiveSource {\n    Sql(SqlEngine),\n    Mongo,\n}\n"
    "impl LiveSource {\n    pub fn of(kind: SourceType) -> LiveSource {\n        match kind {\n"
    "            SourceType::Postgres => LiveSource::Sql(SqlEngine::Pg),\n            SourceType::Oracle => LiveSource::Sql(SqlEngine::Oracle),\n        }\n    }\n}\n"
    "impl SqlEngine {\n    fn second_service(self) -> Option<(&'static str, fn() -> String)> {\n        match self {\n"
    '            SqlEngine::Pg => None,\n            SqlEngine::Oracle => Some(("oracle-latin1", super::oracle_latin1_url)),\n        }\n    }\n}\n'
    "pub type Eng = SqlEngine;\npub struct Holder {\n    pub source: LiveSource,\n}\n"
    "pub fn sql(kind: SourceType) -> SqlEngine {\n    stop(kind)\n}\n"
)


def fixture(root: Path, yaml_text: str) -> None:
    """A tree at `root` with two engines, an `oracle` feature, one body file and the matrix `yaml_text`."""
    (root / "crates/rivet-core/src").mkdir(parents=True)
    (root / ENGINE_TABLE).write_text(
        'impl SourceType {\n    fn key_name(self) -> &str {\n        match self {\n            SourceType::Postgres => "postgres",\n'
        '            SourceType::Oracle => "oracle",\n        }\n    }\n}\n'
    )
    (root / "Cargo.toml").write_text('[features]\ndefault = ["oracle"]\noracle = []\n')
    (root / "tests/live").mkdir(parents=True)
    (root / "tests/common").mkdir()
    (root / SECOND_DATABASES).write_text(SECOND_RS)
    (root / "tests/live/a.rs").write_text(FIXTURE_RS)
    (root / "docs").mkdir()
    (root / MATRICES[0]).write_text(yaml_text)
    (root / MATRICES[1]).write_text("scenarios: []\n")


def self_test() -> None:
    """The generator over fixtures: the cells it writes, a stale region, and each refused row."""
    good = (
        "scenarios:\n  - id: r\n    body: holds\n    postgres: { test: holds_postgres }\n    oracle: { test: holds_oracle }\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, good)
        assert stale(root) == ["tests/live/a.rs"], stale(root)
        write(root)
        text = (root / "tests/live/a.rs").read_text()
        assert text.startswith(FIXTURE_RS), text
        assert 'fn holds_postgres() {\n    holds(SourceType::Postgres)\n}' in text, text
        assert '#[cfg(feature = "oracle")]\n#[test]\n#[ignore = "live: requires docker compose stand"]\nfn holds_oracle()' in text, text
        assert stale(root) == [] and hand(root) == [], (stale(root), hand(root))
        assert counts(root) == {"generated_cells": 2, "body_rows": 1, "hand_cells": 0}, counts(root)
        (root / MATRICES[0]).write_text(good.replace("    oracle: { test: holds_oracle }\n", "    oracle: { na: none }\n"))
        assert stale(root) == ["tests/live/a.rs"], "a cell the row no longer grades leaves the region stale"
        (root / MATRICES[0]).write_text("scenarios: []\n")
        assert stale(root) == ["tests/live/a.rs"], "a deleted row leaves the region stale"
        write(root)
        assert (root / "tests/live/a.rs").read_text() == FIXTURE_RS
    args_row = (
        "scenarios:\n  - id: a\n    body: takes\n    args: [Remedy::Reset]\n    postgres: { test: a_postgres }\n"
        "    oracle: { test: a_oracle, body: bare, args: [true, { some: { str: x y } }] }\n"
    )
    one = "scenarios:\n  - id: s\n    body: {body}\n    args: {args}\n    postgres: {{ test: s_postgres }}\n    oracle: {{ na: none }}\n"
    hand_row = "  - id: h\n    postgres: { test: h_postgres }\n    oracle: { test: h_oracle }\n"
    ARG, OWN, FIRST = "an arg of type", "is not a literal, a const or an `Enum::Variant`", "bound only as the whole first parameter"
    WRAP, CONST = "an engine type the generator does not bind", "is a const of an engine type"
    refused = {
        "no body": (good.replace("    body: holds\n", ""), "name its `body:`"),
        "no cell": (good.replace("    oracle: { test: holds_oracle }\n", ""), "no cell for engine oracle"),
        "a cell not named for its engine": (good.replace("holds_oracle", "holds_orcl"), "a generated cell is named"),
        "an arg that is a float": (args_row.replace("Remedy::Reset", "1.5"), ARG + " float"),
        "an arg that is a list": (args_row.replace("Remedy::Reset", "[Remedy::Reset]"), ARG + " list"),
        "an arg that is a map of another type": (args_row.replace("Remedy::Reset", "{ raw: x }"), ARG + " dict"),
        "an arg that is text, not a path": (args_row.replace("Remedy::Reset", '"two words"'), OWN),
        "an arg count the body lacks": (args_row.replace("[Remedy::Reset]", "[]"), "takes 2 parameters, the cell passes 1"),
        "a cell body outside the row's file": (args_row.replace("body: bare", "body: nowhere"), "is not defined in the file"),
        "an engine that is not a SourceType": (good + "    mongo: { test: holds_mongo }\n", "cells of no SourceType"),
    }
    refused |= {
        "an arg that is a SourceType path": (args_row.replace("Remedy::Reset", "SourceType::Kind"), OWN),
        "an arg that is a SqlEngine path": (args_row.replace("Remedy::Reset", "SqlEngine::Kind"), OWN),
        "an arg that is a qualified engine path": (args_row.replace("Remedy::Reset", "crate::common::SqlEngine::Kind"), OWN),
        "an arg that is an engine path inside some": (args_row.replace("[Remedy::Reset]", "[{ some: SourceType::Kind }]"), OWN),
        "an arg that is a LiveSource path": (args_row.replace("Remedy::Reset", "LiveSource::Mongo"), OWN),
        "an arg that is a path of an alias declared in tests/common": (args_row.replace("Remedy::Reset", "Eng::Pg"), OWN),
        "an arg that is a path of a type a sibling module declares": (args_row.replace("Remedy::Reset", "Src::Mongo"), OWN),
        "an arg that is a const no file defines": (args_row.replace("Remedy::Reset", "NO_SUCH"), OWN),
        "an arg that is a variant the enum lacks": (args_row.replace("Remedy::Reset", "Remedy::Missing"), OWN),
        "an arg that is a const of an engine type": (args_row.replace("Remedy::Reset", "HELD"), CONST),
        "an arg that is a const of a wrapped engine type": (args_row.replace("Remedy::Reset", "WRAPPED"), CONST),
        "an arg that is a const of a nested mod": (args_row.replace("Remedy::Reset", "NESTED"), OWN),
        "an arg that is a variant of a nested mod's enum": (args_row.replace("Remedy::Reset", "Hidden::Unit"), OWN),
        "an arg that is a variant of an enum local to a fn": (args_row.replace("Remedy::Reset", "Local::Unit"), OWN),
        "an arg that is a const local to a fn": (args_row.replace("Remedy::Reset", "LOCALC"), OWN),
        "an arg that is text holding a carriage return": (args_row.replace("{ str: x y }", '{ str: "x\\ry" }'), ARG),
        "an arg that is a variant carrying a value": (args_row.replace("Remedy::Reset", "Remedy::Wrapped"), OWN),
        "a body that takes no engine in a row of two": (args_row.replace("body: bare, args: [true,", "body: loose, args: [true,"), "takes no engine as its first parameter"),
        "a body with the engine after another parameter": (one.format(body="late", args="[true, x]"), FIRST),
        "a body with a second engine": (one.format(body="twice", args="[x]"), FIRST),
        "a body that borrows the engine mutably": (one.format(body="mutable", args="[]"), WRAP),
        "a body that wraps the engine": (one.format(body="maybe", args="[]"), WRAP),
        "a body that takes an alias of the engine first": (one.format(body="aliased_first", args="[]"), WRAP),
        "a body that takes an alias of the engine after it": (one.format(body="aliased", args="[x]"), WRAP),
        "a body that takes an optional engine after it": (one.format(body="optional", args="[x]"), WRAP),
        "a body that takes a generic engine after it": (one.format(body="generic", args="[x]"), WRAP),
        "a body that borrows a second engine": (one.format(body="lent", args="[x]"), FIRST),
    }
    refused |= {
        "a body that takes the LiveSource holding an engine first": (one.format(body="sourced", args="[]"), "takes 1 parameters, the cell passes 0"),
        "a body that takes a struct holding an engine": (one.format(body="held", args="[x]"), OWN),
        "a cell name generated by two rows": (good + "  - id: again\n    body: holds\n    postgres: { test: holds_postgres }\n    oracle: { na: none }\n", "is also generated by"),
        "a body no file defines": (good.replace("body: holds", "body: elsewhere").replace("holds_", "elsewhere_"), "is defined in 0 files"),
        "a hand `ignore:` in a matrix that derives every reason": (good.replace("holds_oracle }", 'holds_oracle, ignore: "live: x" }'), "this matrix derives every reason"),
    }
    refused |= {
        "an unlisted hand row": ("scenarios:\n" + hand_row, "name its `body:`"),
        "a matrix that lists hand rows": ("hand_rows: [h]\nscenarios:\n" + hand_row, "`hand_rows` is gone"),
        "an unknown ignore_reason": ("ignore_reason: compose\n" + good, "neither stand nor service"),
        "a state row without ignore_reason service": (good + "    state: postgres-state\n", "needs `ignore_reason: service`"),
    }
    for case, (text, expect) in refused.items():
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp), text)
            try:
                generated(Path(tmp))
            except MatrixError as e:
                assert expect in str(e), f"{case}: refused for another reason: {e}"
                continue
            raise AssertionError(f"{case}: generated without a refusal")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, good.replace("    body: holds\n", ""))
        (root / "tests/live/a.rs").write_text(FIXTURE_RS + '\n#[test]\n#[ignore = "x"]\nfn holds_oracle() {\n    holds(k)\n}\n')
        assert hand(root) == ["tests/live/a.rs::holds_oracle"], hand(root)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, args_row)
        write(root)
        text = (root / "tests/live/a.rs").read_text()
        assert "fn a_postgres() {\n    takes(sql(SourceType::Postgres), Remedy::Reset)\n}" in text, text
        assert 'fn a_oracle() {\n    bare(SourceType::Oracle, true, Some("x y"))\n}' in text, text
    bound = (
        "scenarios:\n  - id: q\n    body: qualified\n    args: [DOUBLE]\n    postgres: { test: q_postgres }\n    oracle: { na: none }\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, bound)
        write(root)
        assert "fn q_postgres() {\n    qualified(sql(SourceType::Postgres), DOUBLE)\n}" in (root / "tests/live/a.rs").read_text()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, bound.replace("[DOUBLE]", "[]").replace("qualified", "borrowed").replace("q_", "b_"))
        write(root)
        assert "fn b_postgres() {\n    borrowed(&sql(SourceType::Postgres))\n}" in (root / "tests/live/a.rs").read_text()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, bound.replace("[DOUBLE]", "[true, None]").replace("qualified", "loose").replace("q_", "l_"))
        try:
            generated(root)
        except MatrixError as e:
            raise AssertionError(f"a body that takes no engine in a row of one engine is refused: {e}")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, "scenarios:\n  - id: t\n    body: twin\n    postgres: { test: t_postgres }\n    oracle: { test: t_oracle }\n")
        write(root)
        text = (root / "tests/live/a.rs").read_text()
        assert '#[ignore = "live+gate-only: requires the oracle-latin1 service"]\nfn t_oracle()' in text, text
        assert '#[ignore = "live: requires docker compose stand"]\nfn t_postgres()' in text, text
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, "scenarios:\n  - id: t\n    body: twin\n    postgres: { test: t_postgres }\n    oracle: { test: t_oracle }\n")
        (root / SECOND_DATABASES).write_text(SECOND_RS.replace("LiveSource::Sql(SqlEngine::Oracle)", "LiveSource::Mongo"))
        try:
            generated(root)
        except MatrixError as e:
            assert "has no `SourceType::.. => LiveSource::Sql(SqlEngine::X)` arm" in str(e), e
        else:
            raise AssertionError("a second-database arm no LiveSource::of arm pairs was generated")
    for reach, body in (("helper", "through"), ("url", "by_url")):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture(root, f"scenarios:\n  - id: r\n    body: {body}\n    postgres: {{ test: r_postgres }}\n    oracle: {{ test: r_oracle }}\n")
            write(root)
            text = (root / "tests/live/a.rs").read_text()
            assert '#[ignore = "live+gate-only: requires the oracle-latin1 service"]\nfn r_oracle()' in text, (reach, text)
            assert ('#[ignore = "live: requires docker compose stand"]\nfn r_postgres()' in text) == (reach == "helper"), (reach, text)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, "ignore_reason: service\n" + good + "    state: postgres-state\n")
        write(root)
        text = (root / "tests/live/a.rs").read_text()
        pg, orcl = services()["postgres"], services()["oracle"]
        assert f'#[ignore = "live: requires {pg} + postgres-state"]\nfn holds_postgres()' in text, text
        assert f'#[ignore = "live: requires {orcl} + postgres-state"]\nfn holds_oracle()' in text, text
        (root / MATRICES[0]).write_text("ignore_reason: service\n" + good)
        write(root)
        assert f'#[ignore = "live: requires docker compose {orcl}"]\nfn holds_oracle()' in (root / "tests/live/a.rs").read_text()
    wide = Cell("t_postgres", "b" * 80, ("SourceType::Postgres",), REASON, None).render()
    assert wide.endswith(f"    {'b' * 80}(\n        SourceType::Postgres,\n    )\n}}\n"), wide
    long = Cell("n" * 100 + "_postgres", "b", ("1", "2"), REASON, None).render()
    assert f"fn {'n' * 100}_postgres()\n{{\n    b(1, 2)\n}}\n" in long, long
    many = Cell("t_postgres", "b", ("x" * 30, "y" * 31), REASON, None).render()
    assert many.endswith(f"    b(\n        {'x' * 30},\n        {'y' * 31},\n    )\n}}\n"), many
    print("contract_cells self-test: ok")


def main(argv: list[str]) -> int:
    """Check, write, list the hand cells, or self-test."""
    try:
        if argv == ["--self-test"]:
            self_test()
        elif argv == ["--write"]:
            write()
        elif argv == ["--hand"]:
            print("\n".join(hand()))
        elif not argv:
            bad = stale()
            if bad:
                print(f"generated cells differ from the matrix in {bad}: python3 -m dev.pytools.contract_cells --write", file=sys.stderr)
                return 1
            print(json.dumps(counts(), sort_keys=True))
        else:
            print("usage: python3 -m dev.pytools.contract_cells [--write | --hand | --self-test]", file=sys.stderr)
            return 2
    except MatrixError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
