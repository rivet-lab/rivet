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
from dev.pytools import generated_regions, registry  # noqa: E402
from dev.pytools.engine_keys import ENGINE_TABLE, KEY_ARM  # noqa: E402

MATRICES = ("docs/operator-contract-matrix.yaml", "docs/mode-transition-matrix.yaml", "docs/sabotage-matrix.yaml")
BEGIN = generated_regions.CONTRACT
REASON = "live: requires docker compose stand"
GATE_ONLY = "live+gate-only"
MAX_WIDTH = 100
FN_CALL_WIDTH = 60
ENGINE_PARAM = re.compile(r"(&\s*)?(?:'\w+\s+)?(?:\w+::)*(\w+)")
ENUM_DEF = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?enum\s+(\w+)[^{;(]*\{", re.M)
CONST_HEAD = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?const\s+([A-Za-z_]\w*)\s*:", re.M)
TYPE_ITEM = re.compile(r"^[ \t]*(?:pub(?:\([^)]*\))?\s+)?(struct|enum|union|type)\s+(\w+)", re.M)
USE_STMT = re.compile(r"\buse\s+([^;]+);")
USE_AS = re.compile(r"(\w+)\s+as\s+(\w+)")
WORD = re.compile(r"\w+")
UNIT_VARIANT = re.compile(r"\s*(?:#\[[^\]]*\]\s*)*([A-Za-z_]\w*)(?:\s*=[^,]*)?\s*")
SQL_BINDER = re.compile(r"\bfn sql\(\s*\w+:\s*(\w+)\s*\)\s*->\s*(\w+)")
ENGINE_PATH = re.compile(r"(?:SourceType|SqlEngine)::(\w+)")
SECOND_ARM = re.compile(r'SqlEngine::(\w+)\s*=>\s*Some\(\(\s*"([^"]*)"\s*,\s*(?:\w+::)*(\w+)\s*\)\)')
SOURCE_ARM = re.compile(r"SourceType::(\w+)\s*=>\s*LiveSource::Sql\(SqlEngine::(\w+)\)")
KEY_OWNER = re.compile(r"impl\s+(\w+)\s*\{")
SECOND_DATABASES = "tests/common/sql_engine.rs"
RECORDER_ESCAPE = re.compile(r"\bDriven\b|\bManuallyDrop\b|\bmem::forget\b|\bforget\s*\(")
URL_CONST = re.compile(r"^pub const (\w+_URL)\s*:", re.M)
FN_QUALIFIERS = r'(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:async\s+)?(?:unsafe\s+)?(?:extern\s+(?:"[^"]*"\s+)?)?fn\s+'
FN_HEAD = re.compile(rf"^(\s*){FN_QUALIFIERS}(\w+)")
TEST_FN = re.compile(rf"^#\[test\]\n(?:#\[[^\n]*\]\n)*{FN_QUALIFIERS}(\w+)\s*\(", re.M)
TOP_FN = re.compile(rf"^{FN_QUALIFIERS}(\w+)\s*\(", re.M)
CITE = re.compile(r"^(docs/[a-z0-9-]+-matrix\.yaml)#([a-z0-9_]+)$")
STREAM = "mode_cdc"
OWN_CELL = ("test", "na", "gap")


class MatrixError(ValueError):
    """A matrix row the generator cannot turn into cells."""


class Cell(NamedTuple):
    """One generated cell: its test name, body and call arguments, ignore reason and feature gate."""

    name: str
    body: str
    args: tuple[str, ...]
    reason: str
    feature: str | None
    variant: str
    state: bool = False

    def render(self) -> str:
        """The cell as rustfmt writes it."""
        gate = f'#[cfg(feature = "{self.feature}")]\n' if self.feature else ""
        args = self.args + (("state",) if self.state else ())
        inline = ", ".join(args)
        call = f"    {self.body}({inline})"
        if len(call) > MAX_WIDTH or len(inline) > FN_CALL_WIDTH:
            call = f"    {self.body}(\n" + "".join(f"        {a},\n" for a in args) + "    )"
        sig = f"fn {self.name}({'state: &StateCell' if self.state else ''})"
        head = f"{sig} {{" if len(sig) + 2 <= MAX_WIDTH else f"{sig}\n{{" if len(sig) <= MAX_WIDTH else f"{sig}\n {{"
        kind = "gate_only" if self.reason.startswith(GATE_ONLY) else "stack"
        driven = f"    let _driven = Driven::{kind}(SourceType::{self.variant});"
        if self.state:
            return f"{gate}{head}\n{driven}\n{call}\n}}\n{gate}state_cells!(fn {self.name});\n"
        return f'{gate}#[test]\n#[ignore = "{self.reason}"]\n{head}\n{driven}\n{call}\n}}\n'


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


def streams() -> dict[str, str]:
    """The compose service a stream of each engine key reads: its one `cdc` source entry, else its primary source."""
    cdc = {e["subject"]["engine"]: name for name, e in registry.stand_entries().items() if e.get("role") == "cdc" and e.get("source")}
    return services() | cdc


def second_databases(root: Path) -> list[tuple[str, str, str, str]]:
    """`(SourceType variant, SqlEngine variant, compose service, URL accessor)` of each `Some((service, accessor))` arm of `SqlEngine::second_service`, the variant being the `SourceType` whose `LiveSource::of` arm names that `SqlEngine`."""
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
    return [(source_of[sql], sql, service, accessor) for sql, service, accessor in rows]


def engine_variants(root: Path) -> frozenset[str]:
    """The engine variants `LiveSource::of` matches, as `SourceType::X` and `SqlEngine::Y` names."""
    text = (root / SECOND_DATABASES).read_text()
    arms = text.split("pub fn of(kind: SourceType)", 1)[1].split("\n    }\n", 1)[0]
    return frozenset(ENGINE_PATH.findall(arms))


def reason(matrix: dict, row: dict, key: str, served: dict[str, str], second: str | None) -> str:
    """A cell's ignore reason: its own `ignore:`, else gate-only on the second database its body reaches, else the stand, or under `ignore_reason: service` the engine's service (its stream service when the row `needs: [mode_cdc]`) and the row's `state:`."""
    if "ignore" in row[key]:
        return row[key]["ignore"]
    if second:
        return f"{GATE_ONLY}: requires the {second} service"
    style = matrix.get("ignore_reason", "stand")
    if style not in ("stand", "service"):
        raise MatrixError(f"`ignore_reason: {style}` is neither stand nor service")
    if style == "stand":
        if "state" in row:
            raise MatrixError(f"row {row['id']}: a `state:` row needs `ignore_reason: service` to name it")
        return REASON
    if key not in served:
        raise MatrixError(f"row {row['id']}: engine {key} has no primary service in the stand registry")
    service = (streams() if STREAM in row.get("needs", []) else served)[key]
    state = row.get("state")
    return f"live: requires {service} + {state}" if state else f"live: requires docker compose {service}"


def fn_head(body: str) -> re.Pattern[str]:
    """The line that opens `fn <body>(`."""
    return re.compile(rf"^{FN_QUALIFIERS}{body}\s*\(", re.M)


class Tree(NamedTuple):
    """One read of the Rust files under tests/: each file's text, the files that define each top-level `fn`, and the `*_URL` consts of tests/common."""

    texts: dict[Path, str]
    homes: dict[str, list[Path]]
    urls: frozenset[str]


def tree(root: Path) -> Tree:
    """Read every `.rs` file under tests/ once and index the files each `fn <name>(` opens in."""
    texts = {p: p.read_text() for p in sorted((root / "tests").rglob("*.rs"))}
    homes: dict[str, list[Path]] = {}
    for path, text in texts.items():
        for name in dict.fromkeys(TOP_FN.findall(text)):
            homes.setdefault(name, []).append(path)
    common = root / "tests/common"
    urls = frozenset(n for p, t in texts.items() if p.is_relative_to(common) for n in URL_CONST.findall(t))
    return Tree(texts, homes, urls)


def body_files(files: Tree, body: str) -> list[Path]:
    """The files under tests/ that define `fn <body>(`."""
    return files.homes.get(body, [])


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
    """Every `fn` of `text` at any indent, with its text up to the next `fn` head at its own indent or less (a repeated name joined), and the fns of `text` each mentions, as the skip-policy guard reads them."""
    lines = text.splitlines()
    heads = [(at, len(m[1]), m[2]) for at, line in enumerate(lines) if (m := FN_HEAD.match(line))]
    bodies: dict[str, str] = {}
    for k, (at, indent, name) in enumerate(heads):
        end = next((h[0] for h in heads[k + 1 :] if h[1] <= indent), len(lines))
        bodies[name] = bodies.get(name, "") + "".join(f"{line}\n" for line in lines[at:end])
    return bodies, {n: [c for c in bodies if c in set(WORD.findall(b))] for n, b in bodies.items()}


def reached(text: str, start: str) -> list[str]:
    """The text of fn `start` and of every fn of `text` it mentions, transitively: the reach the skip-policy guard grades."""
    bodies, callees = fn_graph(text)
    seen, todo, out = set(), [start], []
    while todo:
        name = todo.pop()
        if name in bodies and name not in seen:
            seen.add(name)
            out.append(bodies[name])
            todo += callees[name]
    return out


def recorder_escapes(consts: frozenset[str], text: str, body: str) -> list[str]:
    """What the fns `body` reaches name that would open, hold or bypass the cell's recorder: its own `Driven`, a forget of a guard, a `*_URL` const of tests/common in `consts`."""
    reach = "\n".join(reached(text, body))
    return sorted({m.group(0) for m in RECORDER_ESCAPE.finditer(reach)} | {w for w in WORD.findall(reach) if w in consts})


def second_service(seconds: list[tuple[str, str, str, str]], variants: frozenset[str], text: str, body: str, variant: str) -> str | None:
    """The compose service of the second database a cell of `variant` reaches through `body`, by the skip-policy guard's rule over the cell and everything it reaches, or None."""
    texts = [f"SourceType::{variant}"] + reached(text, body)
    mentioned = {w for t in texts for w in WORD.findall(t)}
    paths = [p for t in texts for p in ENGINE_PATH.findall(t)]
    every = any(p not in variants for p in paths)
    found = sorted(
        {
            service
            for source, sql, service, accessor in seconds
            if ((every or any(f"SqlEngine::{sql}" in t or f"SourceType::{source}" in t for t in texts)) and "second_database" in mentioned) or accessor in mentioned
        }
    )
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
    keys: frozenset[str] = frozenset()


def const_defs(text: str) -> list[tuple[str, str]]:
    """`(name, type)` of every top-level `const` of `text` that holds a value, the type read through any `[T; N]`, `<..>` or `(..)` it opens."""
    out = []
    for m in CONST_HEAD.finditer(text):
        depth, ty = 0, ""
        for ch in text[m.end() :]:
            depth += (ch in "([<") - (ch in ")]>")
            if depth <= 0 and ch in "=;":
                if ch == "=":
                    out.append((m[1], ty))
                break
            ty += ch
    return out


@functools.lru_cache(maxsize=None)
def own_values(text: str, words: frozenset[str], keys: frozenset[str]) -> Own:
    """The top-level consts and the unit variants of each top-level enum that `text` defines itself; a const or an enum of an engine type in `words` is set apart; `keys` are the engine key names no `{ str: }` arg may spell."""
    consts, engine_consts = set(), set()
    for name, ty in const_defs(text):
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
    return Own(consts, units, engine_consts, keys)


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


def item_body(text: str, at: int) -> str:
    """The text of the type item whose name ends at `at`: up to its `;`, or to the `}` closing its first brace, without line comments."""
    depth, braced = 0, False
    for end in range(at, len(text)):
        depth += (text[end] in "({[") - (text[end] in ")}]")
        braced = braced or text[end] == "{"
        if (text[end] == ";" and depth == 0) or (braced and depth == 0 and text[end] == "}"):
            break
    return re.sub(r"//[^\n]*", "", text[at : end + 1])


def variant_heads(body: str) -> list[str]:
    """The name each variant of an enum `body` starts with."""
    start = body.find("{")
    heads, depth, here = [], 0, ""
    for ch in body[start + 1 :]:
        depth += (ch in "([{") - (ch in ")]}")
        if ch == "," and depth == 0:
            heads.append(here)
            here = ""
        else:
            here += ch
    return [m[1] for v in heads + [here] if (m := re.match(r"\s*(?:#\[[^\]]*\]\s*)*([A-Za-z_]\w*)", v))]


def type_items(text: str) -> list[tuple[str, set[str], list[str]]]:
    """Every struct, enum, union and type alias of `text`, at any depth, and each `use .. as ..`, as `(name, words it mentions, variant names)`."""
    items = []
    for m in TYPE_ITEM.finditer(text):
        body = item_body(text, m.end())
        items.append((m[2], set(WORD.findall(body)), variant_heads(body) if m[1] == "enum" else []))
    for use in USE_STMT.findall(text):
        items += [(alias, {target}, []) for target, alias in USE_AS.findall(use) if alias != "_"]
    return items


@functools.lru_cache(maxsize=None)
def engine_names(root: Path) -> frozenset[str]:
    """The names of the engines: each `SourceType` variant and each `SqlEngine` variant its `LiveSource::of` arm names."""
    sql = [v for _, v in SOURCE_ARM.findall((root / SECOND_DATABASES).read_text())]
    return frozenset([v for v, _ in engines(root)] + sql)


@functools.lru_cache(maxsize=None)
def engine_words(root: Path, text: str) -> frozenset[str]:
    """Every name that is an engine type, or holds or aliases one, in the body file `text` or any file under tests/, a name the body file defines read from the body file alone: a type alias or `use .. as` of one, a struct, tuple or enum whose fields or variants mention one, an enum whose variants are named after engines."""
    words = set(binders_for(root, text))
    names = engine_names(root)
    local = type_items(text)
    defined = {name for name, _, _ in local}
    items = local + [i for p in sorted((root / "tests").rglob("*.rs")) for i in type_items(p.read_text()) if i[0] not in defined]
    grown = True
    while grown:
        grown = False
        for name, mentioned, variants in items:
            if name not in words and (words & mentioned or names & set(variants)):
                words.add(name)
                grown = True
    return frozenset(words)


def rust_arg(rel: str, value: object, own: Own) -> str:
    """One fixed arg of a body call as Rust: a bool, an int, `None`, a const or an `Enum::Unit` variant the body's own file defines, `{ str: text }` or `{ some: arg }`; anything else, an imported path included, is refused."""
    consts, units, engine_consts, keys = own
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
    if isinstance(value, dict) and set(value) == {"str"} and isinstance(value["str"], str):
        text = value["str"]
        if text in keys:
            raise MatrixError(f"{rel}: the arg `{{ str: {text} }}` spells an engine key name; a body that reads an engine from text would run on an engine the cell does not name")
        if not text.isprintable() or any(ch in '"\\' for ch in text):
            raise MatrixError(f"{rel}: the `str` arg {text!r} holds a quote, a backslash or a character that is not printable (any control, format, line or paragraph separator)")
        return f'"{text}"'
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
    own = own_values(text, words, frozenset(k for _, k in engines(root)))
    args = [rust_arg(where, a, own) for a in cell.get("args", row.get("args", []))]
    if len(types) != len(engine) + len(args):
        raise MatrixError(f"{where}: `{body}` takes {len(types)} parameters, the cell passes {len(engine) + len(args)}")
    return body, tuple(engine + args)


def row_cells(root: Path, files: Tree, rel: str, matrix: dict, row: dict, keyed: list[tuple[str, str]], gated: set[str], served: dict[str, str]) -> list[Cell]:
    """The cells of one row: every engine whose cell is a `test:` named `<name>_<engine>` or `<engine>_<name>`; a row of two or more engines without a body is refused."""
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
    homes = body_files(files, body)
    if len(homes) != 1:
        raise MatrixError(f"{rel} row {row['id']}: `fn {body}(` is defined in {len(homes)} files under tests/")
    text = files.texts[homes[0]]
    seconds, variants = second_databases(root), engine_variants(root)
    binders = binders_for(root, text)
    cells = []
    for variant, key in keyed:
        if key not in row and not row.get("needs") and "cites" not in row:
            raise MatrixError(f"{rel} row {row['id']}: no cell for engine {key}; give it a test, na or gap")
        if key not in tests:
            continue
        name = tests[key]["test"]
        if not (name.endswith(f"_{key}") or name.startswith(f"{key}_")):
            raise MatrixError(f"{rel} row {row['id']}: the {key} cell is `{name}`, a generated cell is named `<name>_{key}` or `{key}_<name>`")
        called, args = call_args(root, rel, row, tests[key], variant, text, len(tests), binders)
        escapes = recorder_escapes(files.urls, text, called)
        if escapes:
            raise MatrixError(f"{rel} row {row['id']}: `{called}` reaches {escapes}; a generated cell's body opens no `Driven`, forgets no guard and names no `*_URL` const (a connection helper of tests/common records the engine)")
        second = second_service(seconds, variants, text, called, variant)
        cells.append(Cell(name, called, args, reason(matrix, row, key, served, second), key if key in gated else None, variant))
    return cells


class Cited(NamedTuple):
    """A cell a row cites: the matrix and row that hold it, and the cell as that row states it."""

    rel: str
    row: str
    cell: dict


@functools.lru_cache(maxsize=None)
def parsed(text: str) -> dict:
    """The YAML document `text`, parsed once per process; an empty document is an empty map."""
    return yaml.safe_load(text) or {}


def load(path: Path) -> dict:
    """The matrix at `path`, parsed once per text."""
    return parsed(path.read_text())


@functools.lru_cache(maxsize=None)
def rows_by_id(text: str) -> dict[str, dict]:
    """The rows of the matrix `text`, by id."""
    return {row["id"]: row for row in parsed(text).get("scenarios") or []}


def matrix_rows(root: Path, rel: str) -> dict[str, dict]:
    """The rows of the matrix at `rel`, by id; an empty map when no such matrix exists."""
    path = root / rel
    return rows_by_id(path.read_text()) if path.is_file() else {}


def cite_target(root: Path, where: str, target: object) -> tuple[str, dict]:
    """The matrix and row a `cites:` value names, as `docs/<name>-matrix.yaml#<row id>`; any other spelling and a dangling target are refused."""
    m = CITE.fullmatch(target) if isinstance(target, str) else None
    if m is None:
        raise MatrixError(f"{where}: `cites: {target}` is not `docs/<name>-matrix.yaml#<row id>`")
    cited = matrix_rows(root, m[1]).get(m[2])
    if cited is None:
        raise MatrixError(f"{where}: `cites: {target}` dangles; no row `{m[2]}` in {m[1]}")
    return m[1], cited


def cited_cells(root: Path, rel: str, row: dict, columns: list[str]) -> dict[str, Cited]:
    """The cells `row` cites, by column: an entry `{ cites: <matrix>#<row> }`, or a column with no entry under a row-level `cites:`, resolved to the cited row's own cell; a cited row that holds no own cell for the column, and a row that names a cell it cites, are refused."""
    where = f"{rel} row {row['id']}"
    out, cited_rows = {}, []
    if "cites" in row:
        cited_rows.append((row["cites"], *cite_target(root, where, row["cites"])))
    for col in columns:
        entry = row.get(col)
        if isinstance(entry, dict) and "cites" in entry:
            if set(entry) != {"cites"}:
                raise MatrixError(f"{where}: the {col} cell holds `cites:` beside {sorted(set(entry) - {'cites'})}; a cited cell is the citation alone")
            target = entry["cites"]
        elif entry is None and "cites" in row:
            target = row["cites"]
        else:
            continue
        cited_rel, cited = cite_target(root, where, target)
        cited_rows.append((target, cited_rel, cited))
        cell = cited.get(col)
        if not isinstance(cell, dict) or not any(k in cell for k in OWN_CELL):
            raise MatrixError(f"{where}: cites {target}, which holds no {col} cell of its own; the citing row grades {col} through it")
        out[col] = Cited(cited_rel, cited["id"], cell)
    own = {c["test"] for c in row.values() if isinstance(c, dict) and "test" in c}
    for target, _, cited in cited_rows:
        both = sorted(own & {c["test"] for c in cited.values() if isinstance(c, dict) and "test" in c})
        if both:
            raise MatrixError(f"{where}: names {both} and cites {target}, which generates them; a row cites a cell or generates it, never both")
    return out


def citations(root: Path = ROOT) -> dict[str, dict[str, dict[str, dict]]]:
    """Every cited cell of every coverage ledger: `{matrix: {row id: {column: {test|na|gap, cites}}}}`, the one reader of `cites:`."""
    out: dict[str, dict[str, dict[str, dict]]] = {}
    for path in sorted((root / "docs").glob("*-matrix.yaml")):
        rel = path.relative_to(root).as_posix()
        doc = load(path)
        for row in doc.get("scenarios") or []:
            cited = cited_cells(root, rel, row, doc.get("engines") or [k for _, k in engines(root)])
            if cited:
                out.setdefault(rel, {})[row["id"]] = {c: {**x.cell, "cites": f"{x.rel}#{x.row}"} for c, x in cited.items()}
    return out


def generated(root: Path = ROOT) -> dict[Path, str]:
    """Each body file and the region the matrices generate into it."""
    keyed, gated, served, files = engines(root), features(root), services(), tree(root)
    out: dict[Path, list[str]] = {}
    made: dict[str, str] = {}
    for rel in MATRICES:
        matrix = load(root / rel)
        if "hand_rows" in matrix:
            raise MatrixError(f"{rel}: `hand_rows` is gone; a row of two or more engines names its `body:`")
        for row in matrix["scenarios"]:
            cited_cells(root, rel, row, matrix.get("engines") or [k for _, k in keyed])
            cells = row_cells(root, files, rel, matrix, row, keyed, gated, served)
            for c in cells:
                if c.name in made:
                    raise MatrixError(f"{rel} row {row['id']}: the cell `{c.name}` is also generated by {made[c.name]}")
                made[c.name] = f"{rel} row {row['id']}"
            if cells:
                out.setdefault(body_files(files, row["body"])[0], []).extend(c.render() for c in cells)
    return {path: "\n".join(cells) for path, cells in out.items()}


def owners(root: Path, want: dict[Path, str]) -> dict[str, set[Path]]:
    """Each generator marker and the files its generator writes a region into."""
    return {BEGIN: set(want), generated_regions.CYCLE: {root / generated_regions.CYCLE_FILE}, generated_regions.RULE: {root / generated_regions.RULE_FILE}, generated_regions.SCENARIO: {root / generated_regions.SCENARIO_FILE}}


def stale(root: Path = ROOT) -> list[str]:
    """Every file whose regions differ from the generator's output, and every region of the tree no generator owns."""
    want = generated(root)
    have = {p for p in generated_regions.rust_files(root) if generated_regions.OPEN in p.read_text()}
    bodies = lambda p: [r.body for r in generated_regions.of(p.read_text(), BEGIN)]
    differs = [str(p.relative_to(root)) for p in sorted(want.keys() | have) if bodies(p) != ([want[p]] if p in want else [])]
    return differs + [m for m in generated_regions.foreign(root, owners(root, want)) if m.split(":")[0] not in differs]


def write(root: Path = ROOT) -> None:
    """Rewrite every region to the generator's output; a region no generator owns is refused, not rewritten."""
    want = generated(root)
    unowned = [m for m in generated_regions.foreign(root, owners(root, want)) if BEGIN not in m]
    if unowned:
        raise MatrixError("a generated region no generator owns: " + "; ".join(unowned))
    for path in want.keys() | {p for p in generated_regions.rust_files(root) if BEGIN in p.read_text()}:
        text = path.read_text()
        try:
            new = generated_regions.with_regions(text, BEGIN, want.get(path))
        except ValueError as e:
            raise MatrixError(f"{path.relative_to(root)}: {e}") from e
        if new != text:
            path.write_text(new)


def hand(root: Path = ROOT) -> list[str]:
    """The `#[test]` fns outside a generated region that a row grading two or more engines names."""
    names = set()
    for rel in MATRICES:
        matrix = load(root / rel)
        for row in matrix["scenarios"]:
            tests = {c["test"] for c in row.values() if isinstance(c, dict) and "test" in c}
            if len(tests) >= 2:
                names |= tests
    found = []
    for path in sorted((root / "tests").rglob("*.rs")):
        text = path.read_text()
        outside = generated_regions.strip(text)
        found += [f"{path.relative_to(root)}::{n}" for n in TEST_FN.findall(outside) if n in names]
    return found


def counts(root: Path = ROOT) -> dict[str, int]:
    """The generated cells, the rows that generate them and the hand cells."""
    want = generated(root)
    cells = sum(len(TEST_FN.findall(text)) for text in want.values())
    rows = 0
    for rel in MATRICES:
        matrix = load(root / rel)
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

/// A helper that reaches a second database, declared pub(crate).
pub(crate) fn crate_helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

/// A helper that reaches a second database, declared pub(super) and async.
pub(super) async fn super_helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

/// A helper that reaches a second database, declared pub(in path) const unsafe.
pub(in crate::live) const unsafe fn path_helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

/// A helper that reaches a second database, declared extern.
pub extern "C" fn extern_helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

/// A body that reaches a second database through a pub(crate) helper.
fn through_crate(engine: SqlEngine) {
    crate_helper(engine);
}

/// A body that reaches a second database through a pub(super) async helper.
fn through_super(engine: SqlEngine) {
    super_helper(engine);
}

/// A body that reaches a second database through a pub(in path) helper.
fn through_path(engine: SqlEngine) {
    path_helper(engine);
}

/// A body that reaches a second database through an extern helper.
fn through_extern(engine: SqlEngine) {
    extern_helper(engine);
}

/// A body declared pub(crate) async that reaches a second database.
pub(crate) async fn declared_crate(engine: SqlEngine) {
    let _other = engine.second_database("x");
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

use crate::common::SqlEngine as Backend;

mod nested {
    pub type Inner = SourceType;
}

type Lk<'a> = &'a SourceType;

enum Shadow {
    Postgres,
    Oracle,
}

struct Pair(SourceType, u8);

struct Rig {
    engine: SqlEngine,
}

enum Boxed {
    Plain,
    Wrapped(Rig),
}

type Tup = (u8, Rig);

/// A body that takes an engine renamed by a `use .. as`.
fn via_use(kind: SourceType, other: Backend) {
    let _ = (kind, other);
}

/// A body that takes an engine alias declared in a nested mod.
fn via_mod(kind: SourceType, other: nested::Inner) {
    let _ = (kind, other);
}

/// A body that takes a generic alias of an engine.
fn via_generic(kind: SourceType, other: Lk<'static>) {
    let _ = (kind, other);
}

/// A body that takes a shadow enum named after engines.
fn via_shadow(kind: SourceType, other: Shadow) {
    let _ = (kind, other);
}

/// A body that takes a tuple struct holding an engine.
fn via_pair(kind: SourceType, other: Pair) {
    let _ = (kind, other);
}

/// A body that takes an enum with a variant holding a struct that holds an engine.
fn via_boxed(kind: SourceType, other: Boxed) {
    let _ = (kind, other);
}

/// A body that takes a tuple alias holding a struct that holds an engine.
fn via_tuple(kind: SourceType, other: Tup) {
    let _ = (kind, other);
}

/// A body that takes a shadow enum first.
fn shadow_first(source: Shadow) {
    let _ = source;
}

/// A body that reads an engine from a text arg.
fn from_text(kind: SourceType, name: &str) {
    let _ = (kind, SourceType::from_key_name(name));
}

const SHADOWED: Shadow = Shadow::Postgres;
const PAIRED: Pair = Pair(SourceType::Postgres, 1);
const TUP: Tup = (1, Rig { engine: SqlEngine::Pg });

const DOUBLE: u8 = 2;
const HELD: SqlEngine = SqlEngine::Pg;
const WRAPPED: Option<SourceType> = None;
const ARRAYED: [SourceType; 1] = [SourceType::Postgres];

mod inner {
    pub const NESTED: u8 = 1;

    pub enum Hidden {
        Unit,
    }
}

/// A fixture body of the first escape.
fn opens(kind: SourceType) {
    let _driven = Driven::stack(kind);
}

/// A fixture body of the second escape.
fn forgets(kind: SourceType) {
    std::mem::forget(guard(kind));
}

/// A fixture body of the third escape.
fn forgets_below(kind: SourceType) {
    wrap_a_guard(kind);
}

/// A fixture helper.
fn wrap_a_guard(kind: SourceType) {
    let _ = std::mem::ManuallyDrop::new(kind);
}

/// A fixture body of the last escape.
fn dials(kind: SourceType) {
    connect(POSTGRES_URL, kind);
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
    (root / "tests/common/env.rs").write_text('pub const POSTGRES_URL: &str = "postgresql://x";\n')
    (root / SECOND_DATABASES).write_text(SECOND_RS)
    (root / "tests/live/a.rs").write_text(FIXTURE_RS)
    (root / "docs").mkdir()
    (root / MATRICES[0]).write_text(yaml_text)
    for rel in MATRICES[1:]:
        (root / rel).write_text("scenarios: []\n")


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
        assert 'fn holds_postgres() {\n    let _driven = Driven::stack(SourceType::Postgres);\n    holds(SourceType::Postgres)\n}' in text, text
        assert '#[cfg(feature = "oracle")]\n#[test]\n#[ignore = "live: requires docker compose stand"]\nfn holds_oracle()' in text, text
        assert stale(root) == [] and hand(root) == [], (stale(root), hand(root))
        assert counts(root) == {"generated_cells": 2, "body_rows": 1, "hand_cells": 0}, counts(root)
        a, b = root / "tests/live/a.rs", root / "tests/live/b.rs"
        clean = a.read_text()
        a.write_text(clean + "// @generated begin: x\nfn hand_postgres() {}\n// @generated end\n")
        assert any("no generator's marker" in m for m in stale(root)), "a region of a marker no generator owns is stray"
        try:
            write(root)
            raise AssertionError("write rewrote a region no generator owns")
        except MatrixError:
            pass
        a.write_text(clean + f"{BEGIN}\nfn extra_postgres() {{}}\n// @generated end\n")
        assert stale(root) == ["tests/live/a.rs"], "a second region of the generator's marker is stale"
        write(root)
        assert a.read_text() == clean, "write collapses the extra region"
        b.write_text(f"{BEGIN}\nfn hand_postgres() {{}}\n// @generated end\n")
        assert any(m.startswith("tests/live/b.rs") for m in stale(root)), "a region in a file the generator does not write is stale"
        write(root)
        assert generated_regions.of(b.read_text(), BEGIN) == [], "write drops a region from a file the generator does not write"
        b.unlink()
        a.write_text(clean.replace("// @generated end\n", ""))
        assert any("never closed" in m for m in stale(root)), "an unclosed region is stale"
        a.write_text(clean)
        (root / "tests/live/c.rs").write_text(f"{generated_regions.CYCLE}\nfn hand_postgres() {{}}\n// @generated end\n")
        assert any(m.startswith("tests/live/c.rs") for m in stale(root)), "a cycle region outside the cycle cell file is stale"
        (root / "tests/live/c.rs").unlink()
        (root / MATRICES[0]).write_text(good.replace("    oracle: { test: holds_oracle }\n", "    oracle: { na: none }\n"))
        assert stale(root) == ["tests/live/a.rs"], "a cell the row no longer grades leaves the region stale"
        (root / MATRICES[0]).write_text("scenarios: []\n")
        assert stale(root) == ["tests/live/a.rs"], "a deleted row leaves the region stale"
        write(root)
        assert (root / "tests/live/a.rs").read_text() == FIXTURE_RS
        (root / MATRICES[0]).write_text(good.replace("holds_oracle", "oracle_holds"))
        write(root)
        assert "fn oracle_holds()" in (root / "tests/live/a.rs").read_text(), "a cell named engine-first is generated"
    args_row = (
        "scenarios:\n  - id: a\n    body: takes\n    args: [Remedy::Reset]\n    postgres: { test: a_postgres }\n"
        "    oracle: { test: a_oracle, body: bare, args: [true, { some: { str: x y } }] }\n"
    )
    one = "scenarios:\n  - id: s\n    body: {body}\n    args: {args}\n    postgres: {{ test: s_postgres }}\n    oracle: {{ na: none }}\n"
    hand_row = "  - id: h\n    postgres: { test: h_postgres }\n    oracle: { test: h_oracle }\n"
    ARG, OWN, FIRST = "an arg of type", "is not a literal, a const or an `Enum::Variant`", "bound only as the whole first parameter"
    STR, KEYED = "is not printable", "spells an engine key name"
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
        "an arg that is a const of an array of an engine type": (args_row.replace("Remedy::Reset", "ARRAYED"), CONST),
        "an arg that is a const of a nested mod": (args_row.replace("Remedy::Reset", "NESTED"), OWN),
        "an arg that is a variant of a nested mod's enum": (args_row.replace("Remedy::Reset", "Hidden::Unit"), OWN),
        "an arg that is a variant of an enum local to a fn": (args_row.replace("Remedy::Reset", "Local::Unit"), OWN),
        "an arg that is a const local to a fn": (args_row.replace("Remedy::Reset", "LOCALC"), OWN),
        "an arg that is text holding a carriage return": (args_row.replace("{ str: x y }", '{ str: "x\\ry" }'), STR),
        "an arg that is text holding a right-to-left override": (args_row.replace("{ str: x y }", '{ str: "x\\u202ey" }'), STR),
        "an arg that is text holding a line separator": (args_row.replace("{ str: x y }", '{ str: "x\\u2028y" }'), STR),
        "an arg that is text holding a next line": (args_row.replace("{ str: x y }", '{ str: "x\\x85y" }'), STR),
        "an arg that is text holding a paragraph separator": (args_row.replace("{ str: x y }", '{ str: "x\\u2029y" }'), STR),
        "an arg that is text holding a zero width joiner": (args_row.replace("{ str: x y }", '{ str: "x\\u200dy" }'), STR),
        "an arg that is text holding a quote": (args_row.replace("{ str: x y }", '{ str: "x\\"y" }'), STR),
        "an arg that is text spelling an engine key name": (args_row.replace("{ str: x y }", "{ str: oracle }"), KEYED),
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
        "a body that takes the LiveSource holding an engine first": (one.format(body="sourced", args="[]"), WRAP),
        "a body that takes a struct holding an engine": (one.format(body="held", args="[x]"), WRAP),
        "a body that takes an engine renamed by use as": (one.format(body="via_use", args="[x]"), WRAP),
        "a body that takes an alias declared in a nested mod": (one.format(body="via_mod", args="[x]"), WRAP),
        "a body that takes a generic alias of an engine": (one.format(body="via_generic", args="[x]"), WRAP),
        "a body that takes a shadow enum named after engines": (one.format(body="via_shadow", args="[x]"), WRAP),
        "a body that takes a tuple struct holding an engine": (one.format(body="via_pair", args="[x]"), WRAP),
        "a body that takes an enum holding a struct that holds an engine": (one.format(body="via_boxed", args="[x]"), WRAP),
        "a body that takes a tuple alias holding a struct that holds an engine": (one.format(body="via_tuple", args="[x]"), WRAP),
        "a body that takes a shadow enum first": (one.format(body="shadow_first", args="[]"), WRAP),
        "an arg that is a const of a shadow enum": (args_row.replace("Remedy::Reset", "SHADOWED"), CONST),
        "an arg that is a const of a tuple struct holding an engine": (args_row.replace("Remedy::Reset", "PAIRED"), CONST),
        "an arg that is a const of a tuple alias holding an engine": (args_row.replace("Remedy::Reset", "TUP"), CONST),
        "an arg that is a variant of a shadow enum": (args_row.replace("Remedy::Reset", "Shadow::Postgres"), OWN),
        "a cell name generated by two rows": (good + "  - id: again\n    body: holds\n    postgres: { test: holds_postgres }\n    oracle: { na: none }\n", "is also generated by"),
        "a body no file defines": (good.replace("body: holds", "body: elsewhere").replace("holds_", "elsewhere_"), "is defined in 0 files"),
        "a hand `ignore:` in a matrix that derives every reason": (good.replace("holds_oracle }", 'holds_oracle, ignore: "live: x" }'), "this matrix derives every reason"),
    }
    refused |= {
        "an unlisted hand row": ("scenarios:\n" + hand_row, "name its `body:`"),
        "a matrix that lists hand rows": ("hand_rows: [h]\nscenarios:\n" + hand_row, "`hand_rows` is gone"),
        "an unknown ignore_reason": ("ignore_reason: compose\n" + good, "neither stand nor service"),
        "a body that opens a Driven": (one.format(body="opens", args="[]"), "reaches ['Driven']"),
        "a body that forgets a guard": (one.format(body="forgets", args="[]"), "mem::forget"),
        "a body whose helper wraps a guard in ManuallyDrop": (one.format(body="forgets_below", args="[]"), "ManuallyDrop"),
        "a body that names a url const": (one.format(body="dials", args="[]"), "reaches ['POSTGRES_URL']"),
        "a state row without ignore_reason service": (good + "    state: postgres-state\n", "needs `ignore_reason: service`"),
    }
    cite = f"  - id: c\n    cites: {MATRICES[0]}#r\n"
    refused |= {
        "a cite of a row no matrix holds": (good + cite.replace("#r", "#gone"), "dangles; no row `gone`"),
        "a cite of a matrix that is not there": (good + cite.replace(MATRICES[0], "docs/gone-matrix.yaml"), "dangles"),
        "a cite spelled without its row": (good + cite.replace("#r", ""), "is not `docs/<name>-matrix.yaml#<row id>`"),
        "a cite of a row that grades no cell of a column": (good.replace("    oracle: { test: holds_oracle }\n", "    needs: [mode_x]\n") + cite, "holds no oracle cell of its own"),
        "a cite of a cell that is itself cited": (good + cite + f"  - id: d\n    cites: {MATRICES[0]}#c\n", "holds no postgres cell of its own"),
        "a row that names a cell it cites": (good + cite + "    postgres: { test: holds_postgres }\n", "names ['holds_postgres'] and cites"),
        "a cited cell that also names a test": (good + "  - id: e\n    postgres: { cites: docs/operator-contract-matrix.yaml#r, test: x_postgres }\n    oracle: { na: none }\n", "a cited cell is the citation alone"),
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
        assert "fn a_postgres() {\n    let _driven = Driven::stack(SourceType::Postgres);\n    takes(sql(SourceType::Postgres), Remedy::Reset)\n}" in text, text
        assert 'fn a_oracle() {\n    let _driven = Driven::stack(SourceType::Oracle);\n    bare(SourceType::Oracle, true, Some("x y"))\n}' in text, text
    bound = (
        "scenarios:\n  - id: q\n    body: qualified\n    args: [DOUBLE]\n    postgres: { test: q_postgres }\n    oracle: { na: none }\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, bound)
        write(root)
        assert "fn q_postgres() {\n    let _driven = Driven::stack(SourceType::Postgres);\n    qualified(sql(SourceType::Postgres), DOUBLE)\n}" in (root / "tests/live/a.rs").read_text()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, bound.replace("[DOUBLE]", "[]").replace("qualified", "borrowed").replace("q_", "b_"))
        write(root)
        assert "fn b_postgres() {\n    let _driven = Driven::stack(SourceType::Postgres);\n    borrowed(&sql(SourceType::Postgres))\n}" in (root / "tests/live/a.rs").read_text()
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
    for body in ("through_crate", "through_super", "through_path", "through_extern", "declared_crate"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture(root, f"scenarios:\n  - id: r\n    body: {body}\n    postgres: {{ test: r_postgres }}\n    oracle: {{ test: r_oracle }}\n")
            write(root)
            text = (root / "tests/live/a.rs").read_text()
            assert '#[ignore = "live+gate-only: requires the oracle-latin1 service"]\nfn r_oracle()' in text, (body, text)
            assert f"fn r_oracle() {{\n    let _driven = Driven::gate_only(SourceType::Oracle);\n    {body}(sql(SourceType::Oracle))\n}}" in text, (body, text)
    assert TEST_FN.findall("#[test]\n#[ignore]\npub(crate) async fn a() {}\n#[test]\npub(super) const fn b() {}\n#[test]\nunsafe extern \"C\" fn c() {}\n") == ["a", "b", "c"]
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, args_row)
        (root / "tests/live/b.rs").write_text("pub enum Remedy {\n    Postgres,\n    Oracle,\n}\npub struct Stage {\n    engine: SourceType,\n}\n")
        write(root)
        assert "takes(sql(SourceType::Postgres), Remedy::Reset)" in (root / "tests/live/a.rs").read_text(), "a name the body file defines is read from the body file, not from a sibling that reuses it"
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
    wide = Cell("t_postgres", "b" * 80, ("SourceType::Postgres",), REASON, None, "Postgres").render()
    assert wide.endswith(f"    {'b' * 80}(\n        SourceType::Postgres,\n    )\n}}\n"), wide
    long = Cell("n" * 100 + "_postgres", "b", ("1", "2"), REASON, None, "Postgres").render()
    assert f"fn {'n' * 100}_postgres()\n {{\n    let _driven = Driven::stack(SourceType::Postgres);\n    b(1, 2)\n}}\n" in long, long
    edge = Cell("n" * 86 + "_postgres", "b", ("1",), REASON, None, "Postgres").render()
    assert f"fn {'n' * 86}_postgres()\n{{\n" in edge, edge
    many = Cell("t_postgres", "b", ("x" * 30, "y" * 31), REASON, None, "Postgres").render()
    assert many.endswith(f"    b(\n        {'x' * 30},\n        {'y' * 31},\n    )\n}}\n"), many
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, good + f"  - id: c\n    cites: {MATRICES[0]}#r\n    oracle: {{ na: none }}\n")
        write(root)
        assert citations(root) == {MATRICES[0]: {"c": {"postgres": {"test": "holds_postgres", "cites": f"{MATRICES[0]}#r"}}}}, citations(root)
        assert stale(root) == [] and counts(root)["generated_cells"] == 2, counts(root)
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
        elif argv == ["--cites"]:
            print(json.dumps(citations(), sort_keys=True))
        elif not argv:
            bad = stale()
            if bad:
                print(f"generated cells differ from the matrix in {bad}: python3 -m dev.pytools.contract_cells --write", file=sys.stderr)
                return 1
            print(json.dumps(counts(), sort_keys=True))
        else:
            print("usage: python3 -m dev.pytools.contract_cells [--write | --hand | --cites | --self-test]", file=sys.stderr)
            return 2
    except MatrixError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
