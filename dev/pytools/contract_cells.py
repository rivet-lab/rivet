"""The engine cells of a scenario matrix, generated from its rows (ADR-0042 D8, ADR-0043 H9): one `#[test]` per engine a row grades.

A row that grades two or more engines names its body, `body: <fn>`, a plain `fn <fn>(..)` under tests/ whose first parameter
is the engine (`SourceType`, or `SqlEngine`, reached through `sql(kind)`, either by value or borrowed) and no other parameter
names an engine type, and fixed `args: [..]` that follow the engine. An arg is a bool, an int, a path (`Remedy::Reset`,
`KEYSET_RUN`, `None`) that names no engine type, `{ str: text }` or `{ some: arg }`; any other value, an engine type the generator
cannot bind, or an arity the body does not have, is refused. Each engine of `SourceType` (the product's `key_name` table)
whose cell is `test: <name>_<engine>` gets one generated cell of that name in the body's file, between the region markers,
that calls the body; a cell may name its own `body:` and `args:`. A row that grades two or more engines refuses a body with no
engine parameter, and a cell name generated twice. A cell of an engine behind a cargo feature of the same name
carries that feature's `cfg`. `na`, `gap` and an absent cell (a capability the row `needs:` refuses) get none. A row without a body that grades two or more engines is refused unless its matrix lists it under `hand_rows:`, the
debt the `harness-hand-cells` ceiling counts; a listed row that names a body, or a listed id no row holds, is refused too.
A cell's ignore reason is the stand, or under the matrix's `ignore_reason: service` the engine's primary stand service and the
row's `state:`; a body that reaches `second_database(` of an engine `SECOND_DATABASE_SERVICES` lists is `live+gate-only` and
names that service.

    python3 -m dev.pytools.contract_cells            # every region equals the generator's output; the counts as JSON
    python3 -m dev.pytools.contract_cells --write    # rewrite the regions
    python3 -m dev.pytools.contract_cells --hand     # the hand `#[test]` fns an engine-axis row names, one per line
    python3 -m dev.pytools.contract_cells --self-test
"""

from __future__ import annotations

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
PATH = re.compile(r"^[A-Za-z_]\w*(::[A-Za-z_]\w*)*$")
ENGINE_ARG = {"SourceType": "SourceType::{variant}", "SqlEngine": "sql(SourceType::{variant})"}
ENGINE_PARAM = re.compile(r"(&\s*)?(?:'\w+\s+)?(?:\w+::)*(\w+)")
ENGINE_ALIAS = re.compile(r"\b(SourceType|SqlEngine)\s+as\s+(\w+)|^\s*(?:pub(?:\([^)]*\))? )?type\s+(\w+)\s*=\s*(?:\w+::)*(SourceType|SqlEngine)\s*;", re.M)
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


def second_databases(root: Path) -> dict[str, str]:
    """`SqlEngine` variant -> the compose service of its second database, read from `SECOND_DATABASE_SERVICES`."""
    text = (root / SECOND_DATABASES).read_text()
    table = text.split("pub const SECOND_DATABASE_SERVICES", 1)[1].split("&[", 1)[1].split("];", 1)[0]
    quoted = table.split('"')[1::2]
    if not quoted or len(quoted) % 3:
        raise MatrixError(f"{SECOND_DATABASES}: SECOND_DATABASE_SERVICES rows are (variant, service, accessor) triples: {quoted}")
    return {quoted[i]: quoted[i + 1] for i in range(0, len(quoted), 3)}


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


def fn_text(text: str, body: str) -> str:
    """The source of `fn <body>(..)` in `text`, up to the first closing brace at column 0."""
    start = fn_head(body).search(text).start()
    end = text.find("\n}\n", start)
    return text[start : end if end >= 0 else len(text)]


def engine_types(text: str) -> dict[str, str]:
    """The names `text` gives the engine types: themselves, their `use .. as` renames and their `type` aliases."""
    names = {w: w for w in ENGINE_ARG}
    for m in ENGINE_ALIAS.finditer(text):
        names[m[2] or m[3]] = m[1] or m[4]
    return names


def rust_arg(rel: str, value: object, names: dict[str, str]) -> str:
    """One fixed arg of a body call as Rust: a bool, an int, a path naming no engine type, `{ str: text }` or `{ some: arg }`; anything else is refused."""
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str) and PATH.match(value):
        if any(seg in names for seg in value.split("::")):
            raise MatrixError(f"{rel}: the arg `{value}` names an engine type; the generator binds the engine from the cell's key")
        return value
    if isinstance(value, dict) and set(value) == {"str"} and isinstance(value["str"], str) and not re.search(r'["\\\n]', value["str"]):
        return f'"{value["str"]}"'
    if isinstance(value, dict) and set(value) == {"some"}:
        return f"Some({rust_arg(rel, value['some'], names)})"
    raise MatrixError(f"{rel}: an arg of type {type(value).__name__} is not a bool, int, path, `str` or `some`: {value!r}")


def engine_expr(rel: str, body: str, index: int, ty: str, names: dict[str, str], variant: str) -> str | None:
    """The engine argument for parameter `index` of type `ty`: None when `ty` names no engine type, a refusal when it names one the generator cannot bind."""
    if not any(w in names for w in re.findall(r"\w+", ty)):
        return None
    m = ENGINE_PARAM.fullmatch(ty.strip())
    if index or not m or m[2] not in names:
        raise MatrixError(f"{rel}: `{body}` parameter {index + 1} is `{ty}`; an engine type is bound only as the whole first parameter, by value or `&`")
    return ("&" if m[1] else "") + ENGINE_ARG[names[m[2]]].format(variant=variant)


def call_args(rel: str, row: dict, cell: dict, variant: str, text: str, graded: int) -> tuple[str, tuple[str, ...]]:
    """The body a cell calls and its arguments: the engine its first parameter takes, then the fixed `args:`; a row of two or more engines needs a body that takes the engine."""
    body = cell.get("body", row["body"])
    where = f"{rel} row {row['id']}"
    if not fn_head(body).search(text):
        raise MatrixError(f"{where}: `fn {body}(` is not defined in the file of the row's body")
    names = engine_types(text)
    types = param_types(text, body)
    exprs = [engine_expr(where, body, i, t, names, variant) for i, t in enumerate(types)]
    engine = [exprs[0]] if exprs and exprs[0] else []
    if graded >= 2 and not engine:
        raise MatrixError(f"{where}: `{body}` takes no engine as its first parameter, so its cell for {variant} is not bound to the engine it runs")
    args = [rust_arg(where, a, names) for a in cell.get("args", row.get("args", []))]
    if len(types) != len(engine) + len(args):
        raise MatrixError(f"{where}: `{body}` takes {len(types)} parameters, the cell passes {len(engine) + len(args)}")
    return body, tuple(engine + args)


def row_cells(root: Path, rel: str, matrix: dict, row: dict, keyed: list[tuple[str, str]], gated: set[str], served: dict[str, str]) -> list[Cell]:
    """The cells of one row: every engine whose cell is a `test:` named `<name>_<engine>`; a row without a body is listed in the matrix's `hand_rows`."""
    tests = {k: c for k, c in row.items() if isinstance(c, dict) and "test" in c}
    body = row.get("body")
    listed = row["id"] in matrix.get("hand_rows", ())
    if body is not None and listed:
        raise MatrixError(f"{rel} row {row['id']}: names `body: {body}` and is still listed in `hand_rows`; drop it from the list")
    if body is None:
        if len(tests) >= 2 and not listed:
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
    cells = []
    for variant, key in keyed:
        if key not in row and not row.get("needs"):
            raise MatrixError(f"{rel} row {row['id']}: no cell for engine {key}; give it a test, na or gap")
        if key not in tests:
            continue
        name = tests[key]["test"]
        if not name.endswith(f"_{key}"):
            raise MatrixError(f"{rel} row {row['id']}: the {key} cell is `{name}`, a generated cell is named `<name>_{key}`")
        called, args = call_args(rel, row, tests[key], variant, text, len(tests))
        second = seconds.get(variant) if "second_database(" in fn_text(text, called) else None
        cells.append(Cell(name, called, args, reason(matrix, row, key, served, second), key if key in gated else None))
    return cells


def generated(root: Path = ROOT) -> dict[Path, str]:
    """Each body file and the region the matrices generate into it."""
    keyed, gated, served = engines(root), features(root), services()
    out: dict[Path, list[str]] = {}
    made: dict[str, str] = {}
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        gone = sorted(set(matrix.get("hand_rows", ())) - {row["id"] for row in matrix["scenarios"]})
        if gone:
            raise MatrixError(f"{rel}: `hand_rows` lists rows the file does not hold: {gone}")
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
    """The `#[test]` fns outside a generated region that a row grading two or more engines and not in its matrix's `hand_rows` names."""
    names = set()
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        for row in matrix["scenarios"]:
            tests = {c["test"] for c in row.values() if isinstance(c, dict) and "test" in c}
            if len(tests) >= 2 and row["id"] not in matrix.get("hand_rows", ()):
                names |= tests
    found = []
    for path in sorted((root / "tests").rglob("*.rs")):
        text = path.read_text()
        outside = with_region(text, None) if BEGIN in text else text
        found += [f"{path.relative_to(root)}::{n}" for n in TEST_FN.findall(outside) if n in names]
    return found


def counts(root: Path = ROOT) -> dict[str, int]:
    """The generated cells, the rows that generate them, the listed hand rows and the unlisted hand cells."""
    want = generated(root)
    cells = sum(len(TEST_FN.findall(text)) for text in want.values())
    rows = listed = 0
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        rows += sum(1 for row in matrix["scenarios"] if row.get("body"))
        listed += len(matrix.get("hand_rows", ()))
    return {"generated_cells": cells, "body_rows": rows, "hand_cells": len(hand(root)), "hand_rows": listed}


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
"""

SECOND_RS = 'pub const SECOND_DATABASE_SERVICES: &[(&str, &str, &str)] =\n    &[("Oracle", "oracle-latin1", "oracle_latin1_url")];\n'


def fixture(root: Path, yaml_text: str) -> None:
    """A tree at `root` with two engines, an `oracle` feature, one body file and the matrix `yaml_text`."""
    (root / "crates/rivet-core/src").mkdir(parents=True)
    (root / ENGINE_TABLE).write_text(
        'fn key_name(self) -> &str {\n        match self {\n            SourceType::Postgres => "postgres",\n'
        '            SourceType::Oracle => "oracle",\n        }\n    }\n'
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
        assert counts(root) == {"generated_cells": 2, "body_rows": 1, "hand_cells": 0, "hand_rows": 0}, counts(root)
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
    refused = {
        "no body": good.replace("    body: holds\n", ""),
        "no cell": good.replace("    oracle: { test: holds_oracle }\n", ""),
        "a cell not named for its engine": good.replace("holds_oracle", "holds_orcl"),
        "an arg that is a float": args_row.replace("Remedy::Reset", "1.5"),
        "an arg that is a list": args_row.replace("Remedy::Reset", "[Remedy::Reset]"),
        "an arg that is a map of another type": args_row.replace("Remedy::Reset", "{ raw: x }"),
        "an arg that is text, not a path": args_row.replace("Remedy::Reset", '"two words"'),
        "an arg count the body lacks": args_row.replace("[Remedy::Reset]", "[]"),
        "a cell body outside the row's file": args_row.replace("body: bare", "body: nowhere"),
        "an engine that is not a SourceType": good + "    mongo: { test: holds_mongo }\n",
        "an arg that is a SourceType path": args_row.replace("Remedy::Reset", "SourceType::Kind"),
        "an arg that is a SqlEngine path": args_row.replace("Remedy::Reset", "SqlEngine::Kind"),
        "an arg that is a qualified engine path": args_row.replace("Remedy::Reset", "crate::common::SqlEngine::Kind"),
        "an arg that is an engine path inside some": args_row.replace("[Remedy::Reset]", "[{ some: SourceType::Kind }]"),
        "a body that takes no engine in a row of two": args_row.replace("body: bare, args: [true,", "body: loose, args: [true,"),
        "a body with the engine after another parameter": one.format(body="late", args="[true, x]"),
        "a body with a second engine": one.format(body="twice", args="[x]"),
        "a body that borrows the engine mutably": one.format(body="mutable", args="[]"),
        "a body that wraps the engine": one.format(body="maybe", args="[]"),
        "a cell name generated by two rows": good + "  - id: again\n    body: holds\n    postgres: { test: holds_postgres }\n    oracle: { na: none }\n",
        "a body no file defines": good.replace("body: holds", "body: elsewhere").replace("holds_", "elsewhere_"),
    }
    for case, text in refused.items():
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp), text)
            try:
                generated(Path(tmp))
            except MatrixError:
                continue
            raise AssertionError(f"{case}: generated without a refusal")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, good.replace("    body: holds\n", ""))
        (root / "tests/live/a.rs").write_text(FIXTURE_RS + '\n#[test]\n#[ignore = "x"]\nfn holds_oracle() {\n    holds(k)\n}\n')
        assert hand(root) == ["tests/live/a.rs::holds_oracle"], hand(root)
    hand_row = "  - id: h\n    postgres: { test: h_postgres }\n    oracle: { test: h_oracle }\n"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, args_row)
        write(root)
        text = (root / "tests/live/a.rs").read_text()
        assert "fn a_postgres() {\n    takes(sql(SourceType::Postgres), Remedy::Reset)\n}" in text, text
        assert 'fn a_oracle() {\n    bare(SourceType::Oracle, true, Some("x y"))\n}' in text, text
    bound = (
        "scenarios:\n  - id: q\n    body: qualified\n    args: [double]\n    postgres: { test: q_postgres }\n    oracle: { na: none }\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, bound)
        write(root)
        assert "fn q_postgres() {\n    qualified(sql(SourceType::Postgres), double)\n}" in (root / "tests/live/a.rs").read_text()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, bound.replace("[double]", "[]").replace("qualified", "borrowed").replace("q_", "b_"))
        write(root)
        assert "fn b_postgres() {\n    borrowed(&sql(SourceType::Postgres))\n}" in (root / "tests/live/a.rs").read_text()
        fixture_text = (root / "tests/live/a.rs").read_text()
        (root / "tests/live/a.rs").write_text(fixture_text.replace("fn borrowed", "use crate::common::SqlEngine as Eng;\nfn borrowed").replace("&SqlEngine", "&Eng"))
        assert stale(root) == [], stale(root)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, bound.replace("[double]", "[true, None]").replace("qualified", "loose").replace("q_", "l_"))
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
        fixture(root, "hand_rows: [h]\nscenarios:\n" + hand_row)
        (root / "tests/live/a.rs").write_text(FIXTURE_RS + '\n#[test]\n#[ignore = "x"]\nfn h_oracle() {\n    holds(k)\n}\n')
        assert stale(root) == [] and hand(root) == [], (stale(root), hand(root))
        assert counts(root)["hand_rows"] == 1, counts(root)
    listed = {
        "an unlisted hand row": "scenarios:\n" + hand_row,
        "a listed row that names its body": "hand_rows: [r]\n" + good,
        "a listed row the matrix does not hold": "hand_rows: [gone]\n" + good,
        "an unknown ignore_reason": "ignore_reason: compose\n" + good,
        "a state row without ignore_reason service": good + "    state: postgres-state\n",
    }
    for case, text in listed.items():
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp), text)
            try:
                generated(Path(tmp))
            except MatrixError:
                continue
            raise AssertionError(f"{case}: generated without a refusal")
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
            print(__doc__, file=sys.stderr)
            return 2
    except MatrixError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
