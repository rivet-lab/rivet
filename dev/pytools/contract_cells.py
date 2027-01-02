"""One generated live cell: the `#[test]` that runs a body for one engine, and what a body must be to have one (ADR-0042 D8, ADR-0043 H9); dev/pytools/scenario_matrix.py writes them.

    python3 -m dev.pytools.contract_cells --self-test
"""

from __future__ import annotations

import functools
import re
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import NamedTuple


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools.engine_keys import ENGINE_TABLE, KEY_ARM  # noqa: E402

REASON = "live: requires docker compose stand"
GATE_ONLY = "live+gate-only"
STATE_PARAM = "&StateCell"
MAX_WIDTH = 100
FN_CALL_WIDTH = 60
ENGINE_PARAM = re.compile(r"(&\s*)?(?:'\w+\s+)?(?:\w+::)*(\w+)")
WORD = re.compile(r"\w+")
SQL_BINDER = re.compile(r"\bfn sql\(\s*\w+:\s*(\w+)\s*\)\s*->\s*(\w+)")
ENGINE_PATH = re.compile(r"(?:SourceType|SqlEngine)::(\w+)")
SECOND_ARM = re.compile(r'SqlEngine::(\w+)\s*=>\s*Some\(\(\s*"([^"]*)"\s*,\s*(?:\w+::)*(\w+)\s*\)\)')
SECOND_DATABASES = "tests/common/sql_engine.rs"
SOURCE_ARM = re.compile(r"SourceType::(\w+)\s*=>\s*LiveSource::Sql\(SqlEngine::(\w+)\)")
KEY_OWNER = re.compile(r"impl\s+(\w+)\s*\{")
RECORDER_ESCAPE = re.compile(r"\bDriven\b|\bManuallyDrop\b|\bmem::forget\b|\bforget\s*\(")
URL_CONST = re.compile(r"^pub const (\w+_URL)\s*:", re.M)
FN_QUALIFIERS = r'(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:async\s+)?(?:unsafe\s+)?(?:extern\s+(?:"[^"]*"\s+)?)?fn\s+'
FN_HEAD = re.compile(rf"^(\s*){FN_QUALIFIERS}(\w+)")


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


def fn_head(body: str) -> re.Pattern[str]:
    """The line that opens `fn <body>(`."""
    return re.compile(rf"^{FN_QUALIFIERS}{body}\s*\(", re.M)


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
    words = {n: set(WORD.findall(b)) for n, b in bodies.items()}
    return bodies, {n: [c for c in bodies if c in words[n]] for n in bodies}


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


def engine_expr(ty: str, binders: dict[str, str], variant: str) -> str | None:
    """The engine argument for a parameter of type `ty`: its binder when `ty` is a bound engine type, by value or `&`; None for any other type, one that wraps or aliases an engine included."""
    m = ENGINE_PARAM.fullmatch(ty.strip())
    if m is None or m[2] not in binders:
        return None
    return ("&" if m[1] else "") + binders[m[2]].format(variant=variant)


class Known(NamedTuple):
    """What every cell of one tree is made from: its cargo features, the `*_URL` consts of tests/common, the second databases and the engine variants."""

    features: set[str]
    urls: frozenset[str]
    seconds: list[tuple[str, str, str, str]]
    variants: frozenset[str]


def known(root: Path) -> Known:
    """[`Known`] of the tree at `root`."""
    urls = frozenset(n for p in sorted((root / "tests/common").rglob("*.rs")) for n in URL_CONST.findall(p.read_text()))
    return Known(features(root), urls, second_databases(root), engine_variants(root))


def live_cell(root: Path, tree: Known, rel: str, text: str, c: dict) -> Cell:
    """The generated test of one engine over a live body: `fn <body>(engine)`, `fn <body>(engine, &StateCell)` as one test per state backend, or `fn <body>(engine, <Enum>)` for a cell that names a variant `<Enum>::<Variant>` as its kind."""
    body, variant, key, kind = c["live"]["body"], c["live"]["variant"], c["column"], c["live"].get("kind")
    enum = kind.split("::")[0] if kind else None
    where = f"{rel}: the cell `{c['test']}`"
    if not fn_head(body).search(text):
        raise MatrixError(f"{where} calls `fn {body}(`, which the file does not define")
    types = param_types(text, body)
    engine = engine_expr(types[0], binders_for(root, text), variant) if types else None
    if engine is None or types[1:] not in ([[enum]] if kind else ([], [STATE_PARAM])):
        then = f"`{enum}`" if kind else f"at most `{STATE_PARAM}`"
        raise MatrixError(f"{where}: `{body}` takes the engine whole and first, by value or `&`, then {then}, not {types}")
    escapes = recorder_escapes(tree.urls, text, body)
    if escapes:
        raise MatrixError(f"{where}: `{body}` reaches {escapes}; a generated cell's body opens no `Driven`, forgets no guard and names no `*_URL` const (a connection helper of tests/common records the engine)")
    second = second_service(tree.seconds, tree.variants, text, body, variant)
    reason = c.get("stand") or (f"{GATE_ONLY}: requires the {second} service" if second else REASON)
    args = (engine, kind) if kind else (engine,)
    return Cell(c["test"], body, args, reason, key if key in tree.features else None, variant, types[1:] == [STATE_PARAM])


FIXTURE_RS = """use crate::common::*;

/// Bodies a cell calls.
fn holds(kind: SourceType) {}

fn qualified(engine: crate::common::SqlEngine) {}

fn borrowed(engine: &SqlEngine) {}

fn keeps(kind: SourceType, state: &StateCell) {}

fn reads(kind: SourceType, common: CommonKind) {}

/// Bodies whose parameters are refused.
fn no_params() {}

fn loose(flag: bool) {}

fn late(flag: bool, engine: SqlEngine) {}

fn mutable(engine: &mut SqlEngine) {}

fn twice(kind: SourceType, other: SqlEngine) {}

fn maybe(engine: Option<SourceType>) {}

fn sourced(source: LiveSource) {}

fn aliased(engine: Eng) {}

fn shadowed(source: Shadow) {}

fn fixed(kind: SourceType, flag: bool) {}

fn text_arg(kind: SourceType, name: &str) {}

/// Bodies that reach a second database.
fn twin(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

fn through(engine: SqlEngine) {
    twin(engine);
}

fn by_url(engine: SqlEngine) {
    let _ = (engine, oracle_latin1_url());
}

pub(crate) fn crate_helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

pub(super) async fn super_helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

pub(in crate::live) const unsafe fn path_helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

pub extern "C" fn extern_helper(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

fn through_crate(engine: SqlEngine) {
    crate_helper(engine);
}

fn through_super(engine: SqlEngine) {
    super_helper(engine);
}

fn through_path(engine: SqlEngine) {
    path_helper(engine);
}

fn through_extern(engine: SqlEngine) {
    extern_helper(engine);
}

pub(crate) async fn declared_crate(engine: SqlEngine) {
    let _other = engine.second_database("x");
}

/// Bodies that escape the recorder.
fn opens(kind: SourceType) {
    let _driven = Driven::stack(kind);
}

fn forgets(kind: SourceType) {
    std::mem::forget(guard(kind));
}

fn forgets_below(kind: SourceType) {
    wrap_a_guard(kind);
}

fn wrap_a_guard(kind: SourceType) {
    let _ = std::mem::ManuallyDrop::new(kind);
}

fn dials(kind: SourceType) {
    connect(POSTGRES_URL, kind);
}
"""

SECOND_RS = (
    "pub enum SqlEngine {\n    Pg,\n    Oracle,\n}\npub enum LiveSource {\n    Sql(SqlEngine),\n    Mongo,\n}\n"
    "impl LiveSource {\n    pub fn of(kind: SourceType) -> LiveSource {\n        match kind {\n"
    "            SourceType::Postgres => LiveSource::Sql(SqlEngine::Pg),\n            SourceType::Oracle => LiveSource::Sql(SqlEngine::Oracle),\n        }\n    }\n}\n"
    "impl SqlEngine {\n    fn second_service(self) -> Option<(&'static str, fn() -> String)> {\n        match self {\n"
    '            SqlEngine::Pg => None,\n            SqlEngine::Oracle => Some(("oracle-latin1", super::oracle_latin1_url)),\n        }\n    }\n}\n'
    "pub type Eng = SqlEngine;\npub fn sql(kind: SourceType) -> SqlEngine {\n    stop(kind)\n}\n"
)


def fixture(root: Path) -> None:
    """A tree at `root` with two engines, an `oracle` feature and one URL const."""
    (root / "crates/rivet-core/src").mkdir(parents=True)
    (root / ENGINE_TABLE).write_text(
        'impl SourceType {\n    fn key_name(self) -> &str {\n        match self {\n            SourceType::Postgres => "postgres",\n'
        '            SourceType::Oracle => "oracle",\n        }\n    }\n}\n'
    )
    (root / "Cargo.toml").write_text('[features]\ndefault = ["oracle"]\noracle = []\n')
    (root / "tests/common").mkdir(parents=True)
    (root / "tests/common/env.rs").write_text('pub const POSTGRES_URL: &str = "postgresql://x";\n')
    (root / SECOND_DATABASES).write_text(SECOND_RS)


def self_test() -> None:
    """The cell of each fixture body on each engine, and each body refused."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root)
        assert engines(root) == [("Postgres", "postgres"), ("Oracle", "oracle")], engines(root)
        tree = known(root)

        def cell(body: str, variant: str) -> str:
            """The rendered cell of `body` on `variant`."""
            return live_cell(root, tree, "a.rs", FIXTURE_RS, {"column": variant.lower(), "test": f"t_{variant.lower()}", "live": {"body": body, "variant": variant}}).render()

        calls = {"holds": "SourceType::Postgres", "qualified": "sql(SourceType::Postgres)", "borrowed": "&sql(SourceType::Postgres)"}
        for body, engine in calls.items():
            want = f'#[test]\n#[ignore = "{REASON}"]\nfn t_postgres() {{\n    let _driven = Driven::stack(SourceType::Postgres);\n    {body}({engine})\n}}\n'
            assert cell(body, "Postgres") == want, cell(body, "Postgres")
        assert cell("holds", "Oracle").startswith('#[cfg(feature = "oracle")]\n#[test]\n'), cell("holds", "Oracle")
        assert "    keeps(SourceType::Postgres, state)\n}\nstate_cells!(fn t_postgres);\n" in cell("keeps", "Postgres"), cell("keeps", "Postgres")
        def of_kind(body: str) -> str:
            """The rendered cell of `body` on postgres for one kind."""
            return live_cell(root, tree, "a.rs", FIXTURE_RS, {"column": "postgres", "test": "t_postgres", "live": {"body": body, "variant": "Postgres", "kind": "CommonKind::Uuid"}}).render()

        assert "    reads(SourceType::Postgres, CommonKind::Uuid)\n}\n" in of_kind("reads"), of_kind("reads")
        for body in ("holds", "keeps", "fixed"):
            try:
                of_kind(body)
            except MatrixError as e:
                assert "then `CommonKind`, not" in str(e), e
                continue
            raise AssertionError(f"{body}: a cell of a kind generated over a body that takes none")
        gated = f'#[ignore = "{GATE_ONLY}: requires the oracle-latin1 service"]\nfn t_oracle() {{\n    let _driven = Driven::gate_only('
        for body in ("twin", "through", "by_url", "through_crate", "through_super", "through_path", "through_extern", "declared_crate"):
            assert gated in cell(body, "Oracle"), (body, cell(body, "Oracle"))
        assert REASON in cell("twin", "Postgres") and REASON not in cell("by_url", "Postgres"), "a named URL accessor is reached on every engine"
        shape = "takes the engine whole and first"
        refused = {body: shape for body in ("no_params", "loose", "late", "mutable", "twice", "maybe", "sourced", "aliased", "shadowed", "fixed", "text_arg", "reads")}
        refused |= {"nowhere": "which the file does not define", "opens": "reaches ['Driven']", "forgets": "mem::forget", "forgets_below": "ManuallyDrop", "dials": "reaches ['POSTGRES_URL']"}
        for body, expect in refused.items():
            try:
                cell(body, "Postgres")
            except MatrixError as e:
                assert expect in str(e), f"{body}: refused for another reason: {e}"
                continue
            raise AssertionError(f"{body}: generated without a refusal")
        (root / SECOND_DATABASES).write_text(SECOND_RS.replace("LiveSource::Sql(SqlEngine::Oracle)", "LiveSource::Mongo"))
        try:
            known(root)
        except MatrixError as e:
            assert "has no `SourceType::.. => LiveSource::Sql(SqlEngine::X)` arm" in str(e), e
        else:
            raise AssertionError("a second-database arm no LiveSource::of arm pairs was read")
    wide = Cell("t_postgres", "b" * 80, ("SourceType::Postgres",), REASON, None, "Postgres").render()
    assert wide.endswith(f"    {'b' * 80}(\n        SourceType::Postgres,\n    )\n}}\n"), wide
    long = Cell("n" * 100 + "_postgres", "b", ("1", "2"), REASON, None, "Postgres").render()
    assert f"fn {'n' * 100}_postgres()\n {{\n    let _driven = Driven::stack(SourceType::Postgres);\n    b(1, 2)\n}}\n" in long, long
    edge = Cell("n" * 86 + "_postgres", "b", ("1",), REASON, None, "Postgres").render()
    assert f"fn {'n' * 86}_postgres()\n{{\n" in edge, edge
    many = Cell("t_postgres", "b", ("x" * 30, "y" * 31), REASON, None, "Postgres").render()
    assert many.endswith(f"    b(\n        {'x' * 30},\n        {'y' * 31},\n    )\n}}\n"), many
    print("contract_cells self-test: ok")


if __name__ == "__main__":
    from dev.pytools import shell

    shell.usage(__doc__)
    if sys.argv[1:] != ["--self-test"]:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    self_test()
