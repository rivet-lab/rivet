"""Census of the hand-kept engine knowledge in the harness (ADR-0043 H9): what the one cell generator replaces.

Eight numbers, measured over `tests/` and `dev/`, and over the coverage ledgers `docs/*-matrix.yaml`, by this file alone:

  cell_macros      `macro_rules!` definitions that generate live cells (named `*cells`, `*cell` or `*axis`) under tests/ outside tests/offline.
  engine_lists     innermost bracketed lists (`[..]`, `(..)`, and `{..}` in Python) and `A | B | C` chains naming three or more engines,
                   and each ledger row declared `varies: none` whose cited test body names two or more engines.
  prose_na_cells   `na` cells of a ledger row over three or more columns that holds at most one other cell: a row whose axis is not
                   its columns', written out by hand.
  sibling_families file stems that differ only by an engine word (`live_cdc_mysql`, `live_cdc_mssql`, ..), two or more engines each.
  copied_lines     lines beyond one copy of per-engine test fns: fns of one name apart from its engine words, of two or more engines,
                   whose bodies agree at multiset token similarity >= 0.8 once engine words are normalised; `copied_crash_lines` is the
                   crash, resume and recover subset.
  axis_generic_fns fns under tests/ generic over an engine axis trait (a type parameter bound by `*Engine` or `*Source`).
  phase_na_cells   `na:` cells of the `batch_crash_*` rows of docs/resilience-matrix.yaml: the runners the product refuses.

    python3 dev/pytools/harness_census.py            # the numbers as JSON
    python3 dev/pytools/harness_census.py --detail   # every counted site
    python3 dev/pytools/harness_census.py --self-test
"""

from __future__ import annotations

import collections
import gc
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dev.pytools.ledger_cells import row_cells, varies_over_nothing  # noqa: E402

ENGINE_TABLE = "src/engine.rs"
KEY_ARM = re.compile(r'SourceType::(\w+) => "(\w+)"')
ALIASES = {"postgresql": "postgres", "pg": "postgres", "sqlserver": "mssql", "mongodb": "mongo"}
SCOPE_DIRS = ("tests/", "dev/")
SKIPPED = ("tests/fixtures/", "dev/research/", "dev/spikes/", "dev/stand/stand.json", "dev/stand/registry.yaml", "dev/pytools/harness_census.py")
EXT = {".rs": "rust", ".py": "py", ".yaml": "yaml", ".yml": "yaml", ".json": "json", ".toml": "yaml"}
CELL_MACRO = re.compile(r"^\s*macro_rules!\s+(\w*(?:cells?|axis))\b", re.M)
SHORT_STRING = 48
MIN_ENGINES = 3
MIN_BODY_LINES = 8
SIMILARITY = 0.8
CRASH = re.compile(r"crash|resume|recover")
PIECE = re.compile(r"[A-Z]?[a-z]+|[A-Z]+(?![a-z])|\d+")
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
FN_HEAD = re.compile(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)")
AXIS_GENERIC = re.compile(r"\bfn\s+(\w+)\s*<[^>{(]*?\w+\s*:\s*\w*(?:Engine|Source)\b")
LEDGER = "docs/resilience-matrix.yaml"
PHASE_ROW = re.compile(r"^  - id: batch_crash_\w+$")
NA_CELL = re.compile(r"^\s+\w+:\s*\{\s*na:")
LEDGERS = "docs/*-matrix.yaml"
BODY_DIRS = ("src/", "tests/")
RAW_STRING = re.compile(r'b?r(#*)"')
CHAR_LITERAL = re.compile(r"'(?:\\.[^']*|[^'\\])'")
KINDS = {3: "word", 4: "open", 5: "close", 6: "pipe", 7: "colon", 8: "other", 9: "str", 10: "str"}
FAST = {
    lang: re.compile(
        r"[^\S\n]*(?:(\n)|(" + comment + r")|(" + word + r")|([\[({])|([\])}])|(\|)|(:)|(" + other + r")|" + double + "|" + single + r"|(.|\Z))",
        re.S,
    )
    for lang, comment, word, other, double, single in (
        ("rust", r"//[^\n]*", r'(?!b?r#*")[A-Za-z_][A-Za-z0-9_]*', r"[0-9!#$%&*+,\-.;<=>?@\\^`~]|/(?![/*])", r'"((?:[^"\\]|\\.)*)"', r"(?!)(.)"),
        ("py", r"(?!)", r"[A-Za-z_][A-Za-z0-9_]*", r"[0-9!$%&*+,\-./;<=>?@\\^`~]", r'"(?!"")((?:[^"\\]|\\.)*)"', r"'(?!'')((?:[^'\\]|\\.)*)'"),
        ("yaml", r"(?!)", r"[A-Za-z_][A-Za-z0-9_]*", r"[0-9!$%&*+,\-./;<=>?@\\^`~]", r'"([^"]*)"', r"'([^']*)'"),
        ("json", r"(?!)", r"[A-Za-z_][A-Za-z0-9_]*", r"[0-9!#$%&*+,\-./;<=>?@\\^`~]", r'"((?:[^"\\]|\\.)*)"', r"'((?:[^'\\]|\\.)*)'"),
    )
}
_LEXED: dict[tuple[str, str], list[Tok]] = {}


def engines() -> dict[str, str]:
    """Every spelling of an engine word to its `SourceType` key name, read from the product's `key_name` table."""
    names = {key for _, key in KEY_ARM.findall(_key_name_table((ROOT / ENGINE_TABLE).read_text()))}
    if not names:
        raise ValueError(f"{ENGINE_TABLE} has no `SourceType::X => \"name\"` arm in key_name")
    return {**{n: n for n in names}, **{a: k for a, k in ALIASES.items() if k in names}}


def _key_name_table(text: str) -> str:
    """The body of `fn key_name`."""
    start = text.index("fn key_name")
    return text[start : text.index("\n    }\n", start)]


class Tok(NamedTuple):
    """One token: kind (`open`, `close`, `word`, `str`, `pipe`, `colon`, `other`), text and 1-based line."""

    kind: str
    text: str
    line: int


def _step(text: str, i: int, line: int, lang: str, out: list[Tok]) -> tuple[int, int]:
    """One step of the per-character lexer at `i`: the next index and line, with any token appended to `out`."""
    n = len(text)
    hash_comment = lang in ("py", "yaml")
    c = text[i]
    if c == "\n":
        line += 1
        i += 1
    elif c.isspace():
        i += 1
    elif lang == "rust" and text.startswith("//", i) or (hash_comment and c == "#" and (i == 0 or text[i - 1].isspace() or lang == "py")):
        i = text.find("\n", i)
        i = n if i < 0 else i
    elif lang == "rust" and text.startswith("/*", i):
        depth = 0
        while i < n:
            if text.startswith("/*", i):
                depth, i = depth + 1, i + 2
            elif text.startswith("*/", i):
                depth, i = depth - 1, i + 2
                if depth == 0:
                    break
            else:
                line += text[i] == "\n"
                i += 1
    elif lang == "rust" and (m := RAW_STRING.match(text, i)):
        end = text.find('"' + m.group(1), m.end())
        end = n if end < 0 else end + 1 + len(m.group(1))
        out.append(Tok("str", text[m.end() : max(m.end(), end - 1 - len(m.group(1)))], line))
        line += text.count("\n", i, end)
        i = end
    elif c in "\"'" and lang == "rust" and c == "'":
        m = CHAR_LITERAL.match(text, i)
        i = m.end() if m else i + 1
    elif c in "\"'":
        triple = lang == "py" and text.startswith(c * 3, i)
        quote = c * 3 if triple else c
        j = i + len(quote)
        while j < n and not text.startswith(quote, j):
            if text[j] == "\\" and lang != "yaml":
                j += 1
            j += 1
        out.append(Tok("str", text[i + len(quote) : j], line))
        line += text.count("\n", i, j)
        i = min(n, j + len(quote))
    elif c in "[({":
        out.append(Tok("open", c, line))
        i += 1
    elif c in "])}":
        out.append(Tok("close", c, line))
        i += 1
    elif c.isalpha() or c == "_":
        m = IDENT.match(text, i)
        out.append(Tok("word", m.group(), line))
        i = m.end()
    elif c == "|":
        out.append(Tok("pipe", c, line))
        i += 1
    elif c == ":":
        out.append(Tok("colon", c, line))
        i += 1
    else:
        out.append(Tok("other", c, line))
        i += 1
    return i, line


def lex(text: str, lang: str) -> list[Tok]:
    """Tokens of `text` with comments dropped and strings kept whole; `lang` is `rust`, `py`, `yaml` or `json`."""
    key = (text, lang)
    if key not in _LEXED:
        paused = gc.isenabled()
        gc.disable()
        try:
            _LEXED[key] = _lex(text, lang)
        finally:
            if paused:
                gc.enable()
    return _LEXED[key]


def _lex(text: str, lang: str) -> list[Tok]:
    """The tokens of `lex`, read by the fast pattern of `lang` and by `_step` where it does not apply."""
    out: list[Tok] = []
    i, n, line = 0, len(text), 1
    fast, new = FAST[lang], tuple.__new__
    while i < n:
        for m in fast.finditer(text, i):
            kind = m.lastindex
            if kind == 1:
                line += 1
            elif kind == 11:
                i = m.start(11)
                break
            elif kind != 2:
                found = m.group(kind)
                out.append(new(Tok, (KINDS[kind], found, line)))
                if kind > 8:
                    line += found.count("\n")
        if i < n:
            i, line = _step(text, i, line, lang, out)
    return out


def words_of(tok: Tok, table: dict[str, str]) -> set[str]:
    """The engines a word or short plain string names, by its camel and snake pieces."""
    if tok.kind == "str" and (len(tok.text) > SHORT_STRING or " " in tok.text):
        return set()
    if tok.kind not in ("word", "str"):
        return set()
    return {table[p] for p in (x.lower() for x in PIECE.findall(tok.text)) if p in table}


class Frame:
    """A bracket being read: its opener, the engines inside and whether an inner span already counted."""

    __slots__ = ("opener", "line", "found", "below", "chain", "pipes", "gap")

    def __init__(self, opener: str, line: int):
        self.opener, self.line = opener, line
        self.found: set[str] = set()
        self.below = False
        self.chain: set[str] = set()
        self.pipes = 0
        self.gap = False


def engine_lists(text: str, lang: str, table: dict[str, str]) -> list[int]:
    """The line of each innermost bracketed list or `|` chain in `text` that names `MIN_ENGINES` engines or more."""
    sites: list[int] = []
    stack = [Frame("", 1)]
    words: dict[tuple[str, str], set[str]] = {}

    def end_chain(frame: Frame) -> None:
        if len(frame.chain) >= MIN_ENGINES and frame.pipes >= MIN_ENGINES - 1:
            sites.append(frame.line)
            frame.below = True
        frame.chain, frame.pipes, frame.gap = set(), 0, False

    for tok in lex(text, lang):
        top = stack[-1]
        if tok.kind == "open":
            stack.append(Frame(tok.text, tok.line))
        elif tok.kind == "close" and len(stack) > 1:
            end_chain(top)
            frame = stack.pop()
            counts = len(frame.found) >= MIN_ENGINES and not frame.below and (frame.opener != "{" or lang == "py")
            if counts:
                sites.append(frame.line)
            if frame.opener != "{" or lang == "py":
                stack[-1].found |= frame.found
            stack[-1].below |= frame.below or counts
        else:
            names = words.get(tok[:2])
            if names is None:
                names = words[tok[:2]] = words_of(tok, table)
            top.found |= names
            if names and (not top.chain or top.gap):
                top.chain |= names
                top.gap = False
            elif names and top.chain:
                top.chain |= names
            elif tok.kind == "pipe" and top.chain:
                top.pipes += 1
                top.gap = True
            elif tok.kind in ("word", "colon") and top.chain and top.gap:
                pass
            elif top.chain:
                end_chain(top)
    for frame in stack:
        end_chain(frame)
    return sorted(sites)


def split_fns(text: str) -> list[tuple[str, int, int, list[Tok]]]:
    """(name, first line, line count, body tokens) of each fn with a brace body in a Rust file."""
    toks = lex(text, "rust")
    out = []
    for idx, tok in enumerate(toks):
        if tok.kind != "word" or tok.text != "fn" or idx + 1 >= len(toks) or toks[idx + 1].kind != "word":
            continue
        depth, start = 0, None
        for j in range(idx + 2, len(toks)):
            t = toks[j]
            if t.kind == "open" and t.text == "{":
                depth += 1
                start = j if start is None else start
            elif t.kind == "close" and t.text == "}":
                depth -= 1
                if depth == 0 and start is not None:
                    body = toks[start : j + 1]
                    out.append((toks[idx + 1].text, tok.line, body[-1].line - tok.line + 1, body))
                    break
            elif t.kind == "other" and t.text == ";" and start is None:
                break
    return out


def normalised(body: list[Tok], table: dict[str, str]) -> collections.Counter:
    """The multiset of body tokens with every engine piece of a word or short string replaced by one marker."""
    pat = re.compile("|".join(sorted(map(re.escape, table), key=len, reverse=True)), re.I)
    out: collections.Counter = collections.Counter()
    for t in body:
        out[pat.sub("ENGINE", t.text) if t.kind in ("word", "str") and len(t.text) <= SHORT_STRING else t.text] += 1
    return out


def similarity(a: collections.Counter, b: collections.Counter) -> float:
    """Multiset Jaccard of two token bags."""
    union = sum((a | b).values())
    return sum((a & b).values()) / union if union else 1.0


def engine_of(text: str, table: dict[str, str]) -> str | None:
    """The one engine a name or path names, or None."""
    found = {table[p] for p in (x.lower() for x in PIECE.findall(text)) if p in table}
    return next(iter(found)) if len(found) == 1 else None


def stem_key(stem: str, table: dict[str, str]) -> str:
    """`stem` with its engine pieces dropped."""
    return "_".join(p for p in stem.split("_") if p.lower() not in table)


def copied_lines(files: dict[str, str], table: dict[str, str]) -> tuple[int, int, list[str]]:
    """(copied lines, of them crash/resume, one detail line per cluster) over Rust `files`."""
    groups: dict[str, list[tuple[str, str, int, collections.Counter, str | None]]] = collections.defaultdict(list)
    for path, text in sorted(files.items()):
        stem = Path(path).stem
        for name, line, count, body in split_fns(text):
            if count >= MIN_BODY_LINES:
                eng = engine_of(name, table) or engine_of(stem, table)
                groups[stem_key(name, table)].append((path, name, count, normalised(body, table), eng))
    total = crash = 0
    detail = []
    for key, members in sorted(groups.items()):
        members.sort(key=lambda m: (-m[2], m[0], m[1]))
        taken: set[int] = set()
        for i, seed in enumerate(members):
            if i in taken:
                continue
            cluster = [seed] + [m for j, m in enumerate(members) if j > i and j not in taken and similarity(seed[3], m[3]) >= SIMILARITY]
            taken |= {j for j, m in enumerate(members) if any(m is c for c in cluster)}
            if len({m[4] for m in cluster if m[4]}) < 2:
                continue
            beyond = sum(m[2] for m in cluster) - max(m[2] for m in cluster)
            total += beyond
            hot = bool(CRASH.search(key) or any(CRASH.search(m[0]) for m in cluster))
            crash += beyond if hot else 0
            detail.append(f"copied {beyond} lines{' (crash/resume)' if hot else ''}: {key} x{len(cluster)} " + ", ".join(f"{m[0]}::{m[1]}" for m in cluster))
    return total, crash, detail


def axis_generic_fns(text: str) -> list[str]:
    """Names of the fns in Rust `text` generic over an engine axis trait."""
    return AXIS_GENERIC.findall(_code(text))


def _code(text: str) -> str:
    """Rust `text` with comments and string literals blanked."""
    return " ".join(t.text if t.kind != "str" else '""' for t in lex(text, "rust"))


def phase_na_cells(text: str) -> list[int]:
    """1-based lines of the `na:` cells inside the `batch_crash_*` rows of the resilience ledger `text`."""
    out, inside = [], False
    for n, line in enumerate(text.splitlines(), 1):
        if line.startswith("  - id: "):
            inside = bool(PHASE_ROW.match(line))
        elif inside and NA_CELL.match(line):
            out.append(n)
    return out


def sibling_families(paths: list[str], table: dict[str, str]) -> list[str]:
    """The family keys (`dir/stem-without-engine`) shared by files of two or more different engines."""
    fam: dict[str, set[str]] = collections.defaultdict(set)
    for p in paths:
        stem = Path(p).stem
        eng = engine_of(stem, table)
        if eng:
            fam[f"{Path(p).parent}/{stem_key(stem, table)}"].add(eng)
    return sorted(k for k, v in fam.items() if len(v) >= 2)


def ledger_sites(ledgers: dict[str, dict], bodies: dict[str, list[Tok]], table: dict[str, str]) -> tuple[int, list[str], list[str]]:
    """(prose na cells, one site per `varies: none` row whose cited body names two or more engines, one detail line per prose row)."""
    prose, branches, detail = 0, [], []
    for path, doc in sorted(ledgers.items()):
        columns = doc.get("engines") or []
        for row in doc.get("scenarios") or []:
            if varies_over_nothing(row):
                test = row["cell"].get("test")
                named = set().union(*(words_of(t, table) for t in bodies.get(test, [])))
                if len(named) >= 2:
                    branches.append(f"engine branch under `varies: none`: {path} {row['id']} cites {test}, naming {sorted(named)}")
                continue
            cells = row_cells(columns, row)
            na = [c for c, cell in cells if "na" in cell]
            if len(columns) >= MIN_ENGINES and na and len(cells) - len(na) <= 1:
                prose += len(na)
                detail.append(f"prose na: {path} {row['id']} x{len(na)}")
    return prose, branches, detail


def test_bodies(read, names: set[str]) -> dict[str, list[Tok]]:
    """The body tokens of each Rust fn in `names` under src/ and tests/; a name defined twice keeps both bodies."""
    paths = subprocess.run(["git", "ls-files", "-z", *BODY_DIRS], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split("\0")
    out: dict[str, list[Tok]] = collections.defaultdict(list)
    for p in paths:
        if p.endswith(".rs") and not p.startswith(SKIPPED):
            text = read(p)
            if any(m in names for m in FN_HEAD.findall(text)):
                for name, _, _, body in split_fns(text):
                    if name in names:
                        out[name] += body
    return out


def cited_tests(ledgers: dict[str, dict]) -> set[str]:
    """The tests the `varies: none` rows of the ledgers cite."""
    return {row["cell"].get("test") for doc in ledgers.values() for row in doc.get("scenarios") or [] if varies_over_nothing(row)} - {None}


def ledgers_of(read) -> dict[str, dict]:
    """Every tracked coverage ledger, parsed."""
    paths = subprocess.run(["git", "ls-files", "-z", LEDGERS], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split("\0")
    return {p: yaml.safe_load(read(p)) for p in paths if p}


def tracked() -> list[str]:
    """Tracked files under the scoped directories that are not fixtures, research or the registry's own views."""
    out = subprocess.run(["git", "ls-files", "-z", *SCOPE_DIRS], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split("\0")
    return [p for p in out if p and not p.startswith(SKIPPED) and Path(p).suffix in EXT]


def measure(read=lambda p: (ROOT / p).read_text(errors="replace"), paths: list[str] | None = None, table: dict[str, str] | None = None,
            ledgers: dict[str, dict] | None = None, bodies: dict[str, list[Tok]] | None = None) -> tuple[dict[str, int], list[str]]:
    """The numbers and the sites behind them."""
    table = table or engines()
    paths = tracked() if paths is None else paths
    detail: list[str] = []
    macros = lists = 0
    rust: dict[str, str] = {}
    for p in paths:
        text = read(p)
        lang = EXT[Path(p).suffix]
        if lang == "rust" and p.startswith("tests/"):
            rust[p] = text
            if not p.startswith("tests/offline/"):
                found = CELL_MACRO.findall(text)
                macros += len(found)
                detail += [f"cell macro {m}: {p}" for m in found]
        for line in engine_lists(text, lang, table):
            lists += 1
            detail.append(f"engine list: {p}:{line}")
    families = sibling_families([p for p in paths if Path(p).suffix in (".rs", ".py")], table)
    detail += [f"sibling family: {f}" for f in families]
    total, crash, copies = copied_lines(rust, table)
    detail += copies
    ledgers = ledgers_of(read) if ledgers is None else ledgers
    prose, branches, rows = ledger_sites(ledgers, test_bodies(read, cited_tests(ledgers)) if bodies is None else bodies, table)
    detail += branches + rows
    generic = [f"{p}::{f}" for p, text in sorted(rust.items()) for f in axis_generic_fns(text)]
    detail += [f"axis-generic fn: {g}" for g in generic]
    na = phase_na_cells(read(LEDGER))
    detail += [f"phase na cell: {LEDGER}:{n}" for n in na]
    return {
        "cell_macros": macros,
        "engine_lists": lists + len(branches),
        "sibling_families": len(families),
        "copied_lines": total,
        "copied_crash_lines": crash,
        "axis_generic_fns": len(generic),
        "phase_na_cells": len(na),
        "prose_na_cells": prose,
    }, detail


def self_test() -> None:
    """The scanner counts a list, a chain and a clone, and skips what it must."""
    table = {"postgres": "postgres", "mysql": "mysql", "mssql": "mssql", "oracle": "oracle", "pg": "postgres"}
    rs = 'const A: [&str; 3] = ["postgres", "mysql", "mssql"];\nfn f(e: E) -> bool { matches!(e, E::Postgres | E::Mysql | E::Oracle) }\nconst B: [&str; 2] = ["postgres", "mysql"];\nlet n = f(&["postgres", "my sql thing", "mssql", "oracle"]);\n'
    assert engine_lists(rs, "rust", table) == [1, 2, 4], engine_lists(rs, "rust", table)
    assert engine_lists('x = {"postgres": 1, "mysql": 2, "mssql": 3}\n', "py", table) == [1]
    assert engine_lists('# ["postgres", "mysql", "mssql"]\nx = 1  # postgres mysql mssql\n', "py", table) == []
    body = "{\n" + "".join(f"    let a{i} = seed_{{e}}({i});\n" for i in range(9)) + "}\n"
    files = {"tests/live/a_pg.rs": "fn crash_pg() " + body.replace("{e}", "pg"), "tests/live/a_mysql.rs": "fn crash_mysql() " + body.replace("{e}", "mysql"), "tests/live/c_mssql.rs": "fn other_mssql() { let x = 1; }\n"}
    total, crash, _ = copied_lines(files, table)
    assert (total, crash) == (11, 11), (total, crash)
    lone = {"tests/live/a_pg.rs": files["tests/live/a_pg.rs"], "tests/live/a_x.rs": "fn crash() " + body.replace("{e}", "pg")}
    assert copied_lines(lone, table)[0] == 0, "one engine is not a per-engine copy"
    assert sibling_families(["tests/live/live_cdc_mysql.rs", "tests/live/live_cdc_mssql.rs", "tests/live/live_init_mysql.rs"], table) == ["tests/live/live_cdc"]
    assert CELL_MACRO.findall("macro_rules! state_cells {\nmacro_rules! other {\n") == ["state_cells"]
    cols = ["postgres", "mysql", "mssql", "oracle"]
    bodies = {name: split_fns(f"fn {name}() {{ {code} }}")[0][3] for name, code in (("one", "run(E::Postgres);"), ("both", "match e { E::Postgres => a(), E::Mysql => b() }"))}
    none = lambda test: {"id": test, "varies": "none", "cell": {"test": test}}
    spread = {"id": "spread", "postgres": {"test": "one"}, **{c: {"na": "does not depend on the source engine"} for c in cols[1:]}}
    live = {"id": "live", **{c: {"test": "one"} for c in cols[:2]}, **{c: {"na": "no such type"} for c in cols[2:]}}
    prose, branches, _ = ledger_sites({"docs/a-matrix.yaml": {"engines": cols, "scenarios": [none("one"), none("both"), spread, live]}}, bodies, table)
    assert prose == 3, "a row of one live cell and prose na cells counts each na cell"
    assert len(branches) == 1 and "both" in branches[0], "a `varies: none` row whose body branches on engine is a site"
    generic = "fn cell<E: BatchEngine>(p: P) {}\nfn rig<S: ChunkedSource + Send>() {}\nfn get<T: FromCell>() {}\n// fn x<E: BatchEngine>\nlet s = \"fn y<E: BatchEngine>\";\n"
    assert axis_generic_fns(generic) == ["cell", "rig"], axis_generic_fns(generic)
    ledger = "scenarios:\n  - id: batch_crash_after_x\n    runners:\n      a: { na: \"refused\" }\n      b: { guarantee: G }\n  - id: other\n    c: { na: \"elsewhere\" }\n"
    assert phase_na_cells(ledger) == [4], phase_na_cells(ledger)
    print("harness_census self-test: ok")


def main(argv: list[str]) -> int:
    """Print the numbers as JSON; `--detail` lists their sites."""
    if argv == ["--self-test"]:
        self_test()
        return 0
    numbers, detail = measure()
    if argv == ["--detail"]:
        print("\n".join(detail))
    print(json.dumps(numbers, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
