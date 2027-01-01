"""Census of the hand-kept engine knowledge in the harness (ADR-0043 H9): what the one cell generator replaces.

Ten numbers, each measured over the tracked and untracked, not ignored, files of `tests/`, `crates/*/tests/` and `dev/` by this file alone (`engine_named_fns` over every tracked `.rs` and `.py` file), the ledger ones read from the coverage ledgers `docs/*-matrix.yaml`:

  cell_macros      `macro_rules!` cell generators under tests/ outside tests/offline: named `*cells`, `*cell` or `*axis`, or emitting a
                   test attribute (itself or through the macros it calls) over a `$(..)` repetition or from two or more call sites.
  engine_lists     innermost bracketed lists (`[..]`, `(..)`, and `{..}` in Python) and `A | B | C` chains naming three or more engines,
                   and each ledger row declared `varies: none` whose cited test body names two or more engines.
  sibling_families file stems that differ only by an engine word (`live_cdc_mysql`, `live_cdc_mssql`, ..), two or more engines each.
  copied_lines     lines beyond one copy of per-engine test fns in Rust under tests/: fns of any name whose bodies agree at multiset
                   token similarity >= 0.8 once engine words are normalised, of two or more engines, each taken from the fn name,
                   else the file stem, else the one engine its body names; `copied_crash_lines` is the crash, resume and recover subset.
  axis_generic_fns fns under tests/ generic over an engine axis trait (a type parameter bound by `*Engine` or `*Source`).
  phase_na_cells   `na:` cells of the `batch_crash_*` rows of docs/resilience-matrix.yaml: the runners the product refuses.
  prose_na_cells   `na` cells of a ledger row over three or more columns that holds at most one other cell: a row whose axis is not
                   its columns', written out by hand.
  engine_named_fns `fn` (Rust) and `def` (Python) names ending `_<engine>` in every tracked `.rs` and `.py` file outside a
                   `// @generated` region, the engine words read from the product's `SourceType::key_name` and
                   `ExportTarget::label` tables (design rules 20 and 24).
  hand_cells       `#[test]` fns under tests/ outside a `// @generated` region that a row of a `docs/*-matrix.yaml` keyed
                   `axis: SourceType` names under two or more engines: the engine cells no generator emits.

    python3 dev/pytools/harness_census.py            # the numbers as JSON
    python3 dev/pytools/harness_census.py --detail   # every counted site
    python3 dev/pytools/harness_census.py --self-test
"""

from __future__ import annotations

import collections
import fractions
import gc
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import NamedTuple

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dev.pytools import generated_regions  # noqa: E402
from dev.pytools.cycle_matrix import TARGET_TABLE, variants  # noqa: E402
from dev.pytools.engine_keys import ENGINE_TABLE, source_keys  # noqa: E402
from dev.pytools.ledger_cells import ledger_axis, row_cells, varies_over_nothing  # noqa: E402
from dev.pytools.workspace import product_src  # noqa: E402

BEGIN = generated_regions.SCENARIO_LIVE

ALIASES = {"postgresql": "postgres", "pg": "postgres", "sqlserver": "mssql", "mongodb": "mongo"}
SCOPE_DIRS = ("tests/", ":(glob)crates/*/tests/**", "dev/")
TEST_DIR = re.compile(r"(?:crates/[^/]+/)?tests/")
SKIPPED = ("tests/fixtures/", "dev/research/", "dev/spikes/", "dev/stand/stand.json", "dev/stand/registry.yaml", "dev/pytools/harness_census.py")
EXT = {".rs": "rust", ".py": "py", ".yaml": "yaml", ".yml": "yaml", ".json": "json", ".toml": "toml"}
CELL_MACRO = re.compile(r"^\s*macro_rules!\s+(\w*(?:cells?|axis))\b", re.M)
TEST_ATTRS = ("test", "rstest", "test_case")
SHORT_STRING = 48
CRATE_PREFIX = re.compile(r"^\^?crates/[\w-]+/")
CODE_LOCATION = re.compile(r"\.rs::")
REFEREE = re.compile(r"(?i:duckdb|no|warehouse|soak|release|rig)_?[oO]racle")
MIN_ENGINES = 3
MIN_BODY_LINES = 8
SIMILARITY = fractions.Fraction(4, 5)
CRASH = re.compile(r"crash|resume|recover")
PIECE = re.compile(r"[A-Z]?[a-z]+|[A-Z]+(?![a-z])|\d+")
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
FN_HEAD = re.compile(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)")
AXIS_GENERIC = re.compile(r"\bfn\s+(\w+)\s*<[^>{(]*?\w+\s*:\s*\w*(?:Engine|Source)\b")
LEDGER = "docs/resilience-matrix.yaml"
PHASE_ROW = re.compile(r"^  - id: batch_crash_\w+$")
NA_CELL = re.compile(r"^\s+\w+:\s*\{\s*na:")
MATRIX_GLOB = "docs/*-matrix.yaml"
TEST_FN = re.compile(r"^#\[test\]\n(?:#\[[^\n]*\]\n)*(?:pub(?:\(crate\))? )?fn (\w+)\(", re.M)
LEDGERS = "docs/*-matrix.yaml"
BODY_DIRS = ("src/", "crates/", "tests/")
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
        ("toml", r"(?!)", r"[A-Za-z_][A-Za-z0-9_]*", r"[0-9!$%&*+,\-./;<=>?@\\^`~]", r'"([^"]*)"', r"'([^']*)'"),
        ("json", r"(?!)", r"[A-Za-z_][A-Za-z0-9_]*", r"[0-9!#$%&*+,\-./;<=>?@\\^`~]", r'"((?:[^"\\]|\\.)*)"', r"'((?:[^'\\]|\\.)*)'"),
    )
}
YAML_MARKS = {
    yaml.FlowSequenceStartToken: ("open", "["),
    yaml.FlowMappingStartToken: ("open", "{"),
    yaml.FlowSequenceEndToken: ("close", "]"),
    yaml.FlowMappingEndToken: ("close", "}"),
    yaml.ValueToken: ("colon", ":"),
    yaml.FlowEntryToken: ("other", ","),
    yaml.BlockEntryToken: ("other", "-"),
}
YAML_TEXT = re.compile(r"(\n)|((?:(?<=\s)|\A)#[^\n]*)|([A-Za-z_][A-Za-z0-9_]*)|([\[({])|([\])}])|(\|)|(:)|(\S)")
_LEXED: dict[tuple[str, str], list[Tok]] = {}


def engines(root: Path = ROOT) -> dict[str, str]:
    """Every spelling of an engine word to its `SourceType` key name, read from the product's `key_name` table."""
    names = set(source_keys(root))
    return {**{n: n for n in names}, **{a: k for a, k in ALIASES.items() if k in names}}


class Tok(NamedTuple):
    """One token: kind (`open`, `close`, `word`, `str`, `pipe`, `colon`, `other`), text and 1-based line."""

    kind: str
    text: str
    line: int


def _step(text: str, i: int, line: int, lang: str, out: list[Tok]) -> tuple[int, int]:
    """One step of the per-character lexer at `i`: the next index and line, with any token appended to `out`."""
    n = len(text)
    hash_comment = lang in ("py", "toml")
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
            if text[j] == "\\" and lang != "toml":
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
    """Tokens of `text` with comments dropped and strings kept whole; `lang` is `rust`, `py`, `yaml`, `toml` or `json`."""
    key = (text, lang)
    if key not in _LEXED:
        paused = gc.isenabled()
        gc.disable()
        try:
            _LEXED[key] = _lex_yaml(text) if lang == "yaml" else _lex(text, lang)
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


def _lex_yaml(text: str) -> list[Tok]:
    """The tokens of a YAML file as PyYAML's scanner reads it; a file it cannot read raises `yaml.YAMLError`."""
    out: list[Tok] = []
    for t in yaml.scan(text, Loader=yaml.SafeLoader):
        line = t.start_mark.line + 1
        if type(t) in YAML_MARKS:
            out.append(Tok(*YAML_MARKS[type(t)], line))
        elif isinstance(t, yaml.ScalarToken) and t.style in ("'", '"'):
            out.append(Tok("str", t.value, line))
        elif isinstance(t, yaml.ScalarToken):
            raw = text[t.start_mark.index : t.end_mark.index]
            out += _yaml_text(raw, line) if t.plain else _yaml_text(raw.partition("\n")[2], line + 1)
    return out


def _yaml_text(raw: str, line: int) -> list[Tok]:
    """The tokens of an unquoted scalar that starts at `line`: a quote mark is plain text, and a bracket with no partner inside the scalar is dropped."""
    out: list[Tok] = []
    opened: list[int] = []
    lone: set[int] = set()
    for m in YAML_TEXT.finditer(raw):
        kind = m.lastindex
        if kind == 1:
            line += 1
        elif kind != 2:
            if kind == 4:
                opened.append(len(out))
            elif kind == 5 and opened:
                opened.pop()
            elif kind == 5:
                lone.add(len(out))
            out.append(Tok(KINDS[kind], m.group(), line))
    lone.update(opened)
    return [t for i, t in enumerate(out) if i not in lone]


def words_of(tok: Tok, table: dict[str, str]) -> set[str]:
    """The engines a word or short plain string names, by its camel and snake pieces; a path under `crates/<crate>/` is measured without that prefix, and a code location (`file.rs::fn`) names a place, not an engine axis; a test oracle (`duckdb_oracle`, `WarehouseOracle`) is not the Oracle engine."""
    if tok.kind == "str" and (CODE_LOCATION.search(tok.text) or len(CRATE_PREFIX.sub("", tok.text)) > SHORT_STRING or " " in tok.text):
        return set()
    if tok.kind not in ("word", "str"):
        return set()
    return {table[p] for p in (x.lower() for x in PIECE.findall(REFEREE.sub("", tok.text))) if p in table}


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


def near(a: collections.Counter, b: collections.Counter) -> bool:
    """Whether two token bags agree at multiset Jaccard `SIMILARITY` or more."""
    small, big = (a, b) if len(a) < len(b) else (b, a)
    inter = sum(min(v, big[k]) for k, v in small.items() if k in big)
    union = a.total() + b.total() - inter
    return inter * SIMILARITY.denominator >= union * SIMILARITY.numerator


def near_pairs(bags: list[collections.Counter]) -> list[set[int]]:
    """For each bag, every other bag it is `near`, found by prefix filtering over (token, occurrence) sets so no near pair is missed."""
    sets = [[(tok, k) for tok, count in bag.items() for k in range(count)] for bag in bags]
    freq = collections.Counter(e for s in sets for e in s)
    index: dict[tuple[str, int], list[int]] = collections.defaultdict(list)
    for i, s in enumerate(sets):
        s.sort(key=lambda e: (freq[e], e))
        keep = -(-len(s) * SIMILARITY.numerator // SIMILARITY.denominator)
        for e in s[: len(s) - keep + 1]:
            index[e].append(i)
    sizes = [len(s) for s in sets]
    out: list[set[int]] = [set() for _ in bags]
    seen: set[tuple[int, int]] = set()
    for members in index.values():
        for x, a in enumerate(members):
            for b in members[x + 1 :]:
                pair = (a, b) if a < b else (b, a)
                if pair in seen:
                    continue
                seen.add(pair)
                small, big = sorted((sizes[a], sizes[b]))
                if small * SIMILARITY.denominator >= big * SIMILARITY.numerator and near(bags[a], bags[b]):
                    out[a].add(b)
                    out[b].add(a)
    return out


def engine_of(text: str, table: dict[str, str]) -> str | None:
    """The one engine a name or path names, or None."""
    found = {table[p] for p in (x.lower() for x in PIECE.findall(text)) if p in table}
    return next(iter(found)) if len(found) == 1 else None


def body_engine(body: list[Tok], table: dict[str, str]) -> str | None:
    """The one engine the words and short strings of a body name, or None."""
    found = set().union(*(words_of(t, table) for t in body))
    return next(iter(found)) if len(found) == 1 else None


def stem_key(stem: str, table: dict[str, str]) -> str:
    """`stem` with its engine pieces dropped."""
    return "_".join(p for p in stem.split("_") if p.lower() not in table)


def copied_lines(files: dict[str, str], table: dict[str, str]) -> tuple[int, int, list[str]]:
    """(copied lines, of them crash/resume, one detail line per cluster) over Rust `files`; fns cluster by normalised body, whatever their names."""
    fns: list[tuple[str, str, int, collections.Counter, str | None]] = []
    for path, text in sorted(files.items()):
        stem = Path(path).stem
        for name, line, count, body in split_fns(text):
            if count >= MIN_BODY_LINES:
                eng = engine_of(name, table) or engine_of(stem, table) or body_engine(body, table)
                fns.append((path, name, count, normalised(body, table), eng))
    fns.sort(key=lambda m: (-m[2], m[0], m[1]))
    near_of = near_pairs([m[3] for m in fns])
    total = crash = 0
    detail = []
    taken: set[int] = set()
    for i, seed in enumerate(fns):
        if i in taken:
            continue
        ids = [i] + sorted(j for j in near_of[i] if j not in taken)
        taken |= set(ids)
        cluster = [fns[j] for j in ids]
        if len({m[4] for m in cluster if m[4]}) < 2:
            continue
        beyond = sum(m[2] for m in cluster) - max(m[2] for m in cluster)
        total += beyond
        hot = any(CRASH.search(m[0]) or CRASH.search(m[1]) for m in cluster)
        crash += beyond if hot else 0
        key = stem_key(seed[1], table)
        detail.append(f"copied {beyond} lines{' (crash/resume)' if hot else ''}: {key} x{len(cluster)} " + ", ".join(f"{m[0]}::{m[1]}" for m in cluster))
    return total, crash, detail


def macro_bodies(text: str) -> list[tuple[str, list[Tok]]]:
    """The name and token body of each `macro_rules!` definition in a Rust file, in order."""
    toks = lex(text, "rust")
    out: list[tuple[str, list[Tok]]] = []
    for i in range(len(toks) - 3):
        if toks[i].text != "macro_rules" or toks[i + 1].text != "!" or toks[i + 2].kind != "word" or toks[i + 3].kind != "open":
            continue
        depth = 0
        for j in range(i + 3, len(toks)):
            depth += (toks[j].kind == "open") - (toks[j].kind == "close")
            if depth == 0:
                out.append((toks[i + 2].text, toks[i + 3 : j + 1]))
                break
    return out


def calls_in(toks: list[Tok]) -> collections.Counter:
    """How many times each `name!(..)` macro is called in `toks`."""
    return collections.Counter(toks[i].text for i in range(len(toks) - 2) if toks[i].kind == "word" and toks[i + 1].text == "!" and toks[i + 2].kind == "open")


def emits_test_attr(body: list[Tok]) -> bool:
    """Whether a macro body writes a test attribute (`#[test]`, `#[tokio::test]`, `#[rstest]`, `#[test_case(..)]`)."""
    for i in range(len(body) - 2):
        if body[i].text == "#" and body[i + 1].text == "[":
            j = i + 2
            while j + 2 < len(body) and body[j].kind == "word" and body[j + 1].kind == "colon" and body[j + 2].kind == "colon":
                j += 3
            if body[j].kind == "word" and body[j].text in TEST_ATTRS:
                return True
    return False


def cell_macros(files: dict[str, str]) -> list[str]:
    """`name: path` of each cell generator definition in Rust `files`: named `*cells`, `*cell` or `*axis`, or emitting a test, itself or through the macros it calls, once per value of a `$(..)` repetition or per call at two or more sites."""
    defs: list[tuple[str, str, list[Tok]]] = []
    calls: collections.Counter = collections.Counter()
    for path, text in sorted(files.items()):
        defs += [(path, name, body) for name, body in macro_bodies(text)]
        calls += calls_in(lex(text, "rust"))
    emits = {name for _, name, body in defs if emits_test_attr(body)}
    grew = True
    while grew:
        grew = False
        for _, name, body in defs:
            if name not in emits and any(c in emits for c in calls_in(body)):
                emits.add(name)
                grew = True
    inner = collections.Counter()
    for _, name, body in defs:
        inner[name] += calls_in(body)[name]
    out = []
    for path, name, body in sorted(defs, key=lambda d: (d[0], d[1])):
        repeats = any(body[i].text == "$" and body[i + 1].text == "(" for i in range(len(body) - 1))
        if CELL_MACRO.match(f"macro_rules! {name}") or name in emits and (repeats or calls[name] - inner[name] >= 2):
            out.append(f"{name}: {path}")
    return out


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


def engine_axis_names(matrices: dict[str, str]) -> set[str]:
    """The `test:` names of every row of an `axis: SourceType` matrix that names two or more engine cells."""
    names: set[str] = set()
    for text in matrices.values():
        doc = yaml.safe_load(text)
        if doc.get("axis") != "SourceType":
            continue
        for row in doc.get("scenarios") or []:
            tests = {c["test"] for k, c in row.items() if k in doc["engines"] and isinstance(c, dict) and c.get("test")}
            if len(tests) >= 2:
                names |= tests
    return names


def hand_cells(rust: dict[str, str], names: set[str]) -> list[str]:
    """`path::fn` of each `#[test]` fn outside a generated region whose name is in `names`."""
    return [f"{p}::{n}" for p, text in sorted(rust.items()) for n in TEST_FN.findall(generated_regions.strip(text)) if n in names]


def engine_words(root: Path = ROOT) -> set[str]:
    """The key name of every `SourceType` and the label of every `ExportTarget`, read from the product's tables."""
    return {*source_keys(root), *variants(root, TARGET_TABLE)}


def engine_named_fns(files: dict[str, str], words: set[str]) -> list[str]:
    """`path::name` of each Rust `fn` and Python `def` named `<anything>_<engine>`, outside a `// @generated` region."""
    alt = "|".join(sorted(re.escape(w) for w in words))
    heads = {".rs": re.compile(rf"fn (\w+_(?:{alt}))\b"), ".py": re.compile(rf"def (\w+_(?:{alt}))\b")}
    return [
        f"{p}::{n}"
        for p, text in sorted(files.items())
        for n in heads[Path(p).suffix].findall(generated_regions.strip(text) if p.endswith(".rs") else text)
    ]


def fn_scope(root: Path = ROOT) -> list[str]:
    """Tracked and untracked, not ignored, present `.rs` and `.py` files of the tree; every product source root of the workspace must hold one."""
    git = ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"]
    out = subprocess.run(git, cwd=root, capture_output=True, text=True, check=True).stdout.split("\0")
    paths = sorted({p for p in out if p and Path(p).suffix in (".rs", ".py") and (root / p).is_file()})
    empty = [r for r in product_src(root) if not any(p.startswith(r) for p in paths)]
    if empty:
        raise SystemExit(f"harness_census: no .rs file under {empty}; the engine-named fn count would see nothing there")
    return paths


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
        axis = ledger_axis(path, doc)
        for row in doc.get("scenarios") or []:
            cells = row_cells(columns, row, axis)
            if varies_over_nothing(row):
                test = cells[0][1].get("test")
                named = set().union(*(words_of(t, table) for t in bodies.get(test, [])))
                if len(named) >= 2:
                    branches.append(f"engine branch under `varies: none`: {path} {row['id']} cites {test}, naming {sorted(named)}")
                continue
            na = [c for c, cell in cells if "na" in cell]
            if len(columns) >= MIN_ENGINES and na and len(cells) - len(na) <= 1:
                prose += len(na)
                detail.append(f"prose na: {path} {row['id']} x{len(na)}")
    return prose, branches, detail


def test_bodies(read, names: set[str]) -> dict[str, list[Tok]]:
    """The body tokens of each Rust fn in `names` under src/, crates/ and tests/; a name defined twice keeps both bodies."""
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


def in_scope(root: Path = ROOT) -> list[str]:
    """Tracked and untracked, not ignored, present files under the scoped directories that are not fixtures, research or the registry's own views."""
    git = ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *SCOPE_DIRS]
    out = subprocess.run(git, cwd=root, capture_output=True, text=True, check=True).stdout.split("\0")
    return sorted({p for p in out if p and not p.startswith(SKIPPED) and Path(p).suffix in EXT and (root / p).is_file()})


def measure(
    read=lambda p: (ROOT / p).read_text(errors="replace"),
    paths: list[str] | None = None,
    table: dict[str, str] | None = None,
    ledgers: dict[str, dict] | None = None,
    bodies: dict[str, list[Tok]] | None = None,
    matrices: list[str] | None = None,
    fn_files: dict[str, str] | None = None,
    words: set[str] | None = None,
) -> tuple[dict[str, int], list[str]]:
    """The numbers and the sites behind them."""
    table = table or engines()
    paths = in_scope() if paths is None else paths
    detail: list[str] = []
    lists = 0
    rust: dict[str, str] = {}
    for p in paths:
        text = read(p)
        lang = EXT[Path(p).suffix]
        if lang == "rust" and TEST_DIR.match(p):
            rust[p] = text
        try:
            sites = engine_lists(text, lang, table)
        except yaml.YAMLError as e:
            raise SystemExit(f"harness_census: {p} is not YAML, so its lists cannot be counted: {e}") from e
        for line in sites:
            lists += 1
            detail.append(f"engine list: {p}:{line}")
    macros = cell_macros({p: t for p, t in rust.items() if not p.startswith("tests/offline/")})
    detail += [f"cell macro {m}" for m in macros]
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
    matrices = sorted(str(p.relative_to(ROOT)) for p in ROOT.glob(MATRIX_GLOB)) if matrices is None else matrices
    hand = hand_cells(rust, engine_axis_names({m: read(m) for m in matrices}))
    detail += [f"hand cell: {h}" for h in hand]
    fns = engine_named_fns({p: read(p) for p in fn_scope()} if fn_files is None else fn_files, engine_words() if words is None else words)
    detail += [f"engine-named fn: {f}" for f in fns]
    return {
        "cell_macros": len(macros),
        "engine_lists": lists + len(branches),
        "sibling_families": len(families),
        "copied_lines": total,
        "copied_crash_lines": crash,
        "axis_generic_fns": len(generic),
        "phase_na_cells": len(na),
        "prose_na_cells": prose,
        "hand_cells": len(hand),
        "engine_named_fns": len(fns),
    }, detail


def self_test() -> None:
    """The scanner counts lists, chains, copies, cell generators and untracked files, and skips what it must."""
    table = {"postgres": "postgres", "mysql": "mysql", "mssql": "mssql", "oracle": "oracle", "pg": "postgres"}
    rs = 'const A: [&str; 3] = ["postgres", "mysql", "mssql"];\nfn f(e: E) -> bool { matches!(e, E::Postgres | E::Mysql | E::Oracle) }\nconst B: [&str; 2] = ["postgres", "mysql"];\nlet n = f(&["postgres", "my sql thing", "mssql", "oracle"]);\n'
    assert engine_lists(rs, "rust", table) == [1, 2, 4], engine_lists(rs, "rust", table)
    assert engine_lists('x = {"postgres": 1, "mysql": 2, "mssql": 3}\n', "py", table) == [1]
    assert engine_lists('# ["postgres", "mysql", "mssql"]\nx = 1  # postgres mysql mssql\n', "py", table) == []
    yaml_text = "engines: [postgres, mysql, mssql]\n# [postgres, mysql, mssql]\nby: {postgres: 1, mysql: 2, mssql: 3}\n"
    assert engine_lists(yaml_text, "yaml", table) == [1], engine_lists(yaml_text, "yaml", table)
    assert engine_lists('const L: &[&str] = &["mssql/a.rs::f", "mysql/b.rs::g", "oracle/c.rs::h"];\nconst F: &[&str] = &["mssql/a.rs", "mysql/b.rs", "oracle/c.rs"];\n', "rust", table) == [2], "a ledger of code locations is no engine list, a list of per-engine files is one"
    assert engine_lists("f(rig.duckdb_oracle(), Postgres, Mysql);\ng(Oracle, Postgres, Mysql);\n", "rust", table) == [2], "a test oracle is not the Oracle engine"
    for text, want in (
        ("a: the run's own work\nb: [postgres, mysql, mssql]\n", [2]),
        ("a: the run's own work\nb: [postgres, mysql, mssql]\nc: the run's end\n", [2]),
        ("a: 1) one (two\nb: [postgres, mysql, mssql]\n", [2]),
        ("a: postgres | mysql | mssql\n", [1]),
        ("a: |\n  for e in [postgres, mysql, mssql]\n  # [postgres, mysql, mssql]\n", [2]),
        ("a: 'for [postgres, mysql, mssql]'\n", []),
    ):
        assert engine_lists(text, "yaml", table) == want, (text, engine_lists(text, "yaml", table))
    try:
        engine_lists('a: "no end\n', "yaml", table)
        raise AssertionError("a YAML file that does not parse must refuse, not scan nothing")
    except yaml.YAMLError:
        pass
    assert engine_lists('a = ["postgres", "mysql", "mssql"]\n', "toml", table) == [1]
    json_text = '{"engines": ["postgres", "mysql", "mssql"],\n "by": {"postgres": 1, "mysql": 2, "mssql": 3}}\n'
    assert engine_lists(json_text, "json", table) == [1], engine_lists(json_text, "json", table)

    def body(line: str, e: str, lead: str = "") -> str:
        """A fn body of nine numbered `line`s for engine `e`, after `lead`."""
        return "{\n" + lead.replace("{e}", e) + "".join("    " + line.replace("{e}", e).replace("{i}", str(i)) + "\n" for i in range(9)) + "}\n"

    seed = "let a{i} = seed_{e}({i});"
    load = 'let b{i} = load_{e}({i}, "x");'
    files = {
        "tests/live/a_pg.rs": "fn crash_pg() " + body(seed, "pg"),
        "tests/live/a_mysql.rs": "fn crash_mysql() " + body(seed, "mysql"),
        "tests/live/b_pg.rs": "fn load_pg() " + body(load, "pg"),
        "tests/live/b_mssql.rs": "fn load_mssql() " + body(load, "mssql"),
        "tests/live/c_mssql.rs": "fn other_mssql() { let x = 1; }\n",
    }
    total, crash, _ = copied_lines(files, table)
    assert (total, crash) == (22, 11), (total, crash)
    emitted = {path: f"{BEGIN}\n{text}// @generated end\n" for path, text in files.items()}
    assert copied_lines(emitted, table)[:2] == (22, 11), "a copy the generator emits is still counted"
    lone = {"tests/live/a_pg.rs": files["tests/live/a_pg.rs"], "tests/live/a_x.rs": "fn crash() " + body(seed, "pg")}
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
    rig = "    let rig = Rig::{e}();\n"
    step = 'let s{i} = rig.step({i}, "window");'
    renamed = {"tests/live/window.rs": "fn crash_recovers_one() " + body(step, "postgres", rig) + "fn crash_recovers_two() " + body(step, "mysql", rig)}
    assert copied_lines(renamed, table)[:2] == (12, 12), "copies renamed apart with the engine only in the body are counted"
    plain = {"tests/live/left.rs": "fn window_holds() " + body(step, "postgres", rig), "tests/live/right.rs": "fn window_holds() " + body(step, "mssql", rig)}
    assert copied_lines(plain, table)[:2] == (12, 0), "one fn name in two files with no engine in their names is counted"
    both = "    let rig = Rig::{e}();\n    let other = Rig::oracle();\n"
    mixed = {"tests/live/left.rs": "fn window_holds() " + body(step, "postgres", both), "tests/live/right.rs": "fn window_holds() " + body(step, "mssql", both)}
    assert copied_lines(mixed, table)[0] == 0, "a body naming two engines names none"

    per_engine = "macro_rules! per_engine {\n    ($($name:ident => $e:ident),+) => {\n        $(#[test] fn $name() { run(E::$e); })+\n    };\n}\n"
    via_leaf = "macro_rules! leaf {\n    ($name:ident) => { #[tokio::test] async fn $name() {} };\n}\nmacro_rules! fan {\n    ($($name:ident),+) => { $(leaf!($name);)+ };\n}\n"
    twice = "macro_rules! one {\n    ($name:ident, $e:ident) => { #[test] fn $name() { run(E::$e); } };\n}\none!(a, Postgres);\none!(b, Mysql);\n"
    once = "macro_rules! single {\n    () => { #[test] fn only() {} };\n}\nsingle!();\n"
    no_test = "macro_rules! labelled {\n    ($($v:ident),+) => { enum L { $($v),+ } };\n}\nmacro_rules! state_cells {\n    () => {};\n}\n"
    macro_files = {"tests/live/p.rs": per_engine, "tests/live/l.rs": via_leaf, "tests/live/t.rs": twice, "tests/live/o.rs": once, "tests/live/n.rs": no_test}
    found = cell_macros(macro_files)
    assert found == ["fan: tests/live/l.rs", "state_cells: tests/live/n.rs", "per_engine: tests/live/p.rs", "one: tests/live/t.rs"], found
    copy = {"tests/common/cells.rs": "macro_rules! cells {\n    () => {};\n}\n", "tests/live/zz.rs": "macro_rules! cells {\n    () => {};\n}\n"}
    assert cell_macros(copy) == ["cells: tests/common/cells.rs", "cells: tests/live/zz.rs"], cell_macros(copy)
    twin = "mod a {\n" + per_engine + "}\nmod b {\n" + per_engine + "}\n"
    assert cell_macros({"tests/live/w.rs": twin}) == ["per_engine: tests/live/w.rs"] * 2, cell_macros({"tests/live/w.rs": twin})

    scoped = {
        "tests/live/m.rs": per_engine,
        "tests/offline/o.rs": "macro_rules! o_cells {\n    () => {};\n}\n" + files["tests/live/a_pg.rs"] + files["tests/live/a_mysql.rs"].replace("crash_mysql", "crash_mysql_offline"),
        "dev/tool/x.rs": files["tests/live/b_pg.rs"] + files["tests/live/b_mssql.rs"],
        "tests/live/x.py": "ENGINES = ['postgres', 'mysql', 'mssql']\n",
        "dev/m.yaml": yaml_text,
        "dev/m.json": json_text,
    }
    fns = {
        "tests/live/a.rs": "#[test]\nfn one_postgres() {}\npub async fn two_mysql() {}\nfn postgres_helper() {}\nfn plain() {}\n" + BEGIN + "\nfn gen_postgres() {}\n// @generated end\nfn after_mysql() {}\n",
        "dev/tool.py": "def run_postgres():\n    pass\n\n\ndef run_mongo():\n    pass\n\n\n# fn in_a_py_comment_mysql\n",
        "crates/a/src/lib.rs": "fn check_oracle() {}\n",
    }
    got = engine_named_fns(fns, {"postgres", "mysql", "oracle"})
    assert got == ["crates/a/src/lib.rs::check_oracle", "dev/tool.py::run_postgres", "tests/live/a.rs::one_postgres", "tests/live/a.rs::two_mysql", "tests/live/a.rs::after_mysql"], got
    assert engine_named_fns({"tests/live/a.rs": "" + BEGIN + "\nfn gen_postgres() {}\n"}, {"postgres"}) == ["tests/live/a.rs::gen_postgres"], "an unclosed generated region hides nothing"
    numbers, _ = measure(read=lambda p: scoped.get(p, ""), paths=sorted(scoped), table=table, ledgers={}, bodies={}, matrices=[], fn_files=fns, words={"postgres", "mysql", "oracle"})
    want = {"cell_macros": 1, "engine_lists": 3, "sibling_families": 0, "copied_lines": 11, "copied_crash_lines": 11, "axis_generic_fns": 0, "phase_na_cells": 0, "prose_na_cells": 0, "hand_cells": 0, "engine_named_fns": 5}
    assert numbers == want, numbers

    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        git = lambda *a: subprocess.run(["git", *a], cwd=root, check=True, capture_output=True)  # noqa: E731
        git("init", "-q")
        for rel in ("tests/live/kept.rs", "tests/live/new.rs", "tests/live/gone.rs", "tests/live/ignored.rs", "tests/fixtures/f.rs", "crates/a/tests/moved.rs", "dev/x.txt"):
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text("fn f() {}\n")
        (root / ".gitignore").write_text("ignored.rs\n")
        git("add", "tests/live/kept.rs", "tests/live/gone.rs")
        (root / "tests/live/gone.rs").unlink()
        assert in_scope(root) == ["crates/a/tests/moved.rs", "tests/live/kept.rs", "tests/live/new.rs"], in_scope(root)
        (root / "Cargo.toml").write_text('[package]\nname = "t"\n\n[workspace]\nmembers = ["."]\n')
        try:
            fn_scope(root)
            raise AssertionError("a product source root with no .rs file must refuse, not scan nothing")
        except SystemExit:
            pass
        (root / "src").mkdir()
        (root / "src/lib.rs").write_text("fn f() {}\n")
        assert fn_scope(root) == ["crates/a/tests/moved.rs", "src/lib.rs", "tests/fixtures/f.rs", "tests/live/kept.rs", "tests/live/new.rs"], fn_scope(root)
        (root / ENGINE_TABLE).parent.mkdir(parents=True)
        (root / ENGINE_TABLE).write_text('impl SourceType {\n    pub(crate) fn key_name(self) -> &\'static str {\n        match self {\n            SourceType::Pg => "postgres",\n            SourceType::My => "mysql",\n        }\n    }\n}\n')
        assert source_keys(root) == ("postgres", "mysql"), source_keys(root)
        assert engines(root) == {"postgres": "postgres", "mysql": "mysql", "postgresql": "postgres", "pg": "postgres"}, engines(root)
        unclosed = 'impl SourceType {\n    pub(crate) fn key_name(self) -> &\'static str {\n        match self {\n            SourceType::Pg => "postgres",\n}\nfn other() -> &\'static str { match x { SourceType::My => "mysql" } }\n'
        for bad in ("pub enum SourceType { Pg }\n", unclosed):
            (root / ENGINE_TABLE).write_text(bad)
            try:
                source_keys(root)
            except ValueError:
                pass
            else:
                raise AssertionError(f"an engine table with no closed key_name is accepted: {bad!r}")
    generic = "fn cell<E: BatchEngine>(p: P) {}\nfn rig<S: ChunkedSource + Send>() {}\nfn get<T: FromCell>() {}\n// fn x<E: BatchEngine>\nlet s = \"fn y<E: BatchEngine>\";\n"
    assert axis_generic_fns(generic) == ["cell", "rig"], axis_generic_fns(generic)
    ledger = "scenarios:\n  - id: batch_crash_after_x\n    runners:\n      a: { na: \"refused\" }\n      b: { guarantee: G }\n  - id: other\n    c: { na: \"elsewhere\" }\n"
    assert phase_na_cells(ledger) == [4], phase_na_cells(ledger)
    matrix = (
        "axis: SourceType\nengines: [postgres, mysql]\nscenarios:\n  - id: two\n    postgres: { test: two_postgres }\n    mysql: { test: two_mysql }\n"
        "  - id: one\n    postgres: { test: one_postgres }\n    mysql: { na: x }\n"
    )
    names = engine_axis_names({"docs/a-matrix.yaml": matrix, "docs/b-matrix.yaml": matrix.replace("SourceType", "ExportTarget").replace("two_", "t_")})
    assert names == {"two_postgres", "two_mysql"}, names
    cells = '#[test]\n#[ignore = "x"]\nfn two_postgres() {}\n#[test]\nfn one_postgres() {}\n'
    region = "" + BEGIN + "\n\n#[test]\nfn two_mysql() {}\n// @generated end\n"
    assert hand_cells({"tests/live/a.rs": cells + region}, names) == ["tests/live/a.rs::two_postgres"], hand_cells({"tests/live/a.rs": cells + region}, names)
    print("harness_census self-test: ok")


def main(argv: list[str]) -> int:
    """Print the numbers as JSON; `--detail` lists their sites."""
    if argv == ["--self-test"]:
        self_test()
        return 0
    tied = generated_regions.foreign(ROOT, {})
    if tied:
        print(f"a generated region is no generator's, so it is not left out of any count: {tied}", file=sys.stderr)
        return 1
    numbers, detail = measure()
    if argv == ["--detail"]:
        print("\n".join(detail))
    print(json.dumps(numbers, sort_keys=True))
    return 0


if __name__ == "__main__":
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
