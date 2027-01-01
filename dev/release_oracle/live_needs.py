"""What each live test needs that a hosted runner does not hold, read from the Rust call graph under it.

A function that names `Need::<Variant>` (tests/common/mod.rs) carries that need; a test needs what any function it calls, through
tests/common and its own module, carries. The gate places a test in the devbox half when one of its needs is one the hosted runner lacks.
"""

from __future__ import annotations

import functools
import re
from dataclasses import dataclass
from pathlib import Path

from .core import ROOT

NEED_ENUM = re.compile(r"pub enum Need \{(.*?)\n\}", re.S)
NEED_USE = re.compile(r"\bNeed::([A-Z][A-Za-z]*)\b")
VARIANT_USE = re.compile(r"\b([A-Z][A-Za-z0-9_]*)::([A-Z][A-Za-z0-9_]*)\b")
#: A variant a value is tested against: the pattern of an arm, of `let` or of `matches!`, and an operand of `==` or `!=`.
VARIANT_TEST = re.compile(r"(?:(?<=[{},;])|(?<=\|))[^{},;=]*=>|\blet\s+[^=;{]*?=(?!=)|\bmatches!\s*\((?:[^();]|\([^()]*\))*\)|[=!]=\s*(?:[a-z_]+::)*[A-Z]\w*::[A-Z]\w*|\b[A-Z]\w*::[A-Z]\w*\s*[=!]=")
FN_HEAD = re.compile(r"\bfn\s+([a-z_][a-z0-9_]*)")
IMPL_HEAD = re.compile(r"\bimpl\b(?:\s*<[^{>]*>)?\s+(?:[^{;]*?\bfor\s+)?&?([A-Z][A-Za-z0-9_]*)[^{;]*\{")
CALL = re.compile(r"(?:(?P<pre>\.|::)\s*)?\b(?P<name>[a-z_][a-z0-9_]*)\s*(?:::\s*<[^>()]*>)?\s*\(")
USE_LINE = re.compile(r"^use (?:crate|super)::([a-z0-9_]+)::(?:\{([^}]*)\}|([a-z0-9_]+));", re.M)
LITERAL_START = re.compile(r"""//|/\*|"|'|(?<!\w)b?r(?P<hashes>#*)\"""")
COMMENT_EDGE = re.compile(r"/\*|\*/")
STRING_BODY = re.compile(r'(?:[^"\\]|\\.)*', re.S)
CHAR_LITERAL = re.compile(r"'(?:\\.[^']*?|[^\\'])'")
NOT_NEWLINE = re.compile(r"[^\n]")
CONVERSION_ARM = re.compile(r"\s*([A-Z][A-Za-z0-9_]*)::([A-Z][A-Za-z0-9_]*)\s*")
KEYWORDS = frozenset({"if", "while", "for", "match", "fn", "return", "loop", "in", "else", "let", "mut", "move", "unsafe", "as", "ref", "where", "impl", "dyn", "pub", "crate", "super", "self"})


@functools.cache
def blank(text: str) -> str:
    """`text` with comments and the insides of string and char literals turned to spaces, newlines and length kept."""
    out, i, n = [], 0, len(text)
    while i < n:
        m = LITERAL_START.search(text, i)
        if m is None:
            out.append(text[i:])
            break
        k, tok = m.start(), m.group()
        out.append(text[i:k])
        if tok == "//":
            j = text.find("\n", k)
            j = n if j < 0 else j
            out.append(" " * (j - k))
        elif tok == "/*":
            depth, j = 1, k + 2
            while j < n and depth:
                d = COMMENT_EDGE.search(text, j)
                if d is None:
                    j = n
                    break
                depth, j = depth + (1 if d.group() == "/*" else -1), d.end()
            out.append(NOT_NEWLINE.sub(" ", text[k:j]))
        elif tok == '"':
            j = STRING_BODY.match(text, k + 1).end()
            if j < n and text[j] == "\\":
                j = n + 1
            out.append('"' + NOT_NEWLINE.sub(" ", text[k + 1:j]) + '"')
            j += 1
        elif tok == "'":
            c = CHAR_LITERAL.match(text, k)
            j = c.end() if c else k + 1
            out.append(" " * (j - k) if c else "'")
        else:
            end = text.find('"' + m["hashes"], m.end())
            j = n if end < 0 else end + 1 + len(m["hashes"])
            out.append(NOT_NEWLINE.sub(" ", text[k:j]))
        i = j
    return "".join(out)


IDENT_CHARS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_")


def _trailing_ident(code: str, end: int) -> str:
    """The identifier that ends `code[:end]`, trailing whitespace skipped; empty when none does."""
    j = end
    while j > 0 and code[j - 1].isspace():
        j -= 1
    i = j
    while i > 0 and code[i - 1] in IDENT_CHARS:
        i -= 1
    return code[i:j]


def _match_brace(code: str, i: int) -> int:
    """The index just past the `}` that closes the `{` at `i`."""
    depth, j = 0, i
    while j < len(code):
        depth += (code[j] == "{") - (code[j] == "}")
        j += 1
        if not depth:
            break
    return j


@dataclass(frozen=True, eq=False)
class Fn:
    """One function of the live suite: its file, the type whose `impl` holds it, whether it takes `self`, and its blanked body."""

    file: str
    name: str
    owner: str | None
    has_self: bool
    body: str

    @functools.cached_property
    def variants(self) -> frozenset[tuple[str, str]]:
        """The `Enum::Variant` pairs the body names as values; one it only tests a value against is not named."""
        return frozenset(VARIANT_USE.findall(VARIANT_TEST.sub(" ", self.body)))

    @functools.cached_property
    def need_uses(self) -> frozenset[str]:
        """The `Need` variants the body names."""
        return frozenset(NEED_USE.findall(self.body))

    @functools.cached_property
    def arms(self) -> list[tuple[int, int, frozenset[tuple[str, str]]]]:
        """The match arms of the body, read once."""
        return arms(self.body)


def fn_bodies(code: str) -> list[tuple[re.Match[str], int, int]]:
    """Every `fn` of the blanked `code` that has a body: its head, where the `{` of the body is and where the body ends; a declaration without a body is skipped."""
    out = []
    for m in FN_HEAD.finditer(code):
        i = m.end()
        while i < len(code) and code[i] not in "{;":
            i += 1
        if i < len(code) and code[i] == "{":
            out.append((m, i, _match_brace(code, i)))
    return out


def functions(file: str, text: str) -> list[Fn]:
    """Every `fn` of `text` that has a body, with the `impl` type around it."""
    code = blank(text)
    impls = [(m.end() - 1, _match_brace(code, m.end() - 1), m.group(1)) for m in IMPL_HEAD.finditer(code)]
    out = []
    for m, i, end in fn_bodies(code):
        owner = None
        for s, e, ty in impls:
            if s < m.start() < e:
                owner = ty
        out.append(Fn(file, m.group(1), owner, bool(re.search(r"\bself\b", code[m.end():i])), code[i:end]))
    return out


def need_variants(root: Path = ROOT) -> list[str]:
    """The `Need` variants tests/common/mod.rs declares."""
    m = NEED_ENUM.search(blank((root / "tests" / "common" / "mod.rs").read_text()))
    return re.findall(r"\b([A-Z][A-Za-z]*)\b", m.group(1)) if m else []


def arms(body: str) -> list[tuple[int, int, frozenset[tuple[str, str]]]]:
    """Every match arm of `body` as (start, end, the `Enum::Variant` pairs its pattern names); a pattern naming none is a wildcard."""
    out = []
    for m in re.finditer(r"=>", body):
        k = m.start()
        while k > 0 and body[k - 1] not in ",{};":
            k -= 1
        alts = frozenset(VARIANT_USE.findall(body[k:m.start()]))
        i = m.end()
        while i < len(body) and body[i].isspace():
            i += 1
        if i < len(body) and body[i] == "{":
            end = _match_brace(body, i)
        else:
            depth, end = 0, i
            while end < len(body):
                ch = body[end]
                if ch in "([{":
                    depth += 1
                elif ch in ")]}":
                    if depth == 0:
                        break
                    depth -= 1
                elif ch == "," and depth == 0:
                    break
                end += 1
        out.append((m.end(), end, alts))
    return out


class Graph:
    """The functions of tests/common and tests/live, their call edges and the needs each carries."""

    def __init__(self, sources: dict[str, str]):
        self.fns: list[Fn] = []
        for f, text in sources.items():
            self.fns += functions(f, text)
        self.by_name: dict[str, list[Fn]] = {}
        for fn in self.fns:
            self.by_name.setdefault(fn.name, []).append(fn)
        self.imports: dict[str, dict[str, str]] = {}
        for f, text in sources.items():
            self.imports[f] = {}
            for mod, group, single in USE_LINE.findall(blank(text)):
                for name in re.findall(r"[a-z0-9_]+", group or single):
                    if f"live/{mod}" in sources:
                        self.imports[f][name] = f"live/{mod}"
        self._edges: dict[Fn, list[tuple[Fn, tuple]]] = {}

    def resolve(self, caller: Fn, name: str, method: bool, qual: str | None, bare: bool = False) -> list[Fn]:
        """The functions a call to `name` can mean from `caller`: `Type::name` means that type's `impl`, `.name` a method, a `bare` name a free function and never one of an `impl`; the caller's file shadows an import, an import shadows tests/common."""
        cands = self.by_name.get(name, [])
        if bare:
            cands = [c for c in cands if c.owner is None]
        if qual is not None:
            typed = [c for c in cands if c.owner == (caller.owner if qual == "Self" else qual)]
            if typed:
                return typed
        for pool in (
            [c for c in cands if c.file == caller.file],
            [c for c in cands if c.file == self.imports[caller.file].get(name)],
            [c for c in cands if c.file.startswith("common/")],
        ):
            hit = [c for c in pool if c.has_self == method]
            if hit:
                return hit
        return []

    def edges(self, fn: Fn) -> list[tuple[Fn, tuple]]:
        """(callee, guards) for every call in `fn`, a guard being the `Enum::Variant` pairs of an enclosing match arm."""
        if fn in self._edges:
            return self._edges[fn]
        spans = fn.arms
        out = []
        for m in CALL.finditer(fn.body):
            name = m["name"]
            if name in KEYWORDS:
                continue
            qual = None
            if m["pre"] == "::":
                q = _trailing_ident(fn.body, m.start())
                qual = q if q[:1].isupper() else None
            guards = tuple(a for s, e, a in spans if s <= m.start() < e and a)
            out += [(c, guards) for c in self.resolve(fn, name, m["pre"] == ".", qual, not m["pre"]) if c is not fn]
        self._edges[fn] = out
        return out

    def needs(self, root: Fn) -> frozenset[str]:
        """The needs `root` carries over the calls its own naming of enum variants leaves reachable.

        A match arm whose pattern names `Enum::Variant` is skipped when `root`, or a function of tests/live that it calls, names some other variant of that enum and not this one; a reachable conversion adds the variants it yields from the named ones.
        """
        local, stack = {root}, [root]
        while stack:
            for callee, _ in self.edges(stack.pop()):
                if callee.file.startswith("live/") and callee not in local:
                    local.add(callee)
                    stack.append(callee)
        mentioned = frozenset().union(*(f.variants for f in local))
        while True:
            got, seen = self._reach(root, mentioned)
            implied = mentioned.union(*(self.converted(fn, mentioned) for fn in seen))
            if implied == mentioned:
                return frozenset(got)
            mentioned = implied

    def _reach(self, root: Fn, mentioned: frozenset[tuple[str, str]]) -> tuple[set[str], set[Fn]]:
        """The needs and the functions reachable from `root` over the arms `mentioned` leaves open."""
        enums = {e for e, _ in mentioned}
        got: set[str] = set()
        seen, stack = {root}, [root]
        while stack:
            fn = stack.pop()
            got |= fn.need_uses
            for callee, guards in self.edges(fn):
                if callee not in seen and all(any(e not in enums or (e, v) in mentioned for e, v in alts) for alts in guards):
                    seen.add(callee)
                    stack.append(callee)
        return got, seen

    def converted(self, fn: Fn, mentioned: frozenset[tuple[str, str]]) -> frozenset[tuple[str, str]]:
        """The variants `fn` yields from `mentioned` when it is a conversion: a body that calls nothing and whose every arm is `Enum::Variant => Enum::Variant`."""
        spans = fn.arms
        if not spans or self.edges(fn):
            return frozenset()
        out: set[tuple[str, str]] = set()
        for s, e, alts in spans:
            yields = CONVERSION_ARM.fullmatch(fn.body[s:e])
            if not alts or yields is None:
                return frozenset()
            if alts & mentioned:
                out.add((yields[1], yields[2]))
        return frozenset(out)


def sources_of(root: Path) -> dict[str, str]:
    """The suite's sources keyed `common/<path under tests/common>` and `live/<module>`."""
    out = {f"common/{p.relative_to(root / 'tests' / 'common')}": p.read_text() for p in sorted((root / "tests" / "common").rglob("*.rs"))}
    out |= {f"live/{p.stem}": p.read_text() for p in sorted((root / "tests" / "live").glob("*.rs"))}
    return out


def test_needs(root: Path = ROOT, sources: dict[str, str] | None = None) -> dict[tuple[str, str], frozenset[str]]:
    """(module, fn) -> the needs of every free fn of tests/live, closed over the calls it makes; `sources` replaces the files read."""
    graph = Graph(sources if sources is not None else sources_of(root))
    result: dict[tuple[str, str], frozenset[str]] = {}
    for fn in graph.fns:
        if fn.file.startswith("live/") and fn.owner is None:
            key = (fn.file.removeprefix("live/"), fn.name)
            result[key] = result.get(key, frozenset()) | graph.needs(fn)
    return result


def self_test() -> None:
    """The scanner reads a need through helpers, `impl` paths, imports and match arms, and ignores comments, strings, shadowed names and arms the test does not take."""
    common = """
pub enum Need { Credential, MacOs }
pub fn skip_needs(_: Need, _why: &str) {}
pub struct Vol;
impl Vol {
    pub fn pick(_: Kind) { token(); }
    pub fn mounted() -> Option<Self> { skip_needs(Need::MacOs, "hdiutil"); None }
}
pub fn token() { skip_needs(Need::Credential, "gcloud"); }
pub fn of(kind: Kind) {
    match kind {
        Kind::Cloud => token(),
        Kind::Plain => {}
    }
}
pub fn quiet() { /* Need::Credential */ let _s = "Need::MacOs"; }
pub enum Tag { Plain, Cloud }
impl From<Tag> for Kind {
    fn from(t: Tag) -> Self {
        match t {
            Tag::Plain => Kind::Plain,
            Tag::Cloud => Kind::Cloud,
        }
    }
}
pub fn run(x: u8) { if x > 0 { run(x - 1) } }
"""
    live = """
use crate::live_b::{helper, plain_elsewhere};
#[test] fn direct() { Vol::mounted(); }
#[test] fn via_import() { helper(); }
#[test] fn via_own_helper() { own(); }
fn own() { token(); }
#[test] fn plain_kind() { of(Kind::Plain); }
#[test] fn cloud_kind() { of(Kind::Cloud); }
#[test] fn unnamed_kind() { of(pick()); }
#[test] fn mentions_both() { let _ = Kind::Plain; of(Kind::Cloud); }
#[test] fn plain_tag() { of(Kind::from(Tag::Plain)); }
#[test] fn cloud_tag() { of(Kind::from(Tag::Cloud)); }
#[test] fn unnamed_tag() { of(Kind::from(tag())); }
#[test] fn comment_and_string_only() { quiet(); run(3); }
#[test] fn shadowed_method() { Thing.of(1); }
#[test] fn closure_named_like_a_method() { let pick = |k| k; pick(Kind::Plain); }
#[test] fn associated_by_type() { Vol::pick(Kind::Plain); }
#[test] fn plain_beside_a_comparison() { of(Kind::Plain); assert!(pick() != Kind::Cloud); }
#[test] fn plain_beside_a_match() { of(Kind::Plain); if matches!(pick(), Kind::Cloud) { return; } match pick() { Kind::Cloud | Kind::Plain => {} } }
#[test] fn cloud_beside_a_comparison() { of(Kind::Cloud); assert!(pick() != Kind::Plain); }
#[test] fn named_in_another_live_file() { plain_elsewhere(); }
struct Thing;
impl Thing { fn of(&self, _n: u8) {} }
"""
    other = "pub fn helper() { token(); }\npub fn plain_elsewhere() { of(Kind::Plain); }\n"
    got = test_needs(sources={"common/mod.rs": common, "live/live_a": live, "live/live_b": other})
    want = {
        "direct": {"MacOs"},
        "via_import": {"Credential"},
        "via_own_helper": {"Credential"},
        "plain_kind": set(),
        "cloud_kind": {"Credential"},
        "unnamed_kind": {"Credential"},
        "mentions_both": {"Credential"},
        "plain_tag": set(),
        "cloud_tag": {"Credential"},
        "unnamed_tag": {"Credential"},
        "plain_beside_a_comparison": set(),
        "plain_beside_a_match": set(),
        "cloud_beside_a_comparison": {"Credential"},
        "named_in_another_live_file": set(),
        "comment_and_string_only": set(),
        "shadowed_method": set(),
        "closure_named_like_a_method": set(),
        "associated_by_type": {"Credential"},
    }
    for name, needs in want.items():
        assert got[("live_a", name)] == needs, f"{name}: the scanner reads {sorted(got[('live_a', name)])}, expected {sorted(needs)}"
    assert need_variants() and "Credential" in need_variants(), "the Need enum of tests/common/mod.rs is not read"
