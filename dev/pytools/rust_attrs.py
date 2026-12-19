#!/usr/bin/env python3
"""Rust attributes read as tokens, not text: which clippy lint levels a file switches off, and where."""

from __future__ import annotations

import gc
import posixpath
import re
from dataclasses import dataclass
from typing import NamedTuple

LEVELS = frozenset({"allow", "warn", "expect", "deny", "forbid"})
LOWERING = frozenset({"allow", "warn", "expect"})
CLIPPY_GROUPS = frozenset({"all", "correctness", "suspicious", "style", "complexity", "perf", "pedantic", "restriction", "nursery", "cargo"})
TEST_LINT_ALLOWED = frozenset({"unwrap_used", "expect_used"})
TEST_ROOTS = ("tests/", "benches/", "examples/")
LENIENT_ROOTS = (*TEST_ROOTS, "fuzz/")
GRADED_ROOTS = ("src/", *LENIENT_ROOTS)
SRC_DIR = re.compile(r"(?:[^/]+/)*?src/")
WHOLE_SCOPE = frozenset({"impl", "mod", "trait", "extern", "const block", "static block"})
ITEM_PREFIX = frozenset({"pub", "unsafe", "async", "const", "default", "safe", "extern"})
ITEM_KEYWORDS = frozenset({"impl", "mod", "trait", "extern"})
NEVER_LOWERED = "renamed_and_removed_lints"
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
RAW_OPEN = re.compile(r"(#*)\"")
NUMBER = re.compile(r"[0-9][A-Za-z0-9_]*")
_FAST = re.compile(r"[^\S\n]*(?:(\n)|(//[^\n]*)|([A-Za-z_][A-Za-z0-9_]*)|([0-9][A-Za-z0-9_]*)|([!#$%&()*+,\-.:;<=>?@\[\]^`{|}~]|/(?![/*]))|(.|\Z))", re.S)
_PREFIXED = frozenset({"r", "br", "cr", "b", "c"})


class Tok(NamedTuple):
    """One token: `id`, `str`, `lit` or `p` (punctuation), its text and its 1-based line."""

    kind: str
    text: str
    line: int


@dataclass(frozen=True)
class Attr:
    """One `#[...]` or `#![...]`: its line span, whether it is inner, the tokens between the brackets and the index of the token after it."""

    start: int
    end: int
    inner: bool
    body: tuple[Tok, ...]
    after: int


@dataclass(frozen=True)
class Edit:
    """One lint named by a level attribute; `direct` is false when a cfg_attr wraps it."""

    level: str
    lint: tuple[str, ...]
    direct: bool


def _quoted(text: str, i: int, quote: str) -> int:
    """The index after the closing `quote` of a string or char literal whose body starts at `i`."""
    while i < len(text) and text[i] != quote:
        i += 2 if text[i] == "\\" else 1
    return min(i + 1, len(text))


def _step(text: str, i: int, line: int, out: list[Tok]) -> tuple[int, int]:
    """One step of the per-character lexer at `i`: the next index and line, with any token appended to `out`."""
    n = len(text)
    c = text[i]
    if c == "\n":
        line += 1
        i += 1
    elif c.isspace():
        i += 1
    elif text.startswith("//", i):
        while i < n and text[i] != "\n":
            i += 1
    elif text.startswith("/*", i):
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
    elif c == '"' or (c in "bc" and text.startswith('"', i + 1)):
        j = _quoted(text, i + 1 + (c != '"'), '"')
        out.append(Tok("str", text[i:j], line))
        line += text.count("\n", i, j)
        i = j
    elif c == "'":
        if text.startswith("\\", i + 1) or text.startswith("'", i + 2):
            j = _quoted(text, i + 1, "'")
            out.append(Tok("lit", text[i:j], line))
            i = j
        else:
            m = IDENT.match(text, i + 1)
            j = m.end() if m else i + 1
            out.append(Tok("lit", text[i:j], line))
            i = j
    elif c.isdigit():
        m = NUMBER.match(text, i)
        out.append(Tok("lit", m.group(0) if m else c, line))
        i = m.end() if m else i + 1
    elif c.isalpha() or c == "_":
        m = IDENT.match(text, i)
        word = m.group(0) if m else c
        j = m.end() if m else i + 1
        raw = RAW_OPEN.match(text, j) if word in ("r", "br", "cr") else None
        if raw:
            end = text.find('"' + raw.group(1), raw.end())
            k = n if end < 0 else end + 1 + len(raw.group(1))
            out.append(Tok("str", text[i:k], line))
            line += text.count("\n", i, k)
            i = k
        elif word == "b" and text.startswith("'", j):
            k = _quoted(text, j + 1, "'")
            out.append(Tok("lit", text[i:k], line))
            i = k
        elif word == "r" and text.startswith("#", j) and IDENT.match(text, j + 1):
            m2 = IDENT.match(text, j + 1)
            out.append(Tok("id", m2.group(0) if m2 else word, line))
            i = m2.end() if m2 else j + 1
        else:
            out.append(Tok("id", word, line))
            i = j
    else:
        out.append(Tok("p", c, line))
        i += 1
    return i, line


def lex(text: str) -> list[Tok]:
    """Tokens of Rust source with comments, whitespace and the inside of literals dropped; line numbers kept."""
    paused = gc.isenabled()
    gc.disable()
    try:
        return _lex(text)
    finally:
        if paused:
            gc.enable()


def _lex(text: str) -> list[Tok]:
    """The tokens of `lex`, read by the fast pattern and by `_step` where it does not match."""
    out: list[Tok] = []
    i, line, n = 0, 1, len(text)
    new = tuple.__new__
    while i < n:
        for m in _FAST.finditer(text, i):
            group = m.lastindex
            if group == 1:
                line += 1
            elif group == 3:
                word = m.group(3)
                if word in _PREFIXED:
                    i = m.start(3)
                    break
                out.append(new(Tok, ("id", word, line)))
            elif group == 4:
                out.append(new(Tok, ("lit", m.group(4), line)))
            elif group == 5:
                out.append(new(Tok, ("p", m.group(5), line)))
            elif group == 6:
                i = m.start(6)
                break
        if i < n:
            i, line = _step(text, i, line, out)
    return out


def attributes(tokens: list[Tok]) -> list[Attr]:
    """Every attribute in a token stream, however it is spaced or split over lines."""
    out = []
    for i, t in enumerate(tokens):
        if t.text != "#" or t.kind != "p":
            continue
        j = i + 1
        inner = j < len(tokens) and tokens[j].text == "!"
        j += inner
        if j >= len(tokens) or tokens[j].text != "[":
            continue
        depth, k = 0, j
        while k < len(tokens):
            depth += (tokens[k].text == "[") - (tokens[k].text == "]")
            if depth == 0:
                break
            k += 1
        if k < len(tokens):
            out.append(Attr(t.line, tokens[k].line, inner, tuple(tokens[j + 1:k]), k + 1))
    return out


def _split(tokens: tuple[Tok, ...]) -> list[tuple[Tok, ...]]:
    """The comma-separated items at the top level of a token list."""
    items, cur, depth = [], [], 0
    for t in tokens:
        depth += (t.text in "([{") - (t.text in ")]}") if t.kind == "p" else 0
        if t.kind == "p" and t.text == "," and depth == 0:
            items.append(tuple(cur))
            cur = []
        else:
            cur.append(t)
    if cur:
        items.append(tuple(cur))
    return items


def _path(tokens: tuple[Tok, ...]) -> tuple[tuple[str, ...], int]:
    """The `a::b::c` path a token list starts with (a `::` may be spaced `: :`) and the index after it."""
    segs, i = [], 0
    while i < len(tokens):
        if tokens[i].kind == "id":
            segs.append(tokens[i].text)
            i += 1
        elif tokens[i].text == ":" and i + 1 < len(tokens) and tokens[i + 1].text == ":":
            i += 2
        else:
            break
    return tuple(segs), i


def edits(body: tuple[Tok, ...], direct: bool = True) -> list[Edit]:
    """The lints an attribute body names under allow/warn/expect/deny/forbid, looking through cfg_attr."""
    head, i = _path(body)
    args = body[i + 1:-1] if i < len(body) and body[i].text == "(" and body[-1].text == ")" else ()
    if head == ("cfg_attr",):
        return [e for item in _split(args)[1:] for e in edits(item, False)]
    if len(head) == 1 and head[0] in LEVELS:
        found = []
        for item in _split(args):
            lint, _ = _path(item)
            if lint and lint != ("reason",):
                found.append(Edit(head[0], lint, direct))
        return found
    return []


def is_group(lint: tuple[str, ...]) -> bool:
    """A bare `clippy` or a clippy lint group such as `clippy::restriction`."""
    return lint[0] == "clippy" and (len(lint) == 1 or lint[1] in CLIPPY_GROUPS)


def graded(path: str) -> bool:
    """True for a file whose attributes are graded: any `.rs` file and everything under a Rust root or a `src/` directory (an include! or #[path] target may carry any extension)."""
    return path.endswith(".rs") or path.startswith(GRADED_ROOTS) or bool(SRC_DIR.match(path))


def product(path: str) -> bool:
    """True for a graded file that is not test code: everything outside tests/, benches/, examples/ and fuzz/ (src/, build.rs, a member crate's src/, a generated module)."""
    return not path.startswith(LENIENT_ROOTS)


def initializer_is_block(tokens: list[Tok], i: int) -> bool:
    """True when the const or static item whose name starts at token `i` has a `{` initializer or an initializer that defines an item (an `impl`, `mod`, `trait`, `extern` or named `fn` anywhere in it); the `=` is found past any `<...>` of its type."""
    depth = 0
    while i < len(tokens):
        t = tokens[i]
        if t.kind == "p":
            if t.text in "([{<":
                depth += 1
            elif t.text in ")]}" or (t.text == ">" and tokens[i - 1].text != "-"):
                depth -= 1
            elif t.text == ";" and depth <= 0:
                return False
            elif t.text == "=" and depth <= 0:
                return initializer_holds_item(tokens, i + 1)
        i += 1
    return False


def initializer_holds_item(tokens: list[Tok], i: int) -> bool:
    """True when the initializer starting at token `i` opens with `{` or defines an item before its closing `;`."""
    if i < len(tokens) and tokens[i].text == "{":
        return True
    depth = 0
    for j in range(i, len(tokens)):
        t = tokens[j]
        depth += (t.text in "([{") - (t.text in ")]}") if t.kind == "p" else 0
        if t.kind == "p" and t.text == ";" and depth <= 0:
            return False
        if t.kind == "id" and (t.text in ITEM_KEYWORDS or (t.text == "fn" and j + 1 < len(tokens) and tokens[j + 1].kind == "id")):
            return True
    return False


def item_kind(tokens: list[Tok], i: int) -> str:
    """The keyword of the item an outer attribute followed by token index `i` decorates (`fn`, `impl`, `mod`, ...), or an empty string."""
    while i < len(tokens):
        t = tokens[i]
        if t.kind == "p" and t.text == "#":
            depth, i = 0, i + 1
            while i < len(tokens):
                depth += (tokens[i].text == "[") - (tokens[i].text == "]")
                i += 1
                if depth == 0:
                    break
        elif t.kind == "id" and t.text in ("const", "static") and not (i + 1 < len(tokens) and tokens[i + 1].text in ITEM_PREFIX | {"fn"}):
            return f"{t.text} block" if initializer_is_block(tokens, i + 1) else t.text
        elif t.kind == "id" and t.text in ITEM_PREFIX:
            i += 1
            if t.text == "pub" and i < len(tokens) and tokens[i].text == "(":
                while i < len(tokens) and tokens[i].text != ")":
                    i += 1
                i += 1
            if t.text == "extern" and i < len(tokens) and tokens[i].kind == "str":
                i += 1
            if t.text == "extern" and i < len(tokens) and tokens[i].text == "{":
                return "extern"
        else:
            return t.text if t.kind == "id" else ""
    return ""


def forwards_meta(attr: Attr) -> bool:
    """True when the attribute body holds a macro variable (`$m`) a macro can carry a lint level through; a name-value attribute whose head is no lint level (`#[ignore = $why]`), `#[cfg(...)]` and a matcher capture `#[$m:meta]` cannot."""
    body = attr.body
    head, end = _path(body)
    capture = len(body) == 4 and body[0].text == "$" and body[1].kind == "id" and body[2].text == ":" and body[3].kind == "id"
    name_value = bool(head) and end < len(body) and body[end].text == "=" and head[-1] not in LEVELS | {"cfg_attr"}
    return any(t.kind == "p" and t.text == "$" for t in body) and head != ("cfg",) and not name_value and not capture


def gives_reason(attr: Attr) -> bool:
    """True when the attribute's arguments hold `reason = ...`."""
    texts = [tok.text for tok in attr.body]
    return any(a == "reason" and b == "=" for a, b in zip(texts, texts[1:]))


def refused(path: str, attr: Attr, edit: Edit, denied: frozenset[str], kind: str = "") -> str | None:
    """Why this edit may not appear in an added attribute at `path` (`kind` is the item it decorates), or None."""
    spelled = f"{edit.level}({'::'.join(edit.lint)})"
    if edit.lint == (NEVER_LOWERED,) and edit.level in ("allow", "expect"):
        return f"{spelled} keeps a renamed or removed lint name working, so a lint can be switched off under its old name"
    if edit.lint[0] != "clippy" or edit.level not in LOWERING:
        return None
    name = edit.lint[-1]
    if is_group(edit.lint):
        return f"{spelled} switches a whole clippy group, which holds denied lints"
    if product(path):
        if edit.level == "expect" and edit.direct and not attr.inner and kind not in WHOLE_SCOPE and gives_reason(attr):
            return None
        return f"{spelled} in product code (fix the site, or put an #[expect] with a reason on the one item)"
    if name not in denied:
        return None
    if edit.level == "expect" and not attr.inner:
        if kind in WHOLE_SCOPE:
            return f"{spelled} on a whole {kind} switches a denied lint off for every site in it (put the expect on the statement)"
        return None
    if edit.level == "allow" and attr.inner and edit.direct and path.startswith(TEST_ROOTS) and name in TEST_LINT_ALLOWED:
        return None
    return f"{spelled} switches a denied lint off beyond one site (use an outer #[expect] on the statement)"


def literal(tok: Tok) -> str | None:
    """The value of a plain string literal token (`"a"`, `r"a"`, `r#"a"#`), or None for an escape, a byte or C string, or anything else."""
    m = re.fullmatch(r'r(#*)"(.*)"\1', tok.text, re.S) if tok.kind == "str" else None
    if m:
        return m.group(2)
    return tok.text[1:-1] if tok.kind == "str" and tok.text.startswith('"') and "\\" not in tok.text else None


def path_targets(body: tuple[Tok, ...], world: World | None = None) -> list[tuple[str | None, bool | None]]:
    """(target, gate) of every `path = "..."` an attribute body names, looking through cfg_attr; target None where the value is not a plain literal, gate the value of the cfg_attr predicates around it in `world` (a target under a False one is left out; with no world every gate is True)."""
    head, i = _path(body)
    args = body[i + 1:-1] if i < len(body) and body[i].text == "(" and body[-1].text == ")" else ()
    if head == ("cfg_attr",):
        items = _split(args)
        if not items:
            return []
        held = True if world is None else _value(items[0], world)
        found = [(v, g) for item in items[1:] for v, g in path_targets(item, world)]
        return [] if held is False else [(v, conj([held, g])) for v, g in found]
    if head == ("path",) and i < len(body) and body[i].text == "=":
        rest = body[i + 1:]
        return [(literal(rest[0]) if len(rest) == 1 else None, True)]
    return []


def path_values(body: tuple[Tok, ...]) -> list[str | None]:
    """The target of every `path = "..."` an attribute body names, looking through cfg_attr; None where the value is not a plain literal."""
    return [target for target, _ in path_targets(body)]


@dataclass(frozen=True)
class World:
    """The build a cfg is read for: whether `test` is set and which cargo features are on (None: any may be)."""

    test: bool
    features: frozenset[str] | None


class CfgError(ValueError):
    """A cfg predicate that is not a name, `name = "text"`, `not(..)`, `all(..)` or `any(..)`."""


def conj(values: list[bool | None]) -> bool | None:
    """The three-valued conjunction: False when any is False, else None when any is None."""
    return False if False in values else None if None in values else True


def disj(values: list[bool | None]) -> bool | None:
    """The three-valued disjunction: True when any is True, else None when any is None."""
    return True if True in values else None if None in values else False


def _value(tokens: tuple[Tok, ...], world: World) -> bool | None:
    """The value of the cfg predicate in `tokens` in `world`: True or False, or None when a predicate this reader does not know (`coverage`, `unix`, `target_os = "x"`) or a feature set it was not given decides it."""
    head, i = _path(tokens)
    if len(head) != 1:
        raise CfgError(f"cfg predicate does not start with a name: {' '.join(t.text for t in tokens)!r}")
    name = head[0]
    if i < len(tokens) and tokens[i].text == "(":
        if tokens[-1].text != ")" or _group_end(tokens, i) != len(tokens):
            raise CfgError(f"cfg predicate `{name}(..)` is followed by more tokens")
        args = [_value(item, world) for item in _split(tokens[i + 1:-1])]
        if name == "not" and len(args) == 1:
            return None if args[0] is None else not args[0]
        if name in ("all", "any"):
            return (conj if name == "all" else disj)(args)
        raise CfgError(f"cfg function `{name}` with {len(args)} argument(s) is not one a cfg takes")
    if i == len(tokens):
        return {"test": world.test, "true": True, "false": False}.get(name)
    text = literal(tokens[i + 1]) if i + 2 == len(tokens) and tokens[i].text == "=" else None
    if text is None:
        raise CfgError(f"cfg predicate `{name}` is not `{name}` or `{name} = \"..\"`")
    return None if name != "feature" or world.features is None else text in world.features


def _group_end(tokens: tuple[Tok, ...], i: int) -> int:
    """The index after the bracket group that opens at token `i`."""
    depth = 0
    for j in range(i, len(tokens)):
        depth += (tokens[j].text in "([{") - (tokens[j].text in ")]}") if tokens[j].kind == "p" else 0
        if depth == 0:
            return j + 1
    return len(tokens)


def gate(body: tuple[Tok, ...], world: World) -> bool | None:
    """Whether the attribute with this body keeps its item in `world`: False when it drops it (`cfg(..)` false, or a `test` attribute outside a test build), True when it keeps it, None when a predicate this reader does not know decides; a malformed cfg is a CfgError."""
    head, i = _path(body)
    args = body[i + 1:-1] if i < len(body) and body[i].text == "(" and body[-1].text == ")" else ()
    if head == ("cfg",):
        if not args:
            raise CfgError("cfg attribute is not `cfg(..)`")
        return _value(args, world)
    if head == ("cfg_attr",):
        items = _split(args)
        if not items:
            raise CfgError("cfg_attr attribute is not `cfg_attr(.., ..)`")
        held, inner = _value(items[0], world), conj([gate(item, world) for item in items[1:]])
        return True if held is False or inner is True else inner if held is True else None
    return world.test if head and head[-1] == "test" else True


def include_call(tokens: list[Tok], i: int) -> bool:
    """True when the token at `i` is the `include` of an `include!` call."""
    return tokens[i].kind == "id" and tokens[i].text == "include" and i + 2 < len(tokens) and tokens[i + 1].text == "!" and tokens[i + 2].text in ("(", "[", "{")


def includes(tokens: list[Tok]) -> list[tuple[int, int, str | None]]:
    """(first line, last line, target) for every `include!(...)`: the target is None unless the argument is one plain string literal."""
    out = []
    for i, t in enumerate(tokens):
        if not include_call(tokens, i):
            continue
        depth, j = 0, i + 2
        while j < len(tokens):
            depth += (tokens[j].text in "([{") - (tokens[j].text in ")]}")
            if depth == 0:
                break
            j += 1
        inner = tokens[i + 3:j]
        out.append((t.line, tokens[min(j, len(tokens) - 1)].line, literal(inner[0]) if len(inner) == 1 else None))
    return out


def include_aliases(tokens: list[Tok]) -> list[int]:
    """The lines where `include` is renamed (`include as x`) or a macro variable is called with one string (`$i!("a.rs")`), which read a file the lexer never sees."""
    out = []
    for i, t in enumerate(tokens):
        renamed = t.kind == "id" and t.text == "include" and i + 1 < len(tokens) and tokens[i + 1].text == "as"
        forwarded = t.text == "$" and i + 5 < len(tokens) and tokens[i + 1].kind == "id" and tokens[i + 2].text == "!" and tokens[i + 3].text in ("(", "[", "{") and tokens[i + 4].kind == "str"
        if renamed or forwarded:
            out.append(t.line)
    return out


def reach_refusal(path: str, target: str | None) -> str | None:
    """Why a file at `path` may not name `target` (an include!, a #[path] or a symlink): a product file names only files under its own `src/`, a test file only graded files."""
    if target is None:
        return "names a file the lexer cannot resolve (a macro, an escape, a computed path): write the path out as one plain string"
    if target.startswith("/"):
        return f"names the absolute path {target}"
    resolved = posixpath.normpath(posixpath.join(posixpath.dirname(path), target))
    if resolved == ".." or resolved.startswith("../"):
        return f"names {target}, which leaves the repository"
    if not product(path):
        return None if graded(resolved) or graded(resolved + "/") else f"names {resolved}, which no graded root holds (its attributes would never be read)"
    own = SRC_DIR.match(path)
    if own is None:
        return f"is a product file outside any src/ directory and names {resolved} (such a file names no other file)"
    return None if resolved.startswith(own.group(0)) else f"names {resolved}, outside {own.group(0)} (product code is graded only under its own src/)"


def violations(path: str, text: str, added: set[int], denied: frozenset[str], link: bool = False) -> list[str]:
    """Every refused attribute, include!, #[path] or symlink target in `text` that has a line in `added`."""
    if link:
        why = reach_refusal(path, text.strip())
        return [f"{path}: a symlink {why}"] if why else []
    tokens = lex(text)
    out = []
    for first, last, target in includes(tokens):
        why = reach_refusal(path, target) if added.intersection(range(first, last + 1)) else None
        if why:
            out.append(f"{path}:{first}: include! {why}")
    for line in include_aliases(tokens):
        if line in added:
            out.append(f"{path}:{line}: include is renamed or called through a macro variable, which hides the file it reads (write include!(\"path\"))")
    for attr in attributes(tokens):
        if not added.intersection(range(attr.start, attr.end + 1)):
            continue
        for target in path_values(attr.body) if not attr.inner else ():
            why = reach_refusal(path, target)
            if why:
                out.append(f"{path}:{attr.start}: #[path] {why}")
        if forwards_meta(attr):
            out.append(f"{path}:{attr.start}: an attribute that holds a macro variable (a macro can forward allow/expect through it; write the attribute out)")
        kind = item_kind(tokens, attr.after) if not attr.inner else ""
        for edit in edits(attr.body):
            why = refused(path, attr, edit, denied, kind)
            if why:
                out.append(f"{path}:{attr.start}: {why}")
    return out
