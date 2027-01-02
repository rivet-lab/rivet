#!/usr/bin/env python3
"""What a diff changes for a user while its PR body says "No user-visible change": generated reference pages, message texts, error codes and constant values of the released build, each read off both sides of the diff.

Moved code reports nothing: a fact is compared over all changed product files together. Not read: control flow, statement text, a number written inline, a constant built by a call, and a message whose words moved into a `{}` placeholder.

    no_change_claim.py --self-test
"""

from __future__ import annotations

import posixpath
import re
import sys
import tomllib
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import NamedTuple

if __package__:
    from . import rust_attrs, shell
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import rust_attrs  # type: ignore[no-redef]
    import shell  # type: ignore[no-redef]

Read = Callable[[str], str]
#: The pages rendered from the built binary or from the registry it prints: commands and their help, config fields and defaults, error codes, environment.
PAGES = tuple(f"docs/reference/{name}.md" for name in ("cli-reference", "config-reference", "errors", "environment"))
RELEASE = re.compile(r"\b\d+\.\d+\.\d+\b")
ESCAPE = re.compile(r"\\(\n\s*|.)", re.S)
ESCAPED = {"n": "\n", "t": "\t", "r": "\r"}
RAW = re.compile(r'[bc]?r(#*)"')
PLACEHOLDER = re.compile(r"(?<!\{)\{[^{}]*\}")
WORD = re.compile(r"[\W_]*(?:\{\}|[A-Za-z]+(?:['-][A-Za-z]+)*)[\W_]*")
MESSAGE_WORDS = 3
QUOTED = re.compile(r"`[^`]*`")
SQL = re.compile(r"\b(?:SELECT|FROM|WHERE|JOIN|INSERT|UPDATE|DELETE|CREATE|ALTER|DROP|EXISTS|COALESCE|UNION|ORDER BY|GROUP BY|BETWEEN|CASE|EXEC|MERGE|SET|SHOW|GRANT|VALUES|BEGIN|DECLARE)\b")
CONST_TOKENS = 14


class Facts(NamedTuple):
    """What one side of a diff tells a user: message text, error code and constant, each to where it stands."""

    texts: dict[str, str]
    codes: dict[str, str]
    consts: dict[str, set[str]]


def spoken(tok: rust_attrs.Tok) -> str:
    """The text a string literal prints, its placeholders emptied and its whitespace folded."""
    raw = RAW.match(tok.text)
    if raw:
        text = tok.text[raw.end() : len(tok.text) - 1 - len(raw[1])]
    else:
        text = ESCAPE.sub(lambda m: "" if m[1][0] == "\n" else ESCAPED.get(m[1], m[1]), tok.text[tok.text.index('"') + 1 : -1])
    return " ".join(PLACEHOLDER.sub("{}", text).split())


def words(text: str) -> int:
    """How many plain words and placeholders `text` holds between spaces."""
    return sum(1 for w in text.split() if WORD.fullmatch(w))


def is_message(text: str) -> bool:
    """Whether a text is prose of `MESSAGE_WORDS` words or more, and not a statement sent to a server."""
    return words(text) >= MESSAGE_WORDS and not SQL.search(QUOTED.sub("", text))


def item_end(tokens: list[rust_attrs.Tok], i: int) -> int:
    """The index after the item, field, arm or statement that starts at `i`."""
    depth = 0
    while i < len(tokens):
        t = tokens[i]
        if t.kind == "p" and t.text in "([{":
            depth += 1
        elif t.kind == "p" and t.text in ")]}":
            depth -= 1
            if depth < 0:
                return i
            if depth == 0 and t.text == "}":
                return i + 1
        elif t.kind == "p" and t.text in ";," and depth == 0:
            return i + 1
        i += 1
    return i


def group_end(tokens: list[rust_attrs.Tok], i: int) -> int:
    """The index after the bracket group that opens at `i`."""
    depth = 0
    for j in range(i, len(tokens)):
        if tokens[j].kind == "p":
            depth += (tokens[j].text in "([{") - (tokens[j].text in ")]}")
        if depth == 0:
            return j + 1
    return len(tokens)


def released(tokens: list[rust_attrs.Tok], world: rust_attrs.World) -> list[rust_attrs.Tok]:
    """The tokens the released build compiles: no attribute, no item a `cfg` drops, no planted branch of a `seeded!`."""
    out: list[rust_attrs.Tok] = []
    i = 0
    while i < len(tokens):
        here = tokens[i]
        inner = here.text == "#" and i + 1 < len(tokens) and tokens[i + 1].text == "!"
        opens = i + 1 + inner
        if here.kind == "p" and here.text == "#" and opens < len(tokens) and tokens[opens].text == "[":
            after = group_end(tokens, opens)
            if rust_attrs.gate(tuple(tokens[opens + 1 : after - 1]), world) is False:
                if inner:
                    return out
                i = item_end(tokens, after)
            else:
                i = after
        elif here.text == "seeded" and [t.text for t in tokens[i + 1 : i + 3]] == ["!", "("]:
            after = group_end(tokens, i + 2)
            out += [t for part in rust_attrs._split(tuple(tokens[i + 3 : after - 1]))[1:2] for t in part]
            i = after
        else:
            out.append(here)
            i += 1
    return out


def consts(tokens: list[rust_attrs.Tok]) -> Iterator[tuple[str, str]]:
    """(name, value) of every `const` or `static` whose value is a short literal expression."""
    for i, t in enumerate(tokens[:-2]):
        if t.kind != "id" or t.text not in ("const", "static") or tokens[i + 1].kind != "id" or tokens[i + 2].text != ":":
            continue
        whole = tokens[i : item_end(tokens, i)]
        value = next((whole[k + 1 : -1] for k, x in enumerate(whole) if x.text == "=" and x.kind == "p"), [])
        if 0 < len(value) <= CONST_TOKENS and any(x.kind == "lit" for x in value):
            yield tokens[i + 1].text, " ".join(x.text for x in value)


def compiled(path: str, read: Read, world: rust_attrs.World) -> bool:
    """False when the `mod` line of the file at `path`, or of a module above it, is under a `cfg` the released build drops."""
    home, name = posixpath.split(path)
    stem = name.removesuffix(".rs")
    if stem in ("lib", "main"):
        return True
    if stem == "mod":
        home, stem = posixpath.split(home)
    for parent in (f"{home}/mod.rs", f"{home}/lib.rs", f"{home}/main.rs", f"{home}.rs"):
        text = read(parent)
        if text and re.search(rf"\bmod\s+{re.escape(stem)}\s*;", text):
            kept = released(rust_attrs.lex(text), world)
            named = any([t.text for t in kept[i : i + 3]] == ["mod", stem, ";"] for i in range(len(kept)))
            return named and compiled(parent, read, world)
    return True


def facts(paths: list[str], read: Read) -> Facts:
    """The facts of the product files among `paths` as `read` gives them."""
    features = tomllib.loads(read("Cargo.toml") or "").get("features", {}).get("default", [])
    world = rust_attrs.World(False, frozenset(features))
    found = Facts({}, {}, {})
    for path in paths:
        text = read(path)
        if not text or not compiled(path, read, world):
            continue
        tokens = released(rust_attrs.lex(text), world)
        for i, t in enumerate(tokens):
            if t.kind == "str" and is_message(said := spoken(t)):
                found.texts.setdefault(said, f"{path}:{t.line}")
            if t.text == "codes" and [x.text for x in tokens[i + 1 : i + 3]] == [":", ":"] and i + 3 < len(tokens):
                found.codes.setdefault(tokens[i + 3].text, f"{path}:{t.line}")
        for name, value in consts(tokens):
            found.consts.setdefault(name, set()).add(value)
    return found


def covers(template: str, text: str) -> bool:
    """Whether `text`, or a part of it, is `template` with its placeholders filled; a template of fewer than `MESSAGE_WORDS` words of its own covers nothing."""
    parts = template.split("{}")
    if len(parts) < 2 or words(" ".join(parts)) < MESSAGE_WORDS:
        return False
    at = 0
    for part in parts:
        at = text.find(part, at)
        if at < 0:
            return False
        at += len(part)
    return True


def unknown(here: dict[str, str], there: dict[str, str]) -> list[tuple[str, str]]:
    """(text, where) of each text of `here` the other side says neither whole, nor inside a longer one, nor through a template."""
    corpus = "\n".join(there)
    return [(t, at) for t, at in here.items() if t not in corpus and not any(covers(t, o) or covers(o, t) for o in there)]


def product_file(path: str) -> bool:
    """A Rust source of the product: under `src/` or a crate's `src/`, in no `tests` module."""
    return bool(re.match(r"(?:crates/[^/]+/)?src/.*\.rs$", path)) and not re.search(r"(?:^|[/_])tests?(?:/|\.rs$)", path)


def contradictions(changed: list[str], base: Read, head: Read) -> list[str]:
    """What the changed files tell a user differently from `base`, one line each."""
    out = [f"{p} is rendered from the binary and differs" for p in PAGES if p in changed and RELEASE.sub("", base(p)) != RELEASE.sub("", head(p))]
    paths = [p for p in changed if product_file(p)]
    old, new = facts(paths, base), facts(paths, head)
    out += [f"{at} says `{text[:100]}`, which the base does not" for text, at in unknown(new.texts, old.texts)]
    out += [f"the base said `{text[:100]}` at {at}, which the head does not" for text, at in unknown(old.texts, new.texts)]
    out += [f"{at} names the error code {code}, which the changed files did not" for code, at in new.codes.items() if code not in old.codes]
    out += [f"the changed files no longer name the error code {code} ({at} at the base)" for code, at in old.codes.items() if code not in new.codes]
    return out + [f"`{name}` is {' / '.join(sorted(new.consts[name]))}, it was {' / '.join(sorted(was))}" for name, was in old.consts.items() if name in new.consts and new.consts[name] - was]


def self_test() -> int:
    """Each kind of contradiction is read, and a move, a reformat, a test and a planted defect are not one."""
    cargo = '[features]\ndefault = ["oracle"]\n'

    def found(base: dict[str, str], head: dict[str, str]) -> list[str]:
        """The contradictions between two trees given as path to text."""
        return contradictions(sorted(p for p in {*base, *head} if base.get(p) != head.get(p)), lambda p: {"Cargo.toml": cargo, **base}.get(p, ""), lambda p: {"Cargo.toml": cargo, **head}.get(p, ""))

    def body(inner: str) -> dict[str, str]:
        """One product file holding `inner` in a function."""
        return {"src/a.rs": "fn f() {\n" + inner + "\n}\n"}

    said = body('warn!("the slot {name} is gone");')
    red = {
        "a changed message": (said, body('warn!("the slot {name} was dropped");'), 2),
        "an added message": (body(""), said, 1),
        "a message taken away": (said, body(""), 1),
        "another error code": (body("bail(codes::A_B)"), body("bail(codes::C_D)"), 2),
        "another constant": (body("const LIMIT: u64 = 5;"), body("const LIMIT: u64 = 50;"), 1),
        "another help page": ({PAGES[0]: "--a"}, {PAGES[0]: "--b"}, 1),
        "a remedy that quotes a statement": (body('warn!("run `SELECT 1` on the source");'), body('warn!("run `SELECT 1` on the target");'), 2),
        "a message of a default feature": (body(""), body('#[cfg(feature = "oracle")]\nwarn!("the log is gone");'), 1),
        "a message beside a seed": (body('seeded!("x", warn!("the log is gone"), ())'), body('seeded!("x", warn!("the log is lost"), ())'), 2),
    }
    for name, (base, head, want) in red.items():
        assert len(found(base, head)) == want, (name, found(base, head))
    green = {
        "a move": (said, {"crates/rivet-x/src/b.rs": said["src/a.rs"]}),
        "a named placeholder": (said, body('warn!("the slot {} is gone", slot.name);')),
        "a literal broken over lines": (said, body('warn!("the slot {name} \\\n      is gone");')),
        "words that became a placeholder": (body('warn!("the MySQL log of the source is gone");'), body('warn!("the {} log of the source is gone", label);')),
        "two words of a name": (body(""), body('name("SQL Server");')),
        "a part that became a message of its own": (body('warn!("run `drop {}` on the source, then run rivet again");'), body('warn!("run `{}` on the source, then", it);\nwarn!("{} then run rivet again", it);')),
        "a statement": (body('q("SELECT a FROM t")'), body('q("SELECT a, b FROM t")')),
        "a doc comment": (body("// one two three"), body("/* four five six */")),
        "a test module": (said, {"src/a.rs": said["src/a.rs"] + '#[cfg(test)]\nmod tests { const LIMIT: u64 = 5; fn t() { f("one two three"); } }\n'}),
        "a test file": ({}, {"src/a/tests.rs": 'fn t() { f("one two three"); }'}),
        "a file mounted for tests": ({"src/lib.rs": '#[cfg(feature = "testkit")]\nmod kit;\n'}, {"src/lib.rs": '#[cfg(feature = "testkit")]\nmod kit;\n', "src/kit.rs": 'fn t() { f("one two three"); }'}),
        "a planted defect": (body("g(1);"), body('g(seeded!("x", 1, warn!("one two three")));')),
        "a lint reason": (body("g(1);"), body('#[expect(dead_code, reason = "one two three")]\ng(1);')),
        "a release number": ({PAGES[1]: "rivet-cli 0.35.0"}, {PAGES[1]: "rivet-cli 0.36.0"}),
    }
    for name, (base, head) in green.items():
        assert not found(base, head), (name, found(base, head))
    print(f"no_change_claim self-test: ok ({len(red)} contradictions, {len(green)} changes that are none)")
    return 0


if __name__ == "__main__":
    shell.usage(__doc__)
    raise SystemExit(self_test())
