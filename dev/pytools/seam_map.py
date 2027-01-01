#!/usr/bin/env python3
"""The Seam map of docs/dev/design-rules.md: the one reader of its table, the tree check and the shrink check.

    seam_map.py              grade the map against the tree: every path exists and defines each item named after it
    seam_map.py --self-test  grade the reader and the checks against synthetic tables and trees
"""

from __future__ import annotations

import ast
import json
import os
import posixpath
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

if __package__:
    from . import md_visible, rust_attrs
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import md_visible  # type: ignore[no-redef]
    import rust_attrs  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
MAP_PATH = "docs/dev/design-rules.md"
HEADING = "## Seam map"
HEADER = "| I need to ... | The seam | Do not write instead | ADR | World |"
SEPARATOR = "|---|---|---|---|---|"
COLUMNS = 5
WORLDS = ("product", "harness")
ADR_DIGITS = 4
SECTION_HEADING = re.compile(r"^#{1,6}\s*seam\s+map\b", re.I)
ITEM = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)?(?:!|\(\))?$")
PATH_SUFFIX = re.compile(r"\.[A-Za-z0-9]+$")
LINE_REF = re.compile(r"^[^`\s]*\.[A-Za-z0-9]+:\d+$")
REFERENCE = re.compile(r"`(?P<path>[^`\s]+)`:\s*`(?P<item>[A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)?(?:!|\(\))?)`")
YAML_KEY = re.compile(r"^([A-Za-z0-9_.-]+):", re.M)
OPENERS, CLOSERS = "([{", ")]}"
QUALIFIERS = frozenset({"unsafe", "async", "default", "safe"})
CONST_QUALIFIED = frozenset({"fn", "unsafe", "async", "extern"})
TYPE_SKIPPED = frozenset({"mut", "const", "dyn"})
TYPE_KINDS = frozenset({"struct", "enum", "union", "trait", "type"})
VALUE_KINDS = frozenset({"const", "static"})
MEMBER_KINDS = frozenset({"const", "static", "type", "variant"})
DECLARING = {"enum_with_all": "ALL", "enum_with_variant_names": "VARIANT_NAMES"}
KINDS = {
    ".rs": {"const": VALUE_KINDS, "type": TYPE_KINDS, "fn": frozenset({"fn"}), "plain": frozenset({"mod"})},
    ".py": {"const": frozenset({"assign"}), "type": frozenset({"class"}), "fn": frozenset({"def"}), "plain": frozenset({"assign"})},
}


class MapError(ValueError):
    """The Seam map section cannot be read as the table the guard grades."""


class NoSection(MapError):
    """The document has no Seam map section at all."""


@dataclass(frozen=True)
class Row:
    """One table row: concern, seam paths with their items, refused shapes, ADR cell and the world its code is compiled in."""

    concern: str
    seams: tuple[tuple[str, tuple[str, ...]], ...]
    instead: str
    adr: str
    world: str
    refs: tuple[tuple[str, str], ...] = ()

    def items(self) -> frozenset[str]:
        """Every item name the row names, whatever path holds it."""
        return frozenset(item for _, items in self.seams for item in items)


def squash(cell: str) -> str:
    """The cell with its whitespace collapsed."""
    return " ".join(cell.split())


def is_path(token: str) -> bool:
    """Whether a backticked token is a repository path rather than an item name."""
    return "/" in token or bool(PATH_SUFFIX.search(token))


def references(cell: str, line: str) -> tuple[tuple[str, str], ...]:
    """The (path, item) pairs the refused-shapes cell names as `path`: `item`; a line number is an error, for the next edit moves it."""
    if cell.count("`") % 2:
        raise MapError(f"the refused-shapes cell has an unclosed backtick: {line}")
    for token in cell.split("`")[1::2]:
        if LINE_REF.match(token):
            raise MapError(f"`{token}` is a line number, which the next edit to the file moves: name the function as `path`: `fn_name`: {line}")
    return tuple((m.group("path"), m.group("item")) for m in REFERENCE.finditer(cell) if is_path(m.group("path")))


def row_of(line: str) -> Row:
    """One data line as a row; a line that is not five cells with each path followed by items is an error."""
    if not (line.startswith("|") and line.endswith("|") and len(line) > 1):
        raise MapError(f"a line of the section is not a table row: {line!r}")
    cells = [squash(c) for c in line[1:-1].split("|")]
    if len(cells) != COLUMNS:
        raise MapError(f"seam map row has {len(cells)} cells, not {COLUMNS}: {line}")
    if not cells[0]:
        raise MapError(f"seam map row has no concern: {line}")
    if cells[1].count("`") % 2:
        raise MapError(f"the seam cell has an unclosed backtick: {line}")
    seams: list[tuple[str, list[str]]] = []
    for token in cells[1].split("`")[1::2]:
        if is_path(token):
            seams.append((token, []))
        elif not ITEM.match(token):
            raise MapError(f"`{token}` is not an item name (`name`, `name()`, `name!` or `Type::name`): {line}")
        elif not seams:
            raise MapError(f"item `{token}` comes before any path: {line}")
        else:
            seams[-1][1].append(token)
    if not seams:
        raise MapError(f"seam map row names no path: {line}")
    for path, items in seams:
        if not items:
            raise MapError(f"`{path}` names no item: a path with nothing the tree must define in it is not graded: {line}")
    if cells[4] not in WORLDS:
        raise MapError(f"the world cell `{cells[4]}` is not one of {', '.join(WORLDS)}: {line}")
    return Row(cells[0], tuple((p, tuple(i)) for p, i in seams), cells[2], cells[3], cells[4], references(cells[2], line))


def parse(doc: str) -> tuple[Row, ...]:
    """The table under the one `## Seam map` heading as rows."""
    lines = md_visible.visible(doc).splitlines()
    heads = [i for i, line in enumerate(lines) if SECTION_HEADING.match(line)]
    if not heads:
        raise NoSection(f"{MAP_PATH} has no `{HEADING}` section")
    if len(heads) > 1:
        raise MapError(f"{MAP_PATH} has {len(heads)} `{HEADING}` sections, one is read")
    if lines[heads[0]] != HEADING:
        raise MapError(f"the heading {lines[heads[0]]!r} is not exactly `{HEADING}`")
    section = []
    for line in lines[heads[0] + 1:]:
        if line.startswith("#") and re.match(r"#{1,2}\s", line):
            break
        section.append(line)
    start = next((i for i, line in enumerate(section) if line.lstrip().startswith("|")), None)
    if start is None or section[start] != HEADER:
        raise MapError(f"the table header `{HEADER}` is missing")
    if start + 1 >= len(section) or section[start + 1] != SEPARATOR:
        raise MapError(f"the header is not followed by `{SEPARATOR}`")
    rows: list[Row] = []
    ended = False
    for line in section[start + 2:]:
        if not line.strip():
            ended = bool(rows) or ended
            continue
        if ended:
            raise MapError(f"a blank line ends the table, and {line!r} follows it")
        rows.append(row_of(line))
    if not rows:
        raise MapError(f"`{HEADING}` holds no table rows")
    concerns = [r.concern for r in rows]
    twice = sorted({c for c in concerns if concerns.count(c) > 1})
    if twice:
        raise MapError(f"two rows share the concern {twice[0]!r}: a concern is one row")
    return tuple(rows)


def lost(row: Row, now: Row | None, head_defines: Callable[[str, str], bool], base_defines: Callable[[str, str], bool]) -> str | None:
    """Why the head row `now` does not keep every item of `row`, or None when it does."""
    if now is None:
        return "the concern has no row at the head"
    if row.world == "product" and now.world != "product":
        return "the row's world changed from product to harness: declare the removal"
    for path, items in row.seams:
        for item in items:
            at = [p for p, held in now.seams if item in held]
            if not at:
                return f"`{item}` is no longer named"
            if path in at:
                continue
            if head_defines(path, item):
                return f"`{item}` is named at `{at[0]}` while `{path}` still defines it: delete it there or declare the removal"
            if all(base_defines(p, item) for p in at):
                return f"`{item}` is named at `{', '.join(at)}`, which already defined it at the merge base: a row repointed to an existing definition is not a move, declare the removal"
    return None


def dropped(base: tuple[Row, ...], head: tuple[Row, ...], head_defines: Callable[[str, str], bool] = lambda path, item: False,
            base_defines: Callable[[str, str], bool] = lambda path, item: False) -> tuple[tuple[str, str], ...]:
    """(concern, why) of each base row that shrank away: a row stays only when the head row of the same concern still names every one of its items (see `lost`)."""
    named = {r.concern: r for r in head}
    return tuple((r.concern, why) for r in base if (why := lost(r, named.get(r.concern), head_defines, base_defines)) is not None)


def tree_source(root: Path, rev: str | None) -> Callable[[str], str | None]:
    """A reader of a path's text in the tree under `root` or the git tree `rev`; None when it is no file."""

    def read(path: str) -> str | None:
        if rev is None:
            full = root / path
            return full.read_text(errors="replace") if full.is_file() else None
        listed = subprocess.run(["git", "-C", str(root), "ls-tree", "-z", rev, "--", path], capture_output=True, text=True, errors="replace")
        if listed.returncode:
            raise MapError(f"git cannot read the tree {rev}: {listed.stderr.strip()}")
        if not listed.stdout.startswith("100"):
            return None
        shown = subprocess.run(["git", "-C", str(root), "cat-file", "blob", f"{rev}:{path}"], capture_output=True, text=True, errors="replace")
        if shown.returncode:
            raise MapError(f"git cannot read {rev}:{path}: {shown.stderr.strip()}")
        return shown.stdout

    return read


def defines_in(root: Path, rev: str | None = None) -> Callable[[str, str], bool]:
    """A `defines(path, item)` over the tree under `root` or its git tree `rev`, judging names in either cfg(test) world."""
    cache: dict[str, list[Def] | bool] = {}
    source = tree_source(root, rev)

    def defines(path: str, item: str) -> bool:
        if path not in cache:
            try:
                text = source(path)
                found = [definitions_of(text, Path(path).suffix, rust_attrs.World(test, None)) or [] for test in (False, True)] if text is not None else []
                cache[path] = [d for each in found for d in each]
            except (SyntaxError, ValueError, OSError):
                cache[path] = True
        found = cache[path]
        return found is True or (not isinstance(found, bool) and holds(found, item, Path(path).suffix) is not False)

    return defines


@dataclass(frozen=True)
class Def:
    """One item a file defines: name, kind, enclosing inline modules and whether a build holds it."""

    name: str
    kind: str
    mods: tuple[str, ...]
    gate: bool | None


Targets = tuple[tuple[str | None, bool | None], ...]


@dataclass(frozen=True)
class Inline:
    """One inline module around an item: its name and each `#[path]` target with its gate."""

    name: str
    targets: Targets


@dataclass(frozen=True)
class ModLine:
    """One `mod name;` line: the inline modules around it, its name, each `#[path]` target with its gate, and whether a build holds the line (None: unknown)."""

    inline: tuple[Inline, ...]
    name: str
    targets: Targets
    gate: bool | None


Site = tuple[tuple[Inline, ...], bool | None]


class Scan:
    """The item definitions of one Rust file read as tokens in one `World`."""

    def __init__(self, source: str, world: rust_attrs.World, tokens: list[rust_attrs.Tok] | None = None) -> None:
        self.t = rust_attrs.lex(source) if tokens is None else tokens
        self.world = world
        self.defs: list[Def] = []
        self.macros: dict[str, tuple[int, int, bool | None]] = {}
        self.callbacks: set[str] = set()
        self.invoked: dict[str, set[Site]] = {}
        self.passed: list[tuple[str, set[str], Site]] = []
        self.mods: list[ModLine] = []
        self.inline: list[Inline] = []
        self.unread: list[str] = []

    def is_p(self, i: int, ch: str) -> bool:
        """Whether token `i` is the punctuation `ch`."""
        return i < len(self.t) and self.t[i].kind == "p" and self.t[i].text == ch

    def is_id(self, i: int, name: str | None = None) -> bool:
        """Whether token `i` is an identifier, and `name` when given."""
        return i < len(self.t) and self.t[i].kind == "id" and (name is None or self.t[i].text == name)

    def after_group(self, i: int) -> int:
        """The index after the bracket group opening at `i`."""
        depth = 0
        for j in range(i, len(self.t)):
            if self.t[j].kind == "p":
                depth += (self.t[j].text in OPENERS) - (self.t[j].text in CLOSERS)
                if depth == 0:
                    return j + 1
        return len(self.t)

    def step(self, i: int) -> int:
        """The index after the token at `i`, or after the whole group it opens."""
        return self.after_group(i) if self.t[i].kind == "p" and self.t[i].text in OPENERS else i + 1

    def to_semicolon(self, i: int, end: int) -> int:
        """The index after the next `;` outside every group."""
        while i < end and not self.is_p(i, ";"):
            i = self.step(i)
        return min(i + 1, end)

    def to_body(self, i: int, end: int) -> int:
        """The index after the item's `;`, or after its `{` body when that comes first."""
        while i < end and not self.is_p(i, ";") and not self.is_p(i, "{"):
            i = self.step(i)
        return min(self.after_group(i) if self.is_p(i, "{") else i + 1, end)

    def read_gate(self, body: tuple[rust_attrs.Tok, ...]) -> bool | None:
        """What the attribute `body` does to its item in this world; a cfg the reader cannot parse is kept in `unread` and gates as unknown."""
        try:
            return rust_attrs.gate(body, self.world)
        except rust_attrs.CfgError as why:
            self.unread.append(f"line {body[0].line if body else 0}: {why}")
            return None

    def inner_gate(self, lo: int, hi: int) -> bool | None:
        """What the inner attributes opening the body between `lo` and `hi` do to all of it."""
        held, k = True, lo
        while self.is_p(k, "#") and self.is_p(k + 1, "!") and self.is_p(k + 2, "["):
            close = self.after_group(k + 2)
            held = rust_attrs.conj([held, self.read_gate(tuple(self.t[k + 3 : close - 1]))])
            k = close
        return held

    def record(self, owner: str | None, name: str, kind: str, gate: bool | None) -> None:
        """Add `name` (`Owner::name` inside an impl, trait or enum) as a `kind` in the current module unless the world drops the item."""
        if gate is not False and name != "_":
            self.defs.append(Def(name if owner is None else f"{owner}::{name}", kind, tuple(m.name for m in self.inline), gate))

    def self_type(self, lo: int, hi: int) -> str:
        """The type an `impl` header between `lo` and `hi` is for: the last path segment after `for`, past generics, references and lifetimes."""
        depth, at = 0, lo
        if self.is_p(lo, "<"):
            for k in range(lo, hi):
                depth += self.is_p(k, "<") - self.is_p(k, ">")
                if depth == 0:
                    at = k + 1
                    break
        depth, found = 0, None
        for k in range(at, hi):
            depth += self.is_p(k, "<") - (self.is_p(k, ">") and not self.is_p(k - 1, "-"))
            if depth == 0 and self.is_id(k, "for"):
                found = k + 1
        name = ""
        k = found if found is not None else at
        while k < hi:
            if self.is_id(k, "where") or self.t[k].text in "<([":
                break
            if self.is_id(k) and self.t[k].text not in TYPE_SKIPPED:
                name = self.t[k].text
            k += 1
        return name

    def enum_variants(self, name: str, lo: int, hi: int, gate: bool | None) -> None:
        """Record `Enum::Variant` for each variant between `lo` and `hi`, gated by its own attributes; a variant that is a macro variable is not named."""
        k, held = lo, True
        while k < hi:
            if self.is_p(k, "#"):
                at = k + 1 + self.is_p(k + 1, "!")
                close = self.step(at)
                if at == k + 1 and self.is_p(at, "["):
                    held = rust_attrs.conj([held, self.read_gate(tuple(self.t[at + 1 : close - 1]))])
                k = close
                continue
            if self.is_id(k):
                self.record(name, self.t[k].text, "variant", rust_attrs.conj([gate, held]))
            while k < hi and not self.is_p(k, ","):
                k = self.step(k)
            k += 1
            held = True

    def invocation(self, i: int, end: int, gate: bool | None) -> int | None:
        """The index after an item-level `name! group;` at `i`, or None."""
        if not (self.is_id(i) and self.is_p(i + 1, "!") and i + 2 < end and self.t[i + 2].text in OPENERS):
            return None
        stop = self.after_group(i + 2)
        if gate is not False:
            site = (tuple(self.inline), gate)
            self.invoked.setdefault(self.t[i].text, set()).add(site)
            self.passed.append((self.t[i].text, {x.text for x in self.t[i + 3 : stop - 1] if x.kind == "id"}, site))
        if self.t[i].text in DECLARING:
            self.declared(i, stop, gate)
        return stop + self.is_p(stop, ";")

    def declared(self, i: int, stop: int, gate: bool | None) -> None:
        """Read the enum an `enum_with_all!` or `enum_with_variant_names!` invocation at `i` declares, and the associated const the macro gives it."""
        first = len(self.defs)
        self.items(i + 3, stop - 1, None, gate)
        for made in [d for d in self.defs[first:] if d.kind == "enum" and "::" not in d.name]:
            self.record(made.name, DECLARING[self.t[i].text], "const", made.gate)

    def qualified(self, j: int, end: int) -> int:
        """The index of the keyword that follows the visibility and qualifiers from `j`."""
        while j < end:
            if self.is_id(j, "pub"):
                j = self.step(j + 1) if self.is_p(j + 1, "(") else j + 1
            elif self.t[j].kind == "id" and (self.t[j].text in QUALIFIERS or (self.t[j].text == "const" and self.is_id(j + 1) and self.t[j + 1].text in CONST_QUALIFIED)):
                j += 1
            elif self.is_id(j, "extern"):
                j += 1 + (j + 1 < end and self.t[j + 1].kind == "str")
            else:
                break
        return j

    def items(self, i: int, end: int, owner: str | None, gate: bool | None) -> None:
        """Walk the items between `i` and `end`; `owner` is the impl or trait type, None at module level; `gate` is what the enclosing items do to them."""
        held: bool | None = True
        targets: list[tuple[str | None, bool | None]] = []
        while i < end:
            if self.is_p(i, "#"):
                j = i + 1 + self.is_p(i + 1, "!")
                if self.is_p(j, "["):
                    close = self.after_group(j)
                    if j == i + 1:
                        body = tuple(self.t[j + 1 : close - 1])
                        held = rust_attrs.conj([held, self.read_gate(body)])
                        targets += rust_attrs.path_targets(body, self.world)
                    i = close
                    continue
            j = self.qualified(i, end)
            if j >= end:
                return
            i = max(self.item(j, end, owner, rust_attrs.conj([gate, held]), targets), j + 1)
            held, targets = True, []

    def item(self, j: int, end: int, owner: str | None, gate: bool | None, targets: list[tuple[str | None, bool | None]]) -> int:
        """Record what the item whose keyword is at `j` defines; the index after it."""
        kind = self.t[j].text if self.is_id(j) else ""
        nxt = j + 1
        named = self.is_id(nxt)
        if kind in ("fn", "struct", "union") and named:
            self.record(owner, self.t[nxt].text, kind, gate)
            return self.to_body(nxt + 1, end)
        if kind == "enum" and named:
            return self.enum(nxt, end, owner, gate)
        if kind in ("trait", "impl") and (named or kind == "impl"):
            return self.block(kind, nxt, end, owner, gate)
        if kind in ("type", "const", "static") and (named or self.is_id(nxt, "mut")):
            self.record(owner, self.t[nxt + self.is_id(nxt, "mut")].text, kind, gate)
            return self.to_semicolon(nxt + 1, end)
        if kind == "mod" and named:
            return self.module(nxt, end, owner, gate, targets)
        if kind == "macro_rules" and self.is_p(nxt, "!") and self.is_id(nxt + 1) and nxt + 2 < end and self.t[nxt + 2].text in OPENERS:
            return self.macro_rules(nxt, owner, gate)
        if kind in ("use", "extern"):
            return self.to_semicolon(nxt, end) if kind == "use" or self.is_id(nxt, "crate") else self.step(nxt) if nxt < end else end
        if owner is None and (stop := self.invocation(j, end, gate)) is not None:
            return stop
        return self.step(j) if j < end else end

    def enum(self, nxt: int, end: int, owner: str | None, gate: bool | None) -> int:
        """Record the enum named at `nxt` and its variants; the index after its body."""
        name = self.t[nxt].text
        self.record(owner, name, "enum", gate)
        k = nxt + 1
        while k < end and not self.is_p(k, "{"):
            k += 1
        stop = min(self.after_group(k), end)
        self.enum_variants(name, k + 1, stop - 1, gate)
        return stop

    def block(self, kind: str, nxt: int, end: int, owner: str | None, gate: bool | None) -> int:
        """Record a trait (named at `nxt`) and read the body of a trait or an impl as members of its type; the index after it."""
        name = self.t[nxt].text if kind == "trait" else ""
        if name:
            self.record(owner, name, "trait", gate)
        k = nxt + bool(name)
        while k < end and not self.is_p(k, "{") and not self.is_p(k, ";"):
            k += 1
        stop = min(self.after_group(k), end) if self.is_p(k, "{") else k + 1
        if self.is_p(k, "{") and owner is None:
            self.items(k + 1, stop - 1, name or self.self_type(nxt, k), gate)
        return stop

    def module(self, nxt: int, end: int, owner: str | None, gate: bool | None, targets: list[tuple[str | None, bool | None]]) -> int:
        """Record the module named at `nxt`; read an inline body in place, or note an out-of-line `mod name;` for the mount graph; the index after it."""
        name = self.t[nxt].text
        if self.is_p(nxt + 1, "{"):
            stop = self.after_group(nxt + 1)
            body = rust_attrs.conj([gate, self.inner_gate(nxt + 2, stop - 1)])
            self.record(owner, name, "mod", body)
            if body is not False and any(target is None for target, _ in targets):
                self.unread.append(f"line {self.t[nxt].line}: `#[path]` of `mod {name} {{` is not one plain string")
            self.inline.append(Inline(name, tuple(targets)))
            self.items(nxt + 2, stop - 1, None, body)
            self.inline.pop()
            return stop
        self.record(owner, name, "mod", gate)
        if gate is not False:
            if any(target is None for target, _ in targets):
                self.unread.append(f"line {self.t[nxt].line}: `#[path]` of `mod {name};` is not one plain string")
            self.mods.append(ModLine(tuple(self.inline), name, tuple(targets), gate))
        return nxt + 2

    def macro_rules(self, nxt: int, owner: str | None, gate: bool | None) -> int:
        """Record the `macro_rules!` at `nxt`; unless the world drops it, keep its body for the invocations that instantiate it; the index after it."""
        name = self.t[nxt + 1].text
        self.record(owner, name, "macro", gate)
        stop = self.after_group(nxt + 2)
        if gate is not False:
            self.macros[name] = (nxt + 2, stop, gate)
            if any(self.is_p(k, "$") and self.is_id(k + 1) and self.is_p(k + 2, "!") for k in range(nxt + 2, stop)):
                self.callbacks.add(name)
        return stop + self.is_p(stop, ";")

    def unfold(self) -> list[Def]:
        """The definitions, with the items of every macro something invokes."""
        self.items(0, len(self.t), None, self.inner_gate(0, len(self.t)))
        done: set[tuple[str, Site]] = set()
        while True:
            for macro, names, site in self.passed:
                if macro in self.callbacks:
                    for name in names:
                        self.invoked.setdefault(name, set()).add(site)
            todo = [(n, s) for n in self.macros for s in self.invoked.get(n, ()) if (n, s) not in done]
            if not todo:
                return self.defs
            for name, site in todo:
                done.add((name, site))
                lo, hi, made = self.macros[name]
                self.inline[:] = site[0]
                self.transcribe(lo, hi, rust_attrs.conj([site[1], made]))
            self.inline.clear()

    def transcribe(self, lo: int, hi: int, gate: bool | None) -> None:
        """Read each `=> { .. }` transcriber of the macro body between `lo` and `hi` as items."""
        k = lo + 1
        while k < hi - 1:
            if self.is_p(k, "=") and self.is_p(k + 1, ">") and k + 2 < hi and self.t[k + 2].text in OPENERS:
                stop = self.after_group(k + 2)
                self.items(k + 3, stop - 1, None, gate)
                k = stop
            else:
                k = self.step(k)


def bound(target: ast.expr) -> list[str]:
    """The names an assignment target binds: a name, or the names of a tuple, list or starred unpacking; an attribute or a subscript binds none."""
    if isinstance(target, ast.Name):
        return [target.id]
    if isinstance(target, (ast.Tuple, ast.List)):
        return [n for t in target.elts for n in bound(t)]
    return bound(target.value) if isinstance(target, ast.Starred) else []


def python_defs(source: str) -> list[Def]:
    """What a Python file binds at module level: a class, a def or an assignment."""
    found: list[Def] = []
    for node in ast.parse(source).body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            found.append(Def(node.name, "class" if isinstance(node, ast.ClassDef) else "def", (), True))
        elif isinstance(node, (ast.Assign, ast.AnnAssign)) and (not isinstance(node, ast.AnnAssign) or node.value is not None):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            found += [Def(n, "assign", (), True) for t in targets for n in bound(t)]
    return found


def item_name(item: str) -> str:
    """The name an item spells without its `!` or `()` mark."""
    return item.removesuffix("!").removesuffix("()")


def wanted(item: str, suffix: str) -> frozenset[str]:
    """The kinds an item's spelling names: `name!` macro, `name()` fn, `Type::name` member, `NAME` const, `Name` type, `name` mod."""
    table = KINDS.get(suffix)
    if table is None:
        return frozenset({"key"})
    if item.endswith("!"):
        return frozenset({"macro"})
    if item.endswith("()"):
        return table["fn"]
    bare = item_name(item).rsplit("::", 1)[-1].lstrip("_") or "_"
    if "::" in item:
        return MEMBER_KINDS
    if bare.isupper():
        return table["const"] | (table["type"] if len(bare) == 1 else frozenset())
    return table["type"] if bare[0].isupper() else table["plain"]


def holds(found: list[Def], item: str, suffix: str) -> bool | None:
    """True when `found` has a module-level definition of the item's kind that every build holds, None when only an unread cfg decides, else False."""
    kinds = wanted(item, suffix)
    gates = [d.gate for d in found if d.name == item_name(item) and d.kind in kinds and not d.mods]
    return True if True in gates else None if gates else False


def definitions_of(source: str, suffix: str, world: rust_attrs.World) -> list[Def] | None:
    """What a file of kind `suffix` with text `source` defines (a Rust file read in `world`); None when the kind cannot be read for items."""
    match suffix:
        case ".rs":
            scan = Scan(source, world)
            found = scan.unfold()
            if scan.unread:
                raise ValueError("; ".join(scan.unread))
            return found
        case ".py":
            return python_defs(source)
        case ".yaml" | ".yml":
            return [Def(key, "key", (), True) for key in YAML_KEY.findall(source)]
        case _:
            return None


def elsewhere(found: list[Def], item: str) -> str:
    """How `found` holds the name of `item` when it does not hold the item, or an empty string."""
    seen = sorted({d.kind + (f" in `mod {'::'.join(d.mods)}`" if d.mods else "") for d in found if d.name == item_name(item)})
    return f": the name is held only as {', '.join(seen)}" if seen else ""


class Target(NamedTuple):
    """One compiled root file of a package: its kind and the package's feature sets."""

    path: str
    kind: str
    defaults: frozenset[str]
    every: frozenset[str]


class View(NamedTuple):
    """One way to build the targets of a kind: with `cfg(test)` or without it, with every feature or the default ones."""

    kind: str
    test: bool
    every: bool


VIEWS = {
    "product": View("product", False, False),
    "test": View("test", True, True),
    "unit": View("product", True, False),
    "feature": View("product", False, True),
    "other": View("other", True, True),
}
BUILDS = {"product": ("product",), "harness": ("unit", "test")}
ONLY_TEST = "is compiled only in test builds (cfg(test) or a test crate) and the row's world is product"
ONLY_FEATURE = "is compiled only under a feature outside the default features"
ONLY_OTHER = "is compiled only by an example, a bench or a build script"
NOT_BUILT = {
    "product": (("unit", ONLY_TEST), ("test", ONLY_TEST), ("feature", ONLY_FEATURE), ("other", ONLY_OTHER)),
    "harness": (("feature", ONLY_FEATURE), ("other", ONLY_OTHER)),
}
KIND_OF = {"lib": "product", "rlib": "product", "dylib": "product", "cdylib": "product", "staticlib": "product", "proc-macro": "product", "bin": "product", "test": "test"}


def feature_closure(features: dict[str, list[str]], start: str) -> frozenset[str]:
    """The features `start` turns on, through the features it lists (`dep:x` and weak `x?/y` entries turn none on)."""
    seen: set[str] = set()
    todo = [start] if start in features else []
    while todo:
        name = todo.pop()
        if name not in seen:
            seen.add(name)
            todo += [child for entry in features[name] if not entry.startswith("dep:") and "?/" not in entry and (child := entry.split("/")[0]) in features]
    return frozenset(seen)


def targets_of(root: Path) -> list[Target]:
    """Every root file `cargo metadata` lists for the packages under `root`, each with its kind and its package's features."""
    try:
        run = subprocess.run(["cargo", "metadata", "--no-deps", "--offline", "--format-version", "1"], cwd=root, capture_output=True, text=True, errors="replace")
    except OSError as why:
        raise MapError(f"cargo metadata cannot run in {root}: {why}") from why
    if run.returncode:
        raise MapError(f"cargo metadata failed in {root}: {run.stderr.strip()[-300:]}")
    base = root.resolve()
    found = []
    for package in json.loads(run.stdout)["packages"]:
        features = package["features"]
        for target in package["targets"]:
            src = Path(target["src_path"]).resolve()
            if src.is_relative_to(base):
                kind = next((KIND_OF[k] for k in target["kind"] if k in KIND_OF), "other")
                found.append(Target(src.relative_to(base).as_posix(), kind, feature_closure(features, "default"), frozenset(features)))
    return found


class Mounts:
    """Which Rust files a build compiles: from every root file `cargo metadata` lists, over the `mod` lines each file holds in the world its build reads them in."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.targets = targets_of(root)
        self.scans: dict[tuple[str, rust_attrs.World], Scan] = {}
        self.tokens: dict[str, list[rust_attrs.Tok]] = {}
        self.views: dict[str, dict[str, tuple[bool, rust_attrs.World]]] = {}

    def scan(self, path: str, world: rust_attrs.World) -> Scan:
        """The scan of the Rust file at `path` read in `world`."""
        if (path, world) not in self.scans:
            if path not in self.tokens:
                self.tokens[path] = rust_attrs.lex((self.root / path).read_text(errors="replace"))
            scan = Scan("", world, self.tokens[path])
            scan.unfold()
            self.scans[(path, world)] = scan
        return self.scans[(path, world)]

    def view(self, name: str) -> dict[str, tuple[bool, rust_attrs.World]]:
        """The files the build `name` compiles, each with whether every `mod` line to it is certain and the world it is read in."""
        if name not in self.views:
            kind, test, every = VIEWS[name]
            found: dict[str, tuple[bool, rust_attrs.World]] = {}
            for target in (t for t in self.targets if t.kind == kind):
                world = rust_attrs.World(test, target.every if every else target.defaults)
                for path, sure in self.reach(target.path, world).items():
                    if path not in found or (sure and not found[path][0]):
                        found[path] = (sure, world)
            self.views[name] = found
        return self.views[name]

    def inline_dirs(self, path: str, home: str, inline: tuple[Inline, ...]) -> list[tuple[str, bool]]:
        """The directories the inline modules around a `mod` line may stand for, each with whether it is certain: a `#[path]` on one replaces its name, from the file's directory at the outermost."""
        out = [(home, True)]
        for depth, hop in enumerate(inline):
            nxt = []
            for cur, sure in out:
                base = posixpath.dirname(path) if depth == 0 else cur
                nxt += [(posixpath.normpath(posixpath.join(base, target)), sure and gate is True) for target, gate in hop.targets if target is not None]
                if not hop.targets or any(gate is not True for _, gate in hop.targets):
                    nxt.append((posixpath.join(cur, hop.name), sure and not hop.targets))
            out = nxt
        return out

    def children(self, path: str, home: str, line: ModLine) -> list[tuple[str, str | None, bool]]:
        """The files the `mod` line may mount, each with the directory of its own `mod` lines (None: its own) and whether the mount is certain."""
        out: list[tuple[str, str | None, bool]] = []
        for here, sure in self.inline_dirs(path, home, line.inline):
            base = here if line.inline else posixpath.dirname(path)
            held = sure and line.gate is True
            out += [(posixpath.normpath(posixpath.join(base, target)), None, sure and rust_attrs.conj([line.gate, gate]) is True) for target, gate in line.targets if target is not None]
            if not line.targets or any(gate is not True for _, gate in line.targets):
                out += [(posixpath.join(here, f"{line.name}.rs"), posixpath.join(here, line.name), held and not line.targets), (posixpath.join(here, line.name, "mod.rs"), posixpath.join(here, line.name), held and not line.targets)]
        return out

    def reach(self, root_file: str, world: rust_attrs.World) -> dict[str, bool]:
        """The files `root_file` compiles in `world`, each with whether every `mod` line to it is certain (a line under a cfg the reader does not know is not)."""
        home = {root_file: posixpath.dirname(root_file)}
        sure = {root_file: True}
        todo = [root_file]
        while todo:
            path = todo.pop()
            for line in self.scan(path, world).mods:
                for child, dir_, certain in self.children(path, home[path], line):
                    held = sure[path] and certain
                    if (self.root / child).is_file() and (child not in sure or (held and not sure[child])):
                        home.setdefault(child, dir_ if dir_ is not None else posixpath.dirname(child))
                        sure[child] = held
                        todo.append(child)
        return sure

    def verdict(self, path: str, row_world: str) -> tuple[rust_attrs.World | None, str | None]:
        """The world a `row_world` build compiles the Rust file at `path` in, or None and why no such build compiles it with certainty."""
        hits = [hit for name in BUILDS[row_world] if (hit := self.view(name).get(path)) is not None]
        for sure, world in hits:
            if sure:
                return world, None
        if hits:
            return None, "is mounted under a cfg this scan does not read"
        return None, next((why for name, why in NOT_BUILT[row_world] if path in self.view(name)), "is compiled by no crate: no `mod` line reaches it")


def adr_numbers(cell: str) -> list[str]:
    """The four-digit numbers of every `ADR-` mention in a cell; a mention that is not four digits is a MapError."""
    found = []
    for m in re.finditer(r"ADR-(\d*)", cell):
        if len(m.group(1)) != ADR_DIGITS:
            raise MapError(f"`ADR-{m.group(1)}` is not a {ADR_DIGITS}-digit ADR number")
        found.append(m.group(1))
    return found


def adr_problem(root: Path, row: Row) -> str | None:
    """The ADR cell names ADR files that exist, or starts with `none`."""
    try:
        numbers = adr_numbers(row.adr)
    except MapError as why:
        return f"{why} ({row.concern})"
    if not numbers:
        return None if row.adr.startswith("none") else f"ADR cell `{row.adr}` names no ADR and does not start with `none` ({row.concern})"
    files = [p.name for p in (root / "docs/adr").glob("*")]
    gone = next((n for n in numbers if not any(f.startswith(f"{n}-") for f in files)), None)
    return f"ADR-{gone} has no file in docs/adr ({row.concern})" if gone else None


def defined_in(root: Path, mounts: Mounts | None, path: str, world: rust_attrs.World | None) -> tuple[list[Def] | None, list[str]]:
    """What the file at `path` defines, with the cfg texts the scan could not read; a Rust file is read in the `world` a build compiles it in."""
    if mounts is not None and world is not None:
        scan = mounts.scan(path, world)
        return scan.defs, scan.unread
    return definitions_of((root / path).read_text(errors="replace"), Path(path).suffix, rust_attrs.World(False, None)), []


def path_problems(root: Path, mounts: Mounts | None, row: Row, path: str, items: tuple[str, ...]) -> list[str]:
    """Every way the file at `path` fails to be a compiled file that defines each of `items`."""
    full = root / path
    if not full.exists():
        return [f"`{path}` ({row.concern}) does not exist"]
    if full.is_dir():
        return [f"`{path}` is a directory: items cannot be checked in it ({row.concern})"]
    world = None
    if mounts is not None and path.endswith(".rs"):
        world, why = mounts.verdict(path, row.world)
        if world is None:
            return [f"`{path}` {why} ({row.concern}): a seam is defined in code a build compiles"]
    try:
        found, unread = defined_in(root, mounts, path, world)
    except (SyntaxError, ValueError) as why:
        return [f"`{path}` cannot be read for items: {why}"]
    if unread:
        return [f"`{path}` holds a cfg or `#[path]` this scan cannot read ({'; '.join(unread)}) ({row.concern})"]
    out = []
    for item in items:
        held = None if found is None else holds(found, item, full.suffix)
        if found is None:
            out.append(f"`{path}` is a {full.suffix} file: items cannot be checked in it (`{item}`)")
        elif held is False:
            out.append(f"`{path}` does not define `{item}`{elsewhere(found, item)}")
        elif held is None:
            out.append(f"`{path}` defines `{item}` only under a cfg this scan does not read")
    return out


def problems(root: Path, rows: tuple[Row, ...]) -> list[str]:
    """Every way the rows disagree with the tree under `root`: each seam item and each `path`: `item` the refused-shapes cell names must be defined in compiled code."""
    out: list[str] = []
    mounts = Mounts(root) if any(p.endswith(".rs") for r in rows for p, _ in (*r.seams, *r.refs)) else None
    for row in rows:
        for path, items in (*row.seams, *((p, (i,)) for p, i in row.refs)):
            out += path_problems(root, mounts, row, path, items)
        if (why := adr_problem(root, row)) is not None:
            out.append(why)
    return out


def grade(root: Path = ROOT) -> list[str]:
    """The problems of the map in the tree at `root`: an unreadable map is one problem."""
    try:
        return problems(root, parse((root / MAP_PATH).read_text()))
    except MapError as why:
        return [str(why)]


def table(*rows: str, tail: str = "") -> str:
    """A design-rules document holding a Seam map table of the given row lines."""
    return "\n".join(["# Rules", "", HEADING, "prose first", "", HEADER, SEPARATOR, *rows, tail]) + "\n\n## Enforcement\nx\n"


def refused(doc: str) -> str:
    """The MapError text `parse` raises for `doc`, or an empty string when it reads."""
    try:
        parse(doc)
    except MapError as why:
        return str(why)
    return ""


@contextmanager
def git_pair(base_files: dict[str, str], head_files: dict[str, str | None]) -> Iterator[tuple[Path, str]]:
    """A temporary git repo with a base commit of `base_files` and a head commit applying `head_files` (None deletes); yields (root, the base rev)."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        def git(*args: str) -> None:
            subprocess.run(["git", "-C", tmp, "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", "-c", "user.email=t@t", "-c", "user.name=t", *args], check=True, capture_output=True, env=env)

        def write(files: dict[str, str | None]) -> None:
            for name, text in files.items():
                if text is None:
                    (root / name).unlink()
                else:
                    (root / name).parent.mkdir(parents=True, exist_ok=True)
                    (root / name).write_text(text)
            git("add", "-A")
            git("commit", "-q", "--allow-empty", "-m", "c")

        git("init", "-q")
        write(base_files)
        write(head_files)
        yield root, "HEAD~1"


def self_test_reader() -> None:
    """The reader refuses every table shape it does not understand."""
    good = "| a | `src/x.rs`: `X` | b | none | product |"
    assert len(parse(table(good))) == 1
    assert len(parse(table(good, tail="\n"))) == 1, "blank lines after the last row end the table"
    assert "no `## Seam map` section" in refused("# no section"), "no section"
    assert "2 `## Seam map` sections" in refused(table(good) + "\n## Seam map\nmore\n"), "a second section is an error"
    assert "not exactly" in refused(table(good).replace(HEADING, "## Seam  map")), "a loosely spelled heading is an error"
    assert "header" in refused(table(good).replace(HEADER, "| a | b |")), "a wrong header is an error"
    assert "not followed by" in refused(table(good).replace(SEPARATOR, "|--|--|--|--|")), "a wrong separator is an error"
    assert "blank line" in refused(table(good, "", "| c | `src/y.rs`: `Y` | d | none | product |")), "a blank line inside the table is an error"
    assert "blank line" in refused(table(good, "", "a sentence after the table")), "prose after the table is an error"
    assert "not a table row" in refused(table(good, " " + good)), "an indented row is an error"
    assert "not a table row" in refused(table(good, "a stray sentence")), "a stray sentence is an error"
    assert "3 cells" in refused(table("| a | x | y |")), "a short row is an error"
    assert "4 cells" in refused(table("| a | `src/x.rs`: `X` | b | none |")), "a row with no world cell is an error"
    assert "6 cells" in refused(table("| a | `src/x.rs`: `X` | b | none | product | e |")), "a long row is an error"
    assert "world cell" in refused(table("| a | `src/x.rs`: `X` | b | none | tests |")), "a world other than product or harness is an error"
    assert parse(table("| a | `src/x.rs`: `x()`, `y!`, `T::z()`, `T::Z` | b | none | harness |"))[0].world == "harness", "the world cell is read"
    assert "no concern" in refused(table("|  | `src/x.rs`: `X` | b | none | product |")), "an empty concern is an error"
    assert "no path" in refused(table("| a | no ticks | b | none | product |")), "a row with no path is an error"
    assert "before any path" in refused(table("| a | `X` | b | none | product |")), "an item before a path is an error"
    assert "names no item" in refused(table("| a | `src/x.rs` | b | none | product |")), "a bare path is an error"
    assert "names no item" in refused(table("| a | `src/x.rs`: `X`; `tests/offline/` | b | none | product |")), "a directory path has no item"
    assert "names no item" in refused(table("| a | `src/x.rs`; `docs/y.yaml`: `Y` | b | none | product |")), "every path of a row needs an item, not the row"
    assert "unclosed backtick" in refused(table("| a | `src/x.rs: `X` | b | none | product |")), "an unclosed backtick is an error"
    assert "not an item name" in refused(table("| a | `src/x.rs`: `A::b::c` | b | none | product |")), "a deep item path is an error"
    assert "not an item name" in refused(table("| a | `src/x.rs`: `X Y` | b | none | product |")), "a spaced item is an error"
    assert "share the concern" in refused(table(good, "| a | `src/y.rs`: `Y` | b | none | product |")), "a concern is one row"
    assert "holds no table rows" in refused(table()), "an empty table is an error"
    spaced = parse(table("|  a  | `src/x.rs`:   `X` | b | none | product |"))
    assert spaced == parse(table(good)), "a re-spaced row is the same row"


PRODUCT = rust_attrs.World(False, None)
UNIT = rust_attrs.World(True, None)


def names_of(src: str, world: rust_attrs.World = PRODUCT) -> set[str]:
    """The names a Rust source defines in `world`, whatever their kind or module."""
    return {d.name for d in Scan(src, world).unfold()}


def self_test_cfg() -> None:
    """One cfg reader: `test`, `feature` and `#[test]` are known, every other predicate is unknown, a malformed cfg is an error."""
    prod, unit = rust_attrs.World(False, frozenset({"d"})), rust_attrs.World(True, frozenset({"d"}))

    def gate_of(attr: str, world: rust_attrs.World) -> bool | None:
        return rust_attrs.gate(rust_attrs.attributes(rust_attrs.lex(attr))[0].body, world)

    table = [
        ("#[test]", False, True), ("#[tokio::test(flavor = \"x\")]", False, True), ("#[cfg(test)]", False, True), ("#[cfg(any(test))]", False, True),
        ("#[cfg(any(test, feature = \"seeded\"))]", False, True), ("#[cfg(not(not(test)))]", False, True), ("#[cfg(feature = \"d\")]", True, True),
        ("#[cfg(feature = \"fuzzing\")]", False, False), ("#[cfg(any(test, feature = \"d\"))]", True, True), ("#[cfg(not(coverage))]", None, None),
        ("#[cfg(all(test, unix))]", False, None), ("#[cfg(any(test, unix))]", None, True), ("#[cfg(any())]", False, False), ("#[cfg(all())]", True, True),
        ("#[cfg_attr(test, derive(Debug))]", True, True), ("#[cfg_attr(coverage, test)]", None, True), ("#[derive(Debug)]", True, True),
        ("#[cfg(tokio_unstable)]", None, None), ("#[cfg(target_os = \"linux\")]", None, None), ("#[cfg(FALSE)]", None, None),
    ]
    for attr, product_value, unit_value in table:
        assert gate_of(attr, prod) is product_value, f"{attr} in a product build is {product_value}"
        assert gate_of(attr, unit) is unit_value, f"{attr} in a test build is {unit_value}"
    assert gate_of("#[cfg(feature = \"d\")]", rust_attrs.World(False, None)) is None, "a feature set nobody gave is unknown"
    for bad in ("#[cfg]", "#[cfg(test, unix)]", "#[cfg(maybe(test))]", "#[cfg(feature = 1)]", "#[cfg(not(test, unix))]", "#[cfg(\"test\")]", "#[cfg_attr]"):
        try:
            gate_of(bad, prod)
        except rust_attrs.CfgError:
            continue
        raise AssertionError(f"{bad!r} is a cfg form no build reads and must be an error")

    def targets(attr: str) -> list[tuple[str | None, bool | None]]:
        return rust_attrs.path_targets(rust_attrs.attributes(rust_attrs.lex(attr))[0].body, prod)

    assert targets('#[path = "a.rs"]') == [("a.rs", True)]
    assert targets('#[cfg_attr(feature = "d", path = "a.rs")]') == [("a.rs", True)], "a path under a cfg_attr that holds is read"
    assert targets('#[cfg_attr(feature = "off", path = "a.rs")]') == [], "a path under a cfg_attr that is false is no path"
    assert targets('#[cfg_attr(coverage, path = "a.rs")]') == [("a.rs", None)], "a path under an unknown cfg_attr is uncertain"
    assert targets("#[path = concat!(\"a\", \".rs\")]") == [(None, True)], "a path that is no plain string is unreadable"


def self_test_rust() -> None:
    """The Rust scan counts an item at module level or in an impl of its type, and nothing else."""
    live = (
        "pub enum SourceType {\n    Alpha,\n    Beta(u8),\n}\n"
        "macro_rules! unused { () => { pub fn from_unused() {} }; }\n"
        "macro_rules! used { () => { pub struct FromMacro; impl FromMacro { pub const ALL: u8 = 1; } }; }\n"
        "macro_rules! table { ($cb:ident) => { $cb! {} }; }\n"
        "table!(used);\n"
        "impl SourceType {\n    pub const ALL: &'static [SourceType] = &[];\n    pub fn key_name(self) -> &'static str { fn inner() {} \"pub mod codes\" }\n}\n"
        "impl From<SourceType> for Other {\n    fn from(_: SourceType) -> Other { Other }\n    fn of() {}\n}\n"
        "// type alias of a thing\n/* fn hidden() {} */\n"
        "const NOTE: &str = r#\"pub fn quoted() {}\"#;\nconst RAW: &[u8] = br\"\\\";\n"
        "fn helper() { fn nested() {} impl SourceType { fn deep() {} } struct InFn; }\n"
        "pub struct Other;\n"
        "#[cfg(test)]\nmod tests {\n    fn in_tests() {}\n    pub struct TestOnly;\n}\n"
        "#[cfg(test)]\nfn solo_test() {}\n#[test]\nfn a_test() {}\n"
        "#[cfg(not(test))]\nfn product() {}\n"
        "pub mod codes { pub const BAD: u8 = 1; }\n"
        "pub trait Seam { fn needed(&self); const K: u8; }\n"
        "pub(crate) async fn qualified() {}\npub const unsafe fn forged() {}\n"
    )
    found = Scan(live, PRODUCT).unfold()
    defs = {d.name for d in found}
    for name in ("SourceType", "SourceType::Alpha", "SourceType::Beta", "SourceType::ALL", "SourceType::key_name", "Other", "Other::from", "Other::of",
                 "unused", "used", "table", "FromMacro", "FromMacro::ALL", "codes", "BAD", "NOTE", "RAW", "helper", "product", "Seam", "Seam::needed",
                 "Seam::K", "qualified", "forged"):
        assert name in defs, f"{name} is a product item"
    for name in ("inner", "nested", "deep", "InFn", "SourceType::of", "SourceType::deep", "hidden", "quoted", "alias", "in_tests", "TestOnly",
                 "solo_test", "a_test", "from_unused", "codes::BAD", "SourceKind"):
        assert name not in defs, f"{name} is not a product item"
    assert "SourceType::from" not in defs, "an impl of another type does not give this type its items"
    kinds = {(d.name, d.kind, d.mods) for d in found}
    for expect in (("SourceType", "enum", ()), ("SourceType::Alpha", "variant", ()), ("SourceType::ALL", "const", ()), ("NOTE", "const", ()), ("helper", "fn", ()),
                   ("codes", "mod", ()), ("BAD", "const", ("codes",)), ("Seam", "trait", ()), ("Seam::needed", "fn", ()), ("used", "macro", ()), ("Other", "struct", ())):
        assert expect in kinds, f"{expect} is a definition of that kind in that module"
    declaring = "enum_with_all! {\n#[derive(Debug)]\npub enum E { A, B }\n}\ncrate::engine::enum_with_variant_names! { enum D { X, Y { n: u8 } } }\n"
    assert names_of(declaring) == {"E", "E::A", "E::B", "E::ALL", "D", "D::X", "D::Y", "D::VARIANT_NAMES"}, "an enum declared through a declaring macro is an enum with its const"
    assert names_of("enum_with_all! { test_only enum K { A } }") == {"K", "K::A", "K::ALL"}, "a test_only declaration is the same enum"
    assert names_of("other! { enum Q { A } }") == set(), "an enum inside any other macro invocation is not read"
    assert names_of("#[cfg(test)]\nenum_with_all! { enum T { Z } }\nmod m { enum_with_all! { enum U { A } } }") == {"m", "U", "U::A", "U::ALL"}, "a declaring invocation follows the gate and the module around it"
    lone = names_of("fn x() {}\nmacro_rules! m { () => { fn y() {} }; }\nfn z() { m!(); }\n")
    assert lone == {"x", "m", "z"}, f"a macro invoked only inside a fn body is not instantiated: {lone}"
    assert names_of("br\"\\\"; fn a() {} /* \" */ fn b() {}") == {"a", "b"}, "a raw byte string with a backslash closes at its quote"
    assert names_of("#[cfg(all(test, unix))] mod t { fn a() {} }\nmod live { fn b() {} }") == {"live", "b"}
    assert names_of("#[test]\nfn a_test() {}\n#[cfg(test)]\nmod t { fn b() {} }\n", UNIT) == {"a_test", "t", "b"}, "a test build holds the test items"
    assert names_of("#[cfg(all(test, not(feature = \"x\")))]\nfn a() {}\nfn b() {}") == {"b"}, "a cfg that needs test is test-only whatever else it holds"
    assert names_of("#[cfg(any())]\nfn a() {}\n#[cfg(all())]\nfn b() {}") == {"b"}, "an empty any is never built and an empty all always"
    assert names_of("#[cfg(not(any(test, debug_assertions)))]\nfn a() {}\n#[cfg(not(not(test)))]\nfn b() {}") == {"a"}
    assert names_of("#[tokio::test(flavor = \"x\")]\nfn a() {}\n#[cfg_attr(test, derive(Debug))]\nstruct B;") == {"B"}, "a test-path attribute with arguments marks a test"
    assert names_of("#![cfg(test)]\nfn a() {}\nfn b() {}") == set(), "an inner cfg(test) at the top of a file hides the whole file"
    assert names_of("#![allow(dead_code)]\nfn a() {}\nfn b() {}") == {"a", "b"}, "an inner attribute is not an outer attribute of the next item"
    assert names_of("mod t { #![cfg(test)]\n fn a() {}\n fn b() {} }\nfn c() {}") == {"c"}, "an inner cfg(test) in a mod hides the mod and all of its body"
    assert names_of("mod t { #![allow(dead_code)]\n fn a() {} }") == {"t", "a"}
    assert names_of("enum E { A, #[cfg(test)] B, #[cfg(not(test))] C }") == {"E", "E::A", "E::C"}, "a variant a cfg drops is not a variant"
    assert names_of("macro_rules! m { () => { fn x() {} }; }\n#[cfg(test)]\nmod t { m!(); }") == {"m"}, "a macro invoked only from a test mod is not instantiated"
    assert names_of("macro_rules! m { () => { fn x() {} }; }\nmacro_rules! n { () => { fn y() {} }; }\nn!(m);") == {"m", "n", "y"}, "a macro named only as an argument is not invoked"
    both = "macro_rules! each { ($cb:ident) => { $cb! {} }; }\nmacro_rules! def { () => { fn z() {} }; }\neach!(def);"
    assert names_of(both) == {"each", "def", "z"}, "a macro handed to an invoked callback macro is invoked"
    assert names_of(both.replace("each!(def);", "")) == {"each", "def"}, "a callback macro nothing invokes hands nothing on"
    nested = Scan("macro_rules! m { () => { fn x() {} }; }\nmod legacy { m!(); }\n", PRODUCT).unfold()
    assert [(d.name, d.mods) for d in nested if d.name == "x"] == [("x", ("legacy",))], "a macro invoked inside a module defines its items there"
    assert names_of("#[cfg(FALSE)]\nfn a() {}\n#[cfg(not(coverage))]\nfn b() {}\n#[cfg(tokio_unstable)]\nfn c() {}") == {"a", "b", "c"}, "an item an unknown cfg decides is kept as uncertain"
    maybe = Scan("#[cfg(not(coverage))]\nfn a() {}\nfn b() {}", PRODUCT)
    assert {d.name: d.gate for d in maybe.unfold()} == {"a": None, "b": True} and not maybe.unread, "an unknown predicate is no error, and the item it gates is uncertain"
    for bad in ("#[cfg(test, unix)]\nfn a() {}", "#[cfg(maybe(test))]\nfn a() {}", "#[cfg]\nfn a() {}", "#[cfg(feature = 1)]\nfn a() {}", "#[path = x]\nmod a;"):
        scan = Scan(bad, PRODUCT)
        scan.unfold()
        assert scan.unread, f"{bad!r} is a form this scan cannot read and must be reported for the file that holds it"
    both_paths = Scan('#[cfg_attr(test, path = "a.rs")]\n#[cfg_attr(coverage, path = "b.rs")]\nmod m;', PRODUCT)
    both_paths.unfold()
    assert [(m.name, m.targets) for m in both_paths.mods] == [("m", (("b.rs", None),))], "a mod line keeps the path attributes the world holds, through cfg_attr"


def self_test_tree() -> None:
    """A map is graded against a tree: a moved path, an undefined item, a bad ADR cell and every shape the scan refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "docs/adr").mkdir(parents=True)
        (root / "src").mkdir()
        (root / "docs/adr/0042-x.md").write_text("")
        (root / "Cargo.toml").write_text('[package]\nname = "t"\nversion = "0.0.0"\nedition = "2021"\n[workspace]\nmembers = ["crates/inner"]\n[features]\ndefault = ["d"]\nd = []\nother = []\n')
        (root / "src/lib.rs").write_text(
            "pub mod engine;\n#[cfg(test)]\nmod only_test;\nmod kinds;\nmod cov;\n#[cfg(coverage)]\nmod cov_only;\nmod broken_cfg;\nmod nm;\nmod mrs;\nmod pa;\nmod pm;\n"
            '#[path = "qd/q.rs"]\nmod qd;\n#[path = "ppr"]\nmod inlr {\n    #[path = "x.rs"]\n    mod xr;\n}\n'
            '#[cfg(feature = "other")]\nmod gated;\n#[cfg(any(test, feature = "seeded"))]\nmod seeded;\n#[cfg(feature = "d")]\nmod on;\n'
        )
        (root / "src/only_test.rs").write_text("pub struct Held;\n")
        (root / "src/gated.rs").write_text("pub struct Held;\n")
        (root / "src/seeded.rs").write_text("pub struct Held;\n")
        (root / "src/on.rs").write_text("pub struct Held;\n")
        (root / "src/cov.rs").write_text("#[cfg(not(coverage))]\npub fn covered() {}\n#[cfg(tokio_unstable)]\npub fn unstable() {}\npub fn plain() {}\n")
        (root / "src/cov_only.rs").write_text("pub struct Held;\n")
        (root / "src/broken_cfg.rs").write_text("#[cfg(test, unix)]\nfn a() {}\npub fn b() {}\n")
        (root / "src/kinds.rs").write_text("pub const SEAM: u8 = 1;\npub type Alias = u8;\npub mod legacy { pub fn old() {} pub struct Old; }\npub fn seam() {}\nconst Oracle: u8 = 1;\nmacro_rules! mac { () => {} }\nmac!();\npub mod empty {}\n")
        (root / "src/orphan.rs").write_text("pub struct Held;\n")
        (root / "src/nm/inner").mkdir(parents=True)
        (root / "src/inner").mkdir()
        (root / "src/mrs/inner").mkdir(parents=True)
        (root / "src/nm.rs").write_text('mod inner {\n    #[path = "pc.rs"]\n    mod cc;\n}\n#[path = "flat.rs"]\nmod fl;\n')
        (root / "src/nm/inner/pc.rs").write_text("pub fn nm_right() {}\n")
        (root / "src/inner/pc.rs").write_text("pub fn nm_wrong() {}\n")
        (root / "src/flat.rs").write_text("pub fn flat() {}\n")
        (root / "src/mrs/mod.rs").write_text('mod inner {\n    #[path = "pc.rs"]\n    mod cc;\n}\n')
        (root / "src/mrs/inner/pc.rs").write_text("pub fn mrs_right() {}\n")
        (root / "src/mrs/pc.rs").write_text("pub fn mrs_wrong() {}\n")
        inline_paths = {
            "src/pa.rs": '#[path = "pp"]\nmod inl_f {\n    mod xf;\n}\n#[path = "pp2"]\nmod inl_g {\n    #[path = "yg.rs"]\n    mod yg;\n}\nmod o {\n    #[path = "pp3"]\n    mod i {\n        mod zh;\n    }\n}\n'
            '#[path = "pp4"]\nmod inl_n {\n    mod mid {\n        mod wn;\n    }\n}\n#[cfg_attr(coverage, path = "ppc")]\nmod inl_c {\n    mod xc;\n}\n',
            "src/pm/mod.rs": '#[path = "pp"]\nmod inl_j {\n    mod xj;\n}\n',
            "src/qd/q.rs": '#[path = "pp"]\nmod inl_k {\n    mod xk;\n}\n',
        }
        real_wrong = {
            "src/pp/xf.rs": "src/pa/inl_f/xf.rs", "src/pp2/yg.rs": "src/pa/inl_g/yg.rs", "src/pa/o/pp3/zh.rs": "src/pa/o/i/zh.rs", "src/pp4/mid/wn.rs": "src/pa/inl_n/mid/wn.rs",
            "src/pm/pp/xj.rs": "src/pm/inl_j/xj.rs", "src/qd/pp/xk.rs": "src/qd/inl_k/xk.rs", "src/ppr/x.rs": "src/inlr/x.rs",
        }
        for name, text in inline_paths.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text(text)
        for real, wrong in real_wrong.items():
            for name, fn in ((real, "right"), (wrong, "wrong")):
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(f"pub fn {fn}() {{}}\n")
        (root / "dev").mkdir()
        (root / "dev/cursor_case.rs").write_text("pub fn cursor_case() {}\n")
        (root / "examples").mkdir()
        (root / "examples/ex.rs").write_text("pub fn ex_case() {}\nfn main() {}\n")
        (root / "benches").mkdir()
        (root / "benches/b.rs").write_text("pub fn bench_case() {}\n")
        (root / "crates/inner/src").mkdir(parents=True)
        (root / "crates/inner/Cargo.toml").write_text('[package]\nname = "inner"\nversion = "0.0.0"\nedition = "2021"\n')
        (root / "crates/inner/src/lib.rs").write_text("mod a;\n")
        (root / "crates/inner/src/a.rs").write_text("pub fn inner_a() {}\n")
        (root / "crates/inner/src/b.rs").write_text("pub fn inner_b() {}\n")
        (root / "tests").mkdir()
        (root / "tests/suite.rs").write_text('#[path = "helpers/lent.rs"]\nmod lent;\nmod common;\n#[cfg_attr(test, path = "helpers/via_attr.rs")]\nmod via_attr;\n#[path = "../src/only_test.rs"]\nmod mounted_test_file;\n')
        (root / "tests/helpers").mkdir()
        (root / "tests/helpers/lent.rs").write_text("pub fn lent() {}\n")
        (root / "tests/helpers/via_attr.rs").write_text("pub fn via_attr() {}\n")
        (root / "tests/common").mkdir()
        (root / "tests/common/mod.rs").write_text("pub fn shared() {}\n")
        (root / "tests/common/unmounted.rs").write_text("pub fn skip_live() {}\n")
        (root / "src/engine.rs").write_text("pub enum SourceType { Alpha }\nimpl SourceType { pub const ALL: u8 = 1; }\npub struct Other;\nimpl From<SourceType> for Other { fn of() {} }\n")
        (root / "src/lib.py").write_text('def kept():\n    def inner(): pass\nNAME = 1\nclass K:\n    attr = 1\nif True:\n    late = 1\n# def gone():\n"""def doc():"""\nNAME.a = 2\nTABLE["b"] = 1\nfirst, (second, *rest) = 1, (2, 3)\nOracle = None\nclass Real: pass\n')
        (root / "docs/seams.yaml").write_text("seams:\n  - id: a\n# commented: 1\n")
        (root / "docs/notes.md").write_text("# n\n")
        (root / "src/broken.py").write_text("def (:\n")

        def held(cell: str, adr: str = "ADR-0042", world: str = "product") -> list[str]:
            return problems(root, parse(table(f"| a | {cell} | b | {adr} | {world} |")))

        def not_compiled(path: str, why: str) -> list[str]:
            return [f"`{path}` {why} (a): a seam is defined in code a build compiles"]

        assert held("`src/engine.rs`: `SourceType`, `SourceType::Alpha`, `SourceType::ALL`") == []
        assert held("`src/lib.py`: `kept()`, `NAME`, `K`, `first`, `second`, `rest`, `Real`", "none (a ledger)") == []
        assert held("`src/lib.py`: `a`, `b`, `TABLE`") == [f"`src/lib.py` does not define `{n}`" for n in ("a", "b", "TABLE")], "an attribute or subscript assignment binds no name"
        assert held("`docs/seams.yaml`: `seams`") == []

        def instead(cell: str) -> list[str]:
            return problems(root, parse(table(f"| a | `src/engine.rs`: `SourceType` | {cell} | ADR-0042 | product |")))

        assert instead("a copy, known exception in `src/engine.rs`: `Other` and `:1`") == [], "a path: item reference that resolves and a bare bind marker are no problem"
        assert instead("a copy, known exception in `src/engine.rs`: `Gone`") == ["`src/engine.rs` does not define `Gone`"], "a function a refused-shapes cell names is renamed away: the map fails loudly"
        assert instead("a copy in `src/moved.rs`: `Other`") == ["`src/moved.rs` (a) does not exist"], "a reference to a path that is gone fails"
        assert instead("a copy in `src/orphan.rs`: `Held`")[0].startswith("`src/orphan.rs` is compiled by no crate"), "a reference into unmounted code fails"
        assert "is a line number" in refused(table("| a | `src/x.rs`: `X` | a copy at `src/y.rs:12` | none | product |")), "a line number in a refused-shapes cell goes stale"
        assert "is a line number" in refused(table("| a | `src/x.rs`: `X` | a copy at `src/y.rs:12` and `:13` | none | product |")), "each line number in a cell is refused"
        assert held("`tests/helpers/lent.rs`: `lent()`; `tests/common/mod.rs`: `shared()`", world="harness") == [], "a file a test crate mounts by `#[path]` or by `mod` is compiled"
        assert held("`tests/helpers/via_attr.rs`: `via_attr()`", world="harness") == [], "a `#[path]` under a cfg_attr is read through it"
        assert held("`src/only_test.rs`: `Held`") == not_compiled("src/only_test.rs", ONLY_TEST), "a module mounted under cfg(test) is no seam"
        assert held("`src/only_test.rs`: `Held`", world="harness") == [], "a module mounted under cfg(test) is a seam of a harness row"
        assert held("`src/orphan.rs`: `Held`") == not_compiled("src/orphan.rs", "is compiled by no crate: no `mod` line reaches it"), "a file no crate mounts is no seam"
        assert held("`tests/common/unmounted.rs`: `skip_live()`", world="harness") == not_compiled("tests/common/unmounted.rs", "is compiled by no crate: no `mod` line reaches it"), "an unmounted tests file is no seam"
        assert held("`dev/cursor_case.rs`: `cursor_case()`") == not_compiled("dev/cursor_case.rs", "is compiled by no crate: no `mod` line reaches it"), "a Rust file outside src/ and tests/ that no crate roots is no seam"
        assert held("`examples/ex.rs`: `ex_case()`") == not_compiled("examples/ex.rs", "is compiled only by an example, a bench or a build script"), "an example is no seam"
        assert held("`benches/b.rs`: `bench_case()`") == not_compiled("benches/b.rs", "is compiled only by an example, a bench or a build script"), "a bench is no seam"
        assert held("`src/gated.rs`: `Held`") == not_compiled("src/gated.rs", "is compiled only under a feature outside the default features"), "a module under a non-default feature is no seam"
        assert held("`src/seeded.rs`: `Held`") == not_compiled("src/seeded.rs", ONLY_TEST), "a module under any(test, a non-default feature) is no seam"
        assert held("`src/on.rs`: `Held`") == [], "a module under a default feature is a seam"
        assert held("`crates/inner/src/a.rs`: `inner_a()`") == [], "a file a member crate mounts is compiled"
        assert held("`crates/inner/src/b.rs`: `inner_b()`") == not_compiled("crates/inner/src/b.rs", "is compiled by no crate: no `mod` line reaches it"), "a member crate's unmounted file is no seam"
        assert held("`src/cov.rs`: `plain()`") == [], "a cfg the scan does not know in a file the map names for another item is no problem"
        assert held("`src/cov.rs`: `covered()`") == ["`src/cov.rs` defines `covered()` only under a cfg this scan does not read"], "an item an unknown cfg decides is not a seam"
        assert held("`src/cov_only.rs`: `Held`") == not_compiled("src/cov_only.rs", "is mounted under a cfg this scan does not read"), "a module an unknown cfg mounts is not a seam"
        assert "holds a cfg or `#[path]` this scan cannot read (line 1: " in held("`src/broken_cfg.rs`: `b()`")[0], "a malformed cfg in a named file is refused with its file and line"
        assert held("`src/kinds.rs`: `SEAM`, `seam()`") == [], "a const and a fn are found by their shape"
        assert held("`src/kinds.rs`: `mac!`, `empty`") == [], "a macro is named with `!` and a module by its bare name"
        assert held("`src/kinds.rs`: `mac()`") == ["`src/kinds.rs` does not define `mac()`: the name is held only as macro"], "a macro does not satisfy a fn row"
        assert held("`src/kinds.rs`: `empty()`") == ["`src/kinds.rs` does not define `empty()`: the name is held only as mod"], "an empty module does not satisfy a fn row"
        assert held("`src/kinds.rs`: `seam`") == ["`src/kinds.rs` does not define `seam`: the name is held only as fn"], "a fn does not satisfy a module row"
        assert held("`src/kinds.rs`: `seam!`") == ["`src/kinds.rs` does not define `seam!`: the name is held only as fn"], "a fn does not satisfy a macro row"
        assert held("`src/nm/inner/pc.rs`: `nm_right()`") == [], "an inline module's `#[path]` in a non-mod-rs file is relative to the file's own directory"
        assert held("`src/inner/pc.rs`: `nm_wrong()`") == not_compiled("src/inner/pc.rs", "is compiled by no crate: no `mod` line reaches it"), "the directory beside the non-mod-rs file is not the base"
        assert held("`src/flat.rs`: `flat()`") == [], "a `#[path]` outside any inline module is relative to the file's directory"
        assert held("`src/mrs/inner/pc.rs`: `mrs_right()`") == [], "an inline module's `#[path]` in a mod.rs is relative to its directory"
        assert held("`src/mrs/pc.rs`: `mrs_wrong()`") == not_compiled("src/mrs/pc.rs", "is compiled by no crate: no `mod` line reaches it"), "the inline module's name is part of the base"
        assert held("`src/kinds.rs`: `Alias`") == [], "a type alias is a type"
        assert held("`src/kinds.rs`: `Alias()`") == ["`src/kinds.rs` does not define `Alias()`: the name is held only as type"], "a type alias is no fn"
        for name in ("src/ppc/xc.rs", "src/pa/inl_c/xc.rs"):
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text("pub fn gated() {}\n")
            assert held(f"`{name}`: `gated()`") == [f"`{name}` is mounted under a cfg this scan does not read (a): a seam is defined in code a build compiles"], f"{name}: a `#[cfg_attr(.., path)]` the reader does not know leaves both directories uncertain"
        for real, wrong in real_wrong.items():
            assert held(f"`{real}`: `right()`") == [], f"{real}: a `#[path]` on an inline module replaces its name, from the file's directory when outermost"
            assert held(f"`{wrong}`: `wrong()`") == not_compiled(wrong, "is compiled by no crate: no `mod` line reaches it"), f"{wrong}: the inline module's own name is not the directory"
        assert held("`src/kinds.rs`: `old()`, `Old`") == ["`src/kinds.rs` does not define `old()`: the name is held only as fn in `mod legacy`", "`src/kinds.rs` does not define `Old`: the name is held only as struct in `mod legacy`"], "an item inside an inline module is not at module level"
        assert held("`src/kinds.rs`: `Oracle`") == ["`src/kinds.rs` does not define `Oracle`: the name is held only as const"], "a const is no type"
        assert held("`src/lib.py`: `Oracle`") == ["`src/lib.py` does not define `Oracle`: the name is held only as assign"], "an assignment is no class"
        assert held("`src/moved.rs`: `SourceType`") == ["`src/moved.rs` (a) does not exist"]
        assert held("`src/engine.rs`: `SourceKind`") == ["`src/engine.rs` does not define `SourceKind`"]
        assert held("`src/engine.rs`: `SourceType::of`") == ["`src/engine.rs` does not define `SourceType::of`"], "an item of another type's impl is not this type's"
        assert held("`src/lib.py`: `inner`, `late`, `attr`, `gone`, `doc`") == [f"`src/lib.py` does not define `{n}`" for n in ("inner", "late", "attr", "gone", "doc")], "only a module-level def, class or assignment counts"
        assert held("`docs/seams.yaml`: `commented`") == ["`docs/seams.yaml` does not define `commented`"]
        assert held("`docs/notes.md`: `n`") == ["`docs/notes.md` is a .md file: items cannot be checked in it (`n`)"]
        assert held("`src/`: `X`") == ["`src/` is a directory: items cannot be checked in it (a)"]
        assert "cannot be read for items" in held("`src/broken.py`: `x`")[0]
        assert held("`src/engine.rs`: `SourceType`", "ADR-0099") == ["ADR-0099 has no file in docs/adr (a)"]
        assert held("`src/engine.rs`: `SourceType`", "ADR-42") == ["`ADR-42` is not a 4-digit ADR number (a)"]
        assert held("`src/engine.rs`: `SourceType`", "see the doc") == ["ADR cell `see the doc` names no ADR and does not start with `none` (a)"]
        (root / "docs/dev").mkdir()
        (root / MAP_PATH).write_text(table("| a | `src/engine.rs`: `SourceType` | b | ADR-0042 | product |"))
        assert grade(root) == [], "a map that holds is no problem"
        (root / MAP_PATH).write_text(table("| a | `src/engine.rs`: `Gone` | b | ADR-0042 | product |"))
        assert grade(root) == ["`src/engine.rs` does not define `Gone`"]
        (root / MAP_PATH).write_text("# no map\n")
        assert grade(root) == [f"{MAP_PATH} has no `{HEADING}` section"], "an unreadable map is one problem"
        (root / "Cargo.toml").unlink()
        (root / MAP_PATH).write_text(table("| a | `src/engine.rs`: `SourceType` | b | ADR-0042 | product |"))
        assert grade(root)[0].startswith("cargo metadata failed"), "a tree cargo cannot read has no crate roots and is one problem"
        (root / "Cargo.toml").write_text('[package]\nname = "t"\nversion = "0.0.0"\nedition = "2021"\n')
        kept_path = os.environ["PATH"]
        os.environ["PATH"] = str(root / "no-bin")
        try:
            assert grade(root)[0].startswith("cargo metadata cannot run"), "a missing cargo is one coded problem, not a traceback"
        finally:
            os.environ["PATH"] = kept_path


def self_test_shrink() -> None:
    """A base row is dropped unless the head row of the same concern still names every one of its items."""
    load = "| load | `src/load/mod.rs`: `TargetLoader`, `run_load` | x | none | product |"
    mode = "| mode | `src/a.rs`: `old_name` | x | none | product |"
    keep = "| keep | `src/k.rs`: `K` | x | none | product |"
    base = parse(table(load, mode, keep))

    def lost(*rows: str) -> list[str]:
        return [concern for concern, _ in dropped(base, parse(table(*rows)))]

    assert lost(load, mode, keep) == []
    assert lost(mode, keep) == ["load"], "a deleted row is dropped"
    assert lost("| load | `src/load/moved.rs`: `TargetLoader`, `run_load` | x | none | product |", mode, keep) == [], "a row whose items moved to another path stays"
    assert lost("| load | `src/load/mod.rs`: `TargetLoader`, `run_load`, `More` | x | none | product |", mode, keep) == [], "a row that gained an item stays"
    assert lost("| load driver | `src/load/mod.rs`: `TargetLoader`, `run_load` | x | none | product |", mode, keep) == ["load"], "a reworded concern is a removal until declared"
    assert lost("| load | `src/error.rs`: `ExitClass`, `ExitClass::stop_rank` | x | none | product |", mode, keep) == ["load"], "a concern kept over another seam loses the old seam"
    assert lost("| load | `src/load/mod.rs`: `run_load` | x | none | product |", mode, keep) == ["load"], "a row whose concern stays but shrinks is dropped"
    assert lost(mode, keep, "| other | `src/load/mod.rs`: `TargetLoader`, `run_load` | x | none | product |") == ["load"], "an unrelated row absorbing the pairs does not keep the concern"
    moved = "| load | `src/load/moved.rs`: `TargetLoader`, `run_load` | x | none | product |"

    def lost_when(held: set[tuple[str, str]], at_base: set[tuple[str, str]], *rows: str) -> list[str]:
        return [c for c, _ in dropped(base, parse(table(*rows)), lambda path, item: (path, item) in held, lambda path, item: (path, item) in at_base)]

    assert lost_when(set(), set(), moved, mode, keep) == [], "an item whose old path no longer defines it, moved to a path that did not define it, moved"
    assert lost_when({("src/load/mod.rs", "run_load")}, set(), moved, mode, keep) == ["load"], "an item the old path still defines was not moved: the target is another definition"
    assert lost_when(set(), {("src/load/moved.rs", "run_load")}, moved, mode, keep) == ["load"], "an item the new path already defined at the merge base is a repoint, not a move"
    assert lost_when(set(), {("src/load/moved.rs", "other")}, moved, mode, keep) == [], "another item held at the new path is no definition of this one"
    assert lost_when({("src/other.rs", "run_load")}, set(), moved, mode, keep) == [], "another path holding the name is not the old path"
    assert lost_when({("src/load/mod.rs", "run_load")}, set(), load, mode, keep) == [], "an item that stays at its path needs no move"
    with tempfile.TemporaryDirectory() as t:
        root = Path(t)
        (root / "src").mkdir()
        (root / "a.py").write_text("class Oracle:\n    pass\n")
        (root / "src/b.rs").write_text("pub struct Delivery;\nmacro_rules! m { () => {} }\n")
        (root / "src/bad.rs").write_text("#[cfg(maybe(test))]\nfn a() {}\n")
        (root / "c.txt").write_text("Oracle\n")
        defines = defines_in(root)
        assert defines("a.py", "Oracle") and not defines("a.py", "Gone"), "a python file holds what it defines"
        assert defines("src/b.rs", "Delivery") and defines("src/b.rs", "m!"), "a rust item and a macro with its bang"
        assert not defines("missing.py", "Oracle"), "a path that is gone holds nothing"
        assert not defines("c.txt", "Oracle"), "a file of a kind with no items holds nothing"
        assert defines("src/bad.rs", "Delivery"), "a file that cannot be read for items is taken to hold the item"
    shared = parse(table("| src | `src/s.rs`: `Delivery`, `Source` | x | none | product |", "| manifest | `src/m.rs`: `Delivery` | x | none | product |"))
    head = parse(table("| manifest reworded | `src/m.rs`: `Delivery` | x | none | product |"))
    assert [c for c, _ in dropped(shared, head)] == ["src", "manifest"], "a bare item name shared by two rows keeps neither"


def self_test_moves() -> None:
    """A changed path is kept only when git trees show the item left the old path for a path that did not define it at the merge base."""

    def row(*cells: str) -> str:
        return "| s | " + "; ".join(cells) + " | x | none | product |"

    def why(base_files: dict[str, str], head_files: dict[str, str | None], was: str, now: str) -> str | None:
        with git_pair(base_files, head_files) as (root, mb):
            gone = dropped(parse(table(was)), parse(table(now)), defines_in(root, "HEAD"), defines_in(root, mb))
        return gone[0][1] if gone else None

    seam = row("`src/seam.rs`: `Seam`")
    base = {"src/seam.rs": "pub struct Seam;\n", "src/lib_like.rs": "pub struct Seam;\n", "src/other.rs": "pub struct Other;\n", "d/seam.py": "class Oracle:\n    pass\n", "d/failure.py": "class Oracle:\n    pass\n"}
    repoint = row("`src/lib_like.rs`: `Seam`")
    assert "still defines it" in (why(base, {}, seam, repoint) or ""), "the old path still defines the item: delete it there or declare the removal"
    assert "already defined it at the merge base" in (why(base, {"src/seam.rs": "pub struct Seam0;\n"}, seam, repoint) or ""), "the seam renamed away and the row repointed to a path that held the name"
    assert "already defined it at the merge base" in (why(base, {"src/seam.rs": None}, seam, repoint) or ""), "the seam deleted and the row repointed to a path that held the name"
    assert "already defined it at the merge base" in (why(base, {"d/seam.py": "class Duck:\n    pass\n"}, row("`d/seam.py`: `Oracle`"), row("`d/failure.py`: `Oracle`")) or ""), "a python class renamed away and the row repointed to a file that defined the name"
    two = {"src/a.rs": "pub struct Seam;\npub fn run() {}\n", "src/lib_like.rs": "pub struct Seam;\n"}
    assert why(two, {"src/a.rs": "pub struct Out;\npub fn run() {}\n"}, row("`src/a.rs`: `Seam`, `run()`"), row("`src/lib_like.rs`: `Seam`", "`src/a.rs`: `run()`")) is not None, "one item repointed to an unrelated definition while the rest stays"
    assert why(base, {"src/seam.rs": None, "src/moved.rs": "pub struct Seam;\n"}, seam, row("`src/moved.rs`: `Seam`")) is None, "a file renamed with its item is a move"
    assert why(base, {"src/seam.rs": "pub struct Left;\n", "src/moved.rs": "pub struct Seam;\n"}, seam, row("`src/moved.rs`: `Seam`")) is None, "an item moved to a new file is a move"
    assert why(base, {"src/seam.rs": "pub struct Left;\n", "src/other.rs": "pub struct Other;\npub struct Seam;\n"}, seam, row("`src/other.rs`: `Seam`")) is None, "an item moved into an existing file that did not define it is a move"
    worlds = {"src/a.rs": "#[cfg(test)]\npub fn only_test() {}\n", "tests/b.rs": "#[cfg(not(test))]\npub fn only_product() {}\n"}
    with git_pair(worlds, {}) as (root, _):
        held = defines_in(root, "HEAD")
        assert held("src/a.rs", "only_test()") and held("tests/b.rs", "only_product()"), "a name is judged in either cfg(test) world, whatever the path"
        assert not held("src/a.rs", "absent()"), "a name no world defines is not held"
    wrapper = "pub fn seam_wrapper() { super::moved::seam_fn() }\n"
    func = row("`src/seam.rs`: `seam_fn()`")
    assert why({"src/seam.rs": "pub fn seam_fn() {}\n"}, {"src/seam.rs": "pub fn seam_fn() { super::moved::seam_fn() }\n", "src/moved.rs": "pub fn seam_fn() {}\n"}, func, row("`src/moved.rs`: `seam_fn()`")) is not None, "a forwarding wrapper at the old path still defines the item"
    assert "delete it there or declare the removal" in (why({"src/seam.rs": "pub fn seam_fn() {}\n"}, {"src/seam.rs": "pub fn seam_fn() {}\n", "src/moved.rs": "pub fn seam_fn() {}\n"}, func, row("`src/moved.rs`: `seam_fn()`")) or ""), "the remedy names the old path still defining the item"
    assert why({"src/seam.rs": "pub fn seam_fn() {}\n"}, {"src/seam.rs": wrapper, "src/moved.rs": "pub fn seam_fn() {}\n"}, func, row("`src/moved.rs`: `seam_fn()`")) is None, "a different name left at the old path is no definition of the item"


def self_test_visible() -> None:
    """The renderer's view drops fences and comments in order, each hiding the other's markers."""
    assert md_visible.visible("a\n```\n<!--\n```\nb\n") == "a\nb", "a fence holding a comment opener opens no comment"
    assert md_visible.visible("a <!-- x\n```\n--> b\n") == "a \n\n b", "a comment holding a fence marker opens no fence"
    assert md_visible.visible("a\n~~~~\n```\n~~~\nx\n~~~~\nb\n") == "a\nb", "a fence closes only on its own mark at least as long"
    assert md_visible.visible("a\n```\nnever closed\n") == "a", "an unclosed fence runs to the end"
    assert md_visible.visible("<!-- never closed\nb\n") == "\n", "an unclosed comment runs to the end"
    assert md_visible.visible("keep `<!--` this\nand this\n") == "keep `<!--` this\nand this", "a code span holds a literal comment opener"
    assert md_visible.visible("a<!-- x -->b<!-- y -->c") == "abc", "a line may hold several comments"
    doc = table("| a | `src/x.rs`: `X` | b | none | product |")
    assert "no `## Seam map` section" in refused(f"<!--\n{doc}\n-->\n"), "a map wrapped in a comment is no map"
    assert "no `## Seam map` section" in refused(f"```\n{doc}\n```\n"), "a map inside a fence is no map"
    assert len(parse(f"```\n<!--\n```\n{doc}")) == 1, "a map after a fence holding a comment opener is read"
    assert md_visible.visible("a <?php\nx ?> b") == "a \n b", "a processing instruction shows as nothing"
    assert md_visible.visible("a<![CDATA[ x\ny ]]>b") == "a\nb", "a CDATA section shows as nothing"
    assert md_visible.visible("a <!DOCTYPE x\ny> b") == "a \n b", "a declaration shows as nothing"
    assert md_visible.visible("<?never closed\nb") == "\n", "an unclosed processing instruction runs to the end"
    assert md_visible.visible("keep `<?` and `<!X` here") == "keep `<?` and `<!X` here", "a code span holds a literal opener"
    assert md_visible.visible("a <!-- <? --> b ?> c") == "a  b ?> c", "each opener closes on its own marker"
    assert md_visible.visible("a\n\n<pre>\nx\n</pre>\nb") == "a\n\nb", "a pre block runs to its closing tag"
    assert md_visible.visible("<script>\n\nx\n</script>\nb") == "b", "a script block runs past a blank line to its closing tag"
    assert md_visible.visible("a\n\n<details>\nx\n\nb") == "a\n\n<details>\n\n\nb", "a block-level tag runs to the next blank line and shows only its tags"
    assert md_visible.visible("a\n<details>\nx") == "a\n<details>\n", "a block-level tag interrupts a paragraph and is never closed"
    assert md_visible.visible("a\n<br>\nb") == "a\n<br>\nb", "a lone tag does not interrupt a paragraph"
    assert md_visible.visible("a\n\n<br>\nb\n\nc") == "a\n\n<br>\n\n\nc", "a lone tag after a blank line runs to the next blank line"
    assert md_visible.visible("<b>x</b>\n| r |") == "<b>x</b>\n| r |", "a tag with text after it opens no block"
    assert md_visible.visible("x <div>\n| r |") == "x <div>\n| r |", "a tag inside a line opens no block"
    assert "no `## Seam map` section" in refused("<details>\n" + doc.replace("# Rules\n\n", "", 1)), "a heading inside an unclosed details block is no heading"
    assert len(parse(f"<pre>x</pre>\n\n{doc}")) == 1, "a one-line pre block ends on its own line"
    for hidden in ("<?php\n", "<![CDATA[\n", "<!DOCTYPE x\n"):
        assert "no `## Seam map` section" in refused(f"{hidden}{doc}\n"), "a map inside a hidden HTML block is no map"


def self_test() -> None:
    """Run every group of checks."""
    self_test_reader()
    self_test_visible()
    self_test_cfg()
    self_test_rust()
    self_test_tree()
    self_test_shrink()
    self_test_moves()
    print("seam_map self-test: ok")


def main(argv: list[str]) -> int:
    """Grade the map in this tree, or run the self-test."""
    if argv == ["--self-test"]:
        self_test()
        return 0
    if argv:
        print(__doc__, file=sys.stderr)
        return 2
    found = grade()
    for line in found:
        print(f"seam_map: {line}")
    if not found:
        print("seam_map: ok")
    return 1 if found else 0


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
