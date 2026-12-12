#!/usr/bin/env python3
"""The Seam map of docs/dev/design-rules.md: the one reader of its table, the tree check and the shrink check.

    seam_map.py              grade the map against the tree: every path exists and defines each item named after it
    seam_map.py --self-test  grade the reader and the checks against synthetic tables and trees
"""

from __future__ import annotations

import ast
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

if __package__:
    from . import rust_attrs
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import rust_attrs  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
MAP_PATH = "docs/dev/design-rules.md"
HEADING = "## Seam map"
HEADER = "| I need to ... | The seam | Do not write instead | ADR |"
SEPARATOR = "|---|---|---|---|"
COLUMNS = 4
ADR_DIGITS = 4
SECTION_HEADING = re.compile(r"^#{1,6}\s*seam\s+map\b", re.I)
ITEM = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*!?(?:::[A-Za-z_][A-Za-z0-9_]*)?$")
PATH_SUFFIX = re.compile(r"\.[A-Za-z0-9]+$")
LINE_REF = re.compile(r"^[^`\s]*\.[A-Za-z0-9]+:\d+$")
REFERENCE = re.compile(r"`(?P<path>[^`\s]+)`:\s*`(?P<item>[A-Za-z_][A-Za-z0-9_]*!?(?:::[A-Za-z_][A-Za-z0-9_]*)?)`")
YAML_KEY = re.compile(r"^([A-Za-z0-9_.-]+):", re.M)
OPENERS, CLOSERS = "([{", ")]}"
QUALIFIERS = frozenset({"unsafe", "async", "default", "safe"})
CONST_QUALIFIED = frozenset({"fn", "unsafe", "async", "extern"})
TYPE_SKIPPED = frozenset({"mut", "const", "dyn"})
FENCE_OPEN = re.compile(r"^ {0,3}(`{3,}|~{3,})")
CODE_OR_HIDDEN = re.compile(r"`[^`\n]*`|<!--|<\?|<!\[CDATA\[|<![A-Za-z]")
HIDDEN_END = {"<!--": "-->", "<?": "?>", "<![CDATA[": "]]>"}
HTML_TAG_TEXT = re.compile(r"</?[A-Za-z][^<>]*>")
RAW_OPEN = re.compile(r"^ {0,3}<(script|pre|style|textarea)(?:[\s>]|$)", re.I)
RAW_CLOSE = re.compile(r"</(?:script|pre|style|textarea)>", re.I)
BLOCK_TAGS = (
    "address|article|aside|base|basefont|blockquote|body|caption|center|col|colgroup|dd|details|dialog|dir|div|dl|dt|fieldset|figcaption|figure|footer|form|frame|frameset|"
    "h1|h2|h3|h4|h5|h6|head|header|hr|html|iframe|legend|li|link|main|menu|menuitem|nav|noframes|ol|optgroup|option|p|param|search|section|summary|table|tbody|td|tfoot|th|thead|title|tr|track|ul"
)
BLOCK_OPEN = re.compile(rf"^ {{0,3}}</?(?:{BLOCK_TAGS})(?:[\s>]|/>|$)", re.I)
LONE_TAG = re.compile(r"""^ {0,3}(?:<[A-Za-z][A-Za-z0-9-]*(?:\s+[A-Za-z_:][\w.:-]*(?:\s*=\s*(?:[^\s"'=<>`]+|'[^']*'|"[^"]*"))?)*\s*/?>|</[A-Za-z][A-Za-z0-9-]*\s*>)\s*$""")
CFG_PREDICATES = frozenset({
    "test", "unix", "windows", "debug_assertions", "miri", "doc", "doctest", "proc_macro", "overflow_checks", "ub_checks", "feature", "target_os", "target_family",
    "target_arch", "target_env", "target_pointer_width", "target_endian", "target_vendor", "target_has_atomic", "target_feature", "panic", "sanitize", "fmt_debug",
    "relocation_model", "target_thread_local", "target_abi",
})


class MapError(ValueError):
    """The Seam map section cannot be read as the table the guard grades."""


class NoSection(MapError):
    """The document has no Seam map section at all."""


@dataclass(frozen=True)
class Row:
    """One table row: its concern, each seam path with the items it must define, the refused shapes and the ADR cell."""

    concern: str
    seams: tuple[tuple[str, tuple[str, ...]], ...]
    instead: str
    adr: str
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
    """One data line as a row; a line that is not `| a | b | c | d |` with each path followed by items is an error."""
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
            raise MapError(f"`{token}` is not an item name (`name`, `name!` or `Type::name`): {line}")
        elif not seams:
            raise MapError(f"item `{token}` comes before any path: {line}")
        else:
            seams[-1][1].append(token)
    if not seams:
        raise MapError(f"seam map row names no path: {line}")
    for path, items in seams:
        if not items:
            raise MapError(f"`{path}` names no item: a path with nothing the tree must define in it is not graded: {line}")
    return Row(cells[0], tuple((p, tuple(i)) for p, i in seams), cells[2], cells[3], references(cells[2], line))


def visible(text: str) -> str:
    """The text a renderer shows, read once in order: a fenced code block, a raw HTML block (`<script>`, `<pre>`, `<style>`, `<textarea>` to its closing tag, dropped whole; a block-level tag or a lone tag to the next blank line, reduced to its tags) and the HTML a renderer shows as nothing (a comment, `<?..?>`, `<![CDATA[..]]>`, `<!X ..>`) are dropped whole, and each hides the other's markers (a fence holding `<!--` opens no comment)."""
    kept: list[str] = []
    mark: str | None = None
    end: str | None = None
    raw = block = False
    prev_blank = True
    for line in text.splitlines():
        blank, was_blank, prev_blank = not line.strip(), prev_blank, not line.strip()
        if raw:
            raw = RAW_CLOSE.search(line) is None
            continue
        if block:
            if not blank:
                kept.append("".join(HTML_TAG_TEXT.findall(line)))
                continue
            block = False
        if mark is None and end is None and RAW_OPEN.match(line):
            raw = RAW_CLOSE.search(line) is None
            continue
        if mark is None and end is None and (BLOCK_OPEN.match(line) or (was_blank and LONE_TAG.match(line))):
            block = True
            kept.append("".join(HTML_TAG_TEXT.findall(line)))
            continue
        if mark is not None:
            if re.match(rf"^ {{0,3}}{re.escape(mark[0])}{{{len(mark)},}}\s*$", line):
                mark = None
            continue
        if end is None and (m := FENCE_OPEN.match(line)) and not (m.group(1)[0] == "`" and "`" in line[m.end():]):
            mark = m.group(1)
            continue
        out, at = [], 0
        while at <= len(line):
            if end is not None:
                stop = line.find(end, at)
                if stop < 0:
                    break
                end, at = None, stop + len(end)
                continue
            m = CODE_OR_HIDDEN.search(line, at)
            if m is None or m.group(0).startswith("`"):
                out.append(line[at:] if m is None else line[at : m.end()])
                if m is None:
                    break
                at = m.end()
                continue
            out.append(line[at : m.start()])
            end, at = HIDDEN_END.get(m.group(0), ">"), m.end()
        kept.append("".join(out))
    return "\n".join(kept)


def parse(doc: str) -> tuple[Row, ...]:
    """The table under the one `## Seam map` heading as rows, read from what a renderer shows; prose may precede the exact header, then only table lines follow until the next heading."""
    lines = visible(doc).splitlines()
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
    """Why the head row `now` does not keep every item of `row`, or None when it does. An item named at another path is a move only when the old path no longer defines it at the head and a new path did not already define it at the merge base; anything else is another definition the row was pointed at."""
    if now is None:
        return "the concern has no row at the head"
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
    """A reader of the text of a path in the tree under `root` (rev None) or in the git tree `rev`; None when the path is no file there. A rev git cannot read is an error."""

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
    """A `defines(path, item)` reading the tree under `root`, or its git tree `rev`; a file that cannot be read for items is taken to hold the item."""
    cache: dict[str, set[str] | bool] = {}
    source = tree_source(root, rev)

    def defines(path: str, item: str) -> bool:
        if path not in cache:
            try:
                text = source(path)
                cache[path] = (definitions_of(text, Path(path).suffix, path.startswith("src/")) or set()) if text is not None else set()
            except (SyntaxError, ValueError, OSError):
                cache[path] = True
        found = cache[path]
        return found is True or item.rstrip("!") in found

    return defines


class Scan:
    """The item definitions of one Rust file read as tokens: module level, impl and trait bodies and enum variants, never a fn body, a `cfg(test)` item or a macro that nothing invokes."""

    def __init__(self, source: str, product: bool) -> None:
        self.t = rust_attrs.lex(source)
        self.product = product
        self.defs: set[str] = set()
        self.macros: dict[str, tuple[int, int]] = {}
        self.callbacks: set[str] = set()
        self.invoked: set[str] = set()
        self.passed: list[tuple[str, set[str]]] = []
        self.mods: list[tuple[tuple[str, ...], str, str | None, bool]] = []
        self.inline: list[str] = []
        self.path_attr: str | None = None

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

    def split_args(self, lo: int, hi: int) -> list[tuple[int, int]]:
        """The comma-separated argument ranges of the tokens between `lo` and `hi`."""
        out, k, start = [], lo, lo
        while k < hi:
            if self.is_p(k, ","):
                out.append((start, k))
                start = k + 1
            k = self.step(k)
        if start < hi:
            out.append((start, hi))
        return out

    def cfg_value(self, lo: int, hi: int) -> bool | None:
        """The value of the cfg predicate in tokens `lo..hi` for a product build without a test harness: True, False, or None when a flag this scan does not know decides it."""
        if not self.is_id(lo):
            raise MapError(f"cfg predicate does not start with a name: {self.t[lo].text if lo < len(self.t) else ''!r}")
        name = self.t[lo].text
        if self.is_p(lo + 1, "("):
            stop = self.after_group(lo + 1)
            if stop != hi:
                raise MapError(f"cfg predicate `{name}(..)` is followed by more tokens")
            args = [self.cfg_value(a, b) for a, b in self.split_args(lo + 2, hi - 1)]
            match name:
                case "not" if len(args) == 1:
                    return None if args[0] is None else not args[0]
                case "all":
                    return False if False in args else None if None in args else True
                case "any":
                    return True if True in args else None if None in args else False
            raise MapError(f"cfg function `{name}` with {len(args)} argument(s) is not one this scan reads")
        if name not in CFG_PREDICATES:
            raise MapError(f"cfg predicate `{name}` is not one this scan reads")
        if lo + 1 != hi and not (self.is_p(lo + 1, "=") and lo + 3 == hi and self.t[lo + 2].kind == "str"):
            raise MapError(f"cfg predicate `{name}` is not `{name}` or `{name} = \"..\"`")
        return False if name == "test" and lo + 1 == hi else None

    def test_only(self, attr: int, close: int) -> bool:
        """Whether the attribute between `attr` and `close` marks an item a product build never holds: a `cfg(..)` that is False without `test`, or a `#[test]`-path attribute."""
        if not self.product or not self.is_id(attr):
            return False
        name = self.t[attr].text
        if name == "cfg":
            if not self.is_p(attr + 1, "(") or self.after_group(attr + 1) != close:
                raise MapError("cfg attribute is not `cfg(..)`")
            return self.cfg_value(attr + 2, close - 1) is False
        path, k = [name], attr + 1
        while self.is_p(k, ":") and self.is_p(k + 1, ":") and self.is_id(k + 2):
            path.append(self.t[k + 2].text)
            k += 3
        return path[-1] == "test"

    def inner_dead(self, lo: int, hi: int) -> bool:
        """Whether the inner attributes opening the body between `lo` and `hi` make all of it test-only."""
        k = lo
        while self.is_p(k, "#") and self.is_p(k + 1, "!") and self.is_p(k + 2, "["):
            close = self.after_group(k + 2)
            if self.test_only(k + 3, close - 1):
                return True
            k = close
        return False

    def string_value(self, i: int) -> str:
        """The text of the string literal token `i`; a literal this scan cannot read is an error."""
        try:
            value = ast.literal_eval(self.t[i].text)
        except (SyntaxError, ValueError) as why:
            raise MapError(f"string literal {self.t[i].text!r} is not one this scan reads") from why
        if not isinstance(value, str):
            raise MapError(f"string literal {self.t[i].text!r} is not text")
        return value

    def record(self, owner: str | None, name: str, dead: bool) -> None:
        """Add `name` (`Owner::name` inside an impl, trait or enum) unless the item is test-only."""
        if not dead and name != "_":
            self.defs.add(name if owner is None else f"{owner}::{name}")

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

    def enum_variants(self, name: str, lo: int, hi: int, dead: bool) -> None:
        """Record `Enum::Variant` for each variant between `lo` and `hi`; a variant that is a macro variable is not named."""
        k = lo
        while k < hi:
            if self.is_p(k, "#"):
                k = self.step(k + 1 + self.is_p(k + 1, "!"))
                continue
            if self.is_id(k):
                self.record(name, self.t[k].text, dead)
            while k < hi and not self.is_p(k, ","):
                k = self.step(k)
            k += 1

    def invocation(self, i: int, end: int, dead: bool) -> int | None:
        """The index after an item-level `name! group;` at `i`, or None when `i` starts none; unless `dead`, `name` is invoked and the names in the group are passed to it."""
        if not (self.is_id(i) and self.is_p(i + 1, "!") and i + 2 < end and self.t[i + 2].text in OPENERS):
            return None
        stop = self.after_group(i + 2)
        if not dead:
            self.invoked.add(self.t[i].text)
            self.passed.append((self.t[i].text, {x.text for x in self.t[i + 3 : stop - 1] if x.kind == "id"}))
        return stop + self.is_p(stop, ";")

    def items(self, i: int, end: int, owner: str | None, dead: bool) -> None:
        """Walk the items between `i` and `end`; `owner` is the impl or trait type, None at module level."""
        test = False
        while i < end:
            if self.is_p(i, "#"):
                j = i + 1 + self.is_p(i + 1, "!")
                if self.is_p(j, "["):
                    close = self.after_group(j)
                    test = test or (j == i + 1 and self.test_only(j + 1, close - 1))
                    if j == i + 1 and self.is_id(j + 1, "path") and self.is_p(j + 2, "=") and self.t[j + 3].kind == "str" and j + 4 == close - 1:
                        self.path_attr = self.string_value(j + 3)
                    i = close
                    continue
            j = i
            while j < end:
                if self.is_id(j, "pub"):
                    j = self.step(j + 1) if self.is_p(j + 1, "(") else j + 1
                elif self.t[j].kind == "id" and (self.t[j].text in QUALIFIERS or (self.t[j].text == "const" and self.is_id(j + 1) and self.t[j + 1].text in CONST_QUALIFIED)):
                    j += 1
                elif self.is_id(j, "extern"):
                    j += 1 + (j + 1 < end and self.t[j + 1].kind == "str")
                else:
                    break
            if j >= end:
                return
            kind = self.t[j].text if self.is_id(j) else ""
            hidden = dead or test
            nxt = j + 1
            if kind == "fn" and self.is_id(nxt):
                self.record(owner, self.t[nxt].text, hidden)
                i = self.to_body(nxt + 1, end)
            elif kind in ("struct", "union") and self.is_id(nxt):
                self.record(owner, self.t[nxt].text, hidden)
                i = self.to_body(nxt + 1, end)
            elif kind == "enum" and self.is_id(nxt):
                name = self.t[nxt].text
                self.record(owner, name, hidden)
                k = nxt + 1
                while k < end and not self.is_p(k, "{"):
                    k += 1
                i = min(self.after_group(k), end)
                self.enum_variants(name, k + 1, i - 1, hidden)
            elif kind == "trait" and self.is_id(nxt):
                name = self.t[nxt].text
                self.record(owner, name, hidden)
                k = nxt + 1
                while k < end and not self.is_p(k, "{") and not self.is_p(k, ";"):
                    k += 1
                i = min(self.after_group(k), end) if self.is_p(k, "{") else k + 1
                if self.is_p(k, "{") and owner is None:
                    self.items(k + 1, i - 1, name, hidden)
            elif kind in ("type", "const", "static") and (self.is_id(nxt) or self.is_id(nxt, "mut")):
                name = self.t[nxt + self.is_id(nxt, "mut")].text
                self.record(owner, name, hidden)
                i = self.to_semicolon(nxt + 1, end)
            elif kind == "mod" and self.is_id(nxt):
                body_dead = hidden or (self.is_p(nxt + 1, "{") and self.inner_dead(nxt + 2, self.after_group(nxt + 1) - 1))
                self.record(owner, self.t[nxt].text, body_dead)
                if self.is_p(nxt + 1, "{"):
                    i = self.after_group(nxt + 1)
                    self.inline.append(self.t[nxt].text)
                    self.items(nxt + 2, i - 1, None, body_dead)
                    self.inline.pop()
                else:
                    self.mods.append((tuple(self.inline), self.t[nxt].text, self.path_attr, hidden))
                    i = nxt + 2
            elif kind == "impl":
                k = nxt
                while k < end and not self.is_p(k, "{") and not self.is_p(k, ";"):
                    k += 1
                i = min(self.after_group(k), end) if self.is_p(k, "{") else k + 1
                if self.is_p(k, "{") and owner is None:
                    self.items(k + 1, i - 1, self.self_type(nxt, k), hidden)
            elif kind == "macro_rules" and self.is_p(nxt, "!") and self.is_id(nxt + 1) and nxt + 2 < end and self.t[nxt + 2].text in OPENERS:
                name = self.t[nxt + 1].text
                self.record(owner, name, hidden)
                stop = self.after_group(nxt + 2)
                if not hidden:
                    self.macros[name] = (nxt + 2, stop)
                    if any(self.is_p(k, "$") and self.is_id(k + 1) and self.is_p(k + 2, "!") for k in range(nxt + 2, stop)):
                        self.callbacks.add(name)
                i = stop + self.is_p(stop, ";")
            elif kind in ("use", "extern"):
                i = self.to_semicolon(nxt, end) if kind == "use" or self.is_id(nxt, "crate") else self.step(nxt) if nxt < end else end
            elif owner is None and (stop := self.invocation(j, end, hidden)) is not None:
                i = stop
            else:
                i = self.step(j) if j < end else end
            i = max(i, j + 1)
            test = False
            self.path_attr = None

    def unfold(self) -> set[str]:
        """The definitions, with the items of every macro that something invokes: its transcribers read as module-level items; a macro handed to an invoked callback macro counts as invoked."""
        if self.inner_dead(0, len(self.t)):
            return self.defs
        self.items(0, len(self.t), None, False)
        done: set[str] = set()
        while True:
            for macro, names in self.passed:
                if macro in self.invoked and macro in self.callbacks:
                    self.invoked |= names
            todo = [n for n in self.macros if n in self.invoked and n not in done]
            if not todo:
                return self.defs
            for name in todo:
                done.add(name)
                lo, hi = self.macros[name]
                k = lo + 1
                while k < hi - 1:
                    if self.is_p(k, "=") and self.is_p(k + 1, ">") and k + 2 < hi and self.t[k + 2].text in OPENERS:
                        stop = self.after_group(k + 2)
                        self.items(k + 3, stop - 1, None, False)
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


def python_defs(source: str) -> set[str]:
    """The names a Python file binds at module level: a def, a class or an assignment."""
    names: set[str] = set()
    for node in ast.parse(source).body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)) and (not isinstance(node, ast.AnnAssign) or node.value is not None):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names.update(n for t in targets for n in bound(t))
    return names


def definitions_of(source: str, suffix: str, product: bool) -> set[str] | None:
    """What a file of kind `suffix` with text `source` defines (`product` is a file under `src/`, where a test-only item does not count); None when the kind cannot be read for items."""
    match suffix:
        case ".rs":
            return Scan(source, product).unfold()
        case ".py":
            return python_defs(source)
        case ".yaml" | ".yml":
            return set(YAML_KEY.findall(source))
        case _:
            return None


def definitions(path: Path, product: bool) -> set[str] | None:
    """What the file at `path` defines, by its extension; see `definitions_of`."""
    return definitions_of(path.read_text(errors="replace"), path.suffix, product)


CRATE_ROOT = re.compile(r"^(?:src/(?:lib|main)\.rs|src/bin/[^/]+\.rs|src/bin/[^/]+/main\.rs|tests/[^/]+\.rs|tests/[^/]+/main\.rs|tests/[^/]+/src/(?:lib|main)\.rs)$")


class Mounts:
    """The Rust files of `src/` and `tests/` that some crate root compiles, found over the `mod` lines from every crate root."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.mods: dict[str, tuple[tuple[tuple[str, ...], str, str | None, bool], ...]] = {}
        files = sorted(p.relative_to(root).as_posix() for d in ("src", "tests") for p in (root / d).rglob("*.rs"))
        roots = [f for f in files if CRATE_ROOT.match(f)]
        product_roots = [f for f in roots if f.startswith("src/")]
        self.product = self.reach(product_roots, True)
        self.product_and_test_lines = self.reach(product_roots, False)
        self.tests = self.reach([f for f in roots if not f.startswith("src/")], False)

    def declared(self, path: str) -> tuple[tuple[tuple[str, ...], str, str | None, bool], ...]:
        """The `mod name;` lines of the file: (inline module names around it, name, path attribute, under cfg(test))."""
        if path not in self.mods:
            scan = Scan((self.root / path).read_text(errors="replace"), True)
            scan.unfold()
            self.mods[path] = tuple(scan.mods)
        return self.mods[path]

    def reach(self, roots: list[str], skip_test: bool) -> set[str]:
        """The files the crate roots `roots` compile, past a module line under `cfg(test)` only when `skip_test` is False."""
        owner = {f: posixpath.dirname(f) for f in roots}
        todo = list(roots)
        while todo:
            path = todo.pop()
            for inline, name, attr, hidden in self.declared(path):
                if hidden and skip_test:
                    continue
                if attr is not None:
                    found = [(posixpath.normpath(posixpath.join(posixpath.dirname(path), *inline, attr)), None)]
                else:
                    here = posixpath.join(owner[path], *inline)
                    found = [(posixpath.join(here, f"{name}.rs"), posixpath.join(here, name)), (posixpath.join(here, name, "mod.rs"), posixpath.join(here, name))]
                for child, home in found:
                    if child not in owner and (self.root / child).is_file():
                        owner[child] = home if home is not None else posixpath.dirname(child)
                        todo.append(child)
        return set(owner)

    def problem(self, path: str) -> str | None:
        """Why no crate compiles the Rust file at `path` as product code or as a module of a test crate, or None."""
        if not path.endswith(".rs") or not path.startswith(("src/", "tests/")) or path in self.tests or path in self.product:
            return None
        if path in self.product_and_test_lines:
            return "is compiled only under cfg(test) and by no test crate"
        return "is compiled by no crate: no `mod` line reaches it"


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


def problems(root: Path, rows: tuple[Row, ...]) -> list[str]:
    """Every way the rows disagree with the tree under `root`: each seam item and each `path`: `item` the refused-shapes cell names must be defined in compiled code."""
    out: list[str] = []
    mounts = Mounts(root) if any(p.endswith(".rs") for r in rows for p, _ in (*r.seams, *r.refs)) else None
    for row in rows:
        for path, items in (*row.seams, *((p, (i,)) for p, i in row.refs)):
            full = root / path
            if not full.exists():
                out.append(f"`{path}` ({row.concern}) does not exist")
                continue
            if full.is_dir():
                out.append(f"`{path}` is a directory: items cannot be checked in it ({row.concern})")
                continue
            if mounts is not None and (why := mounts.problem(path)) is not None:
                out.append(f"`{path}` {why} ({row.concern}): a seam is defined in code a build compiles")
                continue
            try:
                defined = definitions(full, path.startswith("src/"))
            except (SyntaxError, ValueError) as why:
                out.append(f"`{path}` cannot be read for items: {why}")
                continue
            for item in items:
                if defined is None:
                    out.append(f"`{path}` is a {full.suffix} file: items cannot be checked in it (`{item}`)")
                elif item.rstrip("!") not in defined:
                    out.append(f"`{path}` does not define `{item}`")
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
    good = "| a | `src/x.rs`: `X` | b | none |"
    assert len(parse(table(good))) == 1
    assert len(parse(table(good, tail="\n"))) == 1, "blank lines after the last row end the table"
    assert "no `## Seam map` section" in refused("# no section"), "no section"
    assert "2 `## Seam map` sections" in refused(table(good) + "\n## Seam map\nmore\n"), "a second section is an error"
    assert "not exactly" in refused(table(good).replace(HEADING, "## Seam  map")), "a loosely spelled heading is an error"
    assert "header" in refused(table(good).replace(HEADER, "| a | b |")), "a wrong header is an error"
    assert "not followed by" in refused(table(good).replace(SEPARATOR, "|--|--|--|--|")), "a wrong separator is an error"
    assert "blank line" in refused(table(good, "", "| c | `src/y.rs`: `Y` | d | none |")), "a blank line inside the table is an error"
    assert "blank line" in refused(table(good, "", "a sentence after the table")), "prose after the table is an error"
    assert "not a table row" in refused(table(good, " " + good)), "an indented row is an error"
    assert "not a table row" in refused(table(good, "a stray sentence")), "a stray sentence is an error"
    assert "3 cells" in refused(table("| a | x | y |")), "a short row is an error"
    assert "5 cells" in refused(table("| a | `src/x.rs`: `X` | b | none | e |")), "a long row is an error"
    assert "no concern" in refused(table("|  | `src/x.rs`: `X` | b | none |")), "an empty concern is an error"
    assert "no path" in refused(table("| a | no ticks | b | none |")), "a row with no path is an error"
    assert "before any path" in refused(table("| a | `X` | b | none |")), "an item before a path is an error"
    assert "names no item" in refused(table("| a | `src/x.rs` | b | none |")), "a bare path is an error"
    assert "names no item" in refused(table("| a | `src/x.rs`: `X`; `tests/offline/` | b | none |")), "a directory path has no item"
    assert "names no item" in refused(table("| a | `src/x.rs`; `docs/y.yaml`: `Y` | b | none |")), "every path of a row needs an item, not the row"
    assert "unclosed backtick" in refused(table("| a | `src/x.rs: `X` | b | none |")), "an unclosed backtick is an error"
    assert "not an item name" in refused(table("| a | `src/x.rs`: `A::b::c` | b | none |")), "a deep item path is an error"
    assert "not an item name" in refused(table("| a | `src/x.rs`: `X Y` | b | none |")), "a spaced item is an error"
    assert "share the concern" in refused(table(good, "| a | `src/y.rs`: `Y` | b | none |")), "a concern is one row"
    assert "holds no table rows" in refused(table()), "an empty table is an error"
    spaced = parse(table("|  a  | `src/x.rs`:   `X` | b | none |"))
    assert spaced == parse(table(good)), "a re-spaced row is the same row"


def self_test_rust() -> None:
    """The Rust scan counts a product item at module level or in an impl of its type, and nothing else."""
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
    defs = Scan(live, True).unfold()
    for name in ("SourceType", "SourceType::Alpha", "SourceType::Beta", "SourceType::ALL", "SourceType::key_name", "Other", "Other::from", "Other::of",
                 "unused", "used", "table", "FromMacro", "FromMacro::ALL", "codes", "BAD", "NOTE", "RAW", "helper", "product", "Seam", "Seam::needed",
                 "Seam::K", "qualified", "forged"):
        assert name in defs, f"{name} is a product item"
    for name in ("inner", "nested", "deep", "InFn", "SourceType::of", "SourceType::deep", "hidden", "quoted", "alias", "in_tests", "TestOnly",
                 "solo_test", "a_test", "from_unused", "codes::BAD", "SourceKind"):
        assert name not in defs, f"{name} is not a product item"
    assert "SourceType::from" not in defs, "an impl of another type does not give this type its items"
    lone = Scan("fn x() {}\nmacro_rules! m { () => { fn y() {} }; }\nfn z() { m!(); }\n", True).unfold()
    assert lone == {"x", "m", "z"}, f"a macro invoked only inside a fn body is not instantiated: {lone}"
    assert Scan("br\"\\\"; fn a() {} /* \" */ fn b() {}", True).unfold() == {"a", "b"}, "a raw byte string with a backslash closes at its quote"
    assert Scan("#[cfg(all(test, unix))] mod t { fn a() {} }\nmod live { fn b() {} }", True).unfold() == {"live", "b"}
    assert Scan("#[test]\nfn a_test() {}\n#[cfg(test)]\nmod t { fn b() {} }\n", False).unfold() == {"a_test", "t", "b"}, "a file outside src/ is all test code and every item of it counts"

    def product(src: str) -> set[str]:
        return Scan(src, True).unfold()

    assert product("#[cfg(all(test, not(feature = \"x\")))]\nfn a() {}\nfn b() {}") == {"b"}, "a cfg that needs test is test-only whatever else it holds"
    assert product("#[cfg(any())]\nfn a() {}\n#[cfg(all())]\nfn b() {}") == {"b"}, "an empty any is never built and an empty all always"
    assert product("#[cfg(any(test, feature = \"x\"))]\nfn a() {}") == {"a"}, "an item a feature may build is a product item"
    assert product("#[cfg(not(any(test, debug_assertions)))]\nfn a() {}\n#[cfg(not(not(test)))]\nfn b() {}") == {"a"}
    assert product("#[tokio::test(flavor = \"x\")]\nfn a() {}\n#[cfg_attr(test, derive(Debug))]\nstruct B;") == {"B"}, "a test-path attribute with arguments marks a test"
    assert product("#![cfg(test)]\nfn a() {}\nfn b() {}") == set(), "an inner cfg(test) at the top of a file hides the whole file"
    assert product("#![allow(dead_code)]\nfn a() {}\nfn b() {}") == {"a", "b"}, "an inner attribute is not an outer attribute of the next item"
    assert product("mod t { #![cfg(test)]\n fn a() {}\n fn b() {} }\nfn c() {}") == {"c"}, "an inner cfg(test) in a mod hides the mod and all of its body"
    assert product("mod t { #![allow(dead_code)]\n fn a() {} }") == {"t", "a"}
    assert product("macro_rules! m { () => { fn x() {} }; }\n#[cfg(test)]\nmod t { m!(); }") == {"m"}, "a macro invoked only from a test mod is not instantiated"
    assert product("macro_rules! m { () => { fn x() {} }; }\nmacro_rules! n { () => { fn y() {} }; }\nn!(m);") == {"m", "n", "y"}, "a macro named only as an argument is not invoked"
    both = "macro_rules! each { ($cb:ident) => { $cb! {} }; }\nmacro_rules! def { () => { fn z() {} }; }\neach!(def);"
    assert product(both) == {"each", "def", "z"}, "a macro handed to an invoked callback macro is invoked"
    assert product(both.replace("each!(def);", "")) == {"each", "def"}, "a callback macro nothing invokes hands nothing on"
    for bad in ("#[cfg(FALSE)]\nfn a() {}", "#[cfg(not(FALSE))]\nfn a() {}", "#[cfg(test, unix)]\nfn a() {}", "#[cfg(maybe(test))]\nfn a() {}", "#[cfg]\nfn a() {}", "#[cfg(feature = 1)]\nfn a() {}"):
        try:
            product(bad)
        except MapError:
            continue
        raise AssertionError(f"{bad!r} is a cfg form this scan cannot read and must be an error")
    assert Scan("#[cfg(FALSE)]\nfn a() {}", False).unfold() == {"a"}, "a file outside src/ is not cfg-graded"


def self_test_tree() -> None:
    """A map is graded against a tree: a moved path, an undefined item, a bad ADR cell and every shape the scan refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "docs/adr").mkdir(parents=True)
        (root / "src").mkdir()
        (root / "docs/adr/0042-x.md").write_text("")
        (root / "src/lib.rs").write_text("pub mod engine;\n#[cfg(test)]\nmod only_test;\n")
        (root / "src/only_test.rs").write_text("pub struct Held;\n")
        (root / "src/orphan.rs").write_text("pub struct Held;\n")
        (root / "tests").mkdir()
        (root / "tests/suite.rs").write_text('#[path = "helpers/lent.rs"]\nmod lent;\nmod common;\n')
        (root / "tests/helpers").mkdir()
        (root / "tests/helpers/lent.rs").write_text("pub fn lent() {}\n")
        (root / "tests/common").mkdir()
        (root / "tests/common/mod.rs").write_text("pub fn shared() {}\n")
        (root / "tests/common/unmounted.rs").write_text("pub fn skip_live() {}\n")
        (root / "src/engine.rs").write_text("pub enum SourceType { Alpha }\nimpl SourceType { pub const ALL: u8 = 1; }\npub struct Other;\nimpl From<SourceType> for Other { fn of() {} }\n")
        (root / "src/lib.py").write_text('def kept():\n    def inner(): pass\nNAME = 1\nclass K:\n    attr = 1\nif True:\n    late = 1\n# def gone():\n"""def doc():"""\nNAME.a = 2\nTABLE["b"] = 1\nfirst, (second, *rest) = 1, (2, 3)\n')
        (root / "docs/seams.yaml").write_text("seams:\n  - id: a\n# commented: 1\n")
        (root / "docs/notes.md").write_text("# n\n")
        (root / "src/broken.py").write_text("def (:\n")

        def held(cell: str, adr: str = "ADR-0042") -> list[str]:
            return problems(root, parse(table(f"| a | {cell} | b | {adr} |")))

        assert held("`src/engine.rs`: `SourceType`, `SourceType::Alpha`, `SourceType::ALL`") == []
        assert held("`src/lib.py`: `kept`, `NAME`, `K`, `first`, `second`, `rest`", "none (a ledger)") == []
        assert held("`src/lib.py`: `a`, `b`, `TABLE`") == [f"`src/lib.py` does not define `{n}`" for n in ("a", "b", "TABLE")], "an attribute or subscript assignment binds no name"
        assert held("`docs/seams.yaml`: `seams`") == []

        def instead(cell: str) -> list[str]:
            return problems(root, parse(table(f"| a | `src/engine.rs`: `SourceType` | {cell} | ADR-0042 |")))

        assert instead("a copy, known exception in `src/engine.rs`: `Other` and `:1`") == [], "a path: item reference that resolves and a bare bind marker are no problem"
        assert instead("a copy, known exception in `src/engine.rs`: `Gone`") == ["`src/engine.rs` does not define `Gone`"], "a function a refused-shapes cell names is renamed away: the map fails loudly"
        assert instead("a copy in `src/moved.rs`: `Other`") == ["`src/moved.rs` (a) does not exist"], "a reference to a path that is gone fails"
        assert instead("a copy in `src/orphan.rs`: `Held`")[0].startswith("`src/orphan.rs` is compiled by no crate"), "a reference into unmounted code fails"
        assert "is a line number" in refused(table("| a | `src/x.rs`: `X` | a copy at `src/y.rs:12` | none |")), "a line number in a refused-shapes cell goes stale"
        assert "is a line number" in refused(table("| a | `src/x.rs`: `X` | a copy at `src/y.rs:12` and `:13` | none |")), "each line number in a cell is refused"
        assert held("`tests/helpers/lent.rs`: `lent`; `tests/common/mod.rs`: `shared`") == [], "a file a test crate mounts by `#[path]` or by `mod` is compiled"
        assert held("`src/only_test.rs`: `Held`") == ["`src/only_test.rs` is compiled only under cfg(test) and by no test crate (a): a seam is defined in code a build compiles"], "a module mounted under cfg(test) is no seam"
        assert held("`src/orphan.rs`: `Held`") == ["`src/orphan.rs` is compiled by no crate: no `mod` line reaches it (a): a seam is defined in code a build compiles"], "a file no crate mounts is no seam"
        assert held("`tests/common/unmounted.rs`: `skip_live`") == ["`tests/common/unmounted.rs` is compiled by no crate: no `mod` line reaches it (a): a seam is defined in code a build compiles"], "an unmounted tests file is no seam"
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
        (root / MAP_PATH).write_text(table("| a | `src/engine.rs`: `SourceType` | b | ADR-0042 |"))
        assert grade(root) == [], "a map that holds is no problem"
        (root / MAP_PATH).write_text(table("| a | `src/engine.rs`: `Gone` | b | ADR-0042 |"))
        assert grade(root) == ["`src/engine.rs` does not define `Gone`"]
        (root / MAP_PATH).write_text("# no map\n")
        assert grade(root) == [f"{MAP_PATH} has no `{HEADING}` section"], "an unreadable map is one problem"


def self_test_shrink() -> None:
    """A base row is dropped unless the head row of the same concern still names every one of its items."""
    load = "| load | `src/load/mod.rs`: `TargetLoader`, `run_load` | x | none |"
    mode = "| mode | `src/a.rs`: `old_name` | x | none |"
    keep = "| keep | `src/k.rs`: `K` | x | none |"
    base = parse(table(load, mode, keep))

    def lost(*rows: str) -> list[str]:
        return [concern for concern, _ in dropped(base, parse(table(*rows)))]

    assert lost(load, mode, keep) == []
    assert lost(mode, keep) == ["load"], "a deleted row is dropped"
    assert lost("| load | `src/load/moved.rs`: `TargetLoader`, `run_load` | x | none |", mode, keep) == [], "a row whose items moved to another path stays"
    assert lost("| load | `src/load/mod.rs`: `TargetLoader`, `run_load`, `More` | x | none |", mode, keep) == [], "a row that gained an item stays"
    assert lost("| load driver | `src/load/mod.rs`: `TargetLoader`, `run_load` | x | none |", mode, keep) == ["load"], "a reworded concern is a removal until declared"
    assert lost("| load | `src/error.rs`: `ExitClass`, `ExitClass::stop_rank` | x | none |", mode, keep) == ["load"], "a concern kept over another seam loses the old seam"
    assert lost("| load | `src/load/mod.rs`: `run_load` | x | none |", mode, keep) == ["load"], "a row whose concern stays but shrinks is dropped"
    assert lost(mode, keep, "| other | `src/load/mod.rs`: `TargetLoader`, `run_load` | x | none |") == ["load"], "an unrelated row absorbing the pairs does not keep the concern"
    moved = "| load | `src/load/moved.rs`: `TargetLoader`, `run_load` | x | none |"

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
        (root / "a.py").write_text("def Oracle():\n    pass\n")
        (root / "src/b.rs").write_text("pub struct Delivery;\nmacro_rules! m { () => {} }\n")
        (root / "src/bad.rs").write_text("#[cfg(maybe(test))]\nfn a() {}\n")
        (root / "c.txt").write_text("Oracle\n")
        defines = defines_in(root)
        assert defines("a.py", "Oracle") and not defines("a.py", "Gone"), "a python file holds what it defines"
        assert defines("src/b.rs", "Delivery") and defines("src/b.rs", "m!"), "a rust item and a macro with its bang"
        assert not defines("missing.py", "Oracle"), "a path that is gone holds nothing"
        assert not defines("c.txt", "Oracle"), "a file of a kind with no items holds nothing"
        assert defines("src/bad.rs", "Delivery"), "a file that cannot be read for items is taken to hold the item"
    shared = parse(table("| src | `src/s.rs`: `Delivery`, `Source` | x | none |", "| manifest | `src/m.rs`: `Delivery` | x | none |"))
    head = parse(table("| manifest reworded | `src/m.rs`: `Delivery` | x | none |"))
    assert [c for c, _ in dropped(shared, head)] == ["src", "manifest"], "a bare item name shared by two rows keeps neither"


def self_test_moves() -> None:
    """A changed path is kept only when git trees show the item left the old path for a path that did not define it at the merge base."""

    def row(*cells: str) -> str:
        return "| s | " + "; ".join(cells) + " | x | none |"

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
    assert why(two, {"src/a.rs": "pub struct Out;\npub fn run() {}\n"}, row("`src/a.rs`: `Seam`, `run`"), row("`src/lib_like.rs`: `Seam`", "`src/a.rs`: `run`")) is not None, "one item repointed to an unrelated definition while the rest stays"
    assert why(base, {"src/seam.rs": None, "src/moved.rs": "pub struct Seam;\n"}, seam, row("`src/moved.rs`: `Seam`")) is None, "a file renamed with its item is a move"
    assert why(base, {"src/seam.rs": "pub struct Left;\n", "src/moved.rs": "pub struct Seam;\n"}, seam, row("`src/moved.rs`: `Seam`")) is None, "an item moved to a new file is a move"
    assert why(base, {"src/seam.rs": "pub struct Left;\n", "src/other.rs": "pub struct Other;\npub struct Seam;\n"}, seam, row("`src/other.rs`: `Seam`")) is None, "an item moved into an existing file that did not define it is a move"
    wrapper = "pub fn seam_wrapper() { super::moved::seam_fn() }\n"
    func = row("`src/seam.rs`: `seam_fn`")
    assert why({"src/seam.rs": "pub fn seam_fn() {}\n"}, {"src/seam.rs": "pub fn seam_fn() { super::moved::seam_fn() }\n", "src/moved.rs": "pub fn seam_fn() {}\n"}, func, row("`src/moved.rs`: `seam_fn`")) is not None, "a forwarding wrapper at the old path still defines the item"
    assert "delete it there or declare the removal" in (why({"src/seam.rs": "pub fn seam_fn() {}\n"}, {"src/seam.rs": "pub fn seam_fn() {}\n", "src/moved.rs": "pub fn seam_fn() {}\n"}, func, row("`src/moved.rs`: `seam_fn`")) or ""), "the remedy names the old path still defining the item"
    assert why({"src/seam.rs": "pub fn seam_fn() {}\n"}, {"src/seam.rs": wrapper, "src/moved.rs": "pub fn seam_fn() {}\n"}, func, row("`src/moved.rs`: `seam_fn`")) is None, "a different name left at the old path is no definition of the item"


def self_test_visible() -> None:
    """The renderer's view drops fences and comments in order, each hiding the other's markers."""
    assert visible("a\n```\n<!--\n```\nb\n") == "a\nb", "a fence holding a comment opener opens no comment"
    assert visible("a <!-- x\n```\n--> b\n") == "a \n\n b", "a comment holding a fence marker opens no fence"
    assert visible("a\n~~~~\n```\n~~~\nx\n~~~~\nb\n") == "a\nb", "a fence closes only on its own mark at least as long"
    assert visible("a\n```\nnever closed\n") == "a", "an unclosed fence runs to the end"
    assert visible("<!-- never closed\nb\n") == "\n", "an unclosed comment runs to the end"
    assert visible("keep `<!--` this\nand this\n") == "keep `<!--` this\nand this", "a code span holds a literal comment opener"
    assert visible("a<!-- x -->b<!-- y -->c") == "abc", "a line may hold several comments"
    doc = table("| a | `src/x.rs`: `X` | b | none |")
    assert "no `## Seam map` section" in refused(f"<!--\n{doc}\n-->\n"), "a map wrapped in a comment is no map"
    assert "no `## Seam map` section" in refused(f"```\n{doc}\n```\n"), "a map inside a fence is no map"
    assert len(parse(f"```\n<!--\n```\n{doc}")) == 1, "a map after a fence holding a comment opener is read"
    assert visible("a <?php\nx ?> b") == "a \n b", "a processing instruction shows as nothing"
    assert visible("a<![CDATA[ x\ny ]]>b") == "a\nb", "a CDATA section shows as nothing"
    assert visible("a <!DOCTYPE x\ny> b") == "a \n b", "a declaration shows as nothing"
    assert visible("<?never closed\nb") == "\n", "an unclosed processing instruction runs to the end"
    assert visible("keep `<?` and `<!X` here") == "keep `<?` and `<!X` here", "a code span holds a literal opener"
    assert visible("a <!-- <? --> b ?> c") == "a  b ?> c", "each opener closes on its own marker"
    assert visible("a\n\n<pre>\nx\n</pre>\nb") == "a\n\nb", "a pre block runs to its closing tag"
    assert visible("<script>\n\nx\n</script>\nb") == "b", "a script block runs past a blank line to its closing tag"
    assert visible("a\n\n<details>\nx\n\nb") == "a\n\n<details>\n\n\nb", "a block-level tag runs to the next blank line and shows only its tags"
    assert visible("a\n<details>\nx") == "a\n<details>\n", "a block-level tag interrupts a paragraph and is never closed"
    assert visible("a\n<br>\nb") == "a\n<br>\nb", "a lone tag does not interrupt a paragraph"
    assert visible("a\n\n<br>\nb\n\nc") == "a\n\n<br>\n\n\nc", "a lone tag after a blank line runs to the next blank line"
    assert visible("<b>x</b>\n| r |") == "<b>x</b>\n| r |", "a tag with text after it opens no block"
    assert visible("x <div>\n| r |") == "x <div>\n| r |", "a tag inside a line opens no block"
    assert "no `## Seam map` section" in refused("<details>\n" + doc.replace("# Rules\n\n", "", 1)), "a heading inside an unclosed details block is no heading"
    assert len(parse(f"<pre>x</pre>\n\n{doc}")) == 1, "a one-line pre block ends on its own line"
    for hidden in ("<?php\n", "<![CDATA[\n", "<!DOCTYPE x\n"):
        assert "no `## Seam map` section" in refused(f"{hidden}{doc}\n"), "a map inside a hidden HTML block is no map"


def self_test() -> None:
    """Run every group of checks."""
    self_test_reader()
    self_test_visible()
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
    sys.exit(main(sys.argv[1:]))
