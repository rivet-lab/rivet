#!/usr/bin/env python3
"""The Seam map of docs/dev/design-rules.md: the one reader of its table, the tree check and the shrink check.

    seam_map.py              grade the map against the tree: every path exists and defines each item named after it
    seam_map.py --self-test  grade the reader and the checks against synthetic tables and trees
"""

from __future__ import annotations

import ast
import re
import sys
import tempfile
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
YAML_KEY = re.compile(r"^([A-Za-z0-9_.-]+):", re.M)
OPENERS, CLOSERS = "([{", ")]}"
QUALIFIERS = frozenset({"unsafe", "async", "default", "safe"})
CONST_QUALIFIED = frozenset({"fn", "unsafe", "async", "extern"})
TYPE_SKIPPED = frozenset({"mut", "const", "dyn"})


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

    def items(self) -> frozenset[str]:
        """Every item the row names, path-less."""
        return frozenset(item for _, items in self.seams for item in items)


def squash(cell: str) -> str:
    """The cell with its whitespace collapsed."""
    return " ".join(cell.split())


def is_path(token: str) -> bool:
    """Whether a backticked token is a repository path rather than an item name."""
    return "/" in token or bool(PATH_SUFFIX.search(token))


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
    return Row(cells[0], tuple((p, tuple(i)) for p, i in seams), cells[2], cells[3])


def parse(doc: str) -> tuple[Row, ...]:
    """The table under the one `## Seam map` heading as rows; prose may precede the exact header, then only table lines follow until the next heading."""
    lines = doc.splitlines()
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


def dropped(base: tuple[Row, ...], head: tuple[Row, ...]) -> tuple[Row, ...]:
    """The base rows whose concern is gone from the head and whose items no new head row names: removed, not rewritten."""
    kept = {r.concern for r in head}
    known = {r.concern for r in base}
    reborn = frozenset().union(*(r.items() for r in head if r.concern not in known))
    return tuple(r for r in base if r.concern not in kept and not (r.items() & reborn))


class Scan:
    """The item definitions of one Rust file read as tokens: module level, impl and trait bodies and enum variants, never a fn body, a `cfg(test)` item or a macro that nothing invokes."""

    def __init__(self, source: str, product: bool) -> None:
        self.t = rust_attrs.lex(source)
        self.product = product
        self.defs: set[str] = set()
        self.macros: dict[str, tuple[int, int]] = {}
        self.invoked: set[str] = set()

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

    def test_only(self, attr: int, close: int) -> bool:
        """Whether the attribute between `attr` and `close` marks a test-only item: `cfg(test)`, `cfg(all(test, ..))` or a `#[..test]`."""
        ids = [x.text for x in self.t[attr:close] if x.kind == "id"]
        if not self.product:
            return False
        if ids[:1] == ["cfg"]:
            return "test" in ids and "not" not in ids
        return ids[-1:] == ["test"]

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

    def invocation(self, i: int, end: int) -> int | None:
        """The index after an item-level `name! group;` at `i` with every name in it noted as invoked, or None when `i` starts none."""
        if not (self.is_id(i) and self.is_p(i + 1, "!") and i + 2 < end and self.t[i + 2].text in OPENERS):
            return None
        stop = self.after_group(i + 2)
        self.invoked.update(x.text for x in self.t[i : stop] if x.kind == "id")
        return stop + self.is_p(stop, ";")

    def items(self, i: int, end: int, owner: str | None, dead: bool) -> None:
        """Walk the items between `i` and `end`; `owner` is the impl or trait type, None at module level."""
        test = False
        while i < end:
            if self.is_p(i, "#"):
                j = i + 1 + self.is_p(i + 1, "!")
                if self.is_p(j, "["):
                    close = self.after_group(j)
                    test = test or self.test_only(j + 1, close - 1)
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
                self.record(owner, self.t[nxt].text, hidden)
                if self.is_p(nxt + 1, "{"):
                    i = self.after_group(nxt + 1)
                    self.items(nxt + 2, i - 1, None, hidden)
                else:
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
                i = stop + self.is_p(stop, ";")
            elif kind in ("use", "extern"):
                i = self.to_semicolon(nxt, end) if kind == "use" or self.is_id(nxt, "crate") else self.step(nxt) if nxt < end else end
            elif owner is None and (stop := self.invocation(j, end)) is not None:
                i = stop
            else:
                i = self.step(j) if j < end else end
            i = max(i, j + 1)
            test = False

    def unfold(self) -> set[str]:
        """The definitions, with the items of every macro that something invokes: its transcribers read as module-level items."""
        self.items(0, len(self.t), None, False)
        done: set[str] = set()
        while todo := [n for n in self.macros if n in self.invoked and n not in done]:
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
        return self.defs


def python_defs(source: str) -> set[str]:
    """The names a Python file binds at module level: a def, a class or an assignment."""
    names: set[str] = set()
    for node in ast.parse(source).body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)) and (not isinstance(node, ast.AnnAssign) or node.value is not None):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names.update(n.id for t in targets for n in ast.walk(t) if isinstance(n, ast.Name))
    return names


def definitions(path: Path, product: bool) -> set[str] | None:
    """What the file at `path` defines, by its extension (`product` is a file under `src/`, where a test-only item does not count); None when the kind cannot be read for items."""
    source = path.read_text(errors="replace")
    match path.suffix:
        case ".rs":
            return Scan(source, product).unfold()
        case ".py":
            return python_defs(source)
        case ".yaml" | ".yml":
            return set(YAML_KEY.findall(source))
        case _:
            return None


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
    """Every way the rows disagree with the tree under `root`."""
    out: list[str] = []
    for row in rows:
        for path, items in row.seams:
            full = root / path
            if not full.exists():
                out.append(f"`{path}` ({row.concern}) does not exist")
                continue
            if full.is_dir():
                out.append(f"`{path}` is a directory: items cannot be checked in it ({row.concern})")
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


def self_test_tree() -> None:
    """A map is graded against a tree: a moved path, an undefined item, a bad ADR cell and every shape the scan refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "docs/adr").mkdir(parents=True)
        (root / "src").mkdir()
        (root / "docs/adr/0042-x.md").write_text("")
        (root / "src/engine.rs").write_text("pub enum SourceType { Alpha }\nimpl SourceType { pub const ALL: u8 = 1; }\npub struct Other;\nimpl From<SourceType> for Other { fn of() {} }\n")
        (root / "src/lib.py").write_text('def kept():\n    def inner(): pass\nNAME = 1\nclass K:\n    attr = 1\nif True:\n    late = 1\n# def gone():\n"""def doc():"""\n')
        (root / "docs/seams.yaml").write_text("seams:\n  - id: a\n# commented: 1\n")
        (root / "docs/notes.md").write_text("# n\n")
        (root / "src/broken.py").write_text("def (:\n")

        def held(cell: str, adr: str = "ADR-0042") -> list[str]:
            return problems(root, parse(table(f"| a | {cell} | b | {adr} |")))

        assert held("`src/engine.rs`: `SourceType`, `SourceType::Alpha`, `SourceType::ALL`") == []
        assert held("`src/lib.py`: `kept`, `NAME`, `K`", "none (a ledger)") == []
        assert held("`docs/seams.yaml`: `seams`") == []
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
    """A base row is dropped when its concern is gone and no new row names its items."""
    base = parse(table("| load | `src/load/mod.rs`: `TargetLoader`, `run_load` | x | none |", "| mode | `src/a.rs`: `old_name` | x | none |", "| keep | `src/k.rs`: `K` | x | none |"))
    assert dropped(base, base) == ()
    gone = parse(table("| mode | `src/a.rs`: `old_name` | x | none |", "| keep | `src/k.rs`: `K` | x | none |"))
    assert [r.concern for r in dropped(base, gone)] == ["load"], "a deleted row is dropped"
    moved = parse(table("| load driver | `src/load/driver.rs`: `run_load` | x | none |", "| mode | `src/a.rs`: `old_name` | x | none |", "| keep | `src/k.rs`: `K` | x | none |"))
    assert dropped(base, moved) == (), "a row rewritten under a new concern with its item is not dropped"
    other = parse(table("| load | `src/load/mod.rs`: `TargetLoader`, `run_load` | x | none |", "| mode | `src/b.rs`: `new_name` | x | none |", "| keep | `src/k.rs`: `K` | x | none |"))
    assert dropped(base, other) == (), "a row whose concern stays is kept even when its seam moved"
    junk = parse(table("| mode | `src/a.rs`: `old_name` | x | none |", "| keep | `src/k.rs`: `K` | x | none |", "| other | `src/load/mod.rs`: `Different` | x | none |"))
    assert [r.concern for r in dropped(base, junk)] == ["load"], "a new row at the same path with other items does not stand in for the old row"


def self_test() -> None:
    """Run every group of checks."""
    self_test_reader()
    self_test_rust()
    self_test_tree()
    self_test_shrink()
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
