"""The seed of each stand entry graded by the bytes the server holds: the rows each table must hold, derived from the seed files, read back from the server (ADR-0043 H7).

    python3 -m dev.pytools.stand_seed [--check | --tables | --self-test]
    python3 -m dev.pytools.stand_seed --load-absent [SERVICE...]
    python3 -m dev.pytools.stand_seed (--read-back SERVICE... | --read-back-seeded | --outside-the-seed)
    python3 -m dev.pytools.stand_seed (--expect | --url) SERVICE
"""

from __future__ import annotations

import ast
import contextlib
import dataclasses
import functools
import io
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any, NamedTuple
from pathlib import Path
from urllib.parse import urlsplit

from dev.pytools import registry
from dev.pytools.engines import Engine

ROOT = registry.ROOT
READ_BACKS = ("rows",)
#: Tables counted at once: twice the cores of a hosted runner, since a count is mostly its client starting and the server reading.
COUNT_WIDTH = 8
_IDENT = r"(?:`[^`]+`|\"[^\"]+\"|\[[^\]]+\]|[\w$#]+)"
_LIT = r"'(?:[^']|'')*'"
_NAME = re.compile(rf"\s*({_IDENT}(?:\s*\.\s*{_IDENT})*)")
_INSERT = re.compile(r"\binsert\s+(?:into\s+)?", re.I)
_DROP_TABLE = re.compile(r"\bdrop\s+table\s+(?:if\s+exists\s+)?", re.I)
_DROP_SCHEMA = re.compile(r"\bdrop\s+(?:database|schema)\s+(?:if\s+exists\s+)?", re.I)
_TRUNCATE = re.compile(r"\btruncate\s+(?:table\s+)?", re.I)
_DELETE = re.compile(r"\bdelete\s+(?:from\s+)?", re.I)
_CREATE_TABLE = re.compile(r"\bcreate\s+(?:or\s+replace\s+)?(?:unlogged\s+)?table\s+(?:if\s+not\s+exists\s+)?", re.I)
_CREATE_VIEW = re.compile(r"\bcreate\s+(?:or\s+(?:replace|alter)\s+)?(?:materialized\s+)?view\s+", re.I)
_USE = re.compile(r"use\s+", re.I)
_BLOCK_OPEN = re.compile(r"\b(?:begin|declare)\b", re.I)
_BLOCK_CLOSE = re.compile(r"^\s*end\s*(?:\w+)?\s*$", re.I)
_LOOP = re.compile(r"(?<!end )\bloop\b", re.I)
_END_LOOP = re.compile(r"^\s*end\s+loop\s*$", re.I)
_FOR_LOOP = re.compile(r"\s*(?:begin\s+)?for\s+\w+\s+in\s+(\d+)\s*\.\.\s*(\d+)\s+loop\s+", re.I)
_TRANSACTION = re.compile(r"^\s*(?:begin|start|commit|rollback)(?:\s+(?:work|transaction))?\s*$", re.I)
_SEPARATOR = re.compile(r"^[ \t]*(?:go|/)[ \t]*$", re.I | re.M)
_JS_FILL = re.compile(r"""\bfill\(\s*(["'])(\w+)\1\s*,\s*(?:SIZES\.(\w+)|(\d+))\s*,""")
_JS_WRITE = re.compile(r"\b(?:insert(?:One|Many)?|bulkWrite|create(?:Collection|View)|renameCollection|save|drop)\s*\(")
_JS_SIZES = re.compile(r"\bvar\s+SIZES\s*=\s*\{([^}]*)\}")
_JS_HELPER = re.compile(r"\bfunction\s+fill\s*\(")
SIZES_ENV = "RIVET_SEED_SIZES"
_COLUMN_TAIL = re.compile(r"\s(not\s+null|null|default|primary|unique|check|references|constraint|collate|generated|identity|auto_increment|character\s+set|charset|comment|on\s+update|as)\b", re.I)
_TEXT_LITERAL = re.compile(r"N?'((?:[^'\\]|'')*)'")
_INTEGER = re.compile(r"-?\d+")
TEXT_CELL_CHARS = 40
_TOP_WORDS = ("where", "join", "group", "having", "union", "limit", "fetch", "offset", "distinct", "intersect", "except", "minus")


class SeedFault(Exception):
    """A seed whose rows the read-back cannot derive, named by file and table."""


@dataclasses.dataclass
class Table:
    """One seeded table: the name the read-back queries, its row count, and its literal rows while every row came from a VALUES list."""

    name: str
    rows: int = 0
    literal: list[tuple[str, ...]] | None = dataclasses.field(default_factory=list)


def mask(text: str, backslash: bool) -> str:
    """`text` with every comment blanked and every quoted literal's inside replaced by `x`, same length, so offsets index the original."""
    out, i, n = list(text), 0, len(text)
    while i < n:
        c, two = text[i], text[i : i + 2]
        if two == "--":
            j = text.find("\n", i)
            j = n if j < 0 else j
            out[i:j] = " " * (j - i)
            i = j
        elif two == "/*":
            j = text.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out[i:j] = [ch if ch == "\n" else " " for ch in text[i:j]]
            i = j
        elif c == "'":
            esc = backslash or (i > 0 and text[i - 1] in "eE" and (i < 2 or not text[i - 2].isalnum()))
            j = i + 1
            while j < n:
                if esc and text[j] == "\\":
                    j += 2
                    continue
                if text[j] == "'":
                    if text[j + 1 : j + 2] == "'":
                        j += 2
                        continue
                    break
                j += 1
            out[i + 1 : j] = "x" * (min(j, n) - i - 1)
            i = j + 1
        elif c == "$" and (m := re.match(r"\$(\w*)\$", text[i:])) and not text[i - 1 : i].isalnum():
            tag = m.group(0)
            j = text.find(tag, i + len(tag))
            j = n if j < 0 else j + len(tag)
            out[i:j] = [ch if ch == "\n" else "x" for ch in text[i:j]]
            i = j
        else:
            i += 1
    return "".join(out)


def statements(text: str, backslash: bool) -> list[tuple[str, str]]:
    """`(masked, original)` of each statement, cut at `;` outside parentheses and at a `GO` or `/` line."""
    masked = _SEPARATOR.sub(lambda m: ";" + " " * (len(m.group(0)) - 1), mask(text, backslash))
    out, start, depth = [], 0, 0
    for i, c in enumerate(masked):
        depth += (c == "(") - (c == ")")
        if c == ";" and depth <= 0:
            out.append((masked[start:i], text[start:i]))
            start, depth = i + 1, 0
    out.append((masked[start:], text[start:]))
    return [trim(m, o) for m, o in out if m.strip()]


def trim(masked: str, original: str) -> tuple[str, str]:
    """A masked statement and its original cut by the masked one's surrounding blanks, so their offsets stay equal."""
    lead = len(masked) - len(masked.lstrip())
    end = len(masked.rstrip())
    return masked[lead:end], original[lead:end]


def unquote(part: str) -> str:
    """One identifier without its quotes."""
    return part[1:-1] if part[:1] in "`\"[" else part


def default_schema(engine: str, url: str = "") -> str:
    """The schema an unqualified table lands in: Postgres `public`, SQL Server `dbo`, Oracle the URL user's own schema, "" on MySQL and Mongo where the database is the qualifier."""
    return registry.dialect(engine)["default_schema"].replace("@user@", (urlsplit(url).username or "").lower())


def table_name(spelled: str, default: str = "") -> tuple[str, str]:
    """`(key, query name)` of a table as written: the key is its parts unquoted and lowercased, the engine's `default` schema dropped from both."""
    parts = [p.strip() for p in re.findall(_IDENT, spelled)]
    if len(parts) > 1 and default and unquote(parts[0]).lower() == default:
        parts = parts[1:]
    return ".".join(unquote(p).lower() for p in parts), ".".join(parts)


def name_at(masked: str, original: str, at: int, default: str = "") -> tuple[str, str, int]:
    """The table name that starts at `at`: its key, its query name and the offset after it."""
    m = _NAME.match(masked, at)
    if not m:
        raise SeedFault(f"no table name at {original[at:at + 40]!r}")
    key, query = table_name(original[m.start(1) : m.end(1)], default)
    return key, query, m.end()


def close_of(text: str, at: int) -> int:
    """The offset of the `)` that closes the `(` at `at`."""
    depth = 0
    for i in range(at, len(text)):
        depth += (text[i] == "(") - (text[i] == ")")
        if depth == 0:
            return i
    raise SeedFault(f"unbalanced parentheses in {text[at:at + 60]!r}")


def top_level(text: str) -> str:
    """`text` with every parenthesised part blanked, so a word found in it is at the top level."""
    out, depth = [], 0
    for c in text:
        depth += c == "("
        out.append(c if depth == 0 else " ")
        depth -= c == ")" and depth > 0
    return "".join(out)


def split_top(masked: str, original: str) -> list[tuple[str, str]]:
    """`(masked, original)` parts of a list cut at each comma outside parentheses and literals."""
    flat, out, start = top_level(masked), [], 0
    for i, c in enumerate(flat):
        if c == ",":
            out.append((masked[start:i], original[start:i]))
            start = i + 1
    return [*out, (masked[start:], original[start:])]


def values_rows(masked: str, original: str) -> list[tuple[str, ...]]:
    """The tuples of a `VALUES (...), (...)` list, each value as written; anything after the last tuple is refused."""
    rows, i = [], 0
    while True:
        while i < len(masked) and masked[i].isspace():
            i += 1
        if i >= len(masked) or masked[i] != "(":
            raise SeedFault(f"a VALUES list the read-back cannot read at {original[i:i + 40]!r}")
        j = close_of(masked, i)
        rows.append(tuple(o.strip() for _, o in split_top(masked[i + 1 : j], original[i + 1 : j])))
        i = j + 1
        while i < len(masked) and masked[i].isspace():
            i += 1
        if i >= len(masked):
            return rows
        if masked[i] != ",":
            raise SeedFault(f"a VALUES list followed by {original[i:i + 40]!r}")
        i += 1


def last_from(flat: str) -> int:
    """The offset after the last top-level `from` of a SELECT, or -1."""
    hits = [m.end() for m in re.finditer(r"\bfrom\b", flat)]
    return hits[-1] if hits else -1


def source_rows(src: str, cte: dict[str, int]) -> int:
    """The rows one FROM source yields: a series, a `CONNECT BY LEVEL` row source, a parenthesised SELECT, a recursive CTE or a table named before."""
    s = " ".join(src.split()).lower()
    alias = r"(?:\s+(?:as\s+)?\w+(?:\s*\(\s*\w+\s*\))?)?"
    if m := re.fullmatch(rf"generate_series\s*\(\s*(-?\d+)\s*,\s*(-?\d+)\s*\){alias}", s):
        return max(0, int(m.group(2)) - int(m.group(1)) + 1)
    if m := re.fullmatch(r"dual\s+connect\s+by\s+level\s*(<=|<)\s*(\d+)", s):
        return int(m.group(2)) - (m.group(1) == "<")
    if s.startswith("(") and (m := re.fullmatch(rf"(.*)\){alias}", s[1:], re.S)):
        return select_rows(m.group(1), cte)
    if (m := re.fullmatch(rf"(\w+){alias}", s)) and m.group(1) in cte:
        return cte[m.group(1)]
    raise SeedFault(f"a row source the read-back cannot derive: {src.strip()[:80]!r}")


def recursive_rows(body: str) -> tuple[str, int, str]:
    """`(name, rows, rest)` of a `WITH RECURSIVE name AS (SELECT start UNION ALL SELECT v+1 FROM name WHERE v < end)` and the statement after it."""
    s = " ".join(body.split()).lower()
    head = re.match(r"with recursive (\w+)\s*(?:\(\s*\w+\s*\))?\s*as\s*\(", s)
    if not head:
        raise SeedFault(f"a WITH the read-back cannot derive: {body.strip()[:80]!r}")
    end = close_of(s, head.end() - 1)
    inner, rest = s[head.end() : end], s[end + 1 :]
    name = head.group(1)
    m = re.fullmatch(
        rf"\s*select (-?\d+)(?:\s+(?:as\s+)?\w+)?\s+union all\s+select (\w+)\s*\+\s*1\s+from {name}\s+where \2\s*(<=|<)\s*(-?\d+)\s*",
        inner,
    )
    if not m:
        raise SeedFault(f"a recursive CTE the read-back cannot derive: {inner.strip()[:80]!r}")
    start, op, stop = int(m.group(1)), m.group(3), int(m.group(4))
    last = stop + (op == "<=")
    return name, max(0, last - start + 1), rest


def select_rows(src: str, cte: dict[str, int] | None = None) -> int:
    """The rows a SELECT yields when the seed spells it in a form the read-back derives, a comma list of sources being their product; any filter, join or set operation is refused."""
    cte = dict(cte or {})
    s = src.strip()
    if re.match(r"with\s+recursive\b", s, re.I):
        name, n, s = recursive_rows(s)
        cte[name] = n
        s = s.strip()
    flat = top_level(s).lower()
    if not re.match(r"select\b", flat):
        raise SeedFault(f"a row source the read-back cannot derive: {s[:80]!r}")
    top = re.match(r"select\s+top\s*\(\s*(\d+)\s*\)", s, re.I)
    words = [w for w in _TOP_WORDS if re.search(rf"\b{w}\b", flat)]
    if top and not set(words) - {"join"}:
        return int(top.group(1))
    if words:
        raise SeedFault(f"a SELECT with `{words[0]}` the read-back cannot derive: {s[:80]!r}")
    at = last_from(flat)
    if at < 0:
        return 1
    rows = 1
    for part, _ in split_top(s[at:], s[at:]):
        rows *= source_rows(part, cte)
    return rows


class TextCell(NamedTuple):
    """One non-ASCII text value a seed file writes: its file, its table's query name, the key of its row (its first column and value as written), its column as spelled, the column's declared type and the text."""

    file: str
    table: str
    key_column: str
    key_value: str
    column: str
    declared: str
    text: str


def declared_type(masked: str, original: str) -> str:
    """The type a column definition declares after its name, up to its first constraint or option."""
    at = len(masked.split(None, 1)[0])
    flat = top_level(masked[at:])
    m = _COLUMN_TAIL.search(flat)
    return original[at : at + (m.start(1) if m else len(flat))].strip()


def text_cells_of(row: tuple[str, ...], spelled: list[str], kinds: dict[str, tuple[str, str]], file: str, table: str) -> list[TextCell]:
    """The non-ASCII text literals of one VALUES row whose column has a declared type, keyed by the row's first value when it is an integer or an ASCII text literal."""
    first = _TEXT_LITERAL.fullmatch(row[0]) if row else None
    if not spelled or len(spelled) != len(row) or not (_INTEGER.fullmatch(row[0]) or first and first.group(1).isascii()):
        return []
    out = []
    for name, value in zip(spelled[1:], row[1:]):
        m = _TEXT_LITERAL.fullmatch(value)
        text = m.group(1).replace("''", "'") if m else ""
        kind = kinds.get(unquote(name).lower())
        if kind and kind[1] and text and not text.isascii() and len(text) <= TEXT_CELL_CHARS:
            out.append(TextCell(file, table, spelled[0], row[0], name, kind[1], text))
    return out


@dataclasses.dataclass
class Seeded:
    """The state a run of the seed files leaves, table by table."""

    tables: dict[str, Table] = dataclasses.field(default_factory=dict)
    columns: dict[str, list[str]] = dataclasses.field(default_factory=dict)
    created: set[str] = dataclasses.field(default_factory=set)
    dropped: set[str] = dataclasses.field(default_factory=set)
    default: str = ""
    kinds: dict[str, dict[str, tuple[str, str]]] = dataclasses.field(default_factory=dict)
    cells: list[tuple[str, Table, tuple[str, ...], TextCell]] = dataclasses.field(default_factory=list)

    def text_cells(self) -> list[TextCell]:
        """The text cells of rows the seed still holds at its end: the table not dropped, truncated or recreated, the row not deleted."""
        return [c for key, t, row, c in self.cells if self.tables.get(key) is t and (t.literal is None or row in t.literal)]

    def insert(self, masked: str, original: str, file: str, times: int = 1) -> None:
        """One INSERT run `times` times: a VALUES list adds its tuples, a SELECT the rows its source derives; a trailing `RETURNING ... INTO` is read past."""
        key, query, at = name_at(masked, original, _INSERT.match(masked).end(), self.default)
        rest_m, rest_o = masked[at:], original[at:]
        lead = len(rest_m) - len(rest_m.lstrip())
        rest_m, rest_o = rest_m[lead:], rest_o[lead:]
        spelled = [k for k, _ in self.kinds.get(key, {}).values()]
        if rest_m.startswith("(") and not re.match(r"\(\s*(?:select|with)\b", rest_m, re.I):
            j = close_of(rest_m, 0)
            spelled = [o.strip() for _, o in split_top(rest_m[1:j], rest_o[1:j])]
            rest_m, rest_o = rest_m[j + 1 :].lstrip(), rest_o[j + 1 :].lstrip()
        if ret := re.search(r"\breturning\b", top_level(rest_m), re.I):
            rest_m, rest_o = rest_m[: ret.start()], rest_o[: ret.start()]
        table = self.tables.setdefault(key, Table(query))
        try:
            if re.match(r"values\b", rest_m, re.I):
                rows = values_rows(rest_m[6:], rest_o[6:])
                table.rows += len(rows) * times
                self.cells += [(key, table, r, c) for r in rows for c in text_cells_of(r, spelled, self.kinds.get(key, {}), file, query)]
                table.literal = table.literal + rows if table.literal is not None and times == 1 else None
            else:
                known = {k: v.rows for k, v in self.tables.items()}
                table.rows += select_rows(rest_m, known) * times
                table.literal = None
        except SeedFault as e:
            raise SeedFault(f"{file}: table {query}: {e}") from None

    def delete(self, masked: str, original: str, file: str) -> None:
        """A DELETE of a seeded table: only `WHERE column = 'literal'` over rows that are all literal derives."""
        key, query, at = name_at(masked, original, _DELETE.search(masked).end(), self.default)
        table = self.tables.get(key)
        if table is None:
            return
        m = re.fullmatch(rf"\s*where\s+({_IDENT})\s*(?:=\s*({_LIT})|in\s*\(\s*({_LIT}(?:\s*,\s*{_LIT})*)\s*\))\s*", original[at:], re.I)
        cols = self.columns.get(key)
        if not m or table.literal is None or cols is None or unquote(m.group(1)).lower() not in cols:
            raise SeedFault(f"{file}: table {query}: a DELETE the read-back cannot derive: {original.strip()[:80]!r}")
        col = cols.index(unquote(m.group(1)).lower())
        gone = {m.group(2)} if m.group(2) else set(re.findall(_LIT, m.group(3)))
        table.literal = [r for r in table.literal if len(r) <= col or r[col] not in gone]
        table.rows = len(table.literal)

    def create(self, masked: str, original: str) -> None:
        """A CREATE TABLE: the table starts empty and its column order is kept for a DELETE to read."""
        found = _CREATE_TABLE.search(masked)
        key, _, at = name_at(masked, original, found.end(), self.default)
        self.created.add(key)
        self.dropped.discard(key)
        if re.search(r"\bif\s+not\s+exists\s*$", found.group(0), re.I) and key in self.tables:
            return
        self.tables.pop(key, None)
        rest = masked[at:].lstrip()
        if not rest.startswith("("):
            return
        start = masked.index("(", at)
        end = close_of(masked, start)
        defs = [trim(m, o) for m, o in split_top(masked[start + 1 : end], original[start + 1 : end]) if m.strip()]
        defs = [(m, o) for m, o in defs if o.split()[0].lower() not in ("primary", "key", "unique", "constraint", "index", "check", "foreign")]
        self.columns[key] = [unquote(o.split()[0]).lower() for _, o in defs]
        self.kinds[key] = {unquote(o.split()[0]).lower(): (o.split()[0], declared_type(m, o)) for m, o in defs}

    def drop(self, masked: str, original: str) -> None:
        """A DROP TABLE of one or more tables, or a DROP DATABASE of every table in it."""
        if m := _DROP_SCHEMA.search(masked):
            key, _, _ = name_at(masked, original, m.end(), self.default)
            for t in [t for t in self.tables if t.startswith(key + ".")]:
                del self.tables[t]
            self.dropped |= {t for t in self.created if t.startswith(key + ".")}
            return
        at = _DROP_TABLE.search(masked).end()
        for part_m, part_o in split_top(masked[at:], original[at:]):
            key, _, _ = name_at(part_m, part_o, 0, self.default)
            self.tables.pop(key, None)
            self.dropped.add(key)

    def truncate(self, masked: str, original: str) -> None:
        """A TRUNCATE empties a seeded table."""
        key, query, _ = name_at(masked, original, _TRUNCATE.search(masked).end(), self.default)
        if key in self.tables:
            self.tables[key] = Table(query)


def sql_rows(text: str, file: str, backslash: bool, seeded: Seeded | None = None) -> Seeded:
    """Run one SQL seed file over `seeded` statically; a statement that changes a table's rows in a way the read-back cannot derive is refused."""
    seeded = seeded or Seeded()
    blocks = loops = 0
    for masked, original in statements(text, backslash):
        low = masked.lower()
        if _TRANSACTION.match(low):
            continue
        ins, times = _INSERT.search(masked), 1
        loop = _FOR_LOOP.match(masked)
        if ins and loop and loops == 0 and ins.start() == loop.end():
            times = max(0, int(loop.group(2)) - int(loop.group(1)) + 1)
            masked, original = masked[loop.end() :], original[loop.end() :]
        elif ins and (ins.start() > 0 or blocks or loops):
            raise SeedFault(f"{file}: an INSERT inside a block or another statement: {original[:80]!r}")
        if _END_LOOP.match(low):
            loops = max(0, loops - 1)
        elif _BLOCK_CLOSE.match(low):
            blocks = max(0, blocks - 1)
        elif not re.match(r"\s*(?:create|alter)\b", low):
            blocks += bool(_BLOCK_OPEN.search(low))
            loops += len(_LOOP.findall(low))
        if ins:
            seeded.insert(masked, original, file, times)
        elif _CREATE_TABLE.search(masked) and re.match(r"\s*create\b", low):
            seeded.create(masked, original)
        elif _DROP_TABLE.search(masked) or _DROP_SCHEMA.search(masked):
            seeded.drop(masked, original)
        elif _TRUNCATE.match(masked):
            seeded.truncate(masked, original)
        elif _DELETE.match(masked):
            seeded.delete(masked, original, file)
    return seeded


def js_mask(text: str, strings: bool) -> str:
    """`text` with every comment blanked and, unless `strings`, every string literal's inside replaced by `x`, same length, so offsets index the original."""
    out, i, n = list(text), 0, len(text)
    while i < n:
        c, two = text[i], text[i : i + 2]
        if two == "//":
            j = text.find("\n", i)
            j = n if j < 0 else j
            out[i:j] = " " * (j - i)
            i = j
        elif two == "/*":
            j = text.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out[i:j] = [ch if ch == "\n" else " " for ch in text[i:j]]
            i = j
        elif c in "\"'`":
            j = i + 1
            while j < n and text[j] != c:
                j += 2 if text[j] == "\\" else 1
            if not strings:
                out[i + 1 : min(j, n)] = "x" * (min(j, n) - i - 1)
            i = j + 1
        else:
            i += 1
    return "".join(out)


def size_overrides() -> dict[str, int]:
    """The document counts the operator overrides, from the JSON object in `RIVET_SEED_SIZES`; empty when it is unset."""
    raw = os.environ.get(SIZES_ENV, "")
    try:
        got = json.loads(raw) if raw else {}
    except ValueError:
        got = None
    if not isinstance(got, dict) or not all(isinstance(v, int) and not isinstance(v, bool) and v >= 0 for v in got.values()):
        raise SeedFault(f"{SIZES_ENV} is not a JSON object of non-negative integers: {raw[:80]!r}")
    return got


def js_rows(text: str, file: str, seeded: Seeded | None = None) -> Seeded:
    """Run one mongosh seed file over `seeded` statically: the collections it fills are its `fill("name", SIZES.key, ...)` calls, counted by `var SIZES` and `RIVET_SEED_SIZES`; a write outside the `fill` helper is refused."""
    seeded = seeded or Seeded()
    plain, code = js_mask(text, True), js_mask(text, False)
    if helper := _JS_HELPER.search(code):
        depth, end = 0, code.index("{", helper.end())
        for end in range(end, len(code)):
            depth += (code[end] == "{") - (code[end] == "}")
            if depth == 0:
                break
        plain, code = (s[: helper.start()] + " " * (end + 1 - helper.start()) + s[end + 1 :] for s in (plain, code))
    if write := _JS_WRITE.search(code):
        raise SeedFault(f"{file}: a write the read-back cannot derive: {text[write.start() : write.start() + 60]!r}")
    block = _JS_SIZES.search(plain)
    sizes = {k: int(v) for k, v in re.findall(r"(\w+)\s*:\s*(\d+)", block.group(1))} if block else {}
    sizes |= {k: v for k, v in size_overrides().items() if k in sizes}
    for m in _JS_FILL.finditer(plain):
        key, count, literal = m.group(2).lower(), m.group(3), m.group(4)
        if literal is None and count not in sizes:
            raise SeedFault(f"{file}: collection {key}: the count SIZES.{count} is not declared in `var SIZES`")
        seeded.tables[key] = Table(m.group(2), int(literal) if literal is not None else sizes[count], None)
        seeded.created.add(key)
    return seeded


def seed_paths(files: list[str]) -> list[Path]:
    """Each seed file of an entry in load order; a directory stands for its `*.sql` files in name order, as an initdb directory runs them."""
    out = []
    for f in files:
        p = ROOT / f
        if not p.exists():
            raise SeedFault(f"{f}: the seed file does not exist")
        out.extend(sorted(p.glob("*.sql")) if p.is_dir() else [p])
    return out


def label(path: Path) -> str:
    """A seed file's name in messages: relative to the repo when it lives there."""
    return str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path)


@functools.cache
def _run_seed(engine: str, sizes: str, sources: tuple[tuple[str, str], ...]) -> Seeded:
    """The state the seed `sources` (label, text) leave on `engine`, derived once per content; `sizes` is the `RIVET_SEED_SIZES` it was derived under."""
    seeded = Seeded(default=default_schema(engine))
    for name, text in sources:
        if name.endswith(".js"):
            js_rows(text, name, seeded)
        else:
            sql_rows(text, name, Engine.of(engine).backslash, seeded)
    return seeded


def run_seed(files: list[str], engine: str) -> Seeded:
    """The state the seed files leave when run statically in load order, a `.js` file by its `fill` calls and any other by its SQL statements; shared between callers, so it is only read."""
    return _run_seed(engine, os.environ.get(SIZES_ENV, ""), tuple((label(p), p.read_text(encoding="utf-8")) for p in seed_paths(files)))


def expected_rows(files: list[str], engine: str) -> dict[str, tuple[str, int]]:
    """Table key -> (query name, rows) every table the seed files insert into must hold, derived from the files alone."""
    seeded = run_seed(files, engine)
    out = {k: (t.name, t.rows) for k, t in seeded.tables.items()}
    if not out:
        raise SeedFault(f"{', '.join(files)}: the seed fills no table, so there is nothing to read back")
    return out


@dataclasses.dataclass
class Role:
    """What one seed file of an entry does, derived from its statements: the tables it creates and the tables it fills (key -> query name)."""

    file: str
    creates: set[str]
    fills: dict[str, str]


def roles(files: list[str], engine: str) -> list[Role]:
    """The role of each seed file in load order; a file that neither creates nor fills a table is a SeedFault."""
    out = []
    for f in files:
        seeded = run_seed([f], engine)
        fills = {k: t.name for k, t in seeded.tables.items()}
        if not seeded.created and not fills:
            raise SeedFault(f"{f}: the seed file creates and fills no table")
        out.append(Role(f, set(seeded.created), fills))
    return out


def qualifiers(files: list[str], engine: str, url: str) -> set[str]:
    """The databases and schemas one entry's seed loads into: its URL's database, its engine's default schema, each one a SQL seed file `USE`s, and each qualifier of a table it creates."""
    out = {urlsplit(url).path.strip("/").lower(), default_schema(engine, url)} - {""}
    for path in seed_paths(files):
        if path.suffix != ".sql":
            continue
        for masked, original in statements(path.read_text(encoding="utf-8"), Engine.of(engine).backslash):
            if m := _USE.match(masked):
                out.add(table_name(original[m.end() : _NAME.match(masked, m.end()).end(1)])[0])
            for m in _CREATE_TABLE.finditer(masked):
                n = _NAME.match(masked, m.end())
                parts = re.findall(_IDENT, original[n.start(1) : n.end(1)])
                out |= {unquote(parts[-2]).lower()} if len(parts) > 1 else set()
    return out


def seed_tables(entries: dict[str, dict] | None = None) -> dict[str, list[str]]:
    """The seed files every seeded entry loads, one per file as `seed_paths` expands them, every table they create (a qualified one also by its bare name) and every database or schema they load into."""
    entries = registry.stand_entries() if entries is None else entries
    files, tables, schemas = set(), set(), set()
    for _, entry in sorted(entries.items()):
        seed = entry.get("seed")
        if not isinstance(seed, dict):
            continue
        files |= {label(p) for p in seed_paths(seed["files"])}
        tables |= {n for r in roles(seed["files"], entry["subject"]["engine"]) for t in r.creates for n in {t, t.rsplit(".", 1)[-1]}}
        schemas |= qualifiers(seed["files"], entry["subject"]["engine"], entry["url"])
    return {"files": sorted(files), "tables": sorted(tables), "qualifiers": sorted(schemas)}


def files_to_load(plan: list[Role], absent: Callable[[list[str]], bool]) -> list[str]:
    """The files of one entry to load, in load order: every file when the server holds none of the entry's filled tables, else each fill file whose tables are all absent and before it each file that creates one of those tables."""
    gone = {r.file for r in plan if r.fills and absent(list(r.fills.values()))}
    wanted = {k for r in plan if r.file in gone for k in r.fills}
    whole = gone == {r.file for r in plan if r.fills}
    return [r.file for r in plan if whole or r.file in gone or r.creates & wanted]


@dataclasses.dataclass(frozen=True)
class Partial:
    """A fill file whose tables hold rows only in part: the tables holding rows, those that read 0, and those whose count could not be read."""

    held: list[str]
    empty: list[str]
    unread: list[str]

    def problem(self, service: str, file: str) -> str:
        """The refusal: an unreadable count is named as such and no table is dropped; only a file whose every count read gets the drop remedy."""
        if self.unread:
            return f"{service}: {file} holds rows in {', '.join(self.held)} and the count of {', '.join(self.unread)} could not be read; it is not reloaded, and no remedy is named until every count reads"
        return f"{service}: {file} is partly held ({', '.join(self.held)} hold rows, {', '.join(self.empty)} hold none) and is not reloaded; drop its tables {', '.join(self.held + self.empty)} on the server, then run `python3 -m dev.pytools.stand_seed --load-absent {service}`"


def partly_held(plan: list[Role], engine: str, count: Callable[[str], "int | None"]) -> dict[str, Partial]:
    """File -> `Partial` for each fill file whose tables the server holds only in part; a table the seed leaves empty is not counted."""
    out = {}
    for r in plan:
        names = [n for n, want in expected_rows([r.file], engine).values() if want] if r.fills else []
        got = {n: count(n) for n in names}
        held = [n for n in names if got[n]]
        if held and len(held) < len(names):
            out[r.file] = Partial(held, [n for n in names if got[n] == 0], [n for n in names if got[n] is None])
    return out


def defined_objects(files: list[str], engine: str) -> set[str]:
    """The key of every table and view the seed files create and leave in place."""
    seeded = run_seed(files, engine)
    out = (seeded.created - seeded.dropped) | set(seeded.tables)
    for path in seed_paths(files):
        if path.suffix != ".js":
            for masked, original in statements(path.read_text(encoding="utf-8"), Engine.of(engine).backslash):
                if m := _CREATE_VIEW.search(masked):
                    out.add(name_at(masked, original, m.end(), seeded.default)[0])
    return out


Objects = Callable[[str, str], "list[tuple[str, str]] | None"]


def object_key(kind: str, name: str, engine: str, url: str) -> str:
    """The key a listed relation is compared by: the seed's own key form, the entry's database left out on an engine whose database is the qualifier; any other kind by its kind and name."""
    if kind != "relation":
        return f"{kind} {name.lower()}"
    key = name.lower()
    database = urlsplit(url).path.lstrip("/").lower()
    if Engine.of(engine).lists_with_database:
        key = key.removeprefix(f"{database}.")
    default = default_schema(engine)
    return key.removeprefix(f"{default}.") if default else key


_CREATE_OWNED = re.compile(rf"\bcreate\s+(database|schema|user|login)\s+(?:if\s+not\s+exists\s+)?({_IDENT}|{_LIT})", re.I)


_JS_OWNED = re.compile(r"""\b(getSiblingDB)\(\s*["']([^"']+)|\b(?:createUser\(\s*\{\s*)(user)\s*:\s*["']([^"']+)""")
_IMAGE_ACCOUNT = re.compile(r"(?:^|_)(?:USER|USERNAME)$")
_IMAGE_DATABASE = re.compile(r"(?:^|_)(?:DB|DATABASE)$")
_COMPOSE_DEFAULT = re.compile(r"\$\{(\w+):?-([^}]*)\}")


def made_by_the_image(service: str, entry: dict) -> set[str]:
    """`<kind> <name>` of each account and database the service's compose environment has its image create."""
    env = registry.compose_environment(service, entry)
    values = {k: _COMPOSE_DEFAULT.sub(lambda m: os.environ.get(m[1]) or m[2], v).lower() for k, v in env.items()}
    return {f"account {v}" for k, v in values.items() if _IMAGE_ACCOUNT.search(k)} | {f"database {v}" for k, v in values.items() if _IMAGE_DATABASE.search(k)}


def owned_by_the_stand(service: str, entry: dict) -> set[str]:
    """`<kind> <name>` of each database and account the entry's own URL, compose environment, seed files and init files name."""
    url = urlsplit(registry.url_of(entry))
    out = {f"account {(url.username or '').lower()}", f"database {url.path.lstrip('/').lower() or 'rivet'}"} | made_by_the_image(service, entry)
    for path in [*seed_paths(entry["seed"]["files"]), *registry.init_hooks(service, entry)]:
        text = path.read_text(encoding="utf-8")
        out |= {f"database {db.lower()}" if db else f"account {user.lower()}" for _, db, _, user in _JS_OWNED.findall(text)}
        for kind, name in _CREATE_OWNED.findall(text):
            out.add(f"{'database' if kind.lower() in ('database', 'schema') else 'account'} {unquote(name).strip(chr(39)).lower()}")
    return out


def outside_the_seed(objects: Objects, entries: dict[str, dict] | None = None, running: set[str] | None = None) -> tuple[list[str], int]:
    """(problems, entries listed): every object a running seeded entry holds that its seed does not create and no object-name grammar owns."""
    entries = registry.stand_entries() if entries is None else entries
    problems, listed = [], 0
    for service, seed in seeded_here(entries, running):
        engine, url = entries[service]["subject"]["engine"], registry.url_of(entries[service])
        held = objects(engine, url)
        if held is None:
            problems.append(f"{service}: its objects could not be listed")
            continue
        listed += 1
        known = {object_key("relation", k, engine, url) for k in defined_objects(seed["files"], engine)}
        if not known & {object_key(kind, name, engine, url) for kind, name in held}:
            problems.append(f"{service}: the listing shows none of the objects its seed creates")
        known |= owned_by_the_stand(service, entries[service])
        for kind, name in held:
            if object_key(kind, name, engine, url) not in known and registry.owner(name) is None:
                problems.append(f"{service}: {kind} {name} is in no seed file and no test minted its name")
    return problems, listed


def seed_of(service: str, entries: dict[str, dict] | None = None) -> dict:
    """The `seed` of a stand entry: its files and read-back."""
    entries = registry.stand_entries() if entries is None else entries
    if service not in entries:
        raise SeedFault(f"`{service}` is not a stand entry")
    seed = entries[service].get("seed")
    if seed is None:
        raise SeedFault(f"{service}: the entry holds no rows of its own and names no seed")
    return seed


Rows = Callable[[str, str, str], "int | None"]


def holds_none(rows: Rows, engine: str, url: str, names: list[str]) -> bool:
    """True when the server holds no rows of any of the tables: a count of 0 and an unreadable count both mean absent."""
    return all(not rows(engine, url, n) for n in names)


def read_back(service: str, rows: Rows, entries: dict[str, dict] | None = None, url: str | None = None) -> list[str]:
    """Count each table the entry's seed fills on the server and compare with the rows derived from the seed; the differences, empty when every count holds."""
    entries = registry.stand_entries() if entries is None else entries
    seed = seed_of(service, entries)
    entry = entries[service]
    engine = entry["subject"]["engine"]
    url = url or registry.url_of(entry)
    problems = []
    for _, (name, want) in sorted(expected_rows(seed["files"], engine).items()):
        got = rows(engine, url, name)
        print(f"{service}: {name} holds {got} rows, the seed writes {want}")
        if got != want:
            problems.append(f"{service}: {name} holds {'no readable count' if got is None else got} rows, the seed writes {want}")
    return problems


Sql = Callable[[str, str, str], Any]


def text_cells(files: list[str], engine: str) -> list[TextCell]:
    """The first non-ASCII text cell each seed file writes and still holds at the end of the seed, in load order."""
    seeded = run_seed(files, engine)
    first: dict[str, TextCell] = {}
    for c in seeded.text_cells():
        first.setdefault(c.file, c)
    return list(first.values())


def cell_verdicts(cells: list[TextCell], out: str) -> list[str]:
    """Each cell whose held bytes the transcript does not show equal to the seed text's: a row not read back, or the hex held against the hex the seed text renders to."""
    from dev.release_oracle.engines import TEXT_MARK

    flat = re.sub(r"\s+", "", out)
    bad = []
    for i, c in enumerate(cells):
        held, seed = ({h.lower() for h in re.findall(rf"{TEXT_MARK}:{i}:{side}:([0-9A-Fa-f]*):END", flat)} for side in ("held", "seed"))
        where = f"{c.table}.{c.column} where {c.key_column} = {c.key_value} ({c.file})"
        if not held or not seed:
            bad.append(f"{where}: the seeded row was not read back")
        elif not held & seed:
            bad.append(f"{where}: held as {', '.join(sorted(held))}, the seed text {c.text!r} is {', '.join(sorted(seed))}")
    return bad


def cell_problems(service: str, engine: str, url: str, files: list[str], sql: Sql) -> list[str]:
    """Read the stored bytes of the seed's non-ASCII text cells from the seed tables through the loader's client and compare them with the seed text; the differences, one problem each."""
    from dev.release_oracle import engines

    cells = text_cells(files, engine)
    statement = engines.stored_text_read(engine, cells) if cells else None
    if statement is None:
        print(f"{service}: {'no SQL text read on ' + engine if cells else 'the seed writes no non-ASCII text cell'}, bytes not read")
        return []
    p = sql(engine, url, statement)
    bad = cell_verdicts(cells, p.out) if p.ok else [f"the read of the seeded text cells was refused: exit {p.returncode}: {(p.stderr or p.stdout or '').strip()[:300]}"]
    print(f"{service}: {len(cells)} seeded text cells read back as bytes{': ' + '; '.join(bad) if bad else ''}")
    return [f"{service}: {b}" for b in bad]


def read_back_seeded(rows: Rows, entries: dict[str, dict] | None = None, running: set[str] | None = None, sql: Sql | None = None) -> tuple[list[str], list[str]]:
    """The one read-back of every seeded entry that runs here: (problems, entries read back); the counts and the stored bytes of the seeded text cells against the seed, a fault being that entry's problem, an entry whose service is not running skipped by name, and a running one whose server holds none of its tables a problem."""
    from dev.release_oracle import engines

    entries = registry.stand_entries() if entries is None else entries
    sql = sql or engines.sql
    problems, held = [], []
    for service in sorted(entries):
        seed = entries[service].get("seed")
        if not isinstance(seed, dict):
            continue
        if running is not None and service not in running:
            print(f"{service}: not running on this stand, skipped")
            continue
        engine, url = entries[service]["subject"]["engine"], registry.url_of(entries[service])
        try:
            names = [n for n, _ in expected_rows(seed["files"], engine).values()]
            if holds_none(rows, engine, url, names):
                problems.append(f"{service}: the server holds none of the seeded tables {', '.join(sorted(names))}")
                continue
            held.append(service)
            problems += read_back(service, rows, entries) + cell_problems(service, engine, url, seed["files"], sql)
        except SeedFault as e:
            print(f"{service}: FAULT: {e}")
            problems.append(f"{service}: {e}")
    return problems, held


Loader = Callable[[str, str, Path], bool]
Script = Callable[[str, str], bool]
INIT, REPLICATION, SETUP_SCRIPT = "init", "replication", "setup_script"


def with_sizes(text: str, path: Path) -> str:
    """The text a loader sends for `path`: a `.js` seed behind the `var RIVET_SEED_SIZES` the operator's overrides spell, any other file as it is."""
    sizes = size_overrides() if path.suffix == ".js" else {}
    return f"var {SIZES_ENV} = {json.dumps(sizes)};\n{text}" if sizes else text


def run_loader(engine: str, url: str, path: Path) -> bool:
    """Load one seed file into the server behind `url` through the engine's own client; a `.js` file after the sizes `RIVET_SEED_SIZES` overrides."""
    from dev.release_oracle import engines

    p = engines.sql(engine, url, with_sizes(path.read_text(encoding="utf-8"), path))
    if not p.ok:
        print(f"{path.name}: refused: exit {p.returncode}: {(p.stderr or p.stdout or '').strip()[:400]}")
    return p.ok


def run_hook(engine: str, url: str, path: Path) -> bool:
    """Run one init file of the entry's first boot in the engine's maintenance database."""
    from dev.release_oracle import engines

    p = engines.in_maintenance_database(engine, url, path.read_text(encoding="utf-8"))
    if p is not None and not p.ok:
        print(f"{path.name}: refused: exit {p.returncode}: {(p.stderr or p.stdout or '').strip()[:400]}")
    return p is None or p.ok


def run_script(script: str, project: str) -> bool:
    """Run the setup script a `loaded_by: setup_script` entry names, from the repo root, against the compose project of the entry."""
    p = subprocess.run([sys.executable, str(ROOT / script)], cwd=ROOT, capture_output=True, text=True, env={**os.environ, "RIVET_AG_PROJECT": project})
    if p.returncode != 0:
        print(f"{script}: refused: exit {p.returncode}: {(p.stderr or p.stdout).strip()[-400:]}")
    return p.returncode == 0


def seeded_here(entries: dict[str, dict], running: set[str] | None) -> list[tuple[str, dict]]:
    """The (service, seed) of each seeded entry that runs here (every one when `running` is None), in service order."""
    return [(s, entries[s]["seed"]) for s in sorted(entries) if isinstance(entries[s].get("seed"), dict) and (running is None or s in running)]


def load_absent(load: Loader, rows: Rows, entries: dict[str, dict] | None = None, running: set[str] | None = None, script: Script | None = None, hook: Loader | None = None) -> tuple[list[str], list[str]]:
    """Each running seeded entry is brought to its seed by the loader its `loaded_by` names: `init` runs the init files its first boot runs besides the seed (when its engine has a maintenance database), then loads the files `files_to_load` picks, in order; `setup_script` runs its script once, when no server the script names holds a table of the seed; `replication` loads nothing, its primary does: (problems, what was loaded)."""
    from dev.release_oracle import engines

    script, hook = script or run_script, hook or run_hook
    entries = registry.stand_entries() if entries is None else entries
    problems, loaded, scripted = [], [], set()
    for service, seed in seeded_here(entries, running):
        engine, url = entries[service]["subject"]["engine"], registry.url_of(entries[service])
        try:
            plan = roles(seed["files"], engine)
        except SeedFault as e:
            print(f"{service}: FAULT: {e}")
            problems.append(f"{service}: {e}")
            continue
        if seed["loaded_by"] == REPLICATION:
            print(f"{service}: loaded through its primary, skipped")
            continue
        if seed["loaded_by"] == SETUP_SCRIPT:
            if seed["script"] not in scripted:
                scripted.add(seed["script"])
                try:
                    run_setup(service, entries, rows, script, problems, loaded)
                except SeedFault as e:
                    print(f"{service}: FAULT: {e}")
                    problems.append(f"{service}: {e}")
            continue
        todo = files_to_load(plan, lambda names, e=engine, u=url: holds_none(rows, e, u, names))
        for file, part in partly_held(plan, engine, lambda n, e=engine, u=url: rows(e, u, n)).items():
            print(f"{service}: {file} partly held: {part}")
            problems.append(part.problem(service, file))
        hooks = registry.init_hooks(service, entries[service]) if todo and engines.maintenance_database(engine) else []
        refused = [h for h in hooks if not hook(engine, url, h)]
        for h in refused:
            print(f"{service}: init file {h.name} REFUSED")
            problems.append(f"{service}: init file {h.relative_to(ROOT)} was refused by the server")
        for file in [] if refused else todo:
            ok = all(load(engine, url, p) for p in seed_paths([file]))
            print(f"{service}: {file} {'loaded' if ok else 'REFUSED'}")
            (loaded if ok else problems).append(f"{service}: {file}" if ok else f"{service}: {file} was refused by the server")
    return problems, loaded


def whole_counts(rows: Rows, entries: dict[str, dict], running: set[str] | None) -> dict[tuple[str, str], int]:
    """(url, table) -> count of every seeded table that already holds exactly the rows its seed writes, read `COUNT_WIDTH` at a time; a short, empty or unreadable table is left out, so it is counted again where it is judged."""
    asked = []
    for service, seed in seeded_here(entries, running):
        engine, url = entries[service]["subject"]["engine"], registry.url_of(entries[service])
        with contextlib.suppress(SeedFault):
            asked += [(engine, url, name, want) for name, want in expected_rows(seed["files"], engine).values()]
    with ThreadPoolExecutor(COUNT_WIDTH) as pool:
        got = list(pool.map(lambda a: rows(*a[:3]), asked))
    return {(url, name): want for (_, url, name, want), n in zip(asked, got) if n == want}


def load_and_grade(load: Loader, rows: Rows, entries: dict[str, dict] | None = None, running: set[str] | None = None, script: Script | None = None, hook: Loader | None = None, sql: Sql | None = None) -> tuple[list[str], list[str]]:
    """`load_absent`, then `read_back_seeded`: (each problem once, what was loaded); a count `whole_counts` read is reused, by the read-back only when nothing was loaded and nothing refused."""
    entries = registry.stand_entries() if entries is None else entries
    whole = whole_counts(rows, entries, running)

    def once(engine: str, url: str, table: str) -> int | None:
        """The count read already when it was the seed's own, else a fresh one."""
        return whole[url, table] if (url, table) in whole else rows(engine, url, table)

    problems, loaded = load_absent(load, once, entries, running, script, hook)
    return list(dict.fromkeys([*problems, *read_back_seeded(rows if loaded or problems else once, entries, running, sql)[0]])), loaded


def run_setup(service: str, entries: dict[str, dict], rows: Rows, script: Script, problems: list[str], loaded: list[str]) -> None:
    """Run the setup script of `service` once when none of the servers the registry says it seeds holds a table of the seed."""
    name = entries[service]["seed"]["script"]
    servers = sorted(s for s, e in entries.items() if isinstance(e.get("seed"), dict) and e["seed"]["loaded_by"] == SETUP_SCRIPT and e["seed"]["script"] == name)
    for s in servers:
        engine, files = entries[s]["subject"]["engine"], entries[s]["seed"]["files"]
        if not holds_none(rows, engine, registry.url_of(entries[s]), [n for n, _ in expected_rows(files, engine).values()]):
            print(f"{service}: {name} not run, {s} already holds the seed")
            return
    ok = script(name, entries[service]["project"])
    print(f"{service}: {name} {'ran' if ok else 'REFUSED'}")
    (loaded if ok else problems).append(f"{service}: {name}" if ok else f"{service}: {name} was refused by the server")


def compose_running(file: str = "docker-compose.yaml", project: str = "rivet") -> set[str]:
    """The services of the compose `project` of `file` that are running now."""
    p = subprocess.run(["docker", "compose", "-p", project, "-f", file, "--profile", "*", "ps", "--services", "--status", "running"], cwd=ROOT, capture_output=True, text=True, check=True)
    return set(p.stdout.split())


CELLS_DIR = ROOT / "dev" / "release_oracle"
SEED_TABLES = "SEED_TABLES"


def required_tables(directory: Path = CELLS_DIR) -> dict[str, tuple[str, ...]]:
    """Cell module -> the tables it requires the seed to hold, read from its module-level `SEED_TABLES` literal."""
    out = {}
    for path in sorted(directory.glob("*.py")):
        for node in ast.parse(path.read_text(encoding="utf-8")).body:
            if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == SEED_TABLES for t in node.targets):
                out[path.stem] = tuple(ast.literal_eval(node.value))
    return out


def requirement_problems(entries: dict[str, dict] | None = None, required: dict[str, tuple[str, ...]] | None = None) -> list[str]:
    """Every table a release-oracle cell requires from the seed is created by the seed files of each primary source the stand loads."""
    entries = registry.stand_entries() if entries is None else entries
    required = required_tables() if required is None else required
    problems = []
    for service, entry in sorted(entries.items()):
        seed = entry.get("seed")
        if not (isinstance(seed, dict) and entry.get("primary_source")):
            continue
        made = {n.split(".")[-1].lower() for n, _ in expected_rows(seed["files"], entry["subject"]["engine"]).values()}
        problems += [f"{service}: the {cell} cell requires the seed's `{t}`, no file of {', '.join(seed['files'])} creates it" for cell, tables in sorted(required.items()) for t in tables if t.lower() not in made]
    return problems


def check(entries: dict[str, dict] | None = None) -> list[str]:
    """Every entry that names seed files: the files exist, the read-back is known and every table's rows derive."""
    entries = registry.stand_entries() if entries is None else entries
    problems = []
    for service, entry in sorted(entries.items()):
        seed = entry.get("seed")
        if not isinstance(seed, dict):
            continue
        if seed.get("read_back") not in READ_BACKS:
            problems.append(f"{service}: read-back {seed.get('read_back')!r} is not one of {READ_BACKS}")
            continue
        try:
            roles(seed["files"], entry["subject"]["engine"])
            got = expected_rows(seed["files"], entry["subject"]["engine"])
            print(f"{service}: {len(got)} tables, {sum(n for _, n in got.values())} rows from {', '.join(seed['files'])}")
        except SeedFault as e:
            problems.append(f"{service}: {e}")
    return problems + requirement_problems(entries)


def loader_exit_grade(returncode: int) -> bool:
    """The grade before H7: a seed is good when its loader exits 0."""
    return returncode == 0


def run_by(entries: dict[str, dict], engine: str) -> dict[str, dict]:
    """The stand entries that run `engine`."""
    return {s: e for s, e in entries.items() if e["subject"]["engine"] == engine}


def _fixture_entries(files: list[str]) -> dict[str, dict]:
    """One stand view entry seeded by `files`, at a URL no client dials."""
    return {"fixture": {"subject": {"engine": "postgres"}, "url": "fixture://db", "host_port": None, "port_env": None, "host_port_var": None, "seed": {"files": files, "read_back": "rows", "loaded_by": INIT, "script": None}}}


def _refuses(text: str, backslash: bool = False) -> bool:
    """Whether the static run of `text` refuses it."""
    try:
        sql_rows(text, "fixture.sql", backslash)
    except SeedFault:
        return True
    return False


def _counts(text: str, backslash: bool = False, engine: str = "postgres") -> dict[str, int]:
    """Table key -> rows of a fixture seed on `engine`."""
    return {k: t.rows for k, t in sql_rows(text, "fixture.sql", backslash, Seeded(default=default_schema(engine))).tables.items()}


def self_test_js() -> None:
    """Grade the mongosh seed derivation: the counts, the overrides, the refusals, and RED/GREEN of a server missing one document."""
    helper = "function fill(n, c, m, b) { var x = db.getCollection(n); x.drop(); x.bulkWrite([]); }\n"

    def counts(text: str) -> dict[str, int]:
        """Collection -> documents of a fixture mongosh seed."""
        return {k: t.rows for k, t in js_rows(text, "fixture.js").tables.items()}

    assert counts(f'var SIZES = {{a: 3, b: 4}};\n{helper}fill("a", SIZES.a, f, 1);\nfill("B", SIZES.b, f, 1);\nfill("c", 7, f, 1); // fill("z", 9, f, 1);\n') == {"a": 3, "b": 4, "c": 7}
    kept = os.environ.pop(SIZES_ENV, None)
    try:
        os.environ[SIZES_ENV] = '{"a": 10, "zz": 5}'
        assert counts(f'var SIZES = {{a: 3, b: 4}};\n{helper}fill("a", SIZES.a, f, 1);\nfill("b", SIZES.b, f, 1);\n') == {"a": 10, "b": 4}, "RED: an operator size override does not reach the count"
        assert with_sizes("x", Path("a.js")).startswith('var RIVET_SEED_SIZES = {"a": 10, "zz": 5};') and with_sizes("x", Path("a.sql")) == "x", "RED: a size override does not reach the text a loader sends"
        for bad in ("[1]", "{bad", '{"a": -1}', '{"a": true}', '{"a": 1.5}'):
            os.environ[SIZES_ENV] = bad
            try:
                size_overrides()
                raise AssertionError(f"a malformed size override passes: {bad}")
            except SeedFault:
                pass
    finally:
        os.environ.pop(SIZES_ENV, None)
        if kept is not None:
            os.environ[SIZES_ENV] = kept
    for refused in (
        f'{helper}fill("a", 1, f, 1);\ndb.users.bulkWrite([{{}}]);',
        f'{helper}fill("a", SIZES.q, f, 1);',
        f'{helper}db.getCollection("a").drop();',
        f'{helper}db.createView("a", "b", []);',
    ):
        try:
            js_rows(refused, "fixture.js")
            raise AssertionError(f"the derivation accepts a mongosh seed it cannot derive: {refused!r}")
        except SeedFault:
            pass
    files = ["seeds/mongo.js", "seeds/wide_rows/mongo.js", "seeds/perf/mongo.js"]
    real = {k: n for k, (_, n) in expected_rows(files, "mongo").items()}
    assert {"users", "orders", "content_items", "events", "wide_rows"} <= set(real) and all(n > 0 for n in real.values()), f"the Mongo seed derives {real}"
    mongo = registry.stand_entries()
    assert mongo["mongo"]["seed"]["files"] == files, f"the mongo entry names {mongo['mongo']['seed']['files']}"
    assert read_back("mongo", lambda e, u, t: real[t.lower()], mongo, "mongodb://fixture") == [], "GREEN: a server holding every seeded document is graded good"
    short = read_back("mongo", lambda e, u, t: real[t.lower()] - (t == "events"), mongo, "mongodb://fixture")
    assert len(short) == 1 and "events" in short[0], f"RED: a server missing one document passes the read-back: {short}"
    loads = {r.file: (r.creates, set(r.fills)) for r in roles(files, "mongo")}
    assert loads["seeds/wide_rows/mongo.js"] == ({"wide_rows"}, {"wide_rows"}) and "users" in loads["seeds/mongo.js"][0], f"the roles of the Mongo seed files are {loads}"


def self_test_fresh() -> None:
    """The derivation follows a seed file that changed and a size override that changed since the last call on the same path."""
    from unittest import mock

    with tempfile.TemporaryDirectory() as tmp:
        seed = Path(tmp) / "a.js"
        text = 'var SIZES = {a: 3};\nfunction fill(n, c, m, b) { db.getCollection(n).bulkWrite([]); }\nfill("a", SIZES.a, f, 1);\n'

        def rows(sizes: str) -> int:
            """The rows the seed fills under this override."""
            with mock.patch.dict(os.environ, {SIZES_ENV: sizes}):
                return expected_rows([str(seed)], "mongo")["a"][1]

        seed.write_text(text, encoding="utf-8")
        assert (rows(""), rows('{"a": 10}')) == (3, 10), "RED: a changed size override reads the counts of the last one"
        seed.write_text(text.replace("a: 3", "a: 4"), encoding="utf-8")
        assert rows("") == 4, "RED: a changed seed file reads the counts of its last content"


def self_test_loaders() -> None:
    """Grade each loader the stand registry names: `loaded_by` decides who loads an entry, a setup script runs once and only when no server it seeds holds the seed, and a server that holds no database yet takes its seed through the init files its first boot runs."""
    from dev.release_oracle import cdc, engines
    from dev.release_oracle.core import Proc

    entries = {s: e for s, e in registry.stand_entries().items() if isinstance(e.get("seed"), dict)}
    assert {e["seed"]["loaded_by"] for e in entries.values()} == {INIT, REPLICATION, SETUP_SCRIPT}, "the stand registry names a loader this self-test does not grade"
    files: dict[str, list[str]] = {}
    scripts: list[tuple[str, str]] = []

    def loader(engine: str, url: str, path: Path) -> bool:
        """A loader that records the file it was given for the url and accepts it."""
        files.setdefault(url, []).append(str(path.relative_to(ROOT)))
        return True

    def accept(engine: str, url: str, path: Path) -> bool:
        """An init hook the server accepts."""
        return True

    def ran(script: str, project: str) -> bool:
        """A setup script that records its run and succeeds."""
        scripts.append((script, project))
        return True

    problems, _ = load_absent(loader, lambda e, u, t: 0, entries, None, ran, accept)
    assert problems == [], f"an empty stand is not loaded: {problems}"
    for service, entry in entries.items():
        seed, url = entry["seed"], registry.url_of(entry)
        if seed["loaded_by"] == INIT:
            assert files.get(url), f"RED: {service} is loaded by init and the loader loaded nothing into it"
        else:
            assert url not in files, f"RED: {service} is loaded by {seed['loaded_by']}, not by the loader, and the loader loaded {files[url]}"
    named = {e["seed"]["script"]: e["project"] for e in entries.values() if e["seed"]["loaded_by"] == SETUP_SCRIPT}
    assert sorted(scripts) == sorted(named.items()), f"RED: the setup scripts that ran {scripts} are not each one the entries name, once, in their project: {named}"
    scripts.clear()
    load_absent(loader, lambda e, u, t: 0, {s: {**e, "project": "probe"} for s, e in entries.items()}, None, ran, accept)
    assert {p for _, p in scripts} == {"probe"}, f"RED: a setup script runs in a compose project other than its entry's: {scripts}"
    pair = {s: e for s, e in entries.items() if e["seed"]["loaded_by"] == SETUP_SCRIPT}
    assert len(pair) > 1, "the setup script graded here seeds a pair of servers"
    for held in sorted(pair):
        scripts.clear()
        load_absent(loader, lambda e, u, t, h=registry.url_of(pair[held]): 1 if u == h else 0, entries, None, ran, accept)
        assert scripts == [], f"RED: a setup script runs while {held}, a server it seeds, holds the seed: {scripts}"
    scripts.clear()
    load_absent(loader, lambda e, u, t: 1, entries, None, ran, accept)
    assert scripts == [], f"a setup script runs while the servers hold the seed: {scripts}"
    refused = load_absent(loader, lambda e, u, t: 0, entries, None, lambda script, project: False, accept)[0]
    assert sum("was refused by the server" in m and ".py" in m for m in refused) == len(named), f"a refused setup script is not a problem: {refused}"

    counted: list[str] = []
    real_sqlcmd, cdc._sqlcmd = cdc._sqlcmd, lambda url, q=None, sql=None: counted.append(q) or Proc(("sqlcmd",), 0, "1", "")
    try:
        for service, entry in sorted(run_by(entries, "mssql").items()):
            counted.clear()
            names = [n for n, _ in expected_rows(entry["seed"]["files"], "mssql").values()]
            for name in names:
                engines.rows("mssql", registry.url_of(entry), name)
            parts = [len(re.search(r"FROM (\S+)", q).group(1).split(".")) for q in counted]
            assert len(parts) == len(names) and max(parts) <= 2, f"RED: the count of a schema-qualified table of {service} is asked as a three-part name: {[q for q in counted if q.count('.') > 1][:2]}"
        cdc._sqlcmd = lambda url, q=None, sql=None: Proc(("sqlcmd",), 1, "", "Login timeout expired")
        said = io.StringIO()
        with contextlib.redirect_stdout(said):
            unread = engines.rows("mssql", "", "ext.heap_no_key")
        assert unread is None and "ext.heap_no_key: count refused: exit 1: Login timeout expired" in said.getvalue(), f"RED: a refused count hides the client's reason: {said.getvalue()!r}"
    finally:
        cdc._sqlcmd = real_sqlcmd
    self_test_hooks(entries)


def self_test_hooks(entries: dict[str, dict]) -> None:
    """Grade the init files: derived from the compose service minus its seed files, run before the seed on a server that holds no database yet, and a refusal of one is the entry's refusal."""
    from urllib.parse import urlsplit

    from dev.release_oracle import engines
    from dev.release_oracle.core import Proc

    inits = {s: e for s, e in entries.items() if e["seed"]["loaded_by"] == INIT and engines.maintenance_database(e["subject"]["engine"])}
    assert inits, "the stand registry holds no entry whose engine has a maintenance database"
    for service, entry in sorted(inits.items()):
        hooks = registry.init_hooks(service, entry)
        assert hooks, f"RED: {service} mounts init files besides its seed and none is derived"
        seeds = {(ROOT / f).resolve() for f in entry["seed"]["files"]}
        assert not {h.resolve() for h in hooks} & seeds, f"RED: a seed file of {service} is run as an init file: {hooks}"
        assert [h.name for h in hooks] == sorted(h.name for h in hooks) and len(hooks) == 1, f"RED: {service} derives init files {hooks}; the entrypoint runs its first file alone in the maintenance database"
    with tempfile.TemporaryDirectory() as tmp:
        for name in ("b.sql", "a.sql", "seed.sql", "other.cnf"):
            (Path(tmp) / name).write_text("SELECT 1;")
        mounts = [f"./{n}:/docker-entrypoint-initdb.d/{i}-{n}" for i, n in enumerate(("b.sql", "a.sql", "seed.sql"))] + ["./other.cnf:/etc/other.cnf"]
        made = {"file": str(Path(tmp) / "compose.yaml"), "seed": {"files": [str(Path(tmp) / "seed.sql")]}}
        (Path(tmp) / "compose.yaml").write_text(json.dumps({"services": {"s": {"volumes": mounts}}}))
        assert [h.name for h in registry.init_hooks("s", made)] == ["b.sql", "a.sql"], f"RED: the init files are the init-hook mounts in mount order, without the seed: {registry.init_hooks('s', made)}"
    ran_on_seeded: list[str] = []
    load_absent(lambda e, u, p: True, lambda e, u, t: 1, inits, None, lambda script, project: True, lambda e, u, p: ran_on_seeded.append(u) or True)
    assert ran_on_seeded == [], f"RED: an init file runs on a server that already holds the seed: {ran_on_seeded}"
    hooked: set[str] = set()
    ran_in: list[str] = []
    MAINTENANCE = engines.maintenance_database("mssql")

    def server(engine: str, url: str, statement: str) -> Proc:
        """A server that holds no database but `master` until an init file has run on it, and refuses a login to any other."""
        where, database = urlsplit(url).netloc, urlsplit(url).path.lstrip("/")
        if database != MAINTENANCE and where not in hooked:
            return Proc(("sqlcmd",), 1, "", f'Cannot open database "{database}" requested by the login. The login failed.')
        if database == MAINTENANCE:
            ran_in.append(statement)
            hooked.add(where)
        return Proc(("sqlcmd",), 0, "", "")

    real_sql, real_hooks = engines.sql, registry.init_hooks
    engines.sql = server
    try:
        problems, loaded = load_absent(run_loader, lambda e, u, t: 0, inits, None, lambda script, project: True, run_hook)
        assert problems == [] and len(loaded) >= len(inits), f"RED: a server that holds no database yet does not take its seed through its init files: {problems}"
        assert len(ran_in) == sum(len(real_hooks(s, e)) for s, e in inits.items()), "RED: each entry's init files run once, in the maintenance database"
        hooked.clear()
        registry.init_hooks = lambda service, entry: []
        problems, _ = load_absent(run_loader, lambda e, u, t: 0, inits, None, lambda script, project: True, run_hook)
        assert problems and all("was refused by the server" in p for p in problems), f"RED: a server with no database takes a seed without its init files: {problems}"
        registry.init_hooks = real_hooks
        hooked.clear()
        seeded_after_refusal: list[str] = []
        problems, loaded = load_absent(lambda e, u, p: seeded_after_refusal.append(u) or True, lambda e, u, t: 0, inits, None, lambda script, project: True, lambda e, u, p: False)
        assert loaded == [] and seeded_after_refusal == [], f"RED: a seed is loaded after its init file was refused: {loaded}"
        assert len(problems) == sum(len(real_hooks(s, e)) for s, e in inits.items()) and all("init file" in p and "was refused by the server" in p for p in problems), f"RED: a refusal of an init file is not reported as the refusal: {problems}"
    finally:
        engines.sql, registry.init_hooks = real_sql, real_hooks


def _text_server(store: Callable[[str], str] = lambda t: t, rows_held: bool = True) -> Sql:
    """A model of a server answering `stored_text_read`: each cell holds `store(seed text)`, rendered in the engine's codec, and no row at all when `rows_held` is false."""
    from dev.release_oracle import engines
    from dev.release_oracle.core import Proc
    from dev.release_oracle.red_axes import SourceEngine

    def answer(engine: str, url: str, statement: str) -> Proc:
        """The transcript of `statement` on the model."""
        codec = engines.TEXT_READS[SourceEngine(engine)].codec
        out = []
        for line in statement.splitlines():
            m = re.search(rf"'({engines.TEXT_MARK}:\d+):seed:'.*?(?:0x|')([0-9a-f]+)\b", line)
            if m and rows_held:
                text = bytes.fromhex(m.group(2)).decode(codec)
                out += [f"{m.group(1)}:held:{store(text).encode(codec).hex().upper()}:END", f"{m.group(1)}:seed:{text.encode(codec).hex()}:END"]
        return Proc(("model",), 0, "\n".join(out), "", gated=False)

    return answer


def _latin1_client(text: str) -> str:
    """The text a server holds after a latin1 client sent the UTF-8 bytes of `text`: each byte read as one character."""
    return text.encode("utf-8").decode("latin-1")


def self_test_once() -> None:
    """A whole table is counted once; a short, empty or unreadable one is judged by a fresh count, and after a load every table is."""
    from dev.release_oracle.red_axes import SourceEngine

    entries = {s: e for s, e in registry.stand_entries().items() if isinstance(e.get("seed"), dict)}
    wants = {(registry.url_of(e), n): w for e in entries.values() for n, w in expected_rows(e["seed"]["files"], e["subject"]["engine"]).values()}
    by_engine = {e["subject"]["engine"]: s for s, e in sorted(entries.items()) if e["seed"]["loaded_by"] == INIT and len(e["seed"]["files"]) > 1}
    counts: list[tuple[str, str]] = []

    def grade(service: str, answer: Callable[[tuple[str, str], int], "int | None"], load: Loader = lambda e, u, p: True) -> tuple[list[str], list[str]]:
        """`load_and_grade` of one entry against a server whose n-th count of a table is `answer(table, n)`."""
        counts.clear()

        def rows(engine: str, url: str, table: str) -> int | None:
            """The planted server's answer to this count."""
            counts.append((url, table))
            return answer((url, table), counts.count((url, table)))

        with contextlib.redirect_stdout(io.StringIO()):
            return load_and_grade(load, rows, {service: entries[service]}, None, None, lambda e, u, p: True, _text_server())

    assert set(by_engine) >= {e.value for e in SourceEngine}, f"an engine has no entry of several seed files to plant in: {sorted(by_engine)}"
    for engine, service in sorted(by_engine.items()):
        mine = sorted(k for k in wants if k[0] == registry.url_of(entries[service]) and wants[k])
        planted = mine[-1]
        assert grade(service, lambda k, n: wants[k]) == ([], []) and max(map(counts.count, counts)) == 1, f"{engine}: a whole table is refused or counted twice"
        for state, held in (("short", wants[planted] - 1), ("empty", 0), ("unreadable", None)):
            problems, _ = grade(service, lambda k, n, held=held: held if k == planted else wants[k])
            assert any(planted[1] in p for p in problems), f"RED: {engine}: a {state} table passes: {problems}"
        problems, _ = grade(service, lambda k, n: wants[k] - 1 if k == planted and n == 1 else wants[k])
        assert problems == [], f"{engine}: a table whose load ended between the counts is refused: {problems}"
        absent = {n for n, _ in expected_rows([entries[service]["seed"]["files"][-1]], engine).values()}
        other = next(k for k in mine if k[1] not in absent)
        sent: list[Path] = []
        problems, loaded = grade(service, lambda k, n: 0 if k[1] in absent and not sent else wants[k] - (k == other and bool(sent)), lambda e, u, p: sent.append(p) or True)
        assert loaded and any(other[1] in p for p in problems), f"RED: {engine}: a load that cost another table a row is graded by the count from before it: {problems}"


def self_test_outside() -> None:
    """Grade `outside_the_seed` on the registry's own entries: a stand that holds the seed and a minted name is clean, and one more object of any kind is named."""
    seeded = {s: e for s, e in registry.stand_entries().items() if e.get("seed")}
    entries = {**{e["subject"]["engine"]: (s, e) for s, e in reversed(seeded.items())}, "again": ("mysql-stmt-80", seeded["mysql-stmt-80"])}
    entries = dict(entries.values())
    mysql = {s: e for s, e in run_by(entries, "mysql").items() if s != "mysql-stmt-80"}

    def spelled(engine: str, key: str) -> str:
        """`key` as the engine's own listing prints it: qualified on an engine that has a default schema or database, in capitals on one that has neither."""
        qualifier = default_schema(engine) or ("rivet" if Engine.of(engine).lists_with_database else "")
        return f"{qualifier}.{key}" if qualifier and "." not in key else key if qualifier else key.upper()

    minted = registry.mint("rivet_probe")

    def held(more: list[tuple[str, str]], less: bool = False) -> Objects:
        """A stand that holds each entry's own seed objects as its engine spells them, a minted table and `more`."""
        files = {registry.url_of(e): e["seed"]["files"] for e in entries.values()}
        return lambda engine, url: [("relation", spelled(engine, k)) for k in ([] if less else [*defined_objects(files[url], engine), minted])] + more

    with contextlib.redirect_stdout(io.StringIO()):
        assert outside_the_seed(held([]), entries) == ([], len(entries)), f"GREEN: a stand that holds its seed is refused: {outside_the_seed(held([]), entries)}"
        for kind, name in (("relation", "left_behind"), ("slot", "bl_pg"), ("publication", "app_pub"), ("account", "rivet_lowpriv"), ("database", "rivet_sqlascii")):
            problems, _ = outside_the_seed(held([(kind, name)]), entries)
            assert len(problems) == len(entries) and all(f"{kind} {name} " in p for p in problems), f"RED: {kind} {name} beside the seed is not named: {problems}"
        auth = {"mongo-auth": registry.stand_entries()["mongo-auth"]}
        own = [("relation", k) for k in defined_objects(auth["mongo-auth"]["seed"]["files"], "mongo")] + [("account", "reader"), ("database", "harmdb"), ("database", "rivet")]
        assert outside_the_seed(lambda e, u: own, auth) == ([], 1), "GREEN: the account and the database an init file makes are refused"
        assert "account rivet" in owned_by_the_stand("mysql-reset", registry.stand_entries()["mysql-reset"]), "GREEN: the account the image makes is refused"
        assert any("seed_k" in p for p in outside_the_seed(held([("relation", "seed_k")]), mysql)[0]), "RED: a helper table the seed drops at its end is read as the seed's own"
        assert len(outside_the_seed(held([], less=True), entries)[0]) == len(entries), "RED: a listing without one seed object passes"
        assert outside_the_seed(lambda e, u: None, entries)[1] == 0, "RED: a refused listing counts as an entry listed"


def self_test_grade() -> None:
    """Grade `--load-absent`'s one read-back on the registry's own entries: the counts and the bytes of every running seeded entry, a fault a line, a partly held file refused with its remedy, and the exit by the grade."""
    import contextlib
    import io

    from dev.release_oracle import engines
    from dev.release_oracle.red_axes import SourceEngine

    entries = registry.stand_entries()
    seeded = {s for s, e in entries.items() if isinstance(e.get("seed"), dict)}
    wants = {(registry.url_of(entries[s]), n): w for s in seeded for n, w in expected_rows(entries[s]["seed"]["files"], entries[s]["subject"]["engine"]).values()}
    services = lambda found: {m.split(":")[0] for m in found}
    postgres = {n: w for n, w in expected_rows(entries["postgres"]["seed"]["files"], "postgres").values()}
    incident = {t: postgres[t] for t in ("array_matrix", "rivet_type_matrix", "wide_rows")}

    def grade(rows, entries_=entries, running_=None, server: Sql | None = None) -> list[str]:
        """The problems of the one read-back over `rows`."""
        return read_back_seeded(rows, entries_, running_, server or _text_server())[0]

    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        assert services(grade(lambda e, u, t: 0)) == seeded, "RED: the grade skips a seeded entry"
        assert grade(lambda e, u, t: wants[(u, t)]) == [], "GREEN: a server holding every count and every byte of every seeded entry is graded good"
        texted = {s for s in seeded if text_cells(entries[s]["seed"]["files"], entries[s]["subject"]["engine"]) and engines.TEXT_READS[SourceEngine(entries[s]["subject"]["engine"])]}
        assert services(grade(lambda e, u, t: wants[(u, t)], server=_text_server(_latin1_client))) == texted, "RED: a seed a latin1 client stored double-encoded, with the right counts, passes the grade"
        rowless = grade(lambda e, u, t: wants[(u, t)], server=_text_server(rows_held=False))
        assert services(rowless) == texted and all("the seeded row was not read back" in m for m in rowless), f"RED: a server that holds no seeded text row passes the byte grade: {rowless}"
        nonascii = {s for s in seeded if [t for p in seed_paths(entries[s]["seed"]["files"]) if p.suffix == ".sql" for t in re.findall(r"'([^']*)'", p.read_text(encoding="utf-8")) if not t.isascii()]}
        assert texted and nonascii <= texted, f"RED: a seeded entry whose SQL seed writes non-ASCII text has no text cell to read back: {sorted(nonascii - texted)}"
        assert all("no readable count" in m for m in read_back("postgres", lambda e, u, t: None, entries)), "RED: an unreadable count is graded as a count"
        short = grade(lambda e, u, t: wants[(u, t)] - 1 if t == "wide_rows" and u == registry.url_of(entries["postgres"]) else wants[(u, t)], running_={"postgres"})
        assert short == [f"postgres: wide_rows holds {postgres['wide_rows'] - 1} rows, the seed writes {postgres['wide_rows']}"], f"RED: a count other than the seed's passes the grade: {short}"
        assert grade(lambda e, u, t: 0, running_=set()) == [], "an entry that is not running is graded"
        only = {name: entries[name] for name in ["postgres"]}
        bad = {**entries["postgres"], "seed": {**entries["postgres"]["seed"], "files": ["seeds/never.sql"]}}
        faults = grade(lambda e, u, t: 0, {"bad": bad, **only})
        assert services(faults) == {"bad", "postgres"} and any("does not exist" in m for m in faults), f"RED: a fault stops the grade of the entries after it: {faults}"
        sent: list[str] = []
        plan = roles(entries["postgres"]["seed"]["files"], "postgres")
        file = next(r.file for r in plan if len([1 for _, w in expected_rows([r.file], "postgres").values() if w]) > 1)
        names = [n for n, w in expected_rows([file], "postgres").values() if w]
        problems, loaded = load_absent(lambda e, u, p: sent.append(label(p)) or True, lambda e, u, t: 1 if t == names[0] else 0, only)
        remedy = [m for m in problems if "partly held" in m and file in m]
        assert remedy and f"--load-absent postgres" in remedy[0] and names[0] in remedy[0] and file not in sent, f"RED: a partly held file is neither reloaded nor refused with its remedy: {problems} {sent}"
        assert partly_held(plan, "postgres", lambda n: 0) == {} and partly_held(plan, "postgres", lambda n: 1) == {}, "GREEN: a file held whole or not at all is not partly held"
        problems, _ = load_absent(lambda e, u, p: True, lambda e, u, t: 1 if t == names[0] else None, only)
        unread = [m for m in problems if file in m]
        assert unread and not [m for m in unread if "drop" in m] and "could not be read" in unread[0], f"RED: an unreadable count is read as a table holding none and gets the drop remedy: {unread}"
    running = {"postgres"}
    patched = {"compose_running": lambda: running - {"ghost"}, "run_loader": lambda e, u, p: True, "run_hook": lambda e, u, p: True}
    saved = {k: globals()[k] for k in patched}
    saved_rows, saved_entries, saved_sql = engines.rows, registry.stand_entries, engines.sql

    def run(rows, only: dict[str, dict] | None = None, store: Callable[[str], str] = lambda t: t) -> tuple[int, list[str]]:
        """`main --load-absent` against a stubbed stand running `running` whose text cells hold `store(seed text)`: (exit status, printed lines)."""
        engines.rows, engines.sql = rows, _text_server(store)
        registry.stand_entries = (lambda: only) if only else saved_entries
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = main(["--load-absent", *sorted(running)])
        return rc, out.getvalue().splitlines()

    globals().update(patched)
    try:
        hooked: list[str] = []
        globals()["run_hook"] = lambda e, u, p: hooked.append(u) or True
        hooked_entries = {s: e for s, e in entries.items() if isinstance(e.get("seed"), dict) and e["seed"]["loaded_by"] == INIT and engines.maintenance_database(e["subject"]["engine"])}
        with contextlib.redirect_stdout(io.StringIO()):
            load_absent(lambda e, u, p: True, lambda e, u, t: 0, hooked_entries)
        assert hooked, "RED: a patch of run_hook does not reach load_absent, which would dial a real server"
        globals().update(patched)
        rc, lines = run(lambda e, u, t: incident.get(t, 0))
        refused = [m for m in lines if m.startswith("SEED NOT LOADED: postgres: users holds 0 rows")]
        assert rc == 1 and refused, f"RED: --load-absent exits {rc} over a server that holds {sorted(incident)} and none of the rest: {lines}"
        rc, lines = run(lambda e, u, t: wants[(u, t)])
        assert rc == 0 and not [m for m in lines if m.startswith("SEED NOT LOADED")], f"GREEN: --load-absent refuses a server holding the seed: {rc} {lines}"
        rc, lines = run(lambda e, u, t: wants[(u, t)], store=_latin1_client)
        assert rc == 1 and any(m.startswith("SEED NOT LOADED: postgres: rivet_type_matrix.") and " held as " in m for m in lines), f"RED: --load-absent exits {rc} over a seed a latin1 client stored double-encoded with the right counts: {lines}"
        running.add("ghost")
        rc, lines = run(lambda e, u, t: wants[(u, t)])
        assert rc == 1 and "SEED NOT LOADED: ghost: not running on this stand, nothing was loaded" in lines, f"RED: --load-absent exits {rc} over a named service that is not running: {lines}"
        running.discard("ghost")
        running.add("bad")
        rc, lines = run(lambda e, u, t: 0, {"bad": bad, **only})
        assert rc == 1 and sum(m.startswith("SEED NOT LOADED: bad: ") for m in lines) == 1 and any(m.startswith("SEED NOT LOADED: postgres: ") for m in lines), f"RED: a fault in one entry is not one line beside the grade of the others: {lines}"
    finally:
        globals().update(saved)
        engines.rows, registry.stand_entries, engines.sql = saved_rows, saved_entries, saved_sql


def self_test() -> None:
    """Grade the derivation on every row source the seeds use, the refusals, and RED/GREEN: a server missing one seeded row passes the loader-exit grade and fails the read-back."""
    assert _counts("INSERT INTO t (a, b) VALUES (1, 'x;y'), (2, 'a''),(b'), (3, NULL);") == {"t": 3}
    assert _counts("INSERT INTO t VALUES (1, 'a\\'),(b');", backslash=True) == {"t": 1}
    assert _counts("INSERT INTO t SELECT i, 'r' || i FROM generate_series(1, 150000) AS i;") == {"t": 150000}
    assert _counts("INSERT INTO t (id) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 200) SELECT i FROM n;") == {"t": 200}
    assert _counts("INSERT INTO t WITH RECURSIVE seq AS (SELECT 0 n UNION ALL SELECT n+1 FROM seq WHERE n < 149999) SELECT n FROM seq;") == {"t": 150000}
    assert _counts("INSERT INTO t WITH RECURSIVE s AS (SELECT 1 n UNION ALL SELECT n+1 FROM s WHERE n <= 9) SELECT n FROM s;") == {"t": 10}
    assert _counts("INSERT INTO `a`.`T` SELECT n FROM (WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 5) SELECT n FROM s) q;") == {"a.t": 5}
    assert _counts("INSERT INTO t (id) SELECT n FROM (SELECT LEVEL n FROM dual CONNECT BY LEVEL <= 300);") == {"t": 300}
    assert _counts("INSERT INTO dbo.t (id) SELECT TOP (500) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects a CROSS JOIN sys.all_objects b;\nGO\n", engine="mssql") == {"t": 500}
    assert table_name("public.t", default_schema("postgres")) == ("t", "t") and table_name("dbo.t", default_schema("postgres"))[0] == "dbo.t", "RED: the default schema is not the engine's own"
    assert _counts("INSERT INTO t VALUES (1);\nDROP TABLE IF EXISTS t;\nCREATE TABLE t (id int);\nINSERT INTO t VALUES (2), (3);") == {"t": 2}
    assert _counts("INSERT INTO t VALUES (1);\nTRUNCATE TABLE t;") == {"t": 0}
    assert _counts("INSERT INTO s.t VALUES (1);\nDROP DATABASE IF EXISTS `s`;\nINSERT INTO u VALUES (1);") == {"u": 1}
    assert _counts("CREATE TABLE m (db VARCHAR(9), tbl VARCHAR(9), PRIMARY KEY (db, tbl));\nINSERT INTO m VALUES ('a', 'x'), ('b', 'y');\nDELETE FROM m WHERE db = 'b';\nINSERT INTO m VALUES ('b', 'z');") == {"m": 2}
    assert _counts("-- INSERT INTO c VALUES (1);\n/* INSERT INTO d VALUES (1); */\nINSERT INTO e VALUES ($$x;y$$);") == {"e": 1}
    assert _counts("BEGIN\n  FOR t IN (SELECT 1 FROM dual) LOOP\n    EXECUTE IMMEDIATE 'INSERT INTO z VALUES (1)';\n  END LOOP;\nEND;\n/\nINSERT INTO y VALUES (1);") == {"y": 1}
    cross = json.loads((ROOT / "tests/fixtures/stand_seed_cross_join.json").read_text())
    for case in cross["counts"]:
        assert _counts(case["sql"]) == case["rows"]
    for refused in (
        *cross["refused"],
        "INSERT INTO t SELECT * FROM other;",
        "INSERT INTO t SELECT i FROM generate_series(1, 10) AS i WHERE i % 2 = 0;",
        "INSERT INTO t SELECT a.i FROM generate_series(1, 3) a JOIN generate_series(1, 3) b ON true;",
        "INSERT INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+2 FROM n WHERE i < 9) SELECT i FROM n;",
        "INSERT INTO t VALUES (1);\nDELETE FROM t WHERE id > 0;",
        "INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE id = 1;",
        "BEGIN\n  INSERT INTO t VALUES (1);\nEND;",
        "DECLARE @i INT = 0;\nWHILE @i < 9 BEGIN INSERT INTO t VALUES (@i); SET @i += 1; END",
    ):
        assert _refuses(refused), f"the derivation accepts a seed it cannot derive: {refused!r}"
    from dev.release_oracle import typed_seed

    for engine in typed_seed.ENGINES:
        got = {k: n for k, (_, n) in expected_rows([str(typed_seed.out_path(engine).relative_to(ROOT))], engine).items()}
        assert got == typed_seed.tables(engine), f"{engine}: the derivation of the generated seed {got} differs from the generator's {typed_seed.tables(engine)}"
    files = ["seeds/generated/postgres.sql"]
    want = typed_seed.tables("postgres")["rivet_type_matrix"]
    entries = _fixture_entries(files)

    def full(engine: str, url: str, table: str) -> int:
        """A server that holds every row the seed writes."""
        return want

    def dropped(engine: str, url: str, table: str) -> int:
        """A server whose loader dropped one seeded row and still exited 0."""
        return want - 1

    assert loader_exit_grade(0), "RED fixture: the loader-exit grade passes a load whose loader exited 0"
    assert read_back("fixture", full, entries) == [], "GREEN: a server holding every seeded row is graded good"
    missing = read_back("fixture", dropped, entries)
    assert missing and "rivet_type_matrix" in missing[0] and str(want) in missing[0], f"a server missing one seeded row passes the read-back: {missing}"
    assert read_back("fixture", lambda e, u, t: None, entries), "a count the client could not read passes the read-back"
    try:
        seed_of("absent", entries)
        raise AssertionError("an unknown service passes")
    except SeedFault:
        pass
    try:
        seed_of("fixture", {"fixture": {**entries["fixture"], "seed": None}})
        raise AssertionError("an entry that names no seed passes")
    except SeedFault:
        pass
    assert any("does not exist" in p for p in check(_fixture_entries(["seeds/never.sql"]))), "a seed file that does not exist passes the check"
    assert any("read-back" in p for p in check({"fixture": {**entries["fixture"], "seed": {"files": files, "read_back": "hash"}}})), "an unknown read-back passes the check"
    two = {"a": entries["fixture"], "b": {**entries["fixture"], "url": "fixture://b"}, "c": {**entries["fixture"], "seed": None}}
    calls = []

    def seen(engine: str, url: str, table: str) -> int:
        """A server holding every row, recording which urls were read."""
        calls.append(url)
        return want

    assert read_back_seeded(seen, two, None, _text_server()) == ([], ["a", "b"]) and "fixture://b" in calls, "an entry added with a seed is not read back"
    short = lambda e, u, t: want - 1 if u == "fixture://b" else want
    assert read_back_seeded(short, two, None, _text_server())[0], "a seeded entry missing one row passes read_back_seeded"
    none_held, none_read = read_back_seeded(lambda e, u, t: 0, two, {"a", "b"}, _text_server())
    assert none_read == [] and len(none_held) == 2 and all("holds none of the seeded tables" in m for m in none_held), f"RED: a running entry whose server holds none of its tables passes the read-back: {none_held}"
    assert read_back_seeded(lambda e, u, t: 0, two, set(), _text_server()) == ([], []), "an entry whose service is not running is graded"
    wide = "seeds/wide_rows/postgres.sql"
    both = _fixture_entries(["seeds/generated/postgres.sql", wide])
    gone = lambda e, u, t: 0 if t == "wide_rows" else want
    sent: list[str] = []

    def record(engine: str, url: str, path: Path) -> bool:
        """A loader that records the file it was given and accepts it."""
        sent.append(str(path.relative_to(ROOT)))
        return True

    assert load_absent(record, gone, both) == ([], [f"fixture: {wide}"]) and sent == [wide], f"a file whose tables the server holds is reloaded, or the absent one is not: {sent}"
    sent.clear()
    assert load_absent(record, lambda e, u, t: 0, both)[1] == [f"fixture: {f}" for f in both["fixture"]["seed"]["files"]], f"a table the server counts as 0 rows is not loaded: {sent}"
    sent.clear()
    assert len(load_absent(record, lambda e, u, t: None, both)[1]) == 2, "a table with no readable count is not loaded"
    with tempfile.TemporaryDirectory() as tmp:
        schema, fill, empty = (Path(tmp) / n for n in ("schema.sql", "fill.sql", "empty.sql"))
        schema.write_text("CREATE TABLE t (id int);\nCREATE TABLE u (id int);\n", encoding="utf-8")
        fill.write_text("INSERT INTO t VALUES (1), (2);\n", encoding="utf-8")
        empty.write_text("-- no statement\nSELECT 1;\n", encoding="utf-8")
        order: list[str] = []
        split = _fixture_entries([str(schema), str(fill)])
        assert load_absent(lambda e, u, p: order.append(p.name) or True, lambda e, u, t: 0, split) == ([], [f"fixture: {schema}", f"fixture: {fill}"]) and order == ["schema.sql", "fill.sql"], f"RED: a schema file is not loaded before the fill file whose absent table it creates: {order}"
        order.clear()
        assert load_absent(lambda e, u, p: order.append(p.name) or True, lambda e, u, t: 2, split) == ([], []) and order == [], f"a schema file is loaded while its tables are held: {order}"
        order.clear()
        apart = _fixture_entries([str(schema), str(wide)])
        assert load_absent(lambda e, u, p: order.append(p.name) or True, lambda e, u, t: 0, apart)[0] == [] and order == ["schema.sql", "postgres.sql"], f"a schema-only file is not loaded when the server holds none of the entry's tables: {order}"
        order.clear()
        assert load_absent(lambda e, u, p: order.append(p.name) or True, lambda e, u, t: 0 if t == "wide_rows" else 2, _fixture_entries([str(schema), *both["fixture"]["seed"]["files"]]))[0] == [] and order == ["postgres.sql"], f"a schema file is reloaded while the entry holds other tables: {order}"
        assert read_back("fixture", lambda e, u, t: 2, split) == [], "GREEN: a schema file plus its fill file reads back the filled table"
        split_db = {"fixture": {**split["fixture"], "url": "fixture://db:1/Db"}}
        assert seed_tables(split_db) == {"files": sorted([str(schema), str(fill)]), "tables": ["t", "u"], "qualifiers": ["db", "public"]}, f"the seed tables are not the tables the seed files create and the schemas they load into: {seed_tables(split_db)}"
        assert qualifiers(["seeds/mssql.sql"], "mssql", "fixture://h") == {"rivet", "dbo", "ext"}, "RED: the database a seed file USEs or a qualifier of a table it creates is not a qualifier"
        assert qualifiers([str(wide)], "postgres", "fixture://h:1/Db") == {"db", "public"}, "RED: the database of the entry's URL or the engine's default schema is not a qualifier"
        assert "dbo" in qualifiers(["seeds/generated/mssql.sql"], "mssql", "fixture://h") and "rivet" in qualifiers(["seeds/oracle.sql"], "oracle", registry.stand_entries()["oracle"]["url"]), "RED: the engine's default schema is not a qualifier where no seed file spells it"
        assert {"st_ascii.audit_log", "audit_log"} <= set(seed_tables({"st": {"subject": {"engine": "mysql"}, "url": "fixture://h", "seed": {"files": ["dev/stmt_truth/mysql/seed/"]}}})["tables"]), "RED: a qualified seed table is not also a seed table by its bare name"
        assert {"st_probe", "st_ascii"} <= qualifiers(["dev/stmt_truth/mysql/seed/"], "mysql", "fixture://h"), "RED: the database of a quoted qualified seed table is not a qualifier"
        noop = _fixture_entries([str(empty), str(fill)])
        assert any("creates and fills no table" in m for m in load_absent(record, gone, noop)[0]), "a seed file that creates and fills no table is not a SeedFault"
        assert any("creates and fills no table" in m for m in check(noop)), "the check passes a seed file that creates and fills no table"
    assert load_absent(lambda e, u, p: False, gone, both)[0], "a refused load is not a problem"
    assert load_absent(record, gone, both, set()) == ([], []), "a service that is not running is loaded"
    required = {"cell": ("wide_rows",)}
    primary = {"fixture": {**both["fixture"], "primary_source": True}}
    assert requirement_problems(primary, required) == [], "GREEN: the files create the table the cell requires"
    short = {"fixture": {**primary["fixture"], "seed": {"files": ["seeds/generated/postgres.sql"], "read_back": "rows"}}}
    assert any("wide_rows" in m and "cell" in m for m in requirement_problems(short, required)), "RED: a required table no seed file creates passes"
    assert requirement_problems(registry.stand_entries()) == [], f"a stand entry's files miss a table a cell requires: {requirement_problems(registry.stand_entries())}"
    assert required_tables().get("memory_within_budget") == ("wide_rows",), "the memory cell's requirement is not read"
    self_test_loaders()
    self_test_grade()
    self_test_outside()
    self_test_once()
    self_test_js()
    self_test_fresh()
    print("stand_seed self-test ok")


def main(argv: list[str]) -> int:
    """`--read-back SERVICE...`, `--read-back-seeded`, `--outside-the-seed`, `--load-absent [SERVICE...]`, `--expect SERVICE`, `--url SERVICE`, `--tables`, `--check` or `--self-test`; the exit status is 1 when a check or a read-back finds a problem."""
    if "--self-test" in argv:
        self_test()
        return 0
    if "--tables" in argv:
        print(json.dumps(seed_tables(), ensure_ascii=False))
        return 0
    if "--url" in argv:
        print(registry.url_of(registry.stand_entries()[argv[argv.index("--url") + 1]]))
        return 0
    if "--expect" in argv:
        service = argv[argv.index("--expect") + 1]
        seed = seed_of(service)
        for _, (name, n) in sorted(expected_rows(seed["files"], registry.engine_of(service)).items()):
            print(f"{service}: {name} {n}")
        return 0
    if "--load-absent" in argv:
        from dev.release_oracle import engines

        only = {a for a in argv[argv.index("--load-absent") + 1 :] if not a.startswith("--")}
        running = compose_running()
        problems, _ = load_and_grade(run_loader, engines.rows, running=running & only if only else running)
        problems += [f"{name}: not running on this stand, nothing was loaded" for name in sorted(only - running)]
        for p in problems:
            print(f"SEED NOT LOADED: {p}")
        return 1 if problems else 0
    if "--read-back-seeded" in argv:
        from dev.release_oracle import engines

        problems, held = read_back_seeded(engines.rows, running=compose_running())
        if not held:
            problems.append("no seeded entry is loaded on this stand")
        for p in problems:
            print(f"SEED NOT HELD: {p}")
        return 1 if problems else 0
    if "--outside-the-seed" in argv:
        from dev.release_oracle import engines

        stands = {(entry["file"], entry["project"]) for entry in registry.stand_entries().values()}
        problems, listed = outside_the_seed(engines.objects, running=set().union(*(compose_running(*stand) for stand in stands)))
        if not listed:
            problems.append("no seeded entry runs on this stand")
        for p in problems:
            print(f"OUTSIDE THE SEED: {p}")
        print(f"{listed} seeded entries listed")
        return 1 if problems else 0
    if "--read-back" in argv:
        from dev.release_oracle import engines

        services = argv[argv.index("--read-back") + 1 :]
        if not services:
            raise SystemExit("--read-back takes one or more stand services")
        problems = [p for s in services for p in read_back(s, engines.rows)]
        for p in problems:
            print(f"SEED NOT HELD: {p}")
        return 1 if problems else 0
    problems = check()
    for p in problems:
        print(p)
    if not problems:
        print("stand_seed check ok: every seeded entry's tables derive from its seed files")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
