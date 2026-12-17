"""The seed of each stand entry graded by the bytes the server holds: the rows each table must hold, derived from the seed files, read back from the server (ADR-0043 H7)."""

from __future__ import annotations

import ast
import dataclasses
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlsplit

from dev.pytools import registry

ROOT = registry.ROOT
CELLS = "cells"
READ_BACKS = ("rows",)
_IDENT = r"(?:`[^`]+`|\"[^\"]+\"|\[[^\]]+\]|[\w$#]+)"
_LIT = r"'(?:[^']|'')*'"
_NAME = re.compile(rf"\s*({_IDENT}(?:\s*\.\s*{_IDENT})*)")
_INSERT = re.compile(r"\binsert\s+(?:into\s+)?", re.I)
_DROP_TABLE = re.compile(r"\bdrop\s+table\s+(?:if\s+exists\s+)?", re.I)
_DROP_SCHEMA = re.compile(r"\bdrop\s+(?:database|schema)\s+(?:if\s+exists\s+)?", re.I)
_TRUNCATE = re.compile(r"\btruncate\s+(?:table\s+)?", re.I)
_DELETE = re.compile(r"\bdelete\s+(?:from\s+)?", re.I)
_CREATE_TABLE = re.compile(r"\bcreate\s+(?:or\s+replace\s+)?(?:unlogged\s+)?table\s+(?:if\s+not\s+exists\s+)?", re.I)
_USE = re.compile(r"use\s+", re.I)
_BLOCK_OPEN = re.compile(r"\b(?:begin|declare)\b", re.I)
_BLOCK_CLOSE = re.compile(r"^\s*end\s*(?:\w+)?\s*$", re.I)
_LOOP = re.compile(r"(?<!end )\bloop\b", re.I)
_END_LOOP = re.compile(r"^\s*end\s+loop\s*$", re.I)
_FOR_LOOP = re.compile(r"\s*(?:begin\s+)?for\s+\w+\s+in\s+(\d+)\s*\.\.\s*(\d+)\s+loop\s+", re.I)
_TRANSACTION = re.compile(r"^\s*(?:begin|start|commit|rollback)(?:\s+(?:work|transaction))?\s*$", re.I)
_SEPARATOR = re.compile(r"^[ \t]*(?:go|/)[ \t]*$", re.I | re.M)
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
    return {"postgres": "public", "mssql": "dbo", "oracle": (urlsplit(url).username or "").lower(), "mysql": "", "mongo": ""}[engine]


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


@dataclasses.dataclass
class Seeded:
    """The state a run of the seed files leaves, table by table."""

    tables: dict[str, Table] = dataclasses.field(default_factory=dict)
    columns: dict[str, list[str]] = dataclasses.field(default_factory=dict)
    created: set[str] = dataclasses.field(default_factory=set)
    default: str = ""

    def insert(self, masked: str, original: str, file: str, times: int = 1) -> None:
        """One INSERT run `times` times: a VALUES list adds its tuples, a SELECT the rows its source derives; a trailing `RETURNING ... INTO` is read past."""
        key, query, at = name_at(masked, original, _INSERT.match(masked).end(), self.default)
        rest_m, rest_o = masked[at:], original[at:]
        lead = len(rest_m) - len(rest_m.lstrip())
        rest_m, rest_o = rest_m[lead:], rest_o[lead:]
        if rest_m.startswith("(") and not re.match(r"\(\s*(?:select|with)\b", rest_m, re.I):
            j = close_of(rest_m, 0)
            rest_m, rest_o = rest_m[j + 1 :].lstrip(), rest_o[j + 1 :].lstrip()
        if ret := re.search(r"\breturning\b", top_level(rest_m), re.I):
            rest_m, rest_o = rest_m[: ret.start()], rest_o[: ret.start()]
        table = self.tables.setdefault(key, Table(query))
        try:
            if re.match(r"values\b", rest_m, re.I):
                rows = values_rows(rest_m[6:], rest_o[6:])
                table.rows += len(rows) * times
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
        if re.search(r"\bif\s+not\s+exists\s*$", found.group(0), re.I) and key in self.tables:
            return
        self.tables.pop(key, None)
        rest = masked[at:].lstrip()
        if not rest.startswith("("):
            return
        start = masked.index("(", at)
        end = close_of(masked, start)
        names = [o.split()[0] for _, o in split_top(masked[start + 1 : end], original[start + 1 : end]) if o.split()]
        self.columns[key] = [unquote(n).lower() for n in names if n.lower() not in ("primary", "key", "unique", "constraint", "index", "check", "foreign")]

    def drop(self, masked: str, original: str) -> None:
        """A DROP TABLE of one or more tables, or a DROP DATABASE of every table in it."""
        if m := _DROP_SCHEMA.search(masked):
            key, _, _ = name_at(masked, original, m.end(), self.default)
            for t in [t for t in self.tables if t.startswith(key + ".")]:
                del self.tables[t]
            return
        at = _DROP_TABLE.search(masked).end()
        for part_m, part_o in split_top(masked[at:], original[at:]):
            key, _, _ = name_at(part_m, part_o, 0, self.default)
            self.tables.pop(key, None)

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


def seed_module(path: Path):
    """A Python seed loaded by path; it names its tables and counts in `plan()`."""
    spec = importlib.util.spec_from_file_location(f"seed_{path.stem}", path)
    if spec is None or spec.loader is None:
        raise SeedFault(f"{path}: not a Python seed")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if not callable(getattr(module, "plan", None)):
        raise SeedFault(f"{path}: a Python seed names its tables and counts in `plan()`")
    return module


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


def expected_rows(files: list[str], engine: str) -> dict[str, tuple[str, int]]:
    """Table key -> (query name, rows) every table the seed files insert into must hold, derived from the files alone."""
    seeded, plans = Seeded(default=default_schema(engine)), {}
    for path in seed_paths(files):
        if path.suffix == ".py":
            plans.update({k: (k, int(v)) for k, v in seed_module(path).plan().items()})
        else:
            sql_rows(path.read_text(encoding="utf-8"), label(path), engine == "mysql", seeded)
    out = {k: (t.name, t.rows) for k, t in seeded.tables.items()}
    out.update(plans)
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
        seeded, fills = Seeded(default=default_schema(engine)), {}
        for path in seed_paths([f]):
            if path.suffix == ".py":
                fills.update({k: k for k in seed_module(path).plan()})
            else:
                sql_rows(path.read_text(encoding="utf-8"), label(path), engine == "mysql", seeded)
        fills.update({k: t.name for k, t in seeded.tables.items()})
        if not seeded.created and not fills:
            raise SeedFault(f"{f}: the seed file creates and fills no table")
        out.append(Role(f, seeded.created, fills))
    return out


def qualifiers(files: list[str], engine: str, url: str) -> set[str]:
    """The databases and schemas one entry's seed loads into: its URL's database, its engine's default schema, each one a SQL seed file `USE`s, and each qualifier of a table it creates."""
    out = {urlsplit(url).path.strip("/").lower(), default_schema(engine, url)} - {""}
    for path in seed_paths(files):
        if path.suffix != ".sql":
            continue
        for masked, original in statements(path.read_text(encoding="utf-8"), engine == "mysql"):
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


def seed_of(service: str, entries: dict[str, dict] | None = None) -> dict | None:
    """The `seed` of a stand entry when it names files and a read-back; None when its cells seed their own objects."""
    entries = registry.stand_entries() if entries is None else entries
    if service not in entries:
        raise SeedFault(f"`{service}` is not a stand entry")
    seed = entries[service].get("seed")
    if seed is None:
        raise SeedFault(f"{service}: the entry holds no rows of its own and names no seed")
    return None if seed == CELLS else seed


Rows = Callable[[str, str, str], "int | None"]


def holds_none(rows: Rows, engine: str, url: str, names: list[str]) -> bool:
    """True when the server holds no rows of any of the tables: a count of 0 and an unreadable count both mean absent."""
    return all(not rows(engine, url, n) for n in names)


def read_back(service: str, rows: Rows, entries: dict[str, dict] | None = None, url: str | None = None) -> list[str]:
    """Count each table the entry's seed fills on the server and compare with the rows derived from the seed; the differences, empty when every count holds."""
    entries = registry.stand_entries() if entries is None else entries
    seed = seed_of(service, entries)
    if seed is None:
        return []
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


def read_back_seeded(rows: Rows, entries: dict[str, dict] | None = None, running: set[str] | None = None) -> tuple[list[str], list[str]]:
    """The read-back of every seeded entry that runs here: (problems, entries read back); an entry whose service is not running is skipped by name, and a running one whose server holds none of its tables is a problem."""
    entries = registry.stand_entries() if entries is None else entries
    problems, held = [], []
    for service in sorted(entries):
        seed = entries[service].get("seed")
        if not isinstance(seed, dict):
            continue
        if running is not None and service not in running:
            print(f"{service}: not running on this stand, skipped")
            continue
        engine, url = entries[service]["subject"]["engine"], registry.url_of(entries[service])
        names = [n for n, _ in expected_rows(seed["files"], engine).values()]
        if holds_none(rows, engine, url, names):
            problems.append(f"{service}: the server holds none of the seeded tables {', '.join(sorted(names))}")
            continue
        held.append(service)
        problems += read_back(service, rows, entries)
    return problems, held


Loader = Callable[[str, str, Path], bool]


def run_loader(engine: str, url: str, path: Path) -> bool:
    """Load one seed file into the server behind `url`: SQL through the engine's own client, a Python seed with its URI in the environment."""
    if path.suffix == ".py":
        return subprocess.run([sys.executable, str(path)], env={**os.environ, "RIVET_MONGO_URI": url}, cwd=ROOT, check=False).returncode == 0
    from dev.release_oracle import engines

    p = engines.sql(engine, url, path.read_text(encoding="utf-8"))
    if not p.ok:
        print(f"{path.name}: refused: exit {p.returncode}: {(p.stderr or p.stdout or '').strip()[:400]}")
    return p.ok


def load_absent(load: Loader, rows: Rows, entries: dict[str, dict] | None = None, running: set[str] | None = None) -> tuple[list[str], list[str]]:
    """The files `files_to_load` picks for each running seeded entry are loaded in order: (problems, files loaded)."""
    entries = registry.stand_entries() if entries is None else entries
    problems, loaded = [], []
    for service in sorted(entries):
        seed = entries[service].get("seed")
        if not isinstance(seed, dict) or (running is not None and service not in running):
            continue
        engine, url = entries[service]["subject"]["engine"], registry.url_of(entries[service])
        try:
            plan = roles(seed["files"], engine)
            expected_rows(seed["files"], engine)
        except SeedFault as e:
            print(f"{service}: FAULT: {e}")
            problems.append(f"{service}: {e}")
            continue
        for file in files_to_load(plan, lambda names, e=engine, u=url: holds_none(rows, e, u, names)):
            ok = all(load(engine, url, p) for p in seed_paths([file]))
            print(f"{service}: {file} {'loaded' if ok else 'REFUSED'}")
            (loaded if ok else problems).append(f"{service}: {file}" if ok else f"{service}: {file} was refused by the server")
    return problems, loaded


def compose_running() -> set[str]:
    """The services of the root compose project that are running now."""
    p = subprocess.run(["docker", "compose", "--profile", "*", "ps", "--services", "--status", "running"], cwd=ROOT, capture_output=True, text=True, check=True)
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


def _fixture_entries(files: list[str]) -> dict[str, dict]:
    """One stand view entry seeded by `files`, at a URL no client dials."""
    return {"pg": {"subject": {"engine": "postgres"}, "url": "fixture://pg", "host_port": None, "port_env": None, "host_port_var": None, "seed": {"files": files, "read_back": "rows"}}}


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
    assert read_back("pg", full, entries) == [], "GREEN: a server holding every seeded row is graded good"
    missing = read_back("pg", dropped, entries)
    assert missing and "rivet_type_matrix" in missing[0] and str(want) in missing[0], f"a server missing one seeded row passes the read-back: {missing}"
    assert read_back("pg", lambda e, u, t: None, entries), "a count the client could not read passes the read-back"
    try:
        seed_of("absent", entries)
        raise AssertionError("an unknown service passes")
    except SeedFault:
        pass
    assert seed_of("pg", {"pg": {**entries["pg"], "seed": CELLS}}) is None
    assert any("does not exist" in p for p in check(_fixture_entries(["seeds/never.sql"]))), "a seed file that does not exist passes the check"
    assert any("read-back" in p for p in check({"pg": {**entries["pg"], "seed": {"files": files, "read_back": "hash"}}})), "an unknown read-back passes the check"
    two = {"a": entries["pg"], "b": {**entries["pg"], "url": "fixture://b"}, "c": {**entries["pg"], "seed": CELLS}}
    calls = []

    def seen(engine: str, url: str, table: str) -> int:
        """A server holding every row, recording which urls were read."""
        calls.append(url)
        return want

    assert read_back_seeded(seen, two) == ([], ["a", "b"]) and "fixture://b" in calls, "an entry added with a seed is not read back"
    short = lambda e, u, t: want - 1 if u == "fixture://b" else want
    assert read_back_seeded(short, two)[0], "a seeded entry missing one row passes read_back_seeded"
    none_held, none_read = read_back_seeded(lambda e, u, t: 0, two, {"a", "b"})
    assert none_read == [] and len(none_held) == 2 and all("holds none of the seeded tables" in m for m in none_held), f"RED: a running entry whose server holds none of its tables passes the read-back: {none_held}"
    assert read_back_seeded(lambda e, u, t: 0, two, set()) == ([], []), "an entry whose service is not running is graded"
    wide = "seeds/wide_rows/postgres.sql"
    both = _fixture_entries(["seeds/generated/postgres.sql", wide])
    gone = lambda e, u, t: 0 if t == "wide_rows" else want
    sent: list[str] = []

    def record(engine: str, url: str, path: Path) -> bool:
        """A loader that records the file it was given and accepts it."""
        sent.append(str(path.relative_to(ROOT)))
        return True

    assert load_absent(record, gone, both) == ([], [f"pg: {wide}"]) and sent == [wide], f"a file whose tables the server holds is reloaded, or the absent one is not: {sent}"
    sent.clear()
    assert load_absent(record, lambda e, u, t: 0, both)[1] == [f"pg: {f}" for f in both["pg"]["seed"]["files"]], f"a table the server counts as 0 rows is not loaded: {sent}"
    sent.clear()
    assert len(load_absent(record, lambda e, u, t: None, both)[1]) == 2, "a table with no readable count is not loaded"
    with tempfile.TemporaryDirectory() as tmp:
        schema, fill, empty = (Path(tmp) / n for n in ("schema.sql", "fill.sql", "empty.sql"))
        schema.write_text("CREATE TABLE t (id int);\nCREATE TABLE u (id int);\n", encoding="utf-8")
        fill.write_text("INSERT INTO t VALUES (1), (2);\n", encoding="utf-8")
        empty.write_text("-- no statement\nSELECT 1;\n", encoding="utf-8")
        order: list[str] = []
        split = _fixture_entries([str(schema), str(fill)])
        assert load_absent(lambda e, u, p: order.append(p.name) or True, lambda e, u, t: 0, split) == ([], [f"pg: {schema}", f"pg: {fill}"]) and order == ["schema.sql", "fill.sql"], f"RED: a schema file is not loaded before the fill file whose absent table it creates: {order}"
        order.clear()
        assert load_absent(lambda e, u, p: order.append(p.name) or True, lambda e, u, t: 2, split) == ([], []) and order == [], f"a schema file is loaded while its tables are held: {order}"
        order.clear()
        apart = _fixture_entries([str(schema), str(wide)])
        assert load_absent(lambda e, u, p: order.append(p.name) or True, lambda e, u, t: 0, apart)[0] == [] and order == ["schema.sql", "postgres.sql"], f"a schema-only file is not loaded when the server holds none of the entry's tables: {order}"
        order.clear()
        assert load_absent(lambda e, u, p: order.append(p.name) or True, lambda e, u, t: 0 if t == "wide_rows" else 2, _fixture_entries([str(schema), *both["pg"]["seed"]["files"]]))[0] == [] and order == ["postgres.sql"], f"a schema file is reloaded while the entry holds other tables: {order}"
        assert read_back("pg", lambda e, u, t: 2, split) == [], "GREEN: a schema file plus its fill file reads back the filled table"
        split_db = {"pg": {**split["pg"], "url": "fixture://pg:1/Db"}}
        assert seed_tables(split_db) == {"files": sorted([str(schema), str(fill)]), "tables": ["t", "u"], "qualifiers": ["db", "public"]}, f"the seed tables are not the tables the seed files create and the schemas they load into: {seed_tables(split_db)}"
        assert qualifiers(["dev/mssql/init.sql"], "mssql", "fixture://h") == {"rivet", "dbo"}, "RED: the database a seed file USEs or a qualifier of a table it creates is not a qualifier"
        assert qualifiers([str(wide)], "postgres", "fixture://h:1/Db") == {"db", "public"}, "RED: the database of the entry's URL or the engine's default schema is not a qualifier"
        assert "dbo" in qualifiers(["seeds/generated/mssql.sql"], "mssql", "fixture://h") and "rivet" in qualifiers(["seeds/common/oracle.sql"], "oracle", registry.stand_entries()["oracle"]["url"]), "RED: the engine's default schema is not a qualifier where no seed file spells it"
        assert {"st_ascii.audit_log", "audit_log"} <= set(seed_tables({"st": {"subject": {"engine": "mysql"}, "url": "fixture://h", "seed": {"files": ["dev/stmt_truth/mysql/seed/"]}}})["tables"]), "RED: a qualified seed table is not also a seed table by its bare name"
        assert {"st_probe", "st_ascii"} <= qualifiers(["dev/stmt_truth/mysql/seed/"], "mysql", "fixture://h"), "RED: the database of a quoted qualified seed table is not a qualifier"
        noop = _fixture_entries([str(empty), str(fill)])
        assert any("creates and fills no table" in m for m in load_absent(record, gone, noop)[0]), "a seed file that creates and fills no table is not a SeedFault"
        assert any("creates and fills no table" in m for m in check(noop)), "the check passes a seed file that creates and fills no table"
    assert load_absent(lambda e, u, p: False, gone, both)[0], "a refused load is not a problem"
    assert load_absent(record, gone, both, set()) == ([], []), "a service that is not running is loaded"
    required = {"cell": ("wide_rows",)}
    primary = {"pg": {**both["pg"], "primary_source": True}}
    assert requirement_problems(primary, required) == [], "GREEN: the files create the table the cell requires"
    short = {"pg": {**primary["pg"], "seed": {"files": ["seeds/generated/postgres.sql"], "read_back": "rows"}}}
    assert any("wide_rows" in m and "cell" in m for m in requirement_problems(short, required)), "RED: a required table no seed file creates passes"
    assert requirement_problems(registry.stand_entries()) == [], f"a stand entry's files miss a table a cell requires: {requirement_problems(registry.stand_entries())}"
    assert required_tables().get("memory_within_budget") == ("wide_rows",), "the memory cell's requirement is not read"
    mongo = seed_module(ROOT / "seeds" / "mongo_seed.py").plan()
    assert mongo and all(isinstance(n, int) and n > 0 for n in mongo.values()), f"the Mongo seed's plan is empty: {mongo}"
    print("stand_seed self-test ok")


def main(argv: list[str]) -> int:
    """`--read-back SERVICE...`, `--read-back-seeded`, `--load-absent [SERVICE...]`, `--expect SERVICE`, `--url SERVICE`, `--tables`, `--check` or `--self-test`; the exit status is 1 when a check or a read-back finds a problem."""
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
        for _, (name, n) in sorted(expected_rows(seed["files"], registry.engine_of(service)).items() if seed else []):
            print(f"{service}: {name} {n}")
        return 0
    if "--load-absent" in argv:
        from dev.release_oracle import engines

        only = {a for a in argv[argv.index("--load-absent") + 1 :] if not a.startswith("--")}
        problems, _ = load_absent(run_loader, engines.rows, running=compose_running() & only if only else compose_running())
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
    sys.exit(main(sys.argv[1:]))
