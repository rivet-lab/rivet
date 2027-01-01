#!/usr/bin/env python3
"""No Python script decides by the name of a source engine or a warehouse (design rule 19): what differs is answered by a class per engine (`dev/pytools/per_engine.py`).

    engine_branches.py                every branch under HELD, one line each; exit 1 when there is one
    engine_branches.py PREFIX ...     the same under the prefixes, held or not
    engine_branches.py --self-test    the reader against each spelling of a branch, then zero branches under HELD

A branch is a compare, a prefix test, a `case`, an `isinstance` or an `is_<engine>` name that names an engine, and a table keyed by one. An `assert` decides nothing.
"""

from __future__ import annotations

import ast
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools.engines import Engine  # noqa: E402
from dev.pytools.warehouses import Warehouse  # noqa: E402

#: The folders that reached zero. The list goes when the last folder joins it.
HELD = (".github/", "dev/bench/", "dev/cdc-oracle/", "dev/cdc/", "dev/clickhouse/", "dev/correctness/", "dev/docgen/", "dev/mssql/", "dev/pytools/", "docs/", "scripts/")
SCHEME = re.compile(r"([a-z0-9]+)(?:\+[a-z0-9]+)?:(?://)?")


def backends() -> frozenset[str]:
    """Every spelling of a source engine and of a warehouse the product has."""
    known = {**Engine.every(), **Warehouse.every()}
    return frozenset({*known, *(word for one in known.values() for word in one.words)})


class Reader(ast.NodeVisitor):
    """The branches of one file."""

    def __init__(self, names: frozenset[str]) -> None:
        self.names = names
        self.bound: set[str] = set()
        self.found: list[tuple[int, str]] = []

    def is_name(self, text: str) -> bool:
        """Whether a word, or a URL scheme, names a backend."""
        scheme = SCHEME.fullmatch(text)
        return text.lower() in self.names or bool(scheme and scheme[1] in self.names)

    def names_one(self, node: ast.AST) -> bool:
        """Whether an expression is a backend's name: a literal, an enum member, a class of one engine, a constant bound to one, or a collection that holds one."""
        match node:
            case ast.Constant(value=str(text)):
                return self.is_name(text)
            case ast.Attribute(value=base, attr=attr):
                return (attr.isupper() and self.is_name(attr)) or (attr in ("engine", "name", "value") and self.names_one(base))
            case ast.Name(id=name):
                return name in self.bound or (name[:1].isupper() and not name.isupper() and self.is_name(name))
            case ast.Tuple(elts=held) | ast.List(elts=held) | ast.Set(elts=held):
                return any(map(self.names_one, held))
            case ast.Starred(value=held):
                return self.names_one(held)
            case ast.BinOp(left=left, right=right):
                return self.names_one(left) or self.names_one(right)
            case ast.Call(func=ast.Name(id="set" | "frozenset" | "tuple" | "list"), args=held):
                return any(map(self.names_one, held))
        return False

    def add(self, node: ast.AST, line: int) -> None:
        """Record one branch."""
        self.found.append((line, " ".join(ast.unparse(node).split())[:120]))

    def bound_in(self, scope: ast.AST) -> set[str]:
        """The names a scope binds to a backend's name, its inner functions and classes left out."""
        bound, todo = set(), list(ast.iter_child_nodes(scope))
        while todo:
            node = todo.pop()
            if isinstance(node, ast.Assign | ast.AnnAssign) and node.value is not None and self.names_one(node.value):
                bound |= {t.id for t in (node.targets if isinstance(node, ast.Assign) else [node.target]) if isinstance(t, ast.Name)}
            todo += [] if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) else ast.iter_child_nodes(node)
        return bound

    def read(self, tree: ast.Module) -> list[tuple[int, str]]:
        """Every branch of a parsed file, by line."""
        self.bound = self.bound_in(tree)
        self.visit(tree)
        return sorted(self.found)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        """A function reads the names its module bound and its own."""
        outer = self.bound
        self.bound = outer | self.bound_in(node)
        self.generic_visit(node)
        self.bound = outer

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_Assert(self, node: ast.Assert) -> None:
        """An assertion is a check, not a decision."""

    def visit_Compare(self, node: ast.Compare) -> None:
        """A compare with a backend's name on either side."""
        if any(map(self.names_one, [node.left, *node.comparators])):
            self.add(node, node.lineno)
        self.generic_visit(node)

    def visit_match_case(self, node: ast.match_case) -> None:
        """A `case` that names a backend."""
        if any(isinstance(p, ast.MatchValue) and self.names_one(p.value) for p in ast.walk(node.pattern)):
            self.add(node.pattern, node.pattern.lineno)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        """A prefix or suffix test, an `isinstance`, a `dict(...)` with a backend as a keyword."""
        called = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
        if (called in ("startswith", "endswith", "isinstance", "issubclass") and any(map(self.names_one, node.args))) or (called == "dict" and any(k.arg and self.is_name(k.arg) for k in node.keywords)):
            self.add(node, node.lineno)
        self.generic_visit(node)

    def visit_Dict(self, node: ast.Dict) -> None:
        """A table with a row for a named backend."""
        if any(k is not None and self.names_one(k) for k in node.keys) and not self.names_the_referee(node):
            self.add(node, node.lineno)
        self.generic_visit(node)

    @staticmethod
    def names_the_referee(node: ast.Dict) -> bool:
        """Whether the word `oracle` is a field of a record (who grades a row) and not the engine: it stands beside keys that are no backend's."""
        fields = {k.value for k in node.keys if isinstance(k, ast.Constant) and isinstance(k.value, str)}
        return len(fields) > 1 and not (fields & backends()) ^ {"oracle"}

    def visit_Subscript(self, node: ast.Subscript) -> None:
        """A row stored into a table under a backend's name."""
        if isinstance(node.ctx, ast.Store) and self.names_one(node.slice):
            self.add(node, node.lineno)
        self.generic_visit(node)

    def asks_by_name(self, name: str, node: ast.AST, line: int) -> None:
        """An `is_<engine>` question."""
        if name.startswith("is_") and self.is_name(name.removeprefix("is_")):
            self.add(node, line)

    def visit_Name(self, node: ast.Name) -> None:
        """A name that asks for one engine."""
        self.asks_by_name(node.id, node, node.lineno)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        """An attribute that asks for one engine."""
        self.asks_by_name(node.attr, node, node.lineno)
        self.generic_visit(node)


def branches(text: str, names: frozenset[str]) -> list[tuple[int, str]]:
    """(line, source) of every branch in a Python file's text."""
    return Reader(names).read(ast.parse(text))


def grade(prefixes: tuple[str, ...], root: Path = ROOT) -> tuple[int, list[str]]:
    """How many tracked Python files stand under `prefixes`, and every branch in them."""
    listed = subprocess.run(["git", "-C", str(root), "ls-files", "-z", "*.py"], capture_output=True, text=True, check=True).stdout.split("\0")
    files = [f for f in listed if f and f.startswith(prefixes)]
    names = backends()
    return len(files), [f"{f}:{line}: {source}" for f in files for line, source in branches((root / f).read_text(), names)]


def self_test() -> int:
    """Each spelling of a branch is read, what only mentions an engine is not, and the held folders hold none."""
    names = backends()
    for text in (
        "if engine == 'postgres': pass", "x = 1 if 'mysql' != e else 2", "if e in ('mongo', 'oracle'): pass", "if e in {*A, 'mssql'}: pass", "if e in A - {'mssql'}: pass", "if e in frozenset(('mssql',)): pass",
        "if url.startswith('postgresql://'): pass", "if url.startswith(('mysql:', 'x')): pass", "if e is SourceEngine.ORACLE: pass", "if e == SourceEngine.ORACLE.value: pass",
        "match e:\n    case 'x' | 'pg': pass", "T = {'mongo': '_id'}", "T = {('oracle', 'cdc'): 5}", "T = {'oracle': 1, **rest}", "T = {'oracle': 1, 'mysql': 2, 'id': 3}", "T = dict(mysql=1)", "T['mssql'] = 1",
        "KEEPS = ('postgres', 'mssql')\nif e in KEEPS: pass", "def f(e):\n    keeps = ['mysql']\n    return e in keeps", "if isinstance(e, Postgres): pass", "if e.engine == Mongo.engine: pass", "if e.is_oracle: pass",
        "if target == 'bigquery': pass", "if q == 'bq': pass", "if t == 'iceberg': pass", "y = [e for e in E if e != 'Mongo']",
    ):
        assert len(branches(text, names)) == 1, (text, branches(text, names))
    for text in (
        "assert e == 'postgres'", "run('postgres')", "E = ('postgres', 'mysql')", "u = S['oracle']", "class A(P):\n    engine = 'mysql'",
        "if 'CDC_ORACLE_MYSQL_HOST' in os.environ: pass", "if name == 'oracle_t': pass", "if tool == 'clickhouse-local': pass", "T = {'engine': 'mysql'}", "T = {'id': 'x', 'oracle': 'duckdb'}", "if e.keeps_start: pass", "class A(P):\n    engine = 'mysql'\nif engine in A.keys(): pass", "def f():\n    argv = ['mysql']\ndef g(argv):\n    return argv is None", "if line.startswith('SF:'): pass",
    ):
        assert not branches(text, names), (text, branches(text, names))
    empty = [p for p in HELD if not grade((p,))[0]]
    assert not empty, f"HELD names {empty}, which hold no Python file"
    count, bad = grade(HELD)
    assert not bad, "a script branches on a backend's name; ask a class per engine (dev/pytools/per_engine.py):\n" + "\n".join(bad)
    print(f"engine_branches self-test: ok ({count} files in {len(HELD)} folders hold no branch)")
    return 0


def main(argv: list[str]) -> int:
    """Print the branches under the prefixes, or run the self-test."""
    if argv == ["--self-test"]:
        return self_test()
    count, bad = grade(tuple(argv) or HELD)
    print("\n".join([*bad, f"{len(bad)} branches in {count} files"]))
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
