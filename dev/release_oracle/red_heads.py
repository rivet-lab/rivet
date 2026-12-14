"""The red lines the producer modules hand the ledger, read from their source: the stage heads and texts a known-red key must be able to hold."""

from __future__ import annotations

import ast
import functools
import itertools
import re
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
HOLE = "{}"
SINKS = ("failed", "passed")
HEAD = re.compile(r"^(?P<head>[A-Za-z][\w\-/ ]*?)(?:\[|(?=: ))")
_CAP = 64


@dataclass(frozen=True)
class Template:
    """One message a producer hands the ledger: where it is written and every text it may print, an unknown interpolation read as `{}`."""

    where: str
    texts: tuple[str, ...]

    def heads(self) -> set[str]:
        """The stage heads its texts open with; an interpolated head is none."""
        return {m["head"] for t in self.texts if (m := HEAD.match(t))}


@functools.cache
def _module(name: str) -> ast.Module | None:
    """The parsed source of producer module `name`, None when there is none."""
    path = HERE / f"{name}.py"
    return ast.parse(path.read_text(), str(path)) if path.is_file() else None


def producers() -> tuple[str, ...]:
    """Every module of the oracle that may print a red line; the ledger and this reader print none."""
    return tuple(p.stem for p in sorted(HERE.glob("*.py"))
                 if p.stem not in ("known_red", "red_heads", "__init__") and any(f".{s}(" in p.read_text() for s in SINKS))


@dataclass(frozen=True)
class _Index:
    """One producer module walked once: its functions, the calls to each by name, the function around every node and the bindings in each function."""

    defs: dict[str, ast.FunctionDef]
    calls: dict[str, list[ast.Call]]
    sinks: list[ast.Call]
    scope: dict[int, ast.FunctionDef]
    binds: dict[int, list[ast.AST]]


@functools.cache
def _index(mod: str) -> _Index:
    """The index of module `mod`."""
    defs: dict[str, ast.FunctionDef] = {}
    calls: dict[str, list[ast.Call]] = {}
    sinks: list[ast.Call] = []
    scope: dict[int, ast.FunctionDef] = {}
    binds: dict[int, list[ast.AST]] = {}

    def visit(node: ast.AST, fn: ast.FunctionDef | None) -> None:
        """Record `node` and its children under the innermost function `fn`."""
        for child in ast.iter_child_nodes(node):
            if fn is not None:
                scope[id(child)] = fn
                if isinstance(child, (ast.Assign, ast.For)):
                    binds.setdefault(id(fn), []).append(child)
            if isinstance(child, ast.Call) and isinstance(child.func, ast.Name):
                calls.setdefault(child.func.id, []).append(child)
            elif isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute) and child.func.attr in SINKS:
                sinks.append(child)
            if isinstance(child, ast.FunctionDef):
                defs[child.name] = child
                visit(child, child)
            else:
                visit(child, fn)

    tree = _module(mod)
    if tree is not None:
        visit(tree, None)
    return _Index(defs, calls, sinks, scope, binds)


def _scope(mod: str, node: ast.AST) -> ast.FunctionDef | None:
    """The innermost function of module `mod` that holds `node`."""
    return _index(mod).scope.get(id(node))


def _product(parts: list[list[str]]) -> list[str]:
    """Every concatenation of one text per part, at most a bounded number."""
    return ["".join(p) for p in itertools.islice(itertools.product(*parts), _CAP)]


def _targets(t: ast.AST, value: ast.AST) -> list[tuple[str, ast.AST]]:
    """The names an assignment binds and the expression each one takes."""
    if isinstance(t, ast.Name):
        return [(t.id, value)]
    if isinstance(t, ast.Tuple) and isinstance(value, ast.Tuple) and len(t.elts) == len(value.elts):
        return [x for a, b in zip(t.elts, value.elts) for x in _targets(a, b)]
    return []


def _name(mod: str, fn: ast.FunctionDef | None, name: str, depth: int) -> list[str]:
    """Every text name `name` may hold where `fn` of module `mod` reads it."""
    if fn is not None:
        found: list[str] = []
        for n in _index(mod).binds.get(id(fn), []):
            if isinstance(n, ast.Assign):
                for t in n.targets:
                    found += [x for nm, v in _targets(t, n.value) if nm == name for x in _texts(mod, v, depth)]
            elif isinstance(n, ast.For) and isinstance(n.target, ast.Name) and n.target.id == name and isinstance(n.iter, (ast.Tuple, ast.List)):
                found += [x for e in n.iter.elts for x in _texts(mod, e, depth)]
        if found:
            return found
        if name in (a.arg for a in (*fn.args.posonlyargs, *fn.args.args, *fn.args.kwonlyargs)):
            return _param(mod, fn, name, depth)
        return _name(mod, _scope(mod, fn), name, depth)
    tree = _module(mod)
    for n in tree.body:
        if isinstance(n, ast.Assign):
            for t in n.targets:
                hit = [x for nm, v in _targets(t, n.value) if nm == name for x in _texts(mod, v, depth)]
                if hit:
                    return hit
        elif isinstance(n, ast.ImportFrom) and n.level == 1 and n.module and any((a.asname or a.name) == name for a in n.names):
            real = next(a.name for a in n.names if (a.asname or a.name) == name)
            return _name(n.module, None, real, depth) if _module(n.module) else [HOLE]
    return [HOLE]


def _param(mod: str, fn: ast.FunctionDef, name: str, depth: int) -> list[str]:
    """Every text parameter `name` of `fn` takes: what each caller in module `mod` passes, else its default."""
    if depth <= 0:
        return [HOLE]
    pos = [a.arg for a in fn.args.posonlyargs + fn.args.args]
    found: list[str] = []
    for call in _index(mod).calls.get(fn.name, []):
        arg = next((k.value for k in call.keywords if k.arg == name), None)
        if arg is None and name in pos and pos.index(name) < len(call.args):
            arg = call.args[pos.index(name)]
        if arg is not None:
            found += _texts(mod, arg, depth - 1, _scope(mod, call))
    if found:
        return found
    defaults = dict(zip(pos[len(pos) - len(fn.args.defaults):], fn.args.defaults))
    defaults |= {a.arg: d for a, d in zip(fn.args.kwonlyargs, fn.args.kw_defaults) if d is not None}
    return _texts(mod, defaults[name], depth - 1, None) if name in defaults else [HOLE]


def _call(mod: str, call: ast.Call, depth: int) -> list[str]:
    """Every text a call to a function of module `mod`, or of a module it imports, returns."""
    target, fn_name = mod, None
    if isinstance(call.func, ast.Name):
        fn_name = call.func.id
    elif isinstance(call.func, ast.Attribute) and isinstance(call.func.value, ast.Name) and _module(call.func.value.id):
        target, fn_name = call.func.value.id, call.func.attr
    fn = _index(target).defs.get(fn_name) if fn_name else None
    if fn is None or depth <= 0:
        return [HOLE]
    rets = [r.value for r in ast.walk(fn) if isinstance(r, ast.Return) and r.value is not None]
    texts = [x for r in rets for x in _texts(target, r, depth - 1, fn)]
    return [t for t in texts if t != HOLE] or [HOLE]


def _texts(mod: str, node: ast.AST, depth: int = 4, fn: ast.FunctionDef | None | bool = False) -> list[str]:
    """Every text expression `node` of module `mod` may hold, an unknown part read as `{}`."""
    fn = _scope(mod, node) if fn is False else fn
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, ast.JoinedStr):
        return _product([_texts(mod, v, depth, fn) if isinstance(v, ast.Constant) else _texts(mod, v.value, depth, fn) for v in node.values])
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _product([_texts(mod, node.left, depth, fn), _texts(mod, node.right, depth, fn)])
    if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Slice):
        return _texts(mod, node.value, depth, fn)
    if isinstance(node, ast.IfExp):
        return _texts(mod, node.body, depth, fn) + _texts(mod, node.orelse, depth, fn)
    if isinstance(node, ast.Name):
        return _name(mod, fn, node.id, depth)
    if isinstance(node, ast.Call):
        return _call(mod, node, depth)
    return [HOLE]


def _message(call: ast.Call) -> ast.AST | None:
    """The message argument of a ledger sink call."""
    return call.args[4] if len(call.args) > 4 else next((k.value for k in call.keywords if k.arg == "msg"), None)


@functools.cache
def templates() -> tuple[Template, ...]:
    """Every message the producer modules hand `Ledger.failed` or `Ledger.passed`, with every text each may print."""
    out = []
    for mod in producers():
        for call in _index(mod).sinks:
            if (msg := _message(call)) is not None:
                out.append(Template(f"dev/release_oracle/{mod}.py:{call.lineno}", tuple(dict.fromkeys(_texts(mod, msg)))))
    return tuple(out)

