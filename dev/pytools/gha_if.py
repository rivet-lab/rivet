#!/usr/bin/env python3
"""Three-valued reading (True, False, UNKNOWN) of a GitHub Actions `if:` expression; a function or token it does not read raises ConditionError."""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Callable


class ConditionError(ValueError):
    """An expression this module cannot read."""


class Unknown:
    """The value of something only the run decides."""

    def __repr__(self) -> str:
        return "UNKNOWN"


UNKNOWN = Unknown()
Value = object
Lookup = Callable[[str], Value]
TOKEN = re.compile(r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<op>&&|\|\||==|!=|!|\(|\)|,)|(?P<num>\d+(?:\.\d+)?)|(?P<name>[A-Za-z_][\w.\-*]*))")
HEALTHY = re.compile(r"^(steps\.[\w\-]+\.(outcome|conclusion)|needs\.[\w\-]+\.result|job\.status)$")
FUNCTIONS = {"always": True, "success": True, "failure": False, "cancelled": False}
AFTER_SKIPPED = {"always": True, "success": False, "failure": False, "cancelled": False}


def unwrap(cond: object) -> str:
    """The expression text of an `if:` value: a bool or number as its literal, a `${{ .. }}` wrapper removed, a mixed text refused."""
    if isinstance(cond, bool):
        return "true" if cond else "false"
    text = str(cond).strip()
    inner = re.fullmatch(r"\$\{\{(.*)\}\}", text, re.S)
    if inner:
        return inner.group(1).strip()
    if "${{" in text:
        raise ConditionError(f"an `if:` that mixes text with `${{{{ }}}}` is not read: {text[:120]}")
    return text


def tokenize(text: str) -> list[tuple[str, str]]:
    """The (kind, text) tokens of `text`; a character no token matches raises ConditionError."""
    out, pos = [], 0
    while pos < len(text):
        if not text[pos:].strip():
            break
        m = TOKEN.match(text, pos)
        if not m:
            raise ConditionError(f"cannot read `{text[pos:pos + 20]}` in `if: {text[:120]}`")
        kind = m.lastgroup or ""
        out.append((kind, m.group(kind)))
        pos = m.end()
    return out


def truthy(v: Value) -> bool | Unknown:
    """GitHub's truthiness: false, 0, '' and null are false, anything else true; UNKNOWN stays UNKNOWN."""
    if v is UNKNOWN:
        return UNKNOWN
    return bool(v)


def norm(v: Value) -> str:
    """A value as the string `==` compares: booleans as true/false, case folded."""
    return ("true" if v else "false") if isinstance(v, bool) else str(v if v is not None else "").lower()


class Parser:
    """Recursive descent over the tokens: `||` over `&&` over `==`/`!=` over `!` over a primary."""

    def __init__(self, tokens: list[tuple[str, str]], event: Value, lookup: Lookup, source: str, functions: dict[str, bool] = FUNCTIONS) -> None:
        self.t, self.i, self.event, self.lookup, self.source = tokens, 0, event, lookup, source
        self.functions, self.status = functions, False

    def peek(self) -> tuple[str, str]:
        """The next token, or ('', '') at the end."""
        return self.t[self.i] if self.i < len(self.t) else ("", "")

    def take(self, want: str | None = None) -> tuple[str, str]:
        """Consume the next token; when `want` is given it must be that text."""
        tok = self.peek()
        if not tok[0] or (want is not None and tok[1] != want):
            raise ConditionError(f"expected `{want or 'more'}` in `if: {self.source[:120]}`")
        self.i += 1
        return tok

    def parse(self) -> Value:
        """The value of the whole expression; trailing tokens raise."""
        v = self.or_expr()
        if self.peek()[0]:
            raise ConditionError(f"trailing `{self.peek()[1]}` in `if: {self.source[:120]}`")
        return v

    def or_expr(self) -> Value:
        """`a || b`: True when either is True, False when both are False, else UNKNOWN."""
        v = self.and_expr()
        while self.peek()[1] == "||":
            self.take()
            w = self.and_expr()
            a, b = truthy(v), truthy(w)
            v = True if (a is True or b is True) else (False if (a is False and b is False) else UNKNOWN)
        return v

    def and_expr(self) -> Value:
        """`a && b`: False when either is False, True when both are True, else UNKNOWN."""
        v = self.eq_expr()
        while self.peek()[1] == "&&":
            self.take()
            w = self.eq_expr()
            a, b = truthy(v), truthy(w)
            v = False if (a is False or b is False) else (True if (a is True and b is True) else UNKNOWN)
        return v

    def eq_expr(self) -> Value:
        """`a == b` and `a != b`: UNKNOWN when either side is."""
        v = self.unary()
        while self.peek()[1] in ("==", "!="):
            op = self.take()[1]
            w = self.unary()
            v = UNKNOWN if UNKNOWN in (v, w) else ((norm(v) == norm(w)) is (op == "=="))
        return v

    def unary(self) -> Value:
        """`!a`."""
        if self.peek()[1] == "!":
            self.take()
            v = truthy(self.unary())
            return UNKNOWN if v is UNKNOWN else (not v)
        return self.primary()

    def primary(self) -> Value:
        """A literal, a parenthesised expression, a function call or a context path."""
        kind, text = self.take()
        if kind == "str":
            return text[1:-1].replace("''", "'")
        if kind == "num":
            return float(text) if "." in text else int(text)
        if text == "(":
            v = self.or_expr()
            self.take(")")
            return v
        if kind != "name":
            raise ConditionError(f"unexpected `{text}` in `if: {self.source[:120]}`")
        if self.peek()[1] == "(":
            return self.call(text)
        return self.path(text)

    def path(self, name: str) -> Value:
        """A literal word, the event, a healthy-run status, a matrix value, or UNKNOWN for any other context."""
        if name in ("true", "false", "null"):
            return {"true": True, "false": False, "null": None}[name]
        if name == "github.event_name":
            return self.event
        if HEALTHY.match(name):
            return "success"
        if name.startswith("matrix."):
            return self.lookup(name[len("matrix."):])
        if name.split(".")[0] in ("github", "needs", "steps", "inputs", "env", "vars", "secrets", "runner", "job", "strategy"):
            return UNKNOWN
        raise ConditionError(f"context `{name}` is not read in `if: {self.source[:120]}`")

    def call(self, name: str) -> Value:
        """`always()`, `success()`, `failure()`, `cancelled()`, `fromJSON(literal)`, `contains(a, b)`."""
        self.take("(")
        args: list[Value] = []
        while self.peek()[1] != ")":
            args.append(self.or_expr())
            if self.peek()[1] == ",":
                self.take()
        self.take(")")
        if name in self.functions and not args:
            self.status = True
            return self.functions[name]
        if name == "fromJSON" and len(args) == 1:
            return UNKNOWN if args[0] is UNKNOWN else json.loads(str(args[0]))
        if name == "contains" and len(args) == 2:
            hay, needle = args
            if UNKNOWN in (hay, needle):
                return UNKNOWN
            return any(norm(x) == norm(needle) for x in hay) if isinstance(hay, list) else norm(needle) in norm(hay)
        raise ConditionError(f"function `{name}` with {len(args)} argument(s) is not read in `if: {self.source[:120]}`")


def evaluate(cond: object, event: Value, lookup: Lookup) -> bool | Unknown:
    """Whether `cond` (an `if:` value) holds for `event` and the matrix `lookup`: True, False or UNKNOWN."""
    text = unwrap(cond)
    return truthy(Parser(tokenize(text), event, lookup, text).parse())


def runs_after_skipped(cond: object, event: Value, lookup: Lookup) -> bool | Unknown:
    """Whether a job with this `if:` still runs when a job it needs was skipped: only a condition that names a status function can say so."""
    text = unwrap(cond)
    parser = Parser(tokenize(text), event, lookup, text, AFTER_SKIPPED)
    value = truthy(parser.parse())
    return value if parser.status else False


def self_test() -> int:
    """Each operator, context and refusal, on crafted expressions."""
    def ev(expr: str, event: str = "pull_request", matrix: dict | None = None) -> object:
        def lookup(path: str) -> Value:
            if matrix is None:
                return UNKNOWN
            cur: Value = matrix
            for seg in path.split("."):
                cur = cur.get(seg, "") if isinstance(cur, dict) else ""
            return cur
        return evaluate(expr, event, lookup)

    cases = [
        ("github.event_name == 'pull_request'", True), ("github.event_name == 'push'", False), ("${{ !cancelled() }}", True),
        ("always() && github.event_name == 'push'", False), ("needs.plan.outputs.seen != 'true'", UNKNOWN),
        ("steps.stand.outcome == 'success'", True), ("steps.s.outcome != 'cancelled'", True), ("failure()", False),
        ("needs.plan.outputs.seen != 'true' && github.event_name == 'push'", False),
        ("needs.plan.outputs.seen != 'true' || github.event_name == 'pull_request'", True),
        ("contains(fromJSON('[\"pull_request\", \"merge_group\"]'), github.event_name)", True),
        ("contains(fromJSON('[\"push\"]'), github.event_name)", False), ("false", False), (False, False), ("(true)", True),
        ("matrix.leg == 'pre'", UNKNOWN), ("!(always())", False), ("${{ matrix.leg != 'pre' }} ", UNKNOWN),
    ]
    for expr, want in cases:
        assert ev(expr) is want or ev(expr) == want and not isinstance(want, Unknown), (expr, ev(expr), want)
    known = {"leg": "pre", "part": {"release": True, "name": "x"}}
    assert ev("matrix.leg == 'pre'", matrix=known) is True and ev("matrix.leg != 'pre'", matrix=known) is False
    assert ev("matrix.part.release", matrix=known) is True and ev("matrix.cross", matrix=known) is False
    assert ev("matrix.part.name == 'X'", matrix=known) is True, "== folds case as GitHub does"
    for bad in ("hashFiles('x')", "github.event_name ==", "foo.bar", "a &&& b", "'open", "text ${{ x }}"):
        try:
            ev(bad)
        except ConditionError:
            continue
        raise AssertionError(f"`{bad}` must raise, not read as a verdict")
    skipped = {"always()": True, "failure()": False, "cancelled()": False, "success()": False, "github.event_name == 'push'": False, "always() && needs.p.outputs.x == 'y'": UNKNOWN,
               "!cancelled()": True, "always() && github.event_name == 'schedule'": False}
    for expr, want in skipped.items():
        got = runs_after_skipped(expr, "push", lambda path: UNKNOWN)
        assert got is want or got == want and not isinstance(want, Unknown), (expr, got, want)
    print("gha_if self-test: ok")
    return 0


if __name__ == "__main__":
    sys.exit(self_test() if sys.argv[1:] == ["--self-test"] else 2)
