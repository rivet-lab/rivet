"""Whether a test command runs the live suite across every engine or only what it names, classified by what its filter selects.

A nextest filter expression is parsed (`test()`, `binary()`, `all()`, `not`, `and`, `or`, `-`) and is narrow only when the tests it
selects are bounded by a name: an intersection with a named set is narrow, a union is narrow when both sides are, a complement is
broad. `cargo test` is narrow when it names a target or a test; `--ignored` with no name is broad.

    python3 -m dev.release_oracle.live_run --self-test
"""

from __future__ import annotations

import fnmatch
import functools
import re
import sys
from pathlib import Path

from .core import ROOT

NAMED = {"test", "binary", "binary_id", "none"}
BINARY = {"binary", "binary_id"}
PATH_ATTR = re.compile(r'#\[path\s*=\s*"([^"]+)"\]')
KNOWN = NAMED | {"all", "package", "kind", "platform", "deps", "rdeps"}
IGNORED_RUN = {"only", "ignored-only", "all"}
NEXTEST_VALUED = {"-E", "--filter-expr", "--profile", "--archive-file", "--extract-to", "--partition", "--run-ignored", "-j", "--test-threads",
                  "--features", "-F", "--target", "--cargo-profile", "--build-jobs", "--retries", "--max-fail", "--manifest-path", "--message-format",
                  "--config-file", "--user-config-file", "--color", "--target-dir", "--workspace-remap", "--binaries-metadata", "--cargo-metadata",
                  "--platform-filter", "--test-threads", "--threads", "--jobs", "--stress-count", "--stress-duration", "--final-status-level",
                  "--status-level", "--failure-output", "--success-output", "--hide-progress-bar", "--list-type", "-T", "--message-format-version"}
NAMING_FLAGS = {"--test", "--bin", "--example", "--bench", "--lib", "--doc", "--bins", "--examples", "--benches", "--tests"}
CARGO_VALUED = {"-p", "--package", "--test", "--bin", "--example", "--bench", "--features", "-F", "--target", "--profile", "--manifest-path",
                "--jobs", "-j", "--color", "--message-format", "--target-dir", "--exclude", "--config", "-Z"}
LIBTEST_VALUED = {"--skip", "--test-threads", "--format", "--logfile", "--color", "--report-time", "--shuffle-seed", "--ensure-time", "-Z"}


def tokenize(expr: str) -> list[tuple[str, str]]:
    """The (kind, text) tokens of a nextest filter expression: `atom` (`name(...)`), `op`, `(` or `)`; ValueError for a character it cannot read."""
    out, i, n = [], 0, len(expr)
    while i < n:
        c = expr[i]
        if c.isspace():
            i += 1
        elif c in "()":
            out.append((c, c))
            i += 1
        elif c in "&|+-!":
            j = i + 1 + (c in "&|" and expr[i + 1:i + 2] == c)
            out.append(("op", {"&": "and", "&&": "and", "|": "or", "||": "or", "+": "or", "-": "diff", "!": "not"}[expr[i:j]]))
            i = j
        else:
            m = re.match(r"[A-Za-z_]\w*", expr[i:])
            if not m:
                raise ValueError(f"filter expression `{expr}` has `{c}` where a name is expected")
            start, word, i = i, m.group(0), i + m.end()
            if expr[i:i + 1] != "(":
                out.append(("op", word) if word in ("and", "or", "not") else ("atom", word))
                continue
            depth, j = 0, i
            while j < n:
                depth += expr[j] == "("
                depth -= expr[j] == ")"
                j += 1
                if depth == 0:
                    break
            if depth:
                raise ValueError(f"filter expression `{expr}` has an unclosed `{word}(`")
            out.append(("atom", expr[start:j]))
            i = j
    return out


class _Parser:
    """A recursive-descent parser of the token list: `or` below `and`/`-` below `not`."""

    def __init__(self, toks: list[tuple[str, str]]) -> None:
        self.toks, self.i = toks, 0

    def peek(self) -> tuple[str, str]:
        """The next token, ("end", "") past the last."""
        return self.toks[self.i] if self.i < len(self.toks) else ("end", "")

    def take(self) -> tuple[str, str]:
        """The next token, consumed."""
        t = self.peek()
        self.i += 1
        return t

    def expr(self) -> tuple:
        """`and_expr (or and_expr)*`."""
        node = self.conj()
        while self.peek() == ("op", "or"):
            self.take()
            node = ("or", node, self.conj())
        return node

    def conj(self) -> tuple:
        """`unary ((and | -) unary)*`; `a - b` is `a and not b`."""
        node = self.unary()
        while self.peek()[0] == "op" and self.peek()[1] in ("and", "diff"):
            op = self.take()[1]
            rhs = self.unary()
            node = ("and", node, rhs if op == "and" else ("not", rhs))
        return node

    def unary(self) -> tuple:
        """`not unary | ( expr ) | atom`."""
        kind, text = self.take()
        if (kind, text) == ("op", "not"):
            return ("not", self.unary())
        if kind == "(":
            node = self.expr()
            if self.take()[0] != ")":
                raise ValueError("a filter expression has an unclosed `(`")
            return node
        if kind == "atom":
            name, _, arg = text.partition("(")
            if name not in KNOWN:
                raise ValueError(f"filter matcher `{name}()` is not one the guard knows")
            return ("atom", name, arg[:-1])
        raise ValueError(f"a filter expression has `{text or 'its end'}` where an operand is expected")


def narrow(node: tuple) -> bool:
    """Whether the tests the expression selects are bounded by a name."""
    kind = node[0]
    if kind == "atom":
        return node[1] in NAMED and not (node[1] in BINARY and names_live_binary(node[2]))
    if kind == "and":
        return narrow(node[1]) or narrow(node[2])
    if kind == "or":
        return narrow(node[1]) and narrow(node[2])
    inner = node[1]
    if inner[0] == "not":
        return narrow(inner[1])
    return inner[:2] == ("atom", "all")


def expression_narrow(expr: str) -> bool:
    """Whether one nextest filter expression is narrow; ValueError when it cannot be read."""
    p = _Parser(tokenize(expr))
    node = p.expr()
    if p.peek()[0] != "end":
        raise ValueError(f"filter expression `{expr}` has trailing `{p.peek()[1]}`")
    return narrow(node)


@functools.lru_cache(maxsize=None)
def live_targets(root: Path = ROOT) -> frozenset[str]:
    """The integration-test targets under tests/ that hold an `#[ignore]` test: the file, its `#[path]` includes and its same-named directory."""
    out = set()
    for f in sorted((root / "tests").glob("*.rs")):
        files = [f, *(f.with_suffix("")).rglob("*.rs")] + [f.parent / m for m in PATH_ATTR.findall(f.read_text())]
        if any("#[ignore" in p.read_text() for p in files if p.is_file()):
            out.add(f.stem)
    return frozenset(out)


def names_live_binary(arg: str) -> bool:
    """Whether a `binary()` matcher argument (`name`, `=name`, `~part`, `/regex/`, `#glob`) selects a live target."""
    kind, body = (arg[0], arg[1:]) if arg[:1] in "=~#" else ("", arg)
    if len(arg) > 2 and arg[0] == arg[-1] == "/":
        return any(re.search(arg[1:-1], t) for t in live_targets())
    body = body.rsplit("::", 1)[-1]
    if kind == "=":
        return body in live_targets()
    if kind == "#":
        return any(fnmatch.fnmatch(t, body) for t in live_targets())
    return any(body in t for t in live_targets())


def split_dash(words: list[str]) -> tuple[list[str], list[str]]:
    """(the words before the first `--`, the words after it)."""
    return (words[:words.index("--")], words[words.index("--") + 1:]) if "--" in words else (words, [])


def positionals(words: list[str], valued: set[str]) -> list[str]:
    """The words that are neither flags nor the value of a valued flag."""
    out, skip = [], False
    for w in words:
        if skip:
            skip = False
        elif w.startswith("-"):
            skip = w in valued
        else:
            out.append(w)
    return out


def option_values(words: list[str], names: tuple[str, ...]) -> list[str]:
    """The values given to any of `names`, as `--name value`, `--name=value` or `-Evalue`."""
    out = []
    for i, w in enumerate(words):
        for name in names:
            if w == name and i + 1 < len(words):
                out.append(words[i + 1])
            elif w.startswith(name + "=") or (len(name) == 2 and w.startswith(name) and len(w) > 2):
                out.append(w[len(name):].lstrip("="))
    return out


def nextest_class(words: list[str]) -> str | None:
    """`broad` / `narrow` for a `cargo nextest run` that runs ignored tests, None for any other command."""
    if "nextest" not in words or "run" not in words[words.index("nextest"):]:
        return None
    before, after = split_dash(words[words.index("nextest") + 1:])
    if not any(v in IGNORED_RUN for v in option_values(before, ("--run-ignored",))) and not {"--ignored", "--include-ignored"} & set(after):
        return None
    exprs = option_values(before, ("-E", "--filter-expr"))
    named = bool(positionals(before[before.index("run") + 1:], NEXTEST_VALUED)) or bool(positionals(after, LIBTEST_VALUED))
    return "narrow" if named or (exprs and all(expression_narrow(e) for e in exprs)) else "broad"


def cargo_test_class(words: list[str]) -> str | None:
    """`broad` / `narrow` for a `cargo test` that runs ignored tests, None for any other command."""
    cargo = next((i for i, w in enumerate(words) if w.rsplit("/", 1)[-1] == "cargo"), None)
    if cargo is None:
        return None
    rest = [w for w in words[cargo + 1:] if not w.startswith("+")]
    if not rest or rest[0] != "test":
        return None
    before, after = split_dash(rest[1:])
    if not {"--ignored", "--include-ignored"} & set(after):
        return None
    if bool(positionals(before, CARGO_VALUED)) or bool(positionals(after, LIBTEST_VALUED)):
        return "narrow"
    targets = option_values(before, ("--test",))
    if targets:
        return "broad" if any(t in live_targets() for t in targets) else "narrow"
    return "narrow" if any(w in NAMING_FLAGS or w.startswith(tuple(f + "=" for f in NAMING_FLAGS)) for w in before) else "broad"


def classify(words: list[str]) -> str | None:
    """`broad`, `narrow` or None (not a live run) for one command's words; ValueError when its filter expression cannot be read."""
    return nextest_class(words) or cargo_test_class(words)


def self_test() -> None:
    """Each way a filter can look narrow while selecting everything is broad; each named set is narrow."""
    expect = {
        "binary(live_suite) and test(mongo)": True, "test(a) or test(b)": True, "test(=a)": True, "binary(zz_none)": True, "binary(live_suite)": False,
        "binary(=live_suite)": False, "binary_id(rivet::live_suite)": False, "binary(/live_/)": False, "binary(#live_*)": False, "binary(~suite)": False,
        "binary(live_suite) or test(a)": False, "binary(=zz_none)": True,
        "not test(x)": False, "not (test(a) or test(b))": False, "all()": False, "test(a) or not test(b)": False,
        "package(rivet)": False, "test(a) | all()": False, "test(a) & not test(b)": True, "all() - test(a)": False,
        "binary(live_suite) and not (test(a) or test(b))": False, "binary(zz_none) and not (test(a) or test(b))": True, "not not test(a)": True, "not all()": True, "not none()": False,
        "(test(a) or test(b)) and package(rivet)": True, "test(/a(b)c/)": True, "none()": True,
    }
    for expr, want in expect.items():
        assert expression_narrow(expr) is want, f"`{expr}` classified {'narrow' if not want else 'broad'}"
    for bad in ("test(a", "bogus(x)", "test(a) and", "test(a) test(b)", "and test(a)", "@"):
        try:
            expression_narrow(bad)
        except ValueError:
            continue
        raise AssertionError(f"`{bad}` must be refused")
    run = "cargo nextest run --run-ignored ignored-only".split()
    assert classify(run) == "broad" and classify(run + ["-E", "all()"]) == "broad" and classify(run + ["-E", "binary(zz_none) and test(b)"]) == "narrow"
    assert classify(run + ["--filter-expr=not test(x)"]) == "broad" and classify(run + ["-Etest(a)"]) == "narrow"
    assert classify(run + ["-E", "test(a)", "-E", "not test(b)"]) == "broad" and classify(run + ["-E", "test(a)", "-E", "test(b)"]) == "narrow"
    assert classify(run + ["--", "--skip", "x"]) == "broad" and classify(run + ["--", "name"]) == "narrow" and classify(run + ["mongo"]) == "narrow"
    assert classify("cargo nextest run --profile pr".split()) is None and classify("cargo nextest run --run-ignored default".split()) is None
    assert classify("cargo nextest run --archive-file a.zst --run-ignored only -- --skip x".split()) == "broad"
    assert classify("cargo test --test live_suite -- --ignored".split()) == "broad" and classify("cargo test -- --ignored".split()) == "broad"
    assert classify("cargo test --test live_suite -- --ignored mongo".split()) == "narrow" and classify("cargo test --test a_unit_test -- --ignored".split()) == "narrow"
    assert classify("cargo test -- --include-ignored --skip bigquery".split()) == "broad" and classify("cargo test --doc -- --ignored".split()) == "narrow"
    assert classify("cargo test --test type_roundtrip -- --include-ignored --skip bigquery".split()) == "broad" and classify("cargo test".split()) is None
    assert {"live_suite", "live_type_golden", "live_differential"} <= live_targets() and "invariants" not in live_targets()
    assert classify("cargo test -- --ignored name".split()) == "narrow" and classify("cargo build".split()) is None
    print("live_run self-test ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    else:
        sys.exit("usage: python3 -m dev.release_oracle.live_run --self-test")
