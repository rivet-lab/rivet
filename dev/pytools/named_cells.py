#!/usr/bin/env python3
"""Every test a ledger, matrix, gate list or nextest filter names resolves to a test `cargo nextest list` holds.

    named_cells.py                 list the tests, read every name, print the dangling and the ambiguous ones
    named_cells.py --listing F     read the tests from the JSON of `cargo nextest list --message-format json` in F
    named_cells.py --self-test
"""

from __future__ import annotations

import argparse
import ast
import collections
import json
import re
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import NamedTuple

import yaml

ROOT = Path(__file__).resolve().parents[2]
LEDGER_DIRS = ("dev", "dev/seeded", "docs")
SHELL_ROOTS = (".github/", "Makefile")
PYTHON_ROOTS = ("dev/", ".github/")
FUZZ_LEDGER = "docs/fuzz-matrix.yaml"
FUZZ_TARGETS = "fuzz/fuzz_targets"
NEXTEST_CONFIG = ".config/nextest.toml"
PATH_STRING = re.compile(r"[a-z][a-z0-9_]*(?:::[a-z0-9_]+)+(?:::)?")
PATH_TOKEN = re.compile(r"(?<![\w:.])([a-z][a-z0-9_]*(?:::[a-z0-9_]*)+)")
REGEX_FILTER = re.compile(r"test\(/(.+?)/\)")
EXACT_FILTER = re.compile(r"test\(=([^)\s]+)\)")
SUBSTR_FILTER = re.compile(r"test\(([a-z][a-z0-9_]*)\)")
CARGO_TEST = re.compile(r"cargo test\s+((?:--test\s+\w+\s+)+)([a-z][\w:]*)(?=\s|$)")
NAME_TOKEN = re.compile(r"\b[a-z][a-z0-9]*(?:_[a-z0-9]+){2,}\b")
GATED_TEST = re.compile(r"#\[cfg\((?!test\b)[^\n]*\)\]\s*(?:#\[[^\n]*\]\s*)*?#\[test\]\s*(?:#\[[^\n]*\]\s*)*(?:async\s+)?fn\s+(\w+)")
VARIANT_FILES = ("crates/rivet-core/src/engine.rs", "tests/common/state_db.rs")
VARIANT_ARM = re.compile(r"::\w+\s*=>\s*\"([a-z0-9_]+)\"")
PROSE_DASH = " — "
LIB_PREFIX = "lib:"
MIN_TESTS = 1000


class Named(NamedTuple):
    """A name some file reads as a test: its text, how it is matched, and where it was read."""

    text: str
    form: str
    where: str
    scope: str = ""


def binary_tests(doc: dict) -> dict[str, collections.Counter[str]]:
    """The test paths of each integration-test binary, by its `--test` name."""
    out: dict[str, collections.Counter[str]] = collections.defaultdict(collections.Counter)
    for suite in doc["rust-suites"].values():
        if suite["kind"] == "test":
            out[suite["binary-name"]].update(suite["testcases"].keys())
    return out


def parse_listing(doc: dict) -> collections.Counter[str]:
    """Each test path of a `cargo nextest list` JSON with the number of binaries that define it."""
    names: collections.Counter[str] = collections.Counter()
    for suite in doc["rust-suites"].values():
        names.update(suite["testcases"].keys())
    return names


def listing_doc(root: Path = ROOT) -> dict:
    """The JSON of `cargo nextest list` over every target of the workspace, ignored tests included."""
    cmd = ["cargo", "nextest", "list", "--workspace", "--all-targets", "--message-format", "json"]
    done = subprocess.run(cmd, cwd=root, capture_output=True, text=True)
    if done.returncode != 0:
        raise RuntimeError(f"`cargo nextest list` exited {done.returncode}: {done.stderr[-400:]}")
    return json.loads(done.stdout)


def test_modules(doc: dict) -> frozenset[str]:
    """The top-level modules of the integration-test binaries: the only heads a `module::fn` name may carry."""
    return frozenset(
        name.split("::", 1)[0]
        for suite in doc["rust-suites"].values()
        if suite["kind"] == "test"
        for name in suite["testcases"]
        if "::" in name
    )


def tracked(root: Path, *prefixes: str) -> list[Path]:
    """The tracked files under the given path prefixes."""
    out = subprocess.run(["git", "ls-files", "-z", "--", *prefixes], cwd=root, capture_output=True, text=True, check=True)
    return [root / f for f in out.stdout.split("\0") if f]


def python_names(path: Path, rel: str, modules: frozenset[str]) -> list[Named]:
    """Every whole-string `module::name` constant of a Python file outside its docstrings and assertions."""
    tree = ast.parse(path.read_text())
    skipped: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assert):
            skipped.update(id(n) for n in ast.walk(node))
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                skipped.add(id(first.value))
    return [
        Named(n.value, "path", f"{rel}:{n.lineno}")
        for n in ast.walk(tree)
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in skipped
        and PATH_STRING.fullmatch(n.value) and n.value.split("::", 1)[0] in modules
    ]


def filter_names(text: str, where: str, modules: frozenset[str]) -> list[Named]:
    """The regex, exact and path terms of one nextest filter expression."""
    found = [Named(m.group(1), "regex", where) for m in REGEX_FILTER.finditer(text)]
    found += [Named(m.group(1), "exact", where) for m in EXACT_FILTER.finditer(text)]
    found += [Named(m.group(1), "substr", where) for m in SUBSTR_FILTER.finditer(text)]
    rest = EXACT_FILTER.sub("", REGEX_FILTER.sub("", text))
    return found + [Named(m.group(1), "path", where) for m in PATH_TOKEN.finditer(rest) if m.group(1).split("::", 1)[0] in modules]


def toml_names(text: str, rel: str, modules: frozenset[str]) -> list[Named]:
    """Every filter term of the nextest config's profile and override filters."""
    found: list[Named] = []
    def walk(node: object) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "filter" and isinstance(value, str):
                    found.extend(filter_names(value, rel, modules))
                else:
                    walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)
    walk(tomllib.loads(text))
    return found


def shell_names(text: str, rel: str, modules: frozenset[str]) -> list[Named]:
    """Every nextest filter term and every `cargo test --test X name` positional filter of a workflow or Makefile line."""
    found: list[Named] = []
    for no, line in enumerate(text.splitlines(), 1):
        where = f"{rel}:{no}"
        found += [n._replace(where=where) for n in filter_names(line, rel, modules)]
        found += [Named(m.group(2), "substr", where, " ".join(m.group(1).replace("--test", "").split())) for m in CARGO_TEST.finditer(line)]
    return found


def ledger_names(doc: object, rel: str) -> list[Named]:
    """Every test a ledger holds under a `test:` key or a `cells:` list; a prose `test:` value yields each name token before its dash."""
    found: list[Named] = []
    if isinstance(doc, dict):
        for key, value in doc.items():
            if key == "test" and isinstance(value, str):
                found += [Named(t, "bare", rel) for t in ([value] if re.fullmatch(r"\w+", value) else NAME_TOKEN.findall(value.split(PROSE_DASH)[0]))]
            elif key == "cells" and isinstance(value, list):
                found += [Named(c.removeprefix(LIB_PREFIX), "bare", rel) for c in value if isinstance(c, str) and "::" not in c]
            else:
                found += ledger_names(value, rel)
    elif isinstance(doc, list):
        for item in doc:
            found += ledger_names(item, rel)
    return found


def named(root: Path, modules: frozenset[str]) -> list[Named]:
    """Every name the tracked files read as a test."""
    found: list[Named] = []
    for path in tracked(root, "dev/", ".github/", "docs/", "Makefile", NEXTEST_CONFIG):
        rel = path.relative_to(root).as_posix()
        if rel == NEXTEST_CONFIG:
            found += toml_names(path.read_text(), rel, modules)
        elif rel.endswith(".py") and rel.startswith(PYTHON_ROOTS):
            found += python_names(path, rel, modules)
        elif rel.endswith((".yaml", ".yml")) and Path(rel).parent.as_posix() in LEDGER_DIRS:
            found += ledger_names(yaml.safe_load(path.read_text()), rel)
        elif rel.startswith(SHELL_ROOTS) and (rel == "Makefile" or rel.endswith((".yml", ".yaml"))):
            found += shell_names(path.read_text(), rel, modules)
    return found


def fuzz_targets(root: Path) -> frozenset[str]:
    """The names of the cargo-fuzz targets, which `cargo nextest list` does not hold."""
    return frozenset(p.stem for p in (root / FUZZ_TARGETS).glob("*.rs"))


def gated_tests(root: Path) -> frozenset[str]:
    """The `#[test]` fns that a `#[cfg(...)]` other than `test` keeps out of this host's listing."""
    return frozenset(m.group(1) for p in (root / "tests").rglob("*.rs") for m in GATED_TEST.finditer(p.read_text()))


def variants(root: Path) -> frozenset[str]:
    """The engine and state-backend names the product's own key and label tables spell: the only `::variant` tails of a generated family."""
    return frozenset(m.group(1) for f in VARIANT_FILES for m in VARIANT_ARM.finditer((root / f).read_text()))


def bases(n: Named, tests: collections.Counter[str], tails: frozenset[str]) -> set[tuple[str, ...]]:
    """The distinct tests the name selects, a generated `name::variant` family counting as its one `name`."""
    found: set[tuple[str, ...]] = set()
    for t in tests:
        parts = tuple(t.split("::"))
        if n.form in ("path", "substr") and n.text in t:
            found.add(parts)
        elif n.form == "exact" and n.text == t:
            found.add(parts)
        elif n.form == "regex" and re.search(n.text, t):
            found.add(parts)
        elif n.form == "bare":
            for cut in (len(parts), len(parts) - 1):
                if parts[cut - 1:cut] == (n.text,) and (cut == len(parts) or parts[-1] in tails):
                    found.add(parts[:cut])
    return found


def problems(names: list[Named], tests: collections.Counter[str], outside: dict[str, frozenset[str]], binaries: dict[str, collections.Counter[str]]) -> list[str]:
    """One line per name that selects no test, or a bare name that selects more than one."""
    out = []
    for n in names:
        pool = sum((binaries.get(b, collections.Counter()) for b in n.scope.split()), collections.Counter()) if n.scope else tests
        count = len(bases(n, pool, outside["variants"]))
        known = n.form == "bare" and (n.text in outside["gated"] or (n.where == FUZZ_LEDGER and n.text in outside["fuzz"]))
        if count == 0 and not known:
            out.append(f"{n.where}: `{n.text}` ({n.form}{' in ' + n.scope if n.scope else ''}) selects no test")
        elif count > 1 and n.form == "bare":
            out.append(f"{n.where}: `{n.text}` ({n.form}) selects {count} tests")
    return out


def check(root: Path, doc: dict) -> tuple[list[str], int]:
    """The problems of every name read under `root` against the listing `doc`, and how many names were read."""
    tests = parse_listing(doc)
    if sum(tests.values()) < MIN_TESTS:
        return [f"the listing holds {sum(tests.values())} tests, fewer than the floor {MIN_TESTS}: it was not read whole"], 0
    names = named(root, test_modules(doc))
    outside = {"gated": gated_tests(root), "fuzz": fuzz_targets(root), "variants": variants(root)}
    return problems(names, tests, outside, binary_tests(doc)), len(names)


def main(argv: list[str]) -> int:
    """Print the problems of the tree's named tests; exit 1 when there is one."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--listing", type=Path, help="the JSON of `cargo nextest list --message-format json`, instead of running it")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args(argv)
    if args.self_test:
        return self_test()
    try:
        doc = json.loads(args.listing.read_text()) if args.listing else listing_doc()
    except RuntimeError as e:
        print(f"named cells: {e}", file=sys.stderr)
        return 1
    bad, count = check(ROOT, doc)
    for line in bad:
        print(f"named cells: {line}")
    print(f"named cells: {count} names read, {len(bad)} problem(s)")
    return 1 if bad else 0


def self_test() -> int:
    """Each shape of dangling name goes RED, each resolving shape stays green, and a short listing is refused."""
    cases = {"live_m::t%d_pg" % i: {} for i in range(MIN_TESTS)}
    cases.update({"live_m::real_cell_pg": {}, "live_m::twin": {}, "live_n::twin": {}, "live_m::stem_a": {}, "live_m::gen_cell::pg": {}})
    doc = {"rust-suites": {"b::live_suite": {"kind": "test", "binary-name": "live_suite", "testcases": cases}, "b": {"kind": "lib", "binary-name": "b", "testcases": {"config::a_lib_cell": {}}}}}
    files = {
        "dev/ok.py": 'A = "live_m::real_cell_pg"\nB = "live_m::stem_"\nC = "live_m::"\nD = "unknown_mod::nothing_here"\n\n\ndef f():\n    assert g("live_m::in_an_assertion")\n',
        "dev/dangling.py": 'X = "live_m::helper_not_a_test"\n',
        "dev/stem.py": 'X = "live_m::no_stem_"\n',
        "docs/m.yaml": "scenarios:\n  - { id: a, test: real_cell_pg }\n  - { id: b, test: gen_cell }\n  - { id: c, test: lib_cell_a }\n"
        "  - { id: d, test: twin }\n  - { id: m, test: live_m }\n  - { id: e, test: helper_only }\n  - { id: f, test: a_lib_cell }\n  - { id: g, test: 'real_cell_pg and one_more_cell_name — read_csv_auto here' }\n",
        ".config/nextest.toml": "[profile.default]\nfilter = 'test(/^live_m::t1_/) or test(/^live_zzz/) or test(=live_m::real_cell_pg) or test(=live_m::real_cell)'\n",
        ".github/workflows/w.yml": "run: cargo nextest run -E 'test(live_m::stem_) or test(live_m::missing_stem_) or test(real_cell) or test(missing_bare_term)'\n",
        "tests/t.rs": "#[cfg(target_os = \"linux\")]\n#[test]\nfn lib_cell_a() {}\n",
        "fuzz/fuzz_targets/f.rs": "",
        "crates/rivet-core/src/engine.rs": 'match self {\n    Self::Pg => "pg",\n}\n',
        "tests/common/state_db.rs": "",
        "Makefile": "t:\n\tcargo test --test live_suite real_cell_pg -- --ignored\n\tcargo test --test live_suite missing_make_cell\n\tcargo test --test live_suite -- --ignored\n",
    }
    want = {
        "dev/dangling.py:1: `live_m::helper_not_a_test` (path) selects no test",
        "dev/stem.py:1: `live_m::no_stem_` (path) selects no test",
        "docs/m.yaml: `twin` (bare) selects 2 tests",
        "docs/m.yaml: `live_m` (bare) selects no test",
        ".github/workflows/w.yml:1: `missing_bare_term` (substr) selects no test",
        "Makefile:3: `missing_make_cell` (substr in live_suite) selects no test",
        "docs/m.yaml: `helper_only` (bare) selects no test",
        "docs/m.yaml: `one_more_cell_name` (bare) selects no test",
        ".config/nextest.toml: `^live_zzz` (regex) selects no test",
        ".config/nextest.toml: `live_m::real_cell` (exact) selects no test",
        ".github/workflows/w.yml:1: `live_m::missing_stem_` (path) selects no test",
    }
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for rel, text in files.items():
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text(text)
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        subprocess.run(["git", "add", "-A"], cwd=root, check=True)
        bad, count = check(root, doc)
        short, _ = check(root, {"rust-suites": {"b": {"kind": "test", "binary-name": "b", "testcases": {"m::a": {}}}}})
    assert set(bad) == want and len(bad) == len(want), sorted(set(bad) ^ want)
    assert count == 23, count
    assert len(short) == 1 and "fewer than the floor" in short[0], short
    print(f"named cells self-test: {len(bad)} dangling shapes caught over {count} names, a short listing refused")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
