#!/usr/bin/env python3
"""Reachability of dev/ code: a Python module no entry point reaches, or a top-level def nothing names, fails unless the ledger carries it.

    dev_reach.py [check] [--no-expiry]   grade the tree against dev_reach_ledger.toml; exit 1 on any problem
    dev_reach.py list      print every module that is not reached and every dead function
    dev_reach.py --self-test

`--no-expiry` grades the shape and the 180-day horizon of a ledger row but not whether its review date has passed (CI);
`make pr-ready` and the nightly gate read the clock.

Entry points (ROOT_GLOBS) are the Makefile, workflows and actions, hooks, build and test config, scripts, Rust sources and
tests, and pr_ready.py; what they reach is computed, never listed.
A file is reached when a reached file names its repo path, a unique tail of it, its dotted module, or imports it (ast).
Comments and docstrings, and markdown, are never an edge: prose is not automation.
A module only .github/scripts/gate_self_tests.py runs (through its own listing) is "self-tested only": not reached, still needs a row.
"""

from __future__ import annotations

import ast
import collections
import contextlib
import datetime as dt
import fnmatch
import importlib.util
import io
import posixpath
import re
import subprocess
import sys
import tempfile
import tokenize
import tomllib
from pathlib import Path

if __package__:
    from . import review_dates
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import review_dates  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
LEDGER = "dev/pytools/dev_reach_ledger.toml"
GIT = "/usr/bin/git" if Path("/usr/bin/git").exists() else "git"
SCOPE = "dev/"
NEVER_SCANNED = ("*.md", LEDGER)
GATE_SELF_TESTS = ".github/scripts/gate_self_tests.py"
ROOT_GLOBS = (
    "Makefile", ".github/*", ".githooks/*", "pyproject.toml", "docker-compose.yaml", "Dockerfile", "build.rs",
    ".config/nextest.toml", ".cargo/mutants.toml", "scripts/*", "tests/*.rs", "src/*.rs",
)
NAMED_IN = (".py", ".sh", ".rs", ".yml", ".yaml", ".toml")
NAMED_IN_FILES = ("Makefile", ".githooks/*")
KINDS = ("manual", "dead")
FIELDS = ("path", "name", "kind", "reason", "runner", "review")
REQUIRED = ("path", "kind", "reason", "runner", "review")
DATED = re.compile(r"^\d{4}-\d{2}-\d{2}: \S")
TOKEN = re.compile(r"[\w./-]+")
DEF = re.compile(r"^[ \t]*(?:async[ \t]+)?def[ \t]+(\w+)", re.M)
WORD = re.compile(r"\w+")
RUST_PROSE = re.compile(r'r(#*)"[\s\S]*?"\1|"(?:\\[\s\S]|[^"\\])*"|\'(?:\\[^\']*|[^\'\\])\'|(//[^\n]*|/\*[\s\S]*?\*/)')
HASH_COMMENT = re.compile(r"(?m)^[ \t]*#[^\n]*")


def tracked(root: Path) -> list[str]:
    """Every tracked path under `root`."""
    out = subprocess.run([GIT, "ls-files", "-z"], cwd=root, capture_output=True, check=True).stdout
    return [p for p in out.decode().split("\0") if p]


def blanked(text: str, spans: list[tuple[int, int, int, int]]) -> str:
    """`text` without the (start row, start col, end row, end col) spans; rows count from 1."""
    starts = [0]
    for line in text.splitlines(keepends=True):
        starts.append(starts[-1] + len(line))
    out, at = [], 0
    for r1, c1, r2, c2 in sorted(spans):
        out.append(text[at:starts[r1 - 1] + c1])
        at = starts[r2 - 1] + c2
    out.append(text[at:])
    return " ".join(out)


def python_code(text: str) -> str:
    """Python source without comments and without statement-level string literals (docstrings); empty when it does not tokenize."""
    spans: list[tuple[int, int, int, int]] = []
    stmt: list[tokenize.TokenInfo] = []
    try:
        for tok in tokenize.generate_tokens(io.StringIO(text).readline):
            if tok.type == tokenize.COMMENT:
                spans.append((*tok.start, *tok.end))
            elif tok.type == tokenize.NEWLINE:
                if stmt and all(t.type == tokenize.STRING for t in stmt):
                    spans += [(*t.start, *t.end) for t in stmt]
                stmt = []
            elif tok.type not in (tokenize.NL, tokenize.INDENT, tokenize.DEDENT):
                stmt.append(tok)
    except (tokenize.TokenError, SyntaxError):
        return ""
    return blanked(text, spans)


def code_text(path: str, text: str) -> str:
    """`text` of `path` without its comments and docstrings, by the file's own comment syntax."""
    if path.endswith(".py"):
        return python_code(text)
    if path.endswith(".rs"):
        return RUST_PROSE.sub(lambda m: m.group(0) if m.group(2) is None else " ", text)
    return HASH_COMMENT.sub("", text)


class Tree:
    """The tracked files of a checkout: paths, lazily read text, and the lookup tables the edges are resolved against."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.paths = tracked(root)
        self.dev = [p for p in self.paths if p.startswith(SCOPE)]
        self.dev_set = set(self.dev)
        self._text: dict[str, str | None] = {}
        self._code: dict[str, str | None] = {}
        self.tails = self._unique_tails()
        self.modules = self._modules()

    def text(self, path: str) -> str | None:
        """The decoded text of `path`, or None for a file that is not UTF-8 text."""
        if path not in self._text:
            try:
                self._text[path] = (self.root / path).read_text()
            except (OSError, UnicodeDecodeError):
                self._text[path] = None
        return self._text[path]

    def code(self, path: str) -> str | None:
        """`text(path)` without comments and docstrings."""
        if path not in self._code:
            text = self.text(path)
            self._code[path] = None if text is None else code_text(path, text)
        return self._code[path]

    def _unique_tails(self) -> dict[str, str]:
        """Every `/`-tail of a dev path that belongs to exactly one dev file."""
        owners: dict[str, set[str]] = collections.defaultdict(set)
        for p in self.dev:
            parts = p.split("/")
            for i in range(len(parts)):
                owners["/".join(parts[i:])].add(p)
        return {tail: next(iter(o)) for tail, o in owners.items() if len(o) == 1}

    def _modules(self) -> dict[str, list[str]]:
        """Dotted module name -> the files it runs: the module file, or a package's __init__ and __main__."""
        mods: dict[str, list[str]] = collections.defaultdict(list)
        for p in self.dev:
            if not p.endswith(".py"):
                continue
            parts = p[:-3].split("/")
            if not all(part.isidentifier() for part in parts):
                continue
            pkg = parts[-1] in ("__init__", "__main__")
            mods[".".join(parts[:-1] if pkg else parts)].append(p)
        return mods


def is_root(path: str) -> bool:
    """An entry point: a tracked file matching ROOT_GLOBS."""
    return any(fnmatch.fnmatch(path, g) for g in ROOT_GLOBS)


def module_files(tree: Tree, dotted: str) -> list[str]:
    """The files of the longest dotted prefix of `dotted` that is a module."""
    parts = dotted.split(".")
    for n in range(len(parts), 0, -1):
        got = tree.modules.get(".".join(parts[:n]))
        if got:
            return got
    return []


def text_edges(tree: Tree, path: str, text: str) -> set[str]:
    """Dev files `text` names: by a unique tail of the repo path, a path relative to `path`, or a dotted module."""
    out: set[str] = set()
    here = posixpath.dirname(path)
    for raw in set(TOKEN.findall(text)):
        token = raw.strip("./-")
        if not token:
            continue
        if "/" not in token and "." in token:
            out.update(module_files(tree, token))
        parts = token.split("/")
        for i in range(len(parts)):
            tail = "/".join(parts[i:])
            if tail in tree.tails:
                out.add(tree.tails[tail])
        rel = posixpath.normpath(posixpath.join(here, raw))
        if rel in tree.dev_set:
            out.add(rel)
    return out


def package_of(path: str) -> list[str]:
    """The package parts of the module at `path`."""
    parts = path[:-3].split("/")
    return parts[:-1]


def import_edges(tree: Tree, path: str, source: str) -> set[str]:
    """Dev files a Python source imports: absolute, relative, or a bare sibling name (the sys.path idiom)."""
    try:
        mod = ast.parse(source)
    except SyntaxError:
        return set()
    out: set[str] = set()
    here = posixpath.dirname(path)
    for node in ast.walk(mod):
        names: list[str] = []
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = ".".join(package_of(path)[: len(package_of(path)) - node.level + 1]) if node.level else ""
            head = ".".join(x for x in (base, node.module or "") if x)
            names = [head] + [f"{head}.{a.name}" if head else a.name for a in node.names]
        for name in names:
            out.update(module_files(tree, name))
            first = name.split(".")[0]
            for cand in (f"{here}/{first}.py", f"{here}/{first}/__init__.py"):
                if cand in tree.dev_set:
                    out.add(cand)
    return out


def selftest_files(tree: Tree) -> list[str]:
    """The files the tree's own gate_self_tests.py would run with `--self-test`, by its own listing."""
    script = tree.root / GATE_SELF_TESTS
    if not script.exists():
        return []
    spec = importlib.util.spec_from_file_location("gate_self_tests_of_tree", script)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"{GATE_SELF_TESTS} cannot be loaded")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return sorted(name for name, _ in mod.discovered(tree.root))


def reached(tree: Tree, start: list[str] | None = None) -> set[str]:
    """The dev files reachable from `start` (default the entry points), by fixpoint."""
    work = list(start) if start is not None else [p for p in tree.paths if is_root(p)]
    queued = set(work)
    seen = {p for p in work if p in tree.dev_set}
    while work:
        path = work.pop()
        text = tree.code(path)
        if text is None or any(fnmatch.fnmatch(path, g) for g in NEVER_SCANNED):
            continue
        found = text_edges(tree, path, text)
        if path.endswith(".py"):
            found |= import_edges(tree, path, tree.text(path) or "")
        for nxt in found:
            seen.add(nxt)
            if nxt not in queued:
                queued.add(nxt)
                work.append(nxt)
    return seen


def modules_of(tree: Tree) -> list[str]:
    """The checked units: every tracked dev Python file but the package markers."""
    return [p for p in tree.dev if p.endswith(".py") and posixpath.basename(p) != "__init__.py"]


def is_named_in(path: str) -> bool:
    """A file whose text counts as naming a function."""
    return path.endswith(NAMED_IN) or any(fnmatch.fnmatch(path, g) for g in NAMED_IN_FILES)


def name_counts(tree: Tree) -> tuple[collections.Counter, collections.Counter]:
    """(word counts over every code file bar the ledger, `def NAME` counts over the Python files)."""
    words: collections.Counter = collections.Counter()
    defs: collections.Counter = collections.Counter()
    for p in tree.paths:
        if p == LEDGER or not is_named_in(p) or (text := tree.code(p)) is None:
            continue
        words.update(WORD.findall(text))
        if p.endswith(".py"):
            defs.update(DEF.findall(text))
    return words, defs


def dead_functions(tree: Tree, live: set[str]) -> list[tuple[str, str, int]]:
    """(path, name, line) of every top-level def of a reached module that no file names except its own `def`."""
    words, defs = name_counts(tree)
    out = []
    for path in sorted(live & set(modules_of(tree))):
        try:
            body = ast.parse(tree.text(path) or "").body
        except SyntaxError:
            continue
        for node in body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and not node.name.startswith("__") and words[node.name] == defs[node.name]:
                out.append((path, node.name, node.lineno))
    return out


def load_rows(root: Path) -> list[dict]:
    """The ledger rows of `root`; a missing ledger is an empty one."""
    path = root / LEDGER
    return tomllib.loads(path.read_text()).get("row", []) if path.exists() else []


def row_key(row: dict) -> tuple[str, str]:
    """(path, function name or "") of a ledger row."""
    return str(row.get("path", "")), str(row.get("name", ""))


def row_problems(row: dict, today: dt.date, expiry: bool = True) -> list[str]:
    """Shape and date problems of one ledger row; `expiry` also fails a review date that has passed."""
    where = "::".join(x for x in row_key(row) if x) or "<row>"
    out = [f"{LEDGER}: {where}: unknown field `{k}`" for k in row if k not in FIELDS]
    out += [f"{LEDGER}: {where}: missing `{k}`" for k in REQUIRED if not isinstance(row.get(k), str) or not row[k].strip()]
    if out:
        return out
    if row["kind"] not in KINDS:
        out.append(f"{LEDGER}: {where}: kind `{row['kind']}` is not one of {', '.join(KINDS)}")
    if not DATED.match(row["reason"]):
        out.append(f"{LEDGER}: {where}: reason must start `YYYY-MM-DD: `")
    why = review_dates.date_problem(row["review"], today, expiry)
    if why:
        out.append(f"{LEDGER}: {where}: {why}")
    return out


def stale_problems(row: dict, tree: Tree, live: set[str], dead: set[tuple[str, str]]) -> list[str]:
    """Why a well-formed ledger row no longer holds: its file is gone, now reached, or its def is named or gone."""
    path, name = row_key(row)
    where = f"{path}::{name}" if name else path
    if path not in tree.dev_set:
        return [f"{LEDGER}: {where}: stale, the file no longer exists (delete the row)"]
    if name:
        if (path, name) not in dead:
            return [f"{LEDGER}: {where}: stale, the def is gone, or is named outside its definition now (delete the row)"]
        return []
    if path not in modules_of(tree):
        return [f"{LEDGER}: {where}: not a dev/ Python module (delete the row)"]
    if path in live:
        return [f"{LEDGER}: {where}: stale, an entry point reaches it now (delete the row)"]
    return []


def grade(path: str, tested: set[str]) -> str:
    """How a module no entry point reaches is called: run only by the CI self-tests, or run by nothing."""
    return "self-tested only" if path in tested else "unreached"


def problems(root: Path, today: dt.date, expiry: bool = True) -> tuple[list[str], str]:
    """Every problem of `root` against its ledger, and a one-line count; `expiry` also fails a row whose review date has passed."""
    tree = Tree(root)
    live = reached(tree)
    tested = reached(tree, selftest_files(tree))
    units = modules_of(tree)
    dead = dead_functions(tree, live)
    rows = load_rows(root)
    dead_keys = {(p, n) for p, n, _ in dead}
    bad: list[str] = []
    seen: set[tuple[str, str]] = set()
    for row in rows:
        shape = row_problems(row, today, expiry)
        bad += shape
        if shape:
            continue
        if row_key(row) in seen:
            bad.append(f"{LEDGER}: {'::'.join(x for x in row_key(row) if x)}: duplicate row")
        seen.add(row_key(row))
        bad += stale_problems(row, tree, live, dead_keys)
    bad += [f"{p}: {grade(p, tested)}, no entry point reaches it (call it from one, delete it, or add a dated ledger row)" for p in units if p not in live and (p, "") not in seen]
    bad += [f"{p}:{line}: def {n} is named nowhere else (use it, delete it, or add a dated ledger row)" for p, n, line in dead if (p, n) not in seen]
    only_tested = sum(1 for p in units if p not in live and p in tested)
    unreached = sum(1 for p in units if p not in live) - only_tested
    return bad, f"{len(units)} modules, {len(units) - unreached - only_tested} reached, {only_tested} self-tested only, {unreached} unreached, {len(dead)} dead defs, {len(rows)} ledger rows"


def check(root: Path = ROOT, today: dt.date | None = None, expiry: bool = True) -> int:
    """Print the problems and the count; 1 when any."""
    bad, counted = problems(root, today or dt.date.today(), expiry)
    for b in bad:
        print(f"DEV REACH: {b}", file=sys.stderr)
    print(f"dev reach: {counted}; {len(bad)} problem(s)")
    return 1 if bad else 0


def listing(root: Path = ROOT) -> int:
    """Print the unreached modules and the dead defs of `root`."""
    tree = Tree(root)
    live = reached(tree)
    tested = reached(tree, selftest_files(tree))
    for p in modules_of(tree):
        if p not in live:
            print(f"module {p} ({grade(p, tested)})")
    for p, n, line in dead_functions(tree, live):
        print(f"def {p}:{line} {n}")
    return 0


def row_text(path: str, name: str = "", kind: str = "manual", review: str = "2026-12-14") -> str:
    """One ledger row in TOML."""
    lines = ["[[row]]", f'path = "{path}"'] + ([f'name = "{name}"'] if name else [])
    return "\n".join(lines + [f'kind = "{kind}"', 'reason = "2026-12-07: a fixture row"', 'runner = "a person, by hand"', f'review = "{review}"', ""])


def crafted(files: dict[str, str], parent: Path) -> Path:
    """A git tree of `files` in a new dir under `parent`."""
    root = Path(tempfile.mkdtemp(prefix="tree-", dir=parent))
    for rel, text in files.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text)
    subprocess.run([GIT, "init", "-q"], cwd=root, check=True)
    subprocess.run([GIT, "add", "-A"], cwd=root, check=True)
    return root


def self_test() -> int:
    """Each failure branch goes RED on the tree it exists for and GREEN on its near miss."""
    today = dt.date(2026, 12, 7)
    scratch = tempfile.TemporaryDirectory(prefix="dev-reach-")
    base = {
        "Makefile": "t:\n\tpython3 -m dev.pytools.a\n",
        "dev/__init__.py": "",
        "dev/pytools/__init__.py": "",
        "dev/pytools/a.py": "from . import b\n\n\ndef main():\n    return b.helper()\n\n\nif __name__ == '__main__':\n    main()\n",
        "dev/pytools/b.py": "def helper():\n    return 1\n",
    }
    orphan = {"dev/pytools/c.py": "def run():\n    return 2\n\n\nrun()\n"}

    def graded(files: dict[str, str], ledger: str = "", expiry: bool = True) -> list[str]:
        tree = crafted({**files, **({LEDGER: ledger} if ledger else {})}, Path(scratch.name))
        return problems(tree, today, expiry)[0]

    def counts(files: dict[str, str]) -> str:
        return problems(crafted(files, Path(scratch.name)), today)[1]

    def red(files: dict[str, str], needle: str, ledger: str = "", expiry: bool = True) -> None:
        got = graded(files, ledger, expiry)
        assert any(needle in b for b in got), f"want a problem naming {needle!r}, got {got}"

    def lacks(files: dict[str, str], needle: str, ledger: str = "") -> None:
        got = graded(files, ledger)
        assert not any(needle in b for b in got), f"want no problem naming {needle!r}, got {got}"

    def green(files: dict[str, str], ledger: str = "", expiry: bool = True) -> None:
        got = graded(files, ledger, expiry)
        assert not got, f"want no problem, got {got}"

    def exits(args: list[str], files: dict[str, str], ledger: str = "") -> int:
        tree = crafted({**files, **({LEDGER: ledger} if ledger else {})}, Path(scratch.name))
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return main(args, tree)

    green(base)
    red({**base, **orphan}, "dev/pytools/c.py: unreached")
    green({**base, **orphan, "Makefile": base["Makefile"] + "\tpython3 dev/pytools/c.py\n"})
    green({**base, **orphan, "Makefile": base["Makefile"] + "\tpython3 -m dev.pytools.c\n"})
    green({**base, **orphan, "dev/pytools/a.py": "import c\n" + base["dev/pytools/a.py"]})
    red({**base, **orphan, "docs/guide.md": "run dev/pytools/c.py\n"}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, "dev/README.md": "run dev/pytools/c.py\n", "Makefile": base["Makefile"] + "\tcat dev/README.md\n"}, "dev/pytools/c.py: unreached")
    twins = {"dev/p/run.py": "import subprocess\nsubprocess.run(['python3', 'util.py'])\n", "dev/p/util.py": "x = 1\n", "dev/q/util.py": "y = 2\n"}
    ambiguous = {**base, **twins, "Makefile": base["Makefile"] + "\tpython3 dev/p/run.py\n"}
    red(ambiguous, "dev/q/util.py: unreached")
    lacks(ambiguous, "dev/p/util.py")
    far = {**twins, "dev/r/run.py": "import subprocess\nsubprocess.run(['python3', 'util.py'])\n", "Makefile": base["Makefile"] + "\tpython3 dev/r/run.py\n"}
    red({**base, **far}, "dev/p/util.py: unreached")
    red({**base, **far}, "dev/q/util.py: unreached")
    green({**base, **orphan, ".github/workflows/w.yml": "run: python3 dev/pytools/c.py\n"})
    mention = "python3 dev/pytools/c.py"
    red({**base, **orphan, "dev/pytools/b.py": base["dev/pytools/b.py"] + f"# {mention}\n"}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, "dev/pytools/b.py": f'"""{mention}"""\n' + base["dev/pytools/b.py"]}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, "dev/pytools/b.py": "def helper():\n    \"\"\"" + mention + "\"\"\"\n    return 1\n"}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, "dev/pytools/b.py": base["dev/pytools/b.py"] + f"x = 1  # {mention}\n"}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, ".github/workflows/w.yml": f"# {mention}\nrun: echo\n"}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, "Makefile": base["Makefile"] + f"\t# {mention}\n"}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, "src/main.rs": f"// {mention}\n/* {mention} */\nfn main() {{}}\n"}, "dev/pytools/c.py: unreached")
    green({**base, **orphan, "src/main.rs": 'fn main() { let u = "http://x"; run("dev/pytools/c.py"); }\n'})
    red({**base, **orphan, "src/main.rs": f'fn main() {{ let q = \'"\'; }} // {mention} "x"\n'}, "dev/pytools/c.py: unreached")
    green({**base, **orphan, "dev/pytools/b.py": base["dev/pytools/b.py"] + f'CMD = "{mention}"  # not a comment: a string\n'})
    red({**base, **orphan, "dev/pytools/a.py": f'x = """\n{mention}\n'}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, "dev/pytools/b.py": f'"""\nrun {mention}\n"""\n' + base["dev/pytools/b.py"]}, "dev/pytools/c.py: unreached")
    red({**base, **orphan, "dev/pytools/b.py": f'def helper():\n        return 1\n    x = "{mention}"\n'}, "dev/pytools/c.py: unreached")
    green({**base, **orphan, ".github/workflows/w.yml": f'run: echo "step #1" && {mention}\n'})
    gate = {GATE_SELF_TESTS: (ROOT / GATE_SELF_TESTS).read_text(), ".githooks/pre-commit": "#!/bin/sh\n"}
    selftested = {**gate, "dev/pytools/e.py": 'import sys\n\nimport b\n\nif sys.argv[1:] == ["--self-test"]:\n    print("ok")\n'}
    red({**base, **selftested}, "dev/pytools/e.py: self-tested only")
    assert counts({**base, **selftested}) == "3 modules, 2 reached, 1 self-tested only, 0 unreached, 0 dead defs, 0 ledger rows"
    try:
        graded({**base, GATE_SELF_TESTS: gate[GATE_SELF_TESTS]})
    except FileNotFoundError:
        pass
    else:
        raise AssertionError("a tree without a gate directory must fail, not skip it")
    red({**base, "dev/pytools/e.py": selftested["dev/pytools/e.py"]}, "dev/pytools/e.py: unreached")
    green({**base, **selftested}, row_text("dev/pytools/e.py"))
    green({**base, **selftested, "Makefile": base["Makefile"] + "\tpython3 dev/pytools/e.py\n"})
    green({**base, **orphan}, row_text("dev/pytools/c.py"))
    green({**base, **orphan, "Makefile": base["Makefile"] + f"\tcat {LEDGER}\n"}, row_text("dev/pytools/c.py"))
    red({**base, **orphan}, "has passed", row_text("dev/pytools/c.py", review="2026-12-06"))
    red({**base, **orphan}, "dev/pytools/c.py: unreached", row_text("dev/pytools/c.py", review="2026-12-06"))
    green({**base, **orphan}, row_text("dev/pytools/c.py", review="2026-12-06"), expiry=False)
    red({**base, **orphan}, "days away", row_text("dev/pytools/c.py", review="2027-12-06"), expiry=False)
    red({**base, **orphan}, "days away", row_text("dev/pytools/c.py", review="2027-12-06"))
    red({**base, "dev/pytools/b.py": base["dev/pytools/b.py"]}, "stale, an entry point reaches it", row_text("dev/pytools/b.py"))
    red(base, "the file no longer exists", row_text("dev/pytools/gone.py"))
    red({**base, **orphan}, "duplicate row", row_text("dev/pytools/c.py") + row_text("dev/pytools/c.py"))
    red({**base, **orphan}, "kind `sometimes`", row_text("dev/pytools/c.py", kind="sometimes"))
    red({**base, **orphan}, "reason must start", row_text("dev/pytools/c.py").replace("2026-12-07: ", ""))
    red({**base, **orphan}, "missing `runner`", row_text("dev/pytools/c.py").replace('runner = "a person, by hand"\n', ""))
    red({**base, **orphan}, "unknown field `why`", row_text("dev/pytools/c.py") + 'why = "x"\n')
    red({**base, "dev/data.yaml": "x: 1\n"}, "not a dev/ Python module", row_text("dev/data.yaml"))
    dead_def = {"dev/pytools/b.py": base["dev/pytools/b.py"] + "\n\ndef orphan():\n    return 3\n"}
    red({**base, **dead_def}, "dev/pytools/b.py:5: def orphan is named nowhere else")
    green({**base, **dead_def, "Makefile": base["Makefile"] + "\techo orphan\n"})
    green({**base, **dead_def}, row_text("dev/pytools/b.py", "orphan"))
    red({**base, **dead_def}, "has passed", row_text("dev/pytools/b.py", "orphan", review="2026-12-06"))
    red({**base, **dead_def, "Makefile": base["Makefile"] + "\techo orphan\n"}, "stale, the def is gone", row_text("dev/pytools/b.py", "orphan"))
    red(base, "stale, the def is gone", row_text("dev/pytools/b.py", "never_was"))
    unreached_dead = {"dev/pytools/c.py": orphan["dev/pytools/c.py"] + "\n\ndef lonely():\n    return 4\n"}
    green({**base, **unreached_dead}, row_text("dev/pytools/c.py"))
    green({**base, "dev/pytools/b.py": base["dev/pytools/b.py"] + "\n\ndef __getattr__(name):\n    return name\n"})
    green({**base, **dead_def, ".github/workflows/w.yml": "run: |\n  def orphan\n"})
    red({**base, **dead_def, "dev/pytools/a.py": "# orphan\n" + base["dev/pytools/a.py"]}, "def orphan is named nowhere else")
    red({**base, **dead_def, "dev/pytools/a.py": '"""orphan"""\n' + base["dev/pytools/a.py"]}, "def orphan is named nowhere else")
    pkg = {"dev/pk/__init__.py": "", "dev/pk/__main__.py": "x = 1\n", "Makefile": base["Makefile"] + "\tpython3 -m dev.pk\n"}
    green({**base, **pkg})
    expired = row_text("dev/pytools/c.py", review="2026-12-06")
    assert exits([], base) == 0 and exits([], {**base, **orphan}) == 1
    assert exits([], {**base, **orphan}, expired) == 1 and exits(["--no-expiry"], {**base, **orphan}, expired) == 0
    assert exits(["check", "--no-expiry"], {**base, **orphan}, expired) == 0 and exits(["list"], base) == 0
    assert exits(["--no-expiry", "list"], base) == 2 and exits(["bogus"], base) == 2
    scratch.cleanup()
    print("dev_reach self-test: ok (unreached and self-tested-only modules; comments never reach; expired, far, malformed, duplicate and stale rows; dead defs; exit codes)")
    return 0


def usage() -> int:
    """Print the module doc; exit code 2."""
    print(__doc__, file=sys.stderr)
    return 2


def main(args: list[str] | None = None, root: Path = ROOT) -> int:
    """The command line."""
    args = sys.argv[1:] if args is None else args
    if args == ["--self-test"]:
        return self_test()
    expiry = "--no-expiry" not in args
    command = [a for a in args if a != "--no-expiry"]
    if command in ([], ["check"]):
        return check(root, expiry=expiry)
    if command == ["list"] and expiry:
        return listing(root)
    return usage()


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main())
