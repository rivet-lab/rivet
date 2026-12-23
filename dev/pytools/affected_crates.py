"""The workspace packages a diff affects: a file local to a package's src, tests or benches selects that package, the packages that read it and their dependents; every other change selects every package (ADR-0044 step 8)."""

from __future__ import annotations

import argparse
import ast
import functools
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path, PurePosixPath
from typing import NamedTuple

from dev.pytools.engine_keys import source_keys

ROOT = Path(__file__).resolve().parents[2]
FORMATS = ("names", "nextest", "mutants", "hashfiles")
LITERAL = re.compile(r'"((?:[^"\\\n]|\\.)*)"')
MANIFEST_ENV = ("CARGO_MANIFEST_DIR", "CARGO_WORKSPACE_DIR")
MANIFEST_PATH = re.compile(
    r'(?:std::path::)?(?:Path::new|PathBuf::from)\(\s*env!\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*,?\s*\)(?P<joins>(?:\s*\.join\(\s*(?:"[^"\\\n]*"|[A-Z][A-Z0-9_]*)\s*,?\s*\))*)'
    r'|concat!\(\s*env!\(\s*"CARGO_MANIFEST_DIR"\s*\)\s*,\s*"(?P<concat>[^"\\\n]*)"\s*,?\s*\)'
    r'|format!\(\s*"\{\}(?P<format>/[^"\\\n]*)"\s*,\s*env!\(\s*"CARGO_MANIFEST_DIR"\s*\)'
)
CLIMB = r"\s*\.(?:parent|ancestors)\("
BOUND = re.compile(r"\blet (?:mut )?(\w+)(?:\s*:[^=;]*)?\s*=\s*$")
JOINED = re.compile(r'\.join\(\s*(?:"([^"\\\n]*)"|([A-Z][A-Z0-9_]*))')
CONST_STR = re.compile(r'\bconst ([A-Z][A-Z0-9_]*): &(?:\'static )?str = "([^"\\\n]*)";')
WHOLE_TREE = re.compile(r'"ls-files"|\.rglob\(|os\.walk\(|\.glob\(')
LOCAL_DIRS = ("src", "tests", "benches")
ALL_DELETED = "ALL (deleted: its readers are unknown)"
ALL_OUTSIDE = "ALL (outside every package)"
ALL_UNPROVEN = "ALL (not under its package's src, tests or benches)"

Git = Callable[[list[str]], str]


class Workspace(NamedTuple):
    """The members, the paths each one owns, what each one depends on, the repo paths each one reads, and the dirs of each one where a change is local to it."""

    regions: dict[str, set[str]]
    deps: dict[str, set[str]]
    reads: dict[str, set[str]]
    zones: dict[str, set[str]]


def shell(argv: list[str], cwd: Path = ROOT) -> str:
    """Run `argv` in `cwd` and return its stdout; a failure raises."""
    return subprocess.run(argv, cwd=cwd, check=True, capture_output=True, text=True).stdout


def under(path: str, prefix: str) -> bool:
    """`path` is `prefix` or lies inside the directory `prefix`; `.` holds every path."""
    return prefix == "." or path == prefix or path.startswith(prefix + "/")


def regions_of(packages: list[dict], root: Path) -> dict[str, set[str]]:
    """Each member's owned paths: its manifest dir, or, for a member whose dir holds another member, its targets' source dirs and files."""
    dirs = {p["name"]: Path(p["manifest_path"]).parent.relative_to(root).as_posix() for p in packages}
    out: dict[str, set[str]] = {}
    for p in packages:
        d = dirs[p["name"]]
        if not any(o != p["name"] and under(od, d) for o, od in dirs.items()):
            out[p["name"]] = {d}
            continue
        owned = set()
        for t in p["targets"]:
            src = Path(t["src_path"]).relative_to(root)
            owned.add(src.as_posix() if src.parent.as_posix() == d else src.parent.as_posix())
        out[p["name"]] = owned
    return out


PATH_CALL = re.compile(r'(?:\.join|Path::new|PathBuf::from|File::open|read_to_string|read_dir|read|metadata|canonicalize|exists|is_file|is_dir|current_dir|include_str!|include_bytes!|include!)\(\s*&?\s*("(?:[^"\\\n]|\\.)*")\s*\)')
SHIFT = re.compile(r"(?:\.\.?/?)+")
MODULE = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+")
FILE_LIKE = re.compile(r"[^/]*\.\w+")


def path_shaped(lit: str) -> bool:
    """`lit` names more than one path segment or a file with an extension, so it is a path wherever it appears."""
    return "/" in lit.strip("/") or bool(FILE_LIKE.fullmatch(lit))


def placeholder_free(lit: str) -> str:
    """`lit` cut before its first `{` placeholder, whole segments only, and without a leading `/`."""
    head = lit.split("{")[0]
    if "{" in lit and not head.endswith("/"):
        head = head.rpartition("/")[0]
    return head.strip("/")


def resolved(lit: str, bases: Iterable[Path], root: Path) -> set[str]:
    """The existing repo paths `lit` names from any of `bases`, or the `.py` file or package a dotted module name names; the root is `.`."""
    rel = placeholder_free(lit)
    out = set()
    for base in bases:
        for cand in ({rel, rel.replace(".", "/") + ".py", rel.replace(".", "/")} if MODULE.fullmatch(rel) else {rel}):
            q = Path(os.path.normpath(base / cand)) if cand else base
            if cand and q.exists() and q.is_relative_to(root):
                out.add(q.relative_to(root).as_posix())
    return out


def literals(text: str) -> tuple[set[str], set[str]]:
    """`(string literals, the ones that are the argument of a path-taking call or macro)` in Rust `text`; a literal with whitespace is not a path."""
    def unquote(raw: str) -> str:
        """The literal's text without its quotes."""
        return raw[1:-1]

    called = {unquote(m) for m in PATH_CALL.findall(text)}
    every = {m for line in text.splitlines() for m in LITERAL.findall(line)} | set(LITERAL.findall(text))
    return {x for x in every if x and not any(c.isspace() for c in x)}, {x for x in called if x and not any(c.isspace() for c in x)}


def python_reads(files: Iterable[str], root: Path) -> set[str]:
    """The repo files the Python `files` import and the repo paths their string literals name, followed through the imports."""
    out: set[str] = set()
    todo = list(files)
    while todo:
        rel = todo.pop()
        path = root / rel
        if rel in out or not path.is_file() or path.suffix != ".py":
            continue
        out.add(rel)
        text = path.read_text(errors="replace")
        if WHOLE_TREE.search(text):
            out.add(".")
        try:
            tree = ast.parse(text)
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                names = [node.module] + [f"{node.module}.{a.name}" for a in node.names]
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and path_shaped(node.value) and not any(c.isspace() for c in node.value):
                names = [node.value]
            for n in names:
                for hit in resolved(n, (root, path.parent), root):
                    out.add(hit)
                    todo.append(hit)
    return out


def manifest_reads(text: str, manifest: Path, root: Path) -> tuple[set[str], str]:
    """`(the repo paths `text` builds from the manifest dir, `text` without those expressions)`: each path is the literal prefix of the expression, a dir that stands for all it holds, and `.` when it reaches the root or a mention of the manifest dir has another shape."""
    consts = dict(CONST_STR.findall(text))
    out: set[str] = set()

    def note(m: re.Match) -> str:
        """Record the prefix one expression names and drop the expression."""
        parts = [m["concat"] or placeholder_free(m["format"] or "")]
        for lit, name in JOINED.findall(m["joins"] or ""):
            if name and name not in consts:
                break
            parts.append(consts[name] if name else lit)
        bound = BOUND.search(text, 0, m.start())
        if re.compile(CLIMB).match(text, m.end()) or (bound and re.search(rf"\b{bound[1]}{CLIMB}", text[m.end():].split("fn ")[0])):
            out.add(".")
        q = Path(os.path.normpath("/".join([str(manifest), *parts])))
        out.add(q.relative_to(root).as_posix() if q.is_relative_to(root) else ".")
        return ""

    rest = MANIFEST_PATH.sub(note, text)
    if any(e in rest for e in MANIFEST_ENV):
        out.add(".")
    return out, rest


def reads_of(package: dict, owned: set[str], root: Path) -> set[str]:
    """The repo paths the member's Rust sources open: path arguments and path-shaped literals resolved from the manifest dir and from the dirs a `..` literal in the file reaches, `include_*!` paths from the file, the paths built from the manifest dir, dotted Python modules, what the Python files read, and `.` for a file that lists the whole tree."""
    manifest = Path(package["manifest_path"]).parent
    out: set[str] = set()
    for own in owned:
        start = root / own
        files = [start] if start.is_file() else start.rglob("*.rs")
        for f in files:
            if f.suffix != ".rs" or not f.is_file():
                continue
            built, text = manifest_reads(f.read_text(errors="replace"), manifest, root)
            out |= built
            every, called = literals(text)
            if WHOLE_TREE.search(text):
                out.add(".")
            bases = [manifest, *(Path(os.path.normpath(manifest / x)) for x in every if x.strip("/") and SHIFT.fullmatch(x))]
            for lit in every:
                if lit in called or path_shaped(lit) or MODULE.fullmatch(lit):
                    out |= resolved(lit, (f.parent, *bases) if lit in called else bases, root)
    return out | python_reads({r for r in out if r.endswith(".py")}, root)


def zones_of(regions: dict[str, set[str]], root: Path) -> dict[str, set[str]]:
    """Each member's `src`, `tests` and `benches` dirs, the only places where a change is local to the member."""
    out: dict[str, set[str]] = {}
    for name, rs in regions.items():
        zone: set[str] = set()
        for r in rs:
            if PurePosixPath(r).name in LOCAL_DIRS:
                zone.add(r)
            elif (root / r).is_dir():
                zone |= {d if r == "." else f"{r}/{d}" for d in LOCAL_DIRS}
        out[name] = zone
    return out


def workspace(metadata: dict) -> Workspace:
    """The workspace model from `cargo metadata --no-deps` and the member sources it names."""
    root = Path(metadata["workspace_root"])
    members = set(metadata["workspace_members"])
    packages = [p for p in metadata["packages"] if p["id"] in members]
    by_dir = {Path(p["manifest_path"]).parent: p["name"] for p in packages}
    deps = {p["name"]: {by_dir[Path(d["path"])] for d in p["dependencies"] if Path(d.get("path") or "/nonexistent-dir") in by_dir} for p in packages}
    regions = regions_of(packages, root)
    reads = {p["name"]: reads_of(p, regions[p["name"]], root) for p in packages}
    return Workspace(regions, deps, reads, zones_of(regions, root))


def load_graph(at: Path = ROOT) -> Workspace:
    """The workspace model of the workspace at `at`."""
    return workspace(json.loads(shell(["cargo", "metadata", "--no-deps", "--format-version", "1"], at)))


@functools.cache
def repo_graph() -> Workspace:
    """The workspace model of this repo, read once per process."""
    return load_graph()


def owner(path: str, regions: dict[str, set[str]]) -> str | None:
    """The member owning the deepest region that holds `path`, or None when no member owns it."""
    held = [(len(PurePosixPath(r).parts), name) for name, rs in regions.items() for r in rs if under(path, r)]
    return max(held)[1] if held else None


def dependents(seeds: set[str], deps: dict[str, set[str]]) -> set[str]:
    """`seeds` and every package that depends on one of them, transitively."""
    out = set(seeds)
    while grown := {p for p, ds in deps.items() if p not in out and ds & out}:
        out |= grown
    return out


def select(changed: Iterable[str], regions: dict[str, set[str]], deps: dict[str, set[str]], reads: dict[str, set[str]], zones: dict[str, set[str]], gone: Iterable[str] = ()) -> tuple[set[str], dict[str, str]]:
    """`(selected packages, file -> its packages, or the reason it selects all)`; only a live file under its package's own src, tests or benches is narrowed, to its package and the readers of the file, and every other file selects every package."""
    why: dict[str, str] = {}
    seeds: set[str] = set()
    deleted = set(gone)
    for path in changed:
        own = owner(path, regions)
        if path in deleted:
            why[path] = ALL_DELETED
        elif own is None:
            why[path] = ALL_OUTSIDE
        elif not any(under(path, z) for z in zones.get(own, ())):
            why[path] = ALL_UNPROVEN
        else:
            hit = {own} | {p for p, rs in reads.items() if any(under(path, r) for r in rs)}
            seeds |= hit
            why[path] = ",".join(sorted(hit))
    if any(v.startswith("ALL") for v in why.values()):
        return set(regions), why
    return dependents(seeds, deps), why


def render(selected: set[str], every: set[str], fmt: str) -> str:
    """The selection as package names, nextest arguments or cargo-mutants arguments; all or none is the whole workspace."""
    names = sorted(selected)
    if fmt == "names":
        return "\n".join(names)
    if not names or selected == every:
        return "--workspace"
    flags = " ".join(f"-p {n}" for n in names)
    return flags if fmt == "nextest" else f"{flags} --test-package {','.join(names)}"


def hash_globs(regions: dict[str, set[str]], root: Path) -> list[str]:
    """The `hashFiles` patterns for every member's Rust sources, from the regions; a region that is a file is named as is."""
    return sorted({r if (root / r).is_file() else ("" if r == "." else r + "/") + "**/*.rs" for rs in regions.values() for r in rs})


def deleted_files(base: str, head: str, git: Git) -> set[str]:
    """The files the diff from the merge base of `base` and `head` deletes, a rename's old path among them."""
    merge_base = git(["merge-base", base, head]).strip()
    return {x for x in git(["diff", "--name-only", "--no-renames", "--diff-filter=D", merge_base, head]).splitlines() if x}


def changed_files(base: str, head: str, git: Git) -> list[str]:
    """The files changed between the merge base of `base` and `head`, and `head`; a rename is its two paths."""
    merge_base = git(["merge-base", base, head]).strip()
    return [x for x in git(["diff", "--name-only", "--no-renames", merge_base, head]).splitlines() if x]


def main(argv: list[str]) -> int:
    """Print the packages the diff from the merge base of `--base` to `--head` affects, in the `--format` asked for."""
    if argv == ["--self-test"]:
        return self_test()
    ap = argparse.ArgumentParser(prog="python -m dev.pytools.affected_crates", description=__doc__)
    ap.add_argument("--base", default="origin/main")
    ap.add_argument("--head", default="HEAD")
    ap.add_argument("--format", choices=FORMATS, default="names")
    ap.add_argument("--explain", action="store_true", help="print each changed file's package on stderr")
    args = ap.parse_args(argv)
    ws = repo_graph()
    if args.format == "hashfiles":
        print("\n".join(hash_globs(ws.regions, ROOT)))
        return 0
    git: Git = lambda a: shell(["git", *a])
    selected, why = select(changed_files(args.base, args.head, git), *ws, gone=deleted_files(args.base, args.head, git))
    if args.explain:
        for path, pkg in why.items():
            print(f"{path} -> {pkg}", file=sys.stderr)
    print(render(selected, set(ws.regions), args.format))
    return 0


class Grader:
    """Collects failed expectations."""

    def __init__(self) -> None:
        """No failure yet."""
        self.failed: list[str] = []

    def expect(self, name: str, got, want) -> None:
        """Record `name` as failed unless `got == want`."""
        if got != want:
            self.failed.append(f"{name}: got {got!r}, want {want!r}")


def fixture_workspace(tmp: Path, crates: dict[str, list[str]]) -> None:
    """A workspace at `tmp` whose members are `crates/*`, each depending on the packages listed for it, committed to a git repo."""
    (tmp / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/*"]\nresolver = "2"\n')
    for name, uses in crates.items():
        src = tmp / "crates" / name / "src"
        src.mkdir(parents=True, exist_ok=True)
        (src / "lib.rs").write_text("")
        lines = [f'[package]\nname = "{name}"\nversion = "0.0.0"\nedition = "2021"\n\n[dependencies]']
        lines += [f'{u} = {{ path = "../{u}" }}' for u in uses]
        (tmp / "crates" / name / "Cargo.toml").write_text("\n".join(lines) + "\n")


KNOWN_RED = "dev/release_oracle/known_red.py"


def per_engine(template: str, *, existing: bool) -> tuple[str, ...]:
    """`template` filled with each engine key the product names, only the paths that exist when `existing`."""
    paths = tuple(template.format(k) for k in source_keys())
    return tuple(x for x in paths if (ROOT / x).is_file()) if existing else paths


def engine_files(name: str) -> tuple[str, ...]:
    """Every engine's own `name`, whichever source crate and layout holds it."""
    return tuple(p.relative_to(ROOT).as_posix() for k in source_keys() for p in sorted(ROOT.glob(f"crates/rivet-source*/src/**/{k}/{name}")))


VERIFIER_ALL = (
    ".config/nextest.toml",
    "clippy.toml",
    "deny.toml",
    "Makefile",
    "docs/reference/errors.md",
    "docs/type-mapping.md",
    KNOWN_RED,
    ".cargo/mutants.toml",
    "rust-toolchain",
    "rust-toolchain.toml",
    "Cargo.lock",
    "Cargo.toml",
    ".github/workflows/ci.yml",
    ".github/workflows/mutants.yml",
)

VERIFIER_FROM_CORE = (
    "crates/rivet-core/src/scalar.rs",
)
CORE_SITE = "tests/offline/cross_crate_source_scans.rs"
TREE_SITE = "tests/offline/no_rust_seeder_guard.rs"
PIPE_SITE = "crates/rivet-pipeline/src/pipeline/{}.rs"
EVERY = ()
PGOUTPUT_SITES = engine_files("pgoutput.rs")
CORPUS: tuple[tuple[tuple[str, ...], tuple[str, ...], bool], ...] = (
    ((CORE_SITE,), ("crates/rivet-state/src/state/mod.rs", "crates/rivet-source/src/source/mod.rs", "crates/rivet-config/src/config/mod.rs", "crates/rivet-newcrate/src/lib.rs", "src/load/mod.rs"), False),
    ((TREE_SITE,), ("CONTRIBUTING.md", "AGENTS.md", "CLAUDE.md", "deny.toml", "Dockerfile", "sgconfig.yml", "lint/ast-grep/notes.md", "newdir/sub/notes.md", "scripts/mutants.py", "pyproject.toml", "uv.lock", ".python-version", "LICENSE", "rivet_roadmap.md", "fuzz/seeds/sql_query_text/new", "docs/new-guide.md", "dev/pytools/newtool.py", ".github/workflows/nightly-live.yml", "clippy.toml", "fuzz/fuzz_targets/new_target.rs", ".githooks/pre-commit", "examples/new.yaml", "README.md", "build.rs"), False),
    (("tests/offline/one_seed_guard.rs",), ("demo/setup_demo_tables.sql", "newdir/stand.sql"), False),
    (("tests/offline/stand_census_ratchet.rs",), ("demo/docker-compose.yml",), False),
    (("tests/offline/one_seed_guard.rs",), per_engine("seeds/wide_rows/{}.sql", existing=True), False),
    ((PIPE_SITE.format("keyset"),), ("proptest-regressions/pipeline/keyset.txt",), False),
    ((PIPE_SITE.format("run"),), ("proptest-regressions/pipeline/run.txt",), False),
    (("crates/rivet-core/src/types/kind_doc.rs",), ("docs/type-mapping.md", "docs/reference/cli.md", KNOWN_RED, "crates/rivet-core/README.md"), False),
    (PGOUTPUT_SITES, ("tests/fixtures/pgoutput/messages.hex", "docs/reference/cdc.md"), False),
    (("crates/rivet-source/src/source/statement_truth.rs",), per_engine("dev/fixtures/statement_truth/{}/new.sql", existing=False), False),
    (("crates/rivet-config/src/config/load.rs",), ("crates/rivet-config/src/config/tests/source_state_key_corpus.tsv", "docs/recipes/idempotent-warehouse-load.md"), False),
    (("crates/rivet-state/src/state/migrations/golden.rs",), ("crates/rivet-state/src/state/migrations/golden.txt",), False),
    (("tests/scenarios/src/lib.rs", TREE_SITE), ("tests/scenarios/src/lib.rs",), False),
    *(((CORE_SITE, t), (KNOWN_RED,), True) for t in engine_files("arrow_convert/type_table.rs")),
    (PGOUTPUT_SITES, ("tests/fixtures/pgoutput/messages.hex", "docs/reference/cdc.md"), True),
    (("crates/rivet-core/src/types/kind_doc.rs",), ("docs/reference/cli.md",), True),
    (EVERY, ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml", "changelog.d/x.md", "tests/scenarios/Cargo.toml"), False),
)


def grade_verifier(g: Grader) -> None:
    """On this workspace every file the #1543 verifier named that a build or a test reads selects every package."""
    ws = repo_graph()
    every = sorted(ws[0])
    above_core = sorted(dependents({"rivet-core"}, ws.deps))
    for f in VERIFIER_ALL:
        g.expect(f"workspace: {f} selects every package", sorted(select([f], *ws)[0]), every)
    whole = {p for p, rs in ws.reads.items() if "." in rs}
    g.expect("workspace: only rivet-cli, whose tests grade the whole tree, reads every file", whole, {"rivet-cli"})
    for leaf in sorted(p for p in every if not any(p in ds for q, ds in ws.deps.items() if q not in ("rivet-cli", "rivet-scenarios"))):
        zone = next(iter(sorted(ws.zones[leaf])))
        g.expect(f"workspace: a change in {leaf}, which only the bin depends on, selects it, the bin and the scenarios", sorted(select([f"{zone}/new.rs"], *ws)[0]), sorted({leaf, "rivet-cli", "rivet-scenarios"}))


def grade_corpus(g: Grader) -> None:
    """On this workspace each file of the verifier's 56 cases selects the owner of every site that reads it, a new, edited or deleted file alike; the sites are read from the repo."""
    ws = repo_graph()
    every = sorted(ws.regions)
    for sites, files, gone in CORPUS:
        for site in sites:
            g.expect(f"corpus: reader site {site} exists", (ROOT / site).is_file(), True)
        want = sorted({owner(s, ws.regions) for s in sites}) if sites else every
        for f in files:
            got = sorted(select([f], *ws, gone={f} if gone else ())[0])
            g.expect(f"corpus: {'deleting' if gone else 'changing'} {f} selects the packages of {sites or 'every package'}", [w for w in want if w in got], want)


def grade_selection(g: Grader) -> None:
    """The selection rules on the step-1 graph and on a graph with no root package."""
    regions = {"rivet-cli": {"src", "tests", "build.rs"}, "rivet-core": {"crates/rivet-core"}, "rivet-scenarios": {"tests/scenarios"}}
    deps = {"rivet-cli": {"rivet-core", "rivet-scenarios"}, "rivet-core": set(), "rivet-scenarios": {"rivet-cli"}}
    reads = {"rivet-cli": set(), "rivet-core": {"docs/type-mapping.md", "src/net"}, "rivet-scenarios": set()}
    zones = {"rivet-cli": {"src", "tests"}, "rivet-core": {"crates/rivet-core/src", "crates/rivet-core/tests"}, "rivet-scenarios": {"tests/scenarios/src", "tests/scenarios/tests"}}
    pick = lambda *files, gone=(), r=reads: sorted(select(files, regions, deps, r, zones, gone)[0])
    every = sorted(regions)
    cli = ["rivet-cli", "rivet-scenarios"]
    g.expect("a rivet-core change selects rivet-core and its dependents", pick("crates/rivet-core/src/error.rs"), every)
    g.expect("a src/ change selects rivet-cli and its dependents, not rivet-core", pick("src/load/mod.rs"), cli)
    g.expect("a tests/scenarios change selects rivet-scenarios and its dependents", pick("tests/scenarios/src/lib.rs"), cli)
    g.expect("the root build.rs target is rivet-cli's", owner("build.rs", regions), "rivet-cli")
    g.expect("the root build.rs is not under src, tests or benches, so it selects every package", pick("build.rs"), every)
    for f in ("Cargo.lock", "Cargo.toml", ".cargo/mutants.toml", "rust-toolchain", ".github/workflows/ci.yml", ".config/nextest.toml", "Makefile", "docs/x.md", "srcx/a.rs", "deny.toml", "changelog.d/x.md", "uv.lock", ".python-version", "proptest-regressions/a/b.txt"):
        g.expect(f"{f}, outside every source root, selects every package", pick(f), every)
    g.expect("a file rivet-core reads selects rivet-core", pick("docs/type-mapping.md"), every)
    g.expect("a file under a dir rivet-core reads selects rivet-core", pick("src/net/tcp.rs"), every)
    g.expect("a member's own Cargo.toml is not local to it, so it selects every package", pick("tests/scenarios/Cargo.toml"), every)
    g.expect("a prefix of a member dir is not that member", owner("crates/rivet-core-extra/src/lib.rs", regions), None)
    g.expect("a reader of . reads every file", pick("tests/x.rs", r={**reads, "rivet-core": {"."}}), every)
    g.expect("a deleted file under src selects every package", pick("src/load/mod.rs", gone=["src/load/mod.rs"]), every)
    g.expect("a file under a member dir but not under its src, tests or benches selects every package", pick("crates/rivet-core/README.md"), every)
    g.expect("a local file and an unplaced file together select every package", pick("src/load/mod.rs", "x.bin"), every)
    rootless = {"a": {"crates/a"}, "b": {"crates/b"}}
    g.expect("a file outside every package selects every package", sorted(select(["docs/x.md"], rootless, {"a": set(), "b": set()}, {}, {})[0]), ["a", "b"])
    g.expect("a dependency chain is closed transitively", sorted(dependents({"a"}, {"a": set(), "b": {"a"}, "c": {"b"}, "d": set()})), ["a", "b", "c"])


def grade_render(g: Grader) -> None:
    """The three output forms."""
    every = {"a", "b", "c"}
    g.expect("names", render({"b", "a"}, every, "names"), "a\nb")
    g.expect("nextest subset", render({"b", "a"}, every, "nextest"), "-p a -p b")
    g.expect("mutants subset tests the selected packages", render({"b", "a"}, every, "mutants"), "-p a -p b --test-package a,b")
    g.expect("nextest all", render(every, every, "nextest"), "--workspace")
    g.expect("mutants all", render(every, every, "mutants"), "--workspace")
    g.expect("nothing selected runs the workspace", render(set(), every, "nextest"), "--workspace")


def grade_hashfiles(g: Grader) -> None:
    """The cache key's patterns follow the members: a change under any member's regions changes a pattern's files."""
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        fixture_workspace(tmp, {"a": [], "b": ["a"]})
        ws = load_graph(tmp)
        g.expect("hashfiles: one pattern per member dir", hash_globs(ws.regions, tmp), ["crates/a/**/*.rs", "crates/b/**/*.rs"])
    ws = repo_graph()
    globs = hash_globs(ws.regions, ROOT)
    g.expect("hashfiles: rivet-core's sources are hashed", "crates/rivet-core/**/*.rs" in globs, True)
    g.expect("hashfiles: rivet-cli's src and tests are hashed", {"src/**/*.rs", "tests/**/*.rs"} <= set(globs), True)


def grade_cargo(g: Grader) -> None:
    """A package dir added to a real workspace is picked up from `cargo metadata`, with its reverse dependencies and the files it reads."""
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        fixture_workspace(tmp, {"a": [], "b": ["a"]})
        ws = load_graph(tmp)
        g.expect("cargo: the members and their regions", ws.regions, {"a": {"crates/a"}, "b": {"crates/b"}})
        g.expect("cargo: b depends on a", ws.deps, {"a": set(), "b": {"a"}})
        fixture_workspace(tmp, {"throwaway": ["b"]})
        ws = load_graph(tmp)
        g.expect("cargo: a new package dir is a member", ws.regions.get("throwaway"), {"crates/throwaway"})
        g.expect("cargo: a change in a selects its dependents, the new one too", sorted(select(["crates/a/src/lib.rs"], *ws)[0]), ["a", "b", "throwaway"])
        g.expect("cargo: a change in the new package selects it alone", sorted(select(["crates/throwaway/src/lib.rs"], *ws)[0]), ["throwaway"])
        (tmp / "docs").mkdir()
        (tmp / "docs/x.md").write_text("")
        (tmp / "crates/throwaway/src/lib.rs").write_text('const X: &str = include_str!("../../../docs/x.md");\n')
        (tmp / "crates/b/src/lib.rs").write_text('fn f() -> std::path::PathBuf { std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(name()) }\n')
        ws = load_graph(tmp)
        g.expect("cargo: an include_str! path is read by its crate", ws.reads["throwaway"], {"docs/x.md"})
        g.expect("cargo: a manifest-dir path with no named file reads its package", ws.reads["b"], {"crates/b"})
        g.expect("cargo: a neighbour's change does not select a crate that reads only itself", sorted(select(["crates/throwaway/src/lib.rs"], *ws)[0]), ["throwaway"])
        (tmp / "crates/throwaway/src/lib.rs").write_text('const X: &str = include_str!("../../../docs/x.md");\nconst Y: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../crates/a/src/lib.rs");\n')
        ws = load_graph(tmp)
        g.expect("cargo: a built path beside a named path reads both files", ws.reads["throwaway"], {"crates/a/src/lib.rs", "docs/x.md"})
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        fixture_workspace(tmp, {"a": []})
        (tmp / "Cargo.toml").write_text('[package]\nname = "top"\nversion = "0.0.0"\nedition = "2021"\n\n[workspace]\nmembers = ["crates/*"]\n')
        for f in ("src/lib.rs", "tests/t.rs", "docs/x.md"):
            (tmp / f).parent.mkdir(parents=True, exist_ok=True)
            (tmp / f).write_text("")
        ws = load_graph(tmp)
        g.expect("cargo: a root package owns only its targets' dirs", ws.regions["top"], {"src", "tests"})
        g.expect("cargo: a root package source selects it", sorted(select(["src/lib.rs"], *ws)[0]), ["top"])
        g.expect("cargo: a root file outside its targets selects all", sorted(select(["docs/x.md"], *ws)[0]), ["a", "top"])
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        fixture_workspace(tmp, {"a": [], "b": []})
        (tmp / "crates/b/Cargo.toml").write_text('[package]\nname = "b"\nversion = "0.0.0"\nedition = "2021"\n\n[dev-dependencies]\na = { path = "../a" }\n')
        ws = load_graph(tmp)
        g.expect("cargo: a dev-dependency edge is a dependency", ws.deps["b"], {"a"})
        g.expect("cargo: a change in a selects its dev-dependent", sorted(select(["crates/a/src/lib.rs"], *ws)[0]), ["a", "b"])


def grade_git(g: Grader) -> None:
    """The diff is taken from the merge base, so a commit on the base branch after the fork is not in it."""
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        git: Git = lambda a: shell(["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], tmp)
        git(["init", "-q", "-b", "main"])
        for f in ("src/a.rs", "src/b.rs", "src/c.rs"):
            (tmp / f).parent.mkdir(parents=True, exist_ok=True)
            (tmp / f).write_text("1\n")
        git(["add", "."])
        git(["commit", "-qm", "base"])
        git(["checkout", "-qb", "pr"])
        (tmp / "src/a.rs").write_text("2\n")
        git(["mv", "src/c.rs", "src/d.rs"])
        git(["commit", "-qam", "pr"])
        git(["checkout", "-q", "main"])
        (tmp / "src/b.rs").write_text("2\n")
        git(["commit", "-qam", "main moves on"])
        g.expect("git: only the branch's files, a rename as both paths", sorted(changed_files("main", "pr", git)), ["src/a.rs", "src/c.rs", "src/d.rs"])


def grade_failsafe(g: Grader) -> None:
    """A change is narrowed only when it is local; whole-tree readers and deletions widen it, and an empty selection runs the workspace."""
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        fixture_workspace(tmp, {"a": [], "b": ["a"], "c": [], "d": []})
        for f in ("docs/read.md", "docs/unread.md", "changelog.d/x.md"):
            (tmp / f).parent.mkdir(parents=True, exist_ok=True)
            (tmp / f).write_text("")
        (tmp / "crates/a/src/lib.rs").write_text('const X: &str = include_str!("../../../docs/read.md");\n')
        (tmp / "crates/c/src/lib.rs").write_text('fn walk(root: &std::path::Path) -> std::path::PathBuf { root.join("../../crates") }\n')
        (tmp / "crates/d/src/lib.rs").write_text('fn all() { std::process::Command::new("git").args(["ls-files", "-z"]); }\n')
        ws = load_graph(tmp)
        pick = lambda f, gone=(): sorted(select([f], *ws, gone=gone)[0])
        every = sorted(ws.regions)
        g.expect("failsafe: a doc nothing reads selects every package", pick("docs/unread.md"), every)
        g.expect("failsafe: a changelog fragment selects every package", pick("changelog.d/x.md"), every)
        g.expect("failsafe: a doc a crate includes selects every package", pick("docs/read.md"), every)
        g.expect("failsafe: a dir a crate walks makes the crates under it its read", ws.reads["c"], {"crates"})
        g.expect("failsafe: a git ls-files census reads the whole tree", ws.reads["d"], {"."})
        g.expect("failsafe: a sibling's source selects the crate that walks crates/ and the whole-tree reader", pick("crates/b/src/lib.rs"), ["b", "c", "d"])
        g.expect("failsafe: a deleted source file selects every package", pick("crates/b/src/lib.rs", gone=["crates/b/src/lib.rs"]), every)
        g.expect("failsafe: an empty diff runs the workspace", render(select([], *ws)[0], set(ws.regions), "nextest"), "--workspace")
    ws = repo_graph()
    for f in ("Cargo.lock", "changelog.d/x.md", "uv.lock", "pyproject.toml", ".python-version", "proptest-regressions/pipeline/run.txt", "tests/scenarios/Cargo.toml"):
        g.expect(f"failsafe: {f} selects every package", sorted(select([f], *ws)[0]), sorted(ws.regions))


MANIFEST = 'env!("CARGO_MANIFEST_DIR")'
MANIFEST_SHAPES: tuple[tuple[str, str, set[str]], ...] = (
    ("a joined file", f'Path::new({MANIFEST}).join("../../docs/x.md")', {"docs/x.md"}),
    ("joins on several lines", f'std::path::Path::new({MANIFEST})\n    .join("../..")\n    .join("tests/x.json"),', {"tests/x.json"}),
    ("a const joined", f'const X: &str = "dev/x.py";\nPath::new({MANIFEST}).join("../..").join(X)', {"dev/x.py"}),
    ("a dir with a computed name under it", f'Path::new({MANIFEST}).join("../../tests/f").join(name)', {"tests/f"}),
    ("the root with a computed name under it", f'Path::new({MANIFEST}).join("../..").join(name)', {"."}),
    ("the root kept in a variable", f'let root = Path::new({MANIFEST}).join("../..");', {"."}),
    ("a const of another file joined to the root", f'Path::new({MANIFEST}).join("../..").join(ELSEWHERE)', {"."}),
    ("the manifest dir in a variable", f"let here = PathBuf::from({MANIFEST});", {"crates/a"}),
    ("the manifest dir in a variable that climbs later", f'let here = Path::new({MANIFEST});\nlet all = here.join("..");', {"crates/a", "crates", "."}),
    ("the manifest dir in a variable that climbs to a dir later", f'let here = Path::new({MANIFEST});\nlet all = here.join("../../src");', {"crates/a", "src"}),
    ("a concat", f'include_str!(concat!({MANIFEST}, "/../../dev/y.yaml"))', {"dev/y.yaml"}),
    ("a format with a computed segment", f'format!("{{}}/src/s/{{label}}/mod.rs", {MANIFEST})', {"crates/a/src/s"}),
    ("a path above the root", f'Path::new({MANIFEST}).join("../../..")', {"."}),
    ("a concat of split segments", f'concat!({MANIFEST}, "/../../sr", "c/x.rs")', {"."}),
    ("the parent of the manifest dir", f"Path::new({MANIFEST}).parent()", {"crates/a", "."}),
    ("the ancestors of a variable", f"let here = Path::new({MANIFEST});\nhere.ancestors()", {"crates/a", "."}),
    ("the parent of another path", f"let here = Path::new({MANIFEST});\nother.parent()", {"crates/a"}),
    ("a runtime read of the variable", 'std::env::var("CARGO_MANIFEST_DIR")', {"."}),
    ("an unknown shape", f"root_of({MANIFEST})", {"."}),
    ("the workspace dir", 'env!("CARGO_WORKSPACE_DIR")', {"."}),
)


def grade_manifest_reads(g: Grader) -> None:
    """Each shape of a path built from the manifest dir reads the longest literal prefix it names, and any other shape reads everything."""
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        fixture_workspace(tmp, {"a": []})
        package = json.loads(shell(["cargo", "metadata", "--no-deps", "--format-version", "1"], tmp))["packages"][0]
        for d in ("docs", "src", "tests/f", "dev"):
            (tmp / d).mkdir(parents=True)
        for name, text, want in MANIFEST_SHAPES:
            (tmp / "crates/a/src/lib.rs").write_text(text + "\n")
            g.expect(f"manifest: {name}", reads_of(package, {"crates/a"}, tmp), want)


def self_test() -> int:
    """Grade the selection, the output forms, the `cargo metadata` reader, the merge-base diff and the #1543 verifier files."""
    g = Grader()
    for grade in (grade_selection, grade_failsafe, grade_corpus, grade_render, grade_hashfiles, grade_cargo, grade_manifest_reads, grade_git, grade_verifier):
        grade(g)
    for line in g.failed:
        print(f"FAIL {line}", file=sys.stderr)
    print("affected_crates self-test " + ("FAILED" if g.failed else "ok"))
    return 1 if g.failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
