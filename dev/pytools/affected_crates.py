"""The workspace packages a diff affects: each changed file's package from `cargo metadata`, plus every package that depends on one (ADR-0044 step 8)."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path, PurePosixPath
from typing import NamedTuple

ROOT = Path(__file__).resolve().parents[2]
FORMATS = ("names", "nextest", "mutants", "hashfiles")
LITERAL = re.compile(r'"((?:[^"\\\n]|\\.)*)"')
MANIFEST_ENV = ("CARGO_MANIFEST_DIR", "CARGO_WORKSPACE_DIR")
ALL_OUTSIDE = "ALL (outside every package's source roots)"

Git = Callable[[list[str]], str]


class Workspace(NamedTuple):
    """The members, the paths each one owns, what each one depends on, and the repo paths each one reads."""

    regions: dict[str, set[str]]
    deps: dict[str, set[str]]
    reads: dict[str, set[str]]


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


def resolved(literal: str, bases: Iterable[Path], root: Path, manifest: Path) -> set[str]:
    """The existing repo paths `literal` names from any of `bases`, leaving out the root and the dirs above `manifest`."""
    out = set()
    for base in bases:
        q = Path(os.path.normpath(base / literal))
        if q.exists() and q.is_relative_to(root) and not manifest.is_relative_to(q):
            out.add(q.relative_to(root).as_posix())
    return out


def reads_of(package: dict, owned: set[str], root: Path) -> set[str]:
    """The repo paths the member's Rust sources name as string literals; `.` when a file builds a path from the manifest dir, whatever else it names."""
    manifest = Path(package["manifest_path"]).parent
    out: set[str] = set()
    for own in owned:
        start = root / own
        files = [start] if start.is_file() else start.rglob("*.rs")
        for f in files:
            if f.suffix != ".rs" or not f.is_file():
                continue
            text = f.read_text(errors="replace")
            named = set()
            for lit in {*LITERAL.findall(text), *(m for line in text.splitlines() for m in LITERAL.findall(line))}:
                if lit and not any(c.isspace() for c in lit):
                    named |= resolved(lit, (f.parent, manifest, root), root, manifest)
            if any(e in text for e in MANIFEST_ENV):
                named.add(".")
            out |= named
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
    return Workspace(regions, deps, reads)


def load_graph(at: Path = ROOT) -> Workspace:
    """The workspace model of the workspace at `at`."""
    return workspace(json.loads(shell(["cargo", "metadata", "--no-deps", "--format-version", "1"], at)))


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


def select(changed: Iterable[str], regions: dict[str, set[str]], deps: dict[str, set[str]], reads: dict[str, set[str]]) -> tuple[set[str], dict[str, str]]:
    """`(selected packages, file -> its packages or the reason it selects all)` for the changed files."""
    why: dict[str, str] = {}
    seeds: set[str] = set()
    for path in changed:
        own = owner(path, regions)
        if own is None:
            why[path] = ALL_OUTSIDE
            continue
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
    ws = load_graph()
    if args.format == "hashfiles":
        print("\n".join(hash_globs(ws.regions, ROOT)))
        return 0
    selected, why = select(changed_files(args.base, args.head, lambda a: shell(["git", *a])), *ws)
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


VERIFIER_ALL = (
    ".config/nextest.toml",
    "clippy.toml",
    "deny.toml",
    "Makefile",
    "docs/reference/errors.md",
    "docs/type-mapping.md",
    "dev/release_oracle/known_red.py",
    ".cargo/mutants.toml",
    "rust-toolchain",
    "rust-toolchain.toml",
    "Cargo.lock",
    "Cargo.toml",
    ".github/workflows/ci.yml",
    "crates/rivet-core/src/scalar.rs",
    "src/main.rs",
)


def grade_verifier(g: Grader) -> None:
    """On this workspace every file the #1543 verifier named selects every package, and a file under a crate that builds a manifest-dir path selects every package."""
    ws = load_graph()
    every = sorted(ws[0])
    for f in VERIFIER_ALL:
        g.expect(f"workspace: {f} selects every package", sorted(select([f], *ws)[0]), every)
    g.expect("workspace: a file rivet-core builds paths to selects every package", sorted(select(["tests/live_suite.rs"], *ws)[0]), every)


def grade_selection(g: Grader) -> None:
    """The selection rules on the step-1 graph and on a graph with no root package."""
    regions = {"rivet-cli": {"src", "tests", "build.rs"}, "rivet-core": {"crates/rivet-core"}, "rivet-scenarios": {"tests/scenarios"}}
    deps = {"rivet-cli": {"rivet-core", "rivet-scenarios"}, "rivet-core": set(), "rivet-scenarios": {"rivet-cli"}}
    reads = {"rivet-cli": set(), "rivet-core": {"docs/type-mapping.md", "src/net"}, "rivet-scenarios": set()}
    pick = lambda *files: sorted(select(files, regions, deps, reads)[0])
    every = sorted(regions)
    cli = ["rivet-cli", "rivet-scenarios"]
    g.expect("a rivet-core change selects rivet-core and its dependents", pick("crates/rivet-core/src/error.rs"), every)
    g.expect("a src/ change selects rivet-cli and its dependents, not rivet-core", pick("src/load/mod.rs"), cli)
    g.expect("a tests/scenarios change selects rivet-scenarios and its dependents", pick("tests/scenarios/src/lib.rs"), cli)
    g.expect("the root build.rs target is rivet-cli's", pick("build.rs"), cli)
    for f in ("Cargo.lock", "Cargo.toml", ".cargo/mutants.toml", "rust-toolchain", ".github/workflows/ci.yml", ".config/nextest.toml", "Makefile", "docs/x.md", "srcx/a.rs"):
        g.expect(f"{f}, outside every source root, selects every package", pick(f), every)
    g.expect("a file rivet-core reads selects rivet-core", pick("docs/type-mapping.md"), every)
    g.expect("a file under a dir rivet-core reads selects rivet-core", pick("src/net/tcp.rs"), every)
    g.expect("a member's own Cargo.toml selects that member", pick("tests/scenarios/Cargo.toml"), cli)
    g.expect("a prefix of a member dir is not that member", owner("crates/rivet-core-extra/src/lib.rs", regions), None)
    g.expect("a reader of . reads every file", sorted(select(["tests/x.rs"], regions, deps, {**reads, "rivet-core": {"."}})[0]), every)
    rootless = {"a": {"crates/a"}, "b": {"crates/b"}}
    g.expect("a file outside every package selects every package", sorted(select(["docs/x.md"], rootless, {"a": set(), "b": set()}, {})[0]), ["a", "b"])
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
    ws = load_graph()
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
        g.expect("cargo: a manifest-dir path with no named file reads everything", ws.reads["b"], {"."})
        g.expect("cargo: a change in a reads-everything crate's neighbour selects it", sorted(select(["crates/throwaway/src/lib.rs"], *ws)[0]), ["b", "throwaway"])
        (tmp / "crates/throwaway/src/lib.rs").write_text('const X: &str = include_str!("../../../docs/x.md");\nconst Y: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../crates/a/src/lib.rs");\n')
        ws = load_graph(tmp)
        g.expect("cargo: a built path beside a named path still reads everything", ws.reads["throwaway"], {".", "docs/x.md"})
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


def grade_outside(g: Grader) -> None:
    """A file outside every package selects the packages that read it, only the whole workspace when a build input changes, and nothing when nothing reads it."""
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        fixture_workspace(tmp, {"a": [], "b": ["a"], "c": []})
        for f in ("docs/read.md", "docs/unread.md", "changelog.d/x.md", "src/x.rs", "dotdir/y"):
            (tmp / f).parent.mkdir(parents=True, exist_ok=True)
            (tmp / f).write_text("")
        (tmp / "crates/a/src/lib.rs").write_text('const X: &str = include_str!("../../../docs/read.md");\n')
        (tmp / "crates/c/src/lib.rs").write_text(
            'fn put() { store.put("src"); }\n'
            'fn dir(v: String) -> std::path::PathBuf { std::path::PathBuf::from(v).join("dotdir") }\n'
            'fn target() -> std::path::PathBuf { std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target") }\n'
        )
        ws = load_graph(tmp)
        pick = lambda f: sorted(select([f], *ws)[0])
        g.expect("outside: a changelog fragment nothing reads selects nothing", pick("changelog.d/x.md"), [])
        g.expect("outside: a doc nothing reads selects nothing", pick("docs/unread.md"), [])
        g.expect("outside: a doc a crate includes selects that crate and its dependents", pick("docs/read.md"), ["a", "b"])
        g.expect("outside: a string that is not a path argument reads nothing", pick("src/x.rs"), [])
        g.expect("outside: a join onto a base that is not the manifest dir reads nothing", pick("dotdir/y"), [])
        g.expect("outside: a manifest-dir path that names no repo file selects its crate alone", pick("crates/c/src/lib.rs"), ["c"])
    ws = load_graph()
    g.expect("outside: a changelog fragment selects no workspace package", sorted(select(["changelog.d/x.md"], *ws)[0]), [])
    g.expect("outside: Cargo.lock selects every package", sorted(select(["Cargo.lock"], *ws)[0]), sorted(ws.regions))
    g.expect("outside: nothing selected renders to nothing", render(set(), set(ws.regions), "nextest"), "")


def self_test() -> int:
    """Grade the selection, the output forms, the `cargo metadata` reader, the merge-base diff and the #1543 verifier files."""
    g = Grader()
    for grade in (grade_selection, grade_outside, grade_render, grade_hashfiles, grade_cargo, grade_git, grade_verifier):
        grade(g)
    for line in g.failed:
        print(f"FAIL {line}", file=sys.stderr)
    print("affected_crates self-test " + ("FAILED" if g.failed else "ok"))
    return 1 if g.failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
