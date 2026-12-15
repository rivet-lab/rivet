"""The workspace packages a diff affects: each changed file's package from `cargo metadata`, plus every package that depends on one (ADR-0044 step 8)."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[2]
WORKSPACE_FILES = ("Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml", "build.rs")
WORKSPACE_DIRS = (".cargo/", ".github/")
FORMATS = ("names", "nextest", "mutants")

Git = Callable[[list[str]], str]


def shell(argv: list[str], cwd: Path = ROOT) -> str:
    """Run `argv` in `cwd` and return its stdout; a failure raises."""
    return subprocess.run(argv, cwd=cwd, check=True, capture_output=True, text=True).stdout


def graph(metadata: dict) -> tuple[dict[str, str], dict[str, set[str]]]:
    """`(package -> manifest dir relative to the workspace root, package -> the workspace packages it depends on, any kind)` from `cargo metadata --no-deps`."""
    root = Path(metadata["workspace_root"])
    members = set(metadata["workspace_members"])
    packages = [p for p in metadata["packages"] if p["id"] in members]
    by_dir = {Path(p["manifest_path"]).parent: p["name"] for p in packages}
    dirs = {name: d.relative_to(root).as_posix() for d, name in by_dir.items()}
    deps = {p["name"]: {by_dir[Path(d["path"])] for d in p["dependencies"] if Path(d.get("path") or "/nonexistent-dir") in by_dir} for p in packages}
    return dirs, deps


def load_graph(workspace: Path = ROOT) -> tuple[dict[str, str], dict[str, set[str]]]:
    """The package graph of the workspace at `workspace`."""
    return graph(json.loads(shell(["cargo", "metadata", "--no-deps", "--format-version", "1"], workspace)))


def is_workspace_file(path: str) -> bool:
    """A file at the workspace root that every package builds or tests with."""
    return path in WORKSPACE_FILES or path.startswith(WORKSPACE_DIRS)


def owner(path: str, dirs: dict[str, str]) -> str | None:
    """The package whose manifest dir is the deepest one holding `path`, or None outside every package."""
    parts = PurePosixPath(path).parts
    held = []
    for name, d in dirs.items():
        prefix = () if d == "." else PurePosixPath(d).parts
        if parts[: len(prefix)] == prefix:
            held.append((len(prefix), name))
    return max(held)[1] if held else None


def dependents(seeds: set[str], deps: dict[str, set[str]]) -> set[str]:
    """`seeds` and every package that depends on one of them, transitively."""
    out = set(seeds)
    while grown := {p for p, ds in deps.items() if p not in out and ds & out}:
        out |= grown
    return out


def select(changed: Iterable[str], dirs: dict[str, str], deps: dict[str, set[str]]) -> tuple[set[str], dict[str, str]]:
    """`(selected packages, file -> package or the reason it selects all)` for the changed files."""
    why: dict[str, str] = {}
    for path in changed:
        if is_workspace_file(path):
            why[path] = "ALL (workspace root file)"
        else:
            why[path] = owner(path, dirs) or "ALL (outside every package)"
    if any(v.startswith("ALL") for v in why.values()):
        return set(dirs), why
    return dependents(set(why.values()), deps), why


def render(selected: set[str], every: set[str], fmt: str) -> str:
    """The selection as package names, nextest arguments or cargo-mutants arguments; all or none is the whole workspace."""
    names = sorted(selected)
    if fmt == "names":
        return "\n".join(names)
    if not names or selected == every:
        return "--workspace"
    flags = " ".join(f"-p {n}" for n in names)
    return flags if fmt == "nextest" else f"{flags} --test-package {','.join(names)}"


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
    dirs, deps = load_graph()
    selected, why = select(changed_files(args.base, args.head, lambda a: shell(["git", *a])), dirs, deps)
    if args.explain:
        for path, pkg in why.items():
            print(f"{path} -> {pkg}", file=sys.stderr)
    print(render(selected, set(dirs), args.format))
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


def grade_selection(g: Grader) -> None:
    """The selection rules on the step-1 graph and on a graph with no root package."""
    dirs = {"rivet-cli": ".", "rivet-core": "crates/rivet-core", "rivet-scenarios": "tests/scenarios"}
    deps = {"rivet-cli": {"rivet-core", "rivet-scenarios"}, "rivet-core": set(), "rivet-scenarios": {"rivet-cli"}}
    pick = lambda *files: sorted(select(files, dirs, deps)[0])  # noqa: E731
    every = sorted(dirs)
    g.expect("a rivet-core change selects rivet-core and its dependents", pick("crates/rivet-core/src/error.rs"), every)
    g.expect("a src/ change selects rivet-cli and its dependents, not rivet-core", pick("src/load/mod.rs"), ["rivet-cli", "rivet-scenarios"])
    g.expect("a tests/scenarios change selects rivet-scenarios and its dependents", pick("tests/scenarios/src/lib.rs"), ["rivet-cli", "rivet-scenarios"])
    for f in ("Cargo.lock", "Cargo.toml", ".cargo/mutants.toml", "rust-toolchain.toml", "rust-toolchain", "build.rs", ".github/workflows/ci.yml"):
        g.expect(f"{f} selects every package", pick(f), every)
    g.expect("a member's own build.rs is not the root build.rs", pick("crates/rivet-core/build.rs"), every)
    g.expect("a member's own Cargo.toml selects that member", pick("tests/scenarios/Cargo.toml"), ["rivet-cli", "rivet-scenarios"])
    g.expect("a prefix of a member dir is not that member", owner("crates/rivet-core-extra/src/lib.rs", dirs), "rivet-cli")
    two = {"rivet": ".", "rivet-core": "crates/rivet-core"}
    two_deps = {"rivet": {"rivet-core"}, "rivet-core": set()}
    g.expect("two packages: a src/ change selects rivet only", sorted(select(["src/main.rs"], two, two_deps)[0]), ["rivet"])
    g.expect("two packages: a rivet-core change selects rivet-core and rivet", sorted(select(["crates/rivet-core/src/lib.rs"], two, two_deps)[0]), ["rivet", "rivet-core"])
    rootless = {"a": "crates/a", "b": "crates/b"}
    g.expect("a file outside every package selects every package", sorted(select(["docs/x.md"], rootless, {"a": set(), "b": set()})[0]), ["a", "b"])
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


def grade_cargo(g: Grader) -> None:
    """A package dir added to a real workspace is picked up from `cargo metadata`, with its reverse dependencies."""
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        fixture_workspace(tmp, {"a": [], "b": ["a"]})
        dirs, deps = load_graph(tmp)
        g.expect("cargo: the members and their dirs", dirs, {"a": "crates/a", "b": "crates/b"})
        g.expect("cargo: b depends on a", deps, {"a": set(), "b": {"a"}})
        fixture_workspace(tmp, {"throwaway": ["b"]})
        dirs, deps = load_graph(tmp)
        g.expect("cargo: a new package dir is a member", dirs.get("throwaway"), "crates/throwaway")
        g.expect("cargo: a change in a selects its dependents, the new one too", sorted(select(["crates/a/src/lib.rs"], dirs, deps)[0]), ["a", "b", "throwaway"])
        g.expect("cargo: a change in the new package selects it alone", sorted(select(["crates/throwaway/src/lib.rs"], dirs, deps)[0]), ["throwaway"])
    dirs, _ = load_graph()
    g.expect("cargo: this workspace has rivet-core at crates/rivet-core", dirs.get("rivet-core"), "crates/rivet-core")


def grade_git(g: Grader) -> None:
    """The diff is taken from the merge base, so a commit on the base branch after the fork is not in it."""
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        git: Git = lambda a: shell(["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], tmp)  # noqa: E731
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


def self_test() -> int:
    """Grade the selection, the output forms, the `cargo metadata` reader and the merge-base diff."""
    g = Grader()
    for grade in (grade_selection, grade_render, grade_cargo, grade_git):
        grade(g)
    for line in g.failed:
        print(f"FAIL {line}", file=sys.stderr)
    print("affected_crates self-test " + ("FAILED" if g.failed else "ok"))
    return 1 if g.failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
