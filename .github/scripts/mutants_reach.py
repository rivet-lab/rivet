#!/usr/bin/env python3
"""Partition the mutants of diff-list.txt (listed from pr.diff) by what the offline suite executes.

    mutants_reach.py              write p1.txt, p2.txt and drop-p2.txt; publish `reach`, `p1` and `p2` in $GITHUB_OUTPUT
    mutants_reach.py --self-test

P1 is graded and blocks: a test ran the line and did not notice the mutation. P2 is reported: its function was measured at
ZERO executions under `--lib --bins`, the test scope the shards use, so no offline assertion can kill it.
Everything the classifier does not KNOW is P1, and a measurement that fails or runs past its budget deprioritises nothing.
$MUTANTS_SCOPE holds the cargo-mutants package arguments.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path

CLASSIFY = str(Path(__file__).with_name("mutants_classify.py"))
MEASURE = ["cargo", "llvm-cov", "--workspace", "--lib", "--bins", "--json", "--output-path", "cov.json"]
MEASURE_BUDGET_S = 25 * 60
Run = Callable[[list[str], "str | None"], int]


def shell(argv: list[str], stdout: str | None = None) -> int:
    """Run one command, its stdout into the file `stdout` when given; a command past the budget counts as failed."""
    with contextlib.ExitStack() as stack:
        out = stack.enter_context(open(stdout, "w")) if stdout else None
        try:
            return subprocess.run(argv, stdout=out, timeout=MEASURE_BUDGET_S).returncode
        except (subprocess.TimeoutExpired, OSError) as e:
            print(f"{argv[0]}: {e}", file=sys.stderr)
            return 1


def lines(path: str) -> list[str]:
    """The non-empty lines of `path`."""
    return [x for x in Path(path).read_text().splitlines() if x.strip()]


def measured(run: Run) -> bool:
    """Build and run the offline suite under coverage and write fn-extents.tsv; False when any step gave no answer."""
    extents = Path("fn-extents.tsv")
    extents.unlink(missing_ok=True)
    ok = all(run(argv, None) == 0 for argv in (
        ["rustup", "component", "add", "llvm-tools-preview"],
        MEASURE,
        [sys.executable, CLASSIFY, "reach", "cov.json", str(extents)],
    ))
    return ok and extents.is_file() and extents.stat().st_size > 0


def split(run: Run, scope: list[str]) -> str:
    """Write the partition and return `measured`, `unmeasured` or `unverified`; anything but `measured` leaves every mutant in P1."""
    reach = "measured" if measured(run) else "unmeasured"
    evidence = ["--extents", "fn-extents.tsv", "--src", "src,crates"] if reach == "measured" else []
    if run([sys.executable, CLASSIFY, "partition", "diff-list.txt", *evidence, "--p1", "p1.txt", "--p2", "p2.txt", "--drop-p2", "drop-p2.txt"], None):
        raise RuntimeError("mutants_classify.py partition failed")
    if reach == "unmeasured":
        print("::warning::the offline-reach measurement produced nothing (see the log above), so no mutant was deprioritised: the whole diff is graded and any miss is red.")
    elif lines("p2.txt"):
        # The generated exclusions are VERIFIED: re-listed with them applied, the remainder must be exactly P1.
        drops = [arg for pattern in lines("drop-p2.txt") for arg in ("--exclude-re", pattern)]
        if run(["cargo", "mutants", *scope, "--in-diff", "pr.diff", *drops, "--list", "--colors=never"], "p1-check.txt"):
            raise RuntimeError("cargo mutants --list failed while checking the exclusions")
        if run([sys.executable, CLASSIFY, "verify", "p1.txt", "p1-check.txt"], None):
            reach = "unverified"
            print("::warning::the generated P2 exclusions did not remove exactly the report-only class (errors above), so they are DISCARDED and every in-diff mutant is graded.")
    if reach != "measured":
        Path("p1.txt").write_text(Path("diff-list.txt").read_text())
        Path("p2.txt").write_text("")
        Path("drop-p2.txt").write_text("")
    return reach


def main(run: Run = shell) -> int:
    """Partition the diff in the working directory and publish the result."""
    reach = split(run, os.environ.get("MUTANTS_SCOPE", "").split() or ["--workspace"])
    with open(os.environ["GITHUB_OUTPUT"], "a") as out:
        out.write(f"reach={reach}\np1={len(lines('p1.txt'))}\np2={len(lines('p2.txt'))}\n")
    return 0


MUTANTS = ["src/a.rs:12:9: replace < with <= in ran", "src/a.rs:41:5: replace never_ran -> usize with 0", "src/b.rs:7:1: replace unknown -> usize with 0"]


def fake(measure_rc: int = 0, relisted: list[str] | None = None, list_rc: int = 0) -> Run:
    """A runner that fakes cargo and rustup, writes the coverage export, and runs the classifier for real."""
    def run(argv: list[str], stdout: str | None) -> int:
        """One faked or real command."""
        if argv == MEASURE:
            region = lambda lo, hi, n: {"count": n, "filenames": [f"{os.getcwd()}/src/a.rs"], "regions": [[lo, 1, hi, 1, n, 0, 0, 0]]}
            Path("cov.json").write_text(json.dumps({"type": "llvm.coverage.json.export", "data": [{"functions": [region(10, 20, 7), region(40, 50, 0)]}]}))
            return measure_rc
        if argv[:2] == ["cargo", "mutants"]:
            Path(stdout or "").write_text("".join(f"{m}\n" for m in (relisted if relisted is not None else [MUTANTS[0], MUTANTS[2]])))
            return list_rc
        if argv[0] == "rustup":
            return 0
        return subprocess.run(argv, capture_output=True).returncode

    return run


def outcome(run: Run, reader: str = "") -> tuple[str, list[str], list[str]]:
    """`(published lines, p1.txt, p2.txt)` of one run in a scratch directory, or the error it raised."""
    home, env = os.getcwd(), dict(os.environ)
    with tempfile.TemporaryDirectory() as d:
        os.chdir(d)
        os.environ["GITHUB_OUTPUT"] = "out"
        for name in ("src", "crates"):
            Path(name).mkdir()
        Path("src/a.rs").write_text("fn ran() {}\n")
        Path("src/reader.rs").write_text(reader)
        Path("diff-list.txt").write_text("".join(f"{m}\n" for m in MUTANTS))
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                main(run)
            return Path("out").read_text(), lines("p1.txt"), lines("p2.txt")
        except RuntimeError as e:
            return f"error: {e}", [], []
        finally:
            os.chdir(home)
            os.environ.clear()
            os.environ.update(env)


def self_test() -> int:
    """Only an observed zero leaves the graded class, and every broken step leaves every mutant graded or stops the job."""
    strict = lambda reach: (f"reach={reach}\np1=3\np2=0\n", MUTANTS, [])
    cases = [
        ("a measured zero is reported", fake(), ("reach=measured\np1=2\np2=1\n", [MUTANTS[0], MUTANTS[2]], [MUTANTS[1]])),
        ("a failed measurement grades all", fake(measure_rc=1), strict("unmeasured")),
        ("an over-broad exclusion grades all", fake(relisted=[MUTANTS[0]]), strict("unverified")),
        ("a broken re-listing stops", fake(list_rc=6), ("error: cargo mutants --list failed while checking the exclusions", [], [])),
    ]
    grep = 'const T: &str = include_str!("a.rs");\n'
    cases = [(name, run, "", want) for name, run, want in cases]
    cases.append(("a file a test reads as text stays graded", fake(), grep, strict("measured")))
    bad = [f"FAIL {name}: got {got!r}, want {want!r}" for name, run, reader, want in cases if (got := outcome(run, reader)) != want]
    print("\n".join(bad) or f"mutants_reach.py self-test: ok ({len(cases)} cases)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(self_test() if sys.argv[1:] == ["--self-test"] else main())
