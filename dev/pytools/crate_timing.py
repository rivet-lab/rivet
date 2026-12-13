"""Incremental `cargo check` and `cargo test --no-run` times after a content edit of one source file (ADR-0044 step 1).

    python3 -m dev.pytools.crate_timing [--runs N] [--touch PATH]
    python3 -m dev.pytools.crate_timing --self-test

Each command is built once untimed, then N times, each after a comment line unique to the run is appended to the file;
the median is the reading. The file is restored byte for byte from its snapshot, and its sha256 is checked at the end.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TOUCH = "src/load/mod.rs"
RUNS = 5
COMMANDS = (("cargo", "check"), ("cargo", "test", "--no-run"))


def edit(path: Path, snapshot: bytes, n: int) -> None:
    """Write `snapshot` with a comment line unique to run `n` appended, a change rustc's incremental cache sees."""
    path.write_bytes(snapshot + f"// crate_timing edit {n}\n".encode())


def run(argv: tuple[str, ...]) -> None:
    """Run `argv` at the repo root; a failed build ends the measurement."""
    done = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True)
    if done.returncode != 0:
        sys.exit(f"{' '.join(argv)} exited {done.returncode}:\n{done.stderr[-4000:]}")


def measure(
    argv: tuple[str, ...],
    path: Path,
    runs: int,
    build: Callable[[tuple[str, ...]], None] = run,
    change: Callable[[Path, bytes, int], None] = edit,
    clock: Callable[[], float] = time.perf_counter,
) -> list[float]:
    """Seconds of `runs` builds of `argv`, each after a content edit of `path`, after one untimed build; `path` is restored even on failure."""
    snapshot = path.read_bytes()
    seconds = []
    try:
        build(argv)
        for n in range(runs):
            change(path, snapshot, n)
            start = clock()
            build(argv)
            seconds.append(clock() - start)
    finally:
        path.write_bytes(snapshot)
    return seconds


def load_average() -> str:
    """The 1, 5 and 15 minute load averages of this machine."""
    return " ".join(f"{x:.2f}" for x in os.getloadavg())


def row(argv: tuple[str, ...], seconds: list[float]) -> str:
    """One markdown table row: the command, its median, fastest and slowest run."""
    return f"| `{' '.join(argv)}` | {statistics.median(seconds):.2f} | {min(seconds):.2f} | {max(seconds):.2f} |"


def self_test() -> int:
    """Each timed build follows a fresh content edit made before its clock starts, the file is restored even when a build fails, `row` reports the median."""
    log: list[str] = []
    ticks = iter([0.0, 3.0, 10.0, 11.0, 20.0, 28.0])

    def tick() -> float:
        """The next fake clock reading, logged."""
        log.append("clock")
        return next(ticks)

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "x.rs"
        path.write_bytes(b"fn a() {}\n")
        seen: list[bytes] = []

        def change(p: Path, snapshot: bytes, n: int) -> None:
            """Edit for real and log the edit."""
            edit(p, snapshot, n)
            seen.append(p.read_bytes())
            log.append(f"edit {n}")

        seconds = measure(("cargo", "check"), path, 3, build=lambda argv: log.append("build"), change=change, clock=tick)
        timed = [step for n in range(3) for step in (f"edit {n}", "clock", "build", "clock")]
        assert log == ["build", *timed], log
        assert seconds == [3.0, 1.0, 8.0], seconds
        assert len(set(seen)) == 3 and all(s.startswith(b"fn a() {}\n") and s != b"fn a() {}\n" for s in seen), seen
        assert path.read_bytes() == b"fn a() {}\n", path.read_bytes()

        def failing(argv: tuple[str, ...]) -> None:
            """A build that fails after the first edit."""
            if path.read_bytes() != b"fn a() {}\n":
                raise SystemExit("build failed")

        try:
            measure(("cargo", "check"), path, 2, build=failing)
        except SystemExit:
            pass
        assert path.read_bytes() == b"fn a() {}\n", "a failed build must leave the file restored"
    assert row(("cargo", "check"), seconds) == "| `cargo check` | 3.00 | 1.00 | 8.00 |", row(("cargo", "check"), seconds)
    assert row(("cargo", "check"), [9.0, 1.0, 2.0, 3.0]) == "| `cargo check` | 2.50 | 1.00 | 9.00 |"
    print("crate_timing self-test ok")
    return 0


def main(argv: list[str]) -> int:
    """Print the timing table for each command, or run the self-test."""
    if argv == ["--self-test"]:
        return self_test()
    parser = argparse.ArgumentParser(prog="crate_timing", description=__doc__.splitlines()[0])
    parser.add_argument("--runs", type=int, default=RUNS, help=f"timed builds per command (default {RUNS})")
    parser.add_argument("--touch", default=TOUCH, help=f"repo-relative file whose content edit is timed (default {TOUCH})")
    args = parser.parse_args(argv)
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    path = ROOT / args.touch
    if not path.is_file():
        parser.error(f"--touch {args.touch}: no such file under {ROOT}")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    print(f"crate_timing: content edit of {args.touch}, {args.runs} timed runs per command after one untimed build")
    print(f"load average (1 5 15 min) before: {load_average()}")
    print("| Command | Median s | Min s | Max s |")
    print("|---|---|---|---|")
    for command in COMMANDS:
        print(row(command, measure(command, path, args.runs)), flush=True)
    print(f"load average (1 5 15 min) after: {load_average()}")
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        sys.exit(f"{args.touch} differs from its snapshot after the runs: restore it with git")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
