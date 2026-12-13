"""Incremental `cargo check` and `cargo test --no-run` times after an edit in one source file (ADR-0044 step 1).

    python3 -m dev.pytools.crate_timing [--runs N] [--touch PATH]
    python3 -m dev.pytools.crate_timing --self-test

Each command is built once untimed, then N times, each after the file's mtime moves forward; the median is the reading.
"""

from __future__ import annotations

import argparse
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


def touch(path: Path) -> None:
    """Move `path`'s mtime to now, past every build output, so cargo rebuilds the crate that holds it."""
    stamp = max(time.time_ns(), path.stat().st_mtime_ns + 1)
    os.utime(path, ns=(stamp, stamp))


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
    edit: Callable[[Path], None] = touch,
    clock: Callable[[], float] = time.perf_counter,
) -> list[float]:
    """Seconds of `runs` builds of `argv`, each after an edit of `path`, after one untimed build."""
    build(argv)
    seconds = []
    for _ in range(runs):
        edit(path)
        start = clock()
        build(argv)
        seconds.append(clock() - start)
    return seconds


def row(argv: tuple[str, ...], seconds: list[float]) -> str:
    """One markdown table row: the command, its median, fastest and slowest run."""
    return f"| `{' '.join(argv)}` | {statistics.median(seconds):.2f} | {min(seconds):.2f} | {max(seconds):.2f} |"


def self_test() -> int:
    """`touch` moves an old mtime past now, `measure` builds untimed once then edits before every timed build, `row` reports the median."""
    with tempfile.TemporaryDirectory() as tmp:
        old = Path(tmp) / "old.rs"
        old.write_text("")
        os.utime(old, ns=(0, 0))
        before = time.time_ns()
        touch(old)
        assert old.stat().st_mtime_ns >= before, old.stat().st_mtime_ns
    log: list[str] = []
    ticks = iter([0.0, 3.0, 10.0, 11.0, 20.0, 28.0])
    seconds = measure(
        ("cargo", "check"),
        Path("x.rs"),
        3,
        build=lambda argv: log.append("build"),
        edit=lambda path: log.append(f"edit {path}"),
        clock=lambda: next(ticks),
    )
    assert log == ["build", "edit x.rs", "build", "edit x.rs", "build", "edit x.rs", "build"], log
    assert seconds == [3.0, 1.0, 8.0], seconds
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
    parser.add_argument("--touch", default=TOUCH, help=f"repo-relative file whose edit is timed (default {TOUCH})")
    args = parser.parse_args(argv)
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    path = ROOT / args.touch
    if not path.is_file():
        parser.error(f"--touch {args.touch}: no such file under {ROOT}")
    print(f"crate_timing: edit {args.touch}, {args.runs} timed runs per command after one untimed build")
    print("| Command | Median s | Min s | Max s |")
    print("|---|---|---|---|")
    for command in COMMANDS:
        print(row(command, measure(command, path, args.runs)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
