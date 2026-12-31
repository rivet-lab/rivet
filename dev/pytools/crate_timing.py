"""Incremental `cargo check` and `cargo test --no-run` times after a code edit of one source file (ADR-0044 step 1).

    python3 -m dev.pytools.crate_timing [--runs N] [--edit PATH]
    python3 -m dev.pytools.crate_timing --self-test

Each command is built once untimed, then N times, each after an empty function unique to the run is appended to the file;
the median is the reading. The file is restored byte for byte from its snapshot, also on SIGINT and SIGTERM, and its sha256
is checked at the end. A file that already holds a probe from an interrupted run is refused.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import os
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
EDIT = "crates/rivet-load/src/load/mod.rs"
RUNS = 5
COMMANDS = (("cargo", "check"), ("cargo", "test", "--no-run"))
PROBE = "fn __crate_timing_probe_"

Build = Callable[[tuple[str, ...]], None]


def edit(path: Path, snapshot: bytes, n: int) -> None:
    """Write `snapshot` with an empty function unique to run `n` appended: a new item rustc has to check, not only a new mtime."""
    path.write_bytes(snapshot + f"\n#[allow(dead_code)]\n{PROBE}{n}() {{}}\n".encode())


def run(argv: tuple[str, ...]) -> None:
    """Run `argv` at the repo root in its own process group, killed whole if this process is stopped, also while the build is being started; a failed build ends the measurement."""
    held = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT, signal.SIGTERM})
    child = subprocess.Popen(
        argv,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        signal.pthread_sigmask(signal.SIG_SETMASK, held)
        _, stderr = child.communicate()
    except BaseException:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(child.pid, signal.SIGKILL)
        child.wait()
        raise
    if child.returncode != 0:
        sys.exit(f"{' '.join(argv)} exited {child.returncode}:\n{stderr[-4000:]}")


def measure(
    argv: tuple[str, ...],
    path: Path,
    runs: int,
    build: Build = run,
    change: Callable[[Path, bytes, int], None] = edit,
    clock: Callable[[], float] = time.perf_counter,
) -> list[float]:
    """Seconds of `runs` builds of `argv`, each after a code edit of `path`, after one untimed build; `path` is restored even on failure."""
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


def stop_on_sigterm(signum: int, frame: object) -> None:
    """End the run as SIGINT does, so the `finally` that restores the file runs."""
    raise SystemExit(
        f"crate_timing: stopped by signal {signum}; the edited file is restored"
    )


def main(
    argv: list[str], build: Build = run, timer: Callable[..., list[float]] = measure
) -> int:
    """Print the timing table for each command, or run the self-test."""
    if argv == ["--self-test"]:
        return self_test()
    parser = argparse.ArgumentParser(
        prog="crate_timing", description=__doc__.splitlines()[0]
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=RUNS,
        help=f"timed builds per command (default {RUNS})",
    )
    parser.add_argument(
        "--edit",
        default=EDIT,
        help=f"repo-relative file whose code edit is timed (default {EDIT})",
    )
    args = parser.parse_args(argv)
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    path = ROOT / args.edit
    if not path.is_file():
        parser.error(f"--edit {args.edit}: no such file under {ROOT}")
    original = path.read_bytes()
    if PROBE.encode() in original:
        sys.exit(
            f"{args.edit} holds a `{PROBE}` line from an interrupted run: restore it with git first"
        )
    digest = hashlib.sha256(original).hexdigest()
    signal.signal(signal.SIGTERM, stop_on_sigterm)
    print(
        f"crate_timing: code edit of {args.edit}, {args.runs} timed runs per command after one untimed build"
    )
    print(f"load average (1 5 15 min) before: {load_average()}")
    print("| Command | Median s | Min s | Max s |")
    print("|---|---|---|---|")
    for command in COMMANDS:
        print(row(command, timer(command, path, args.runs, build=build)), flush=True)
    print(f"load average (1 5 15 min) after: {load_average()}")
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        sys.exit(
            f"{args.edit} differs from its snapshot after the runs: restore it with git"
        )
    return 0


def outcome(
    argv: list[str], build: Build, timer: Callable[..., list[float]] = measure
) -> tuple[object, str]:
    """What `main(argv)` returned or exited with, and what it printed."""
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        try:
            result: object = main(argv, build=build, timer=timer)
        except SystemExit as stop:
            result = stop.code
    return result, out.getvalue()


def self_test() -> int:
    """Edits are fresh code made before the clock starts; the file is restored on failure and on a real SIGTERM sent during `main`; a stopped build leaves no process behind; `main` honours `--runs`, refuses a failed build, a probe left behind and a changed file, and prints both load lines."""
    log: list[str] = []
    ticks = iter([0.0, 3.0, 10.0, 11.0, 20.0, 28.0])

    def tick() -> float:
        """The next fake clock reading, logged."""
        log.append("clock")
        return next(ticks)

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "x.rs"
        clean = b"fn a() {}\n"
        path.write_bytes(clean)
        seen: list[bytes] = []

        def change(p: Path, snapshot: bytes, n: int) -> None:
            """Edit for real and log the edit."""
            edit(p, snapshot, n)
            seen.append(p.read_bytes())
            log.append(f"edit {n}")

        seconds = measure(
            ("cargo", "check"),
            path,
            3,
            build=lambda argv: log.append("build"),
            change=change,
            clock=tick,
        )
        timed = [
            step for n in range(3) for step in (f"edit {n}", "clock", "build", "clock")
        ]
        assert log == ["build", *timed], log
        assert seconds == [3.0, 1.0, 8.0], seconds
        assert seen == [
            clean
            + f"\n#[allow(dead_code)]\nfn __crate_timing_probe_{n}() {{}}\n".encode()
            for n in range(3)
        ], seen
        assert path.read_bytes() == clean, path.read_bytes()

        def failing(argv: tuple[str, ...]) -> None:
            """A build that fails once the file is edited."""
            if path.read_bytes() != clean:
                raise SystemExit("build failed")

        with contextlib.suppress(SystemExit):
            measure(("cargo", "check"), path, 2, build=failing)
        assert path.read_bytes() == clean, "a failed build must leave the file restored"

        def terminated(argv: tuple[str, ...]) -> None:
            """A build interrupted by SIGTERM once the file is edited."""
            if path.read_bytes() != clean:
                stop_on_sigterm(signal.SIGTERM, None)

        with contextlib.suppress(SystemExit):
            measure(("cargo", "check"), path, 2, build=terminated)
        assert path.read_bytes() == clean, "SIGTERM must leave the file restored"

        sigterms: list[int] = []
        before = signal.signal(
            signal.SIGTERM, lambda signum, frame: sigterms.append(signum)
        )

        def signalled(argv: tuple[str, ...]) -> None:
            """A build that receives a real SIGTERM once the file is edited."""
            if path.read_bytes() != clean:
                os.kill(os.getpid(), signal.SIGTERM)

        code, _ = outcome(["--runs", "2", "--edit", str(path)], build=signalled)
        signal.signal(signal.SIGTERM, before)
        assert isinstance(code, str) and "stopped by signal 15" in code, (
            code,
            sigterms,
        )
        assert path.read_bytes() == clean, "a SIGTERM during main must restore the file"

        class SlowStart(subprocess.Popen):
            """A build whose start returns after its SIGTERM was sent."""

            def __init__(self, *args: Any, **kwargs: Any) -> None:
                """Start the build, then wait."""
                super().__init__(*args, **kwargs)
                time.sleep(0.2)

        pidfile = Path(tmp) / "grandchild.pid"
        before = signal.signal(signal.SIGTERM, stop_on_sigterm)
        with (
            mock.patch.object(subprocess, "Popen", SlowStart),
            contextlib.suppress(SystemExit),
        ):
            run(("sh", "-c", f"sleep 600 & echo $! > {pidfile}; kill -TERM $PPID"))
            raise AssertionError("run must end when SIGTERM stops it")
        signal.signal(signal.SIGTERM, before)
        grandchild = pidfile.read_text().strip()
        states = subprocess.run(
            ("ps", "-o", "stat=", "-p", grandchild),
            capture_output=True,
            text=True,
            check=False,
        ).stdout.strip()
        assert states == "" or states.startswith("Z"), (
            f"a build's grandchild survived SIGTERM: {states}"
        )

        builds: list[tuple[str, ...]] = []
        code, printed = outcome(
            ["--runs", "2", "--edit", str(path)], build=builds.append
        )
        assert code == 0, (code, printed)
        assert builds == [c for c in COMMANDS for _ in range(3)], builds
        assert (
            "load average (1 5 15 min) before: " in printed
            and "load average (1 5 15 min) after: " in printed
        ), printed
        assert path.read_bytes() == clean
        assert signal.getsignal(signal.SIGTERM) is stop_on_sigterm, (
            "main must restore the file on SIGTERM"
        )

        def broken(argv: tuple[str, ...]) -> None:
            """A build that fails."""
            raise SystemExit(f"{' '.join(argv)} exited 101")

        code, _ = outcome(["--runs", "1", "--edit", str(path)], build=broken)
        assert code == "cargo check exited 101", code
        assert path.read_bytes() == clean

        def leaves_an_edit(
            argv: tuple[str, ...], p: Path, runs: int, build: Build
        ) -> list[float]:
            """A timer whose edit is never restored."""
            p.write_bytes(p.read_bytes() + b"// left\n")
            return [1.0]

        code, _ = outcome(
            ["--edit", str(path)], build=builds.append, timer=leaves_an_edit
        )
        assert isinstance(code, str) and "differs from its snapshot" in code, code
        edit(path, clean, 0)
        code, _ = outcome(["--edit", str(path)], build=builds.append)
        assert isinstance(code, str) and "interrupted run" in code, code
        path.write_bytes(clean)

    with contextlib.suppress(SystemExit):
        run(("false",))
        raise AssertionError("run must refuse a command that exits non-zero")
    run(("true",))
    assert (
        row(("cargo", "check"), seconds) == "| `cargo check` | 3.00 | 1.00 | 8.00 |"
    ), row(("cargo", "check"), seconds)
    assert (
        row(("cargo", "check"), [9.0, 1.0, 2.0, 3.0])
        == "| `cargo check` | 2.50 | 1.00 | 9.00 |"
    )
    print("crate_timing self-test ok")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
