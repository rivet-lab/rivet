#!/usr/bin/env python3
"""Run a command in one of N machine-wide live-test slots (OS advisory locks), or in all of them.

    live_slot.py [--slots N] [--all] -- CMD ...   take a slot (or every slot), then exec CMD
    live_slot.py --self-test

The lock lives on the open file, which CMD inherits across exec: the slot frees when the
last process holding it exits, however it dies (SIGKILL included). No pid files.
A holder writes its pid into the slot file and exports RIVET_LIVE_SLOT, so a nested call under it
(make test-live wraps its own nextest run) reuses the held slot instead of waiting for a second one.
"""

from __future__ import annotations

import argparse
import fcntl
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

DEFAULT_DIR = Path.home() / ".cache" / "rivet" / "live-slots"


def try_lock(path: Path) -> int | None:
    """An fd holding an exclusive lock on `path`, or None when another process holds it."""
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except BlockingIOError:
        os.close(fd)
        return None


def held_above(root: Path) -> list[Path]:
    """The slot files under `root` the holder named in RIVET_LIVE_SLOT (`<pid>@<path>`) still holds; a slot freed or taken over since is not held."""
    named = (s.partition("@") for s in os.environ.get("RIVET_LIVE_SLOT", "").split(os.pathsep) if s)
    return [Path(p) for pid, _, p in named if Path(p).parent == root and holder(Path(p)) == pid]


def holder(path: Path) -> str | None:
    """The pid written by the process that locked `path`, or None when nobody holds the lock."""
    if not path.is_file():
        return None
    fd = try_lock(path)
    if fd is not None:
        os.close(fd)
        return None
    return path.read_text()


def acquire(slots: int, take_all: bool, root: Path, held: list[Path]) -> tuple[list[int], list[Path], str]:
    """Lock one free slot (polling), or every slot not already held; return fds, paths and which slots."""
    root.mkdir(parents=True, exist_ok=True)
    paths = [root / f"slot-{i}.lock" for i in range(slots)]
    if take_all:
        paths = sorted((set(paths) | set(root.glob("slot-*.lock"))) - set(held))
        fds = []
        for p in paths:
            fd = os.open(p, os.O_RDWR | os.O_CREAT, 0o644)
            fcntl.flock(fd, fcntl.LOCK_EX)
            fds.append(fd)
        return fds, paths, f"all {len(paths) + len(held)} slots"
    while True:
        for i, p in enumerate(paths):
            fd = try_lock(p)
            if fd is not None:
                return [fd], [p], f"slot {i + 1}/{slots}"
        time.sleep(1)


def run(argv: list[str]) -> int:
    """Take the slot(s) the enclosing holder does not already hold, say how long that took, and exec the command."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--slots", type=int, default=2, help="machine-wide live slots (default 2)")
    ap.add_argument("--all", action="store_true", help="take every slot (the timed release gate)")
    ap.add_argument("--dir", type=Path, default=DEFAULT_DIR, help=argparse.SUPPRESS)
    ap.add_argument("cmd", nargs=argparse.REMAINDER)
    a = ap.parse_args(argv)
    cmd = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
    if not cmd or a.slots < 1:
        ap.error("usage: live_slot.py [--slots N] [--all] -- CMD ...")
    root = a.dir.resolve()
    held = held_above(root)
    if held and not a.all:
        print(f"live-slot: nested under {held[0].name}, taking no second slot: {' '.join(cmd)}", file=sys.stderr, flush=True)
        os.execvp(cmd[0], cmd)
    t0 = time.monotonic()
    fds, paths, which = acquire(a.slots, a.all, root, held)
    print(f"live-slot: holding {which} after waiting {time.monotonic() - t0:.1f}s: {' '.join(cmd)}",
          file=sys.stderr, flush=True)
    for fd in fds:
        os.set_inheritable(fd, True)
        os.ftruncate(fd, 0)
        os.write(fd, str(os.getpid()).encode())
    above = [s for s in os.environ.get("RIVET_LIVE_SLOT", "").split(os.pathsep) if Path(s.partition("@")[2]) in held]
    os.environ["RIVET_LIVE_SLOT"] = os.pathsep.join([*above, *(f"{os.getpid()}@{p}" for p in paths)])
    os.execvp(cmd[0], cmd)


def self_test() -> int:
    """Two holders block a third; SIGKILL frees a slot; --all waits for every slot; a nested call takes no second slot."""
    me = [sys.executable, str(Path(__file__).resolve())]
    procs: list[subprocess.Popen] = []
    with tempfile.TemporaryDirectory() as d:
        def start(*extra: str) -> subprocess.Popen:
            p = subprocess.Popen([*me, "--slots", "2", "--dir", d, *extra], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            procs.append(p)
            return p
        nested = [*me, "--slots", "2", "--dir", d]
        try:
            a, b = start("--", "sleep", "60"), start("--", "sleep", "60")
            time.sleep(1.5)
            third = start("--", "true")
            time.sleep(2.5)
            assert third.poll() is None, "a third holder ran while two slots were taken"
            os.kill(a.pid, signal.SIGKILL)
            a.wait()
            assert third.wait(timeout=10) == 0, "killing a holder did not free its slot"
            inner = start("--", *nested, "--", *nested, "--", "true")
            assert inner.wait(timeout=10) == 0, "a nested call waited for a second slot while one was held"
            stale = {**os.environ, "RIVET_LIVE_SLOT": f"{a.pid}@{Path(d).resolve() / 'slot-0.lock'}"}
            told = subprocess.run([*nested, "--", "true"], env=stale, capture_output=True, text=True, timeout=10).stderr
            assert "holding slot" in told, f"a slot its holder no longer has was trusted: {told}"
            gate = start("--all", "--", "true")
            time.sleep(2)
            assert gate.poll() is None, "--all ran while a slot was held"
            b.kill()
            b.wait()
            assert gate.wait(timeout=10) == 0, "--all did not run once every slot was free"
            c = start("--", "sleep", "60")
            time.sleep(1.5)
            nested_gate = start("--", *nested, "--all", "--", "true")
            time.sleep(2.5)
            assert nested_gate.poll() is None, "a nested --all ran while another holder kept a slot"
            c.kill()
            c.wait()
            assert nested_gate.wait(timeout=10) == 0, "a nested --all did not run once the other slot was free"
        finally:
            for p in procs:
                p.kill()
                p.wait()
    print("live_slot self-test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(self_test() if sys.argv[1:] == ["--self-test"] else run(sys.argv[1:]))
