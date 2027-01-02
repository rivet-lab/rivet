#!/usr/bin/env python3
"""The stand locks for the Python tools (ADR-0043 S3); the live cells take the same files in tests/common/stand_lock.rs.

    stand_lock.py --self-test

`with hold(container, alone=True)`: nobody else uses the server until the block ends. Without `alone` other readers pass.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from pathlib import Path

DIR = Path("/tmp")


@contextlib.contextmanager
def hold(container: str | None, *, alone: bool, root: Path = DIR) -> Iterator[None]:
    """Hold the stand lock of `container` for the block, waiting behind whoever asked first; no container is a refusal, for the lock would not reach the server."""
    if not container:
        raise RuntimeError("no container of this machine publishes the server: its stand lock would not reach it, run this on the stand's machine")
    how = fcntl.LOCK_EX if alone else fcntl.LOCK_SH
    turnstile, lock = (os.open(root / f"rivet-stand-{container}.{kind}", os.O_RDWR | os.O_CREAT, 0o666) for kind in ("turnstile", "lock"))
    try:
        asked = time.monotonic()
        fcntl.flock(turnstile, how)
        fcntl.flock(lock, how)
        fcntl.flock(turnstile, fcntl.LOCK_UN)
        waited = time.monotonic() - asked
        if waited >= 1:
            print(f"RIVET-STAND-LOCK waited {waited:.1f}s for {container} ({'exclusive' if alone else 'shared'})", file=sys.stderr, flush=True)
        yield
    finally:
        for fd in (lock, turnstile):
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)


def self_test() -> int:
    """Readers share, a changer waits for them and goes before a later reader, a missing container is refused, and the block's error frees the lock."""
    with tempfile.TemporaryDirectory() as d:
        root, order = Path(d), []

        def taker(name: str, alone: bool) -> threading.Thread:
            def body() -> None:
                with hold("my", alone=alone, root=root):
                    order.append(name)
                    time.sleep(0.2)
            t = threading.Thread(target=body, daemon=True)
            t.start()
            time.sleep(0.4)
            return t

        with hold("my", alone=False, root=root):
            taker("reader", False).join(10)
            assert order == ["reader"], f"a second reader waited: {order}"
            waiting = [taker("changer", True), taker("late reader", False)]
            assert order == ["reader"], f"someone passed a held lock: {order}"
        for t in waiting:
            t.join(10)
        assert order == ["reader", "changer", "late reader"], order
        with contextlib.suppress(KeyError), hold("my", alone=True, root=root):
            raise KeyError
        with hold("my", alone=True, root=root):
            pass
        try:
            with hold(None, alone=True, root=root):
                raise AssertionError("a server no container publishes was locked")
        except RuntimeError:
            pass
    print("stand_lock self-test: ok")
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    raise SystemExit(self_test() if sys.argv[1:] == ["--self-test"] else __doc__)
