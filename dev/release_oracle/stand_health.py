"""The stand's servers staying up, said once: one verdict (ALIVE / DOWN / UNREADABLE) that every stage grading a live cell reads.

On 2026-11-02 the state DB went into recovery mode (a backend SIGQUIT, then a docker VM stall); 76 cells failed with
`the database system is in recovery mode` and the gate graded them as product reds. The watchdog (`readiness.watchdog`) reads
the disks, the state DB and the stand containers; a DOWN from any probe makes the run STAND-INVALID. A cell that ran while the stand was DOWN or UNREADABLE (`judge`) is INFRA, never a
SKIP and never a FAIL with the panic text. None of it reads rivet's own output, so a product bug that cannot connect while
the server is healthy stays a product red.

    python3 -m dev.release_oracle.stand_health --self-test
"""

from __future__ import annotations

import re
import sys
import threading
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

__all__ = ["Kind", "StandVerdict", "ALIVE", "classify", "judge", "BringUpError"]

WATCH = "stand:"
UNAVAILABLE_EXIT = 75
ORACLE_PANIC_TEXTS = ("oracle error: ", "rig oracle printed no JSON verdict", "oracle verdict ", "the rig oracle's pairs: ")
DOWN_MARK = "RIVET-STAND-DOWN"
DOWN_LINE = re.compile(re.escape(DOWN_MARK) + r" [\w.-]+: ")
ORACLE_PANIC = re.compile(r"^[ \t]*(?:" + "|".join(map(re.escape, ORACLE_PANIC_TEXTS)) + r").*", re.M)
ORACLE_CRASH_TEXT = "oracle crashed: "
ORACLE_LINE = re.compile(r"^[ \t]*(?:" + "|".join(map(re.escape, (*ORACLE_PANIC_TEXTS, ORACLE_CRASH_TEXT))) + r").*", re.M)


class Kind(str, Enum):
    """What the evidence says about the stand."""

    ALIVE = "ALIVE"
    DOWN = "DOWN"
    UNREADABLE = "UNREADABLE"


@dataclass(frozen=True)
class StandVerdict:
    """The stand's state as one value: ALIVE, DOWN for a reason, or UNREADABLE for a reason."""

    kind: Kind
    reason: str = ""

    @property
    def alive(self) -> bool:
        return self.kind is Kind.ALIVE


ALIVE = StandVerdict(Kind.ALIVE)
_RANK = {Kind.ALIVE: 0, Kind.UNREADABLE: 1, Kind.DOWN: 2}


def down(reason: str) -> StandVerdict:
    """The stand is DOWN for `reason`."""
    return StandVerdict(Kind.DOWN, reason)


def unreadable(reason: str) -> StandVerdict:
    """The stand could not be read, for `reason`."""
    return StandVerdict(Kind.UNREADABLE, reason)


def classify(evidence: Iterable[StandVerdict]) -> StandVerdict:
    """The one verdict of the stand: the worst of the evidence (DOWN over UNREADABLE over ALIVE), with the reasons of that kind."""
    items = list(evidence)
    worst = max((v.kind for v in items), key=_RANK.__getitem__, default=Kind.ALIVE)
    if worst is Kind.ALIVE:
        return ALIVE
    return StandVerdict(worst, "; ".join(dict.fromkeys(v.reason for v in items if v.kind is worst and v.reason)))


def from_text(text: str) -> StandVerdict:
    """DOWN when a live cell's panic carries the down mark of a stand service (`need.rs`), UNREADABLE when the rig oracle graded nothing (timed out, killed, transport unavailable), else ALIVE (an `oracle crashed:` exit is a harness finding)."""
    if DOWN_LINE.search(text):
        return down(text.strip()[:300])
    crash = ORACLE_PANIC.search(text)
    return unreadable(crash.group(0).strip()[:300]) if crash else ALIVE


class BringUpError(RuntimeError):
    """An engine x version that did not come up: the one failure `bring_up` raises, with the last probe's reason."""


class Book:
    """The stand facts of one run: watchdog verdicts as episodes with a start and an end, and which targets ever answered."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock, self._lock = clock, threading.Lock()
        self._episodes: list[list] = []
        self._up: set[str] = set()

    def mark(self) -> float:
        """Now, on the book's clock: the start of a window a later `judge` reads."""
        return self._clock()

    def note(self, source: str, verdict: StandVerdict) -> None:
        """Record what `source` says now: ALIVE closes its open episode, another kind opens one."""
        with self._lock:
            now = self._clock()
            open_ = next((e for e in self._episodes if e[0] == source and e[3] is None), None)
            if verdict.alive:
                self._up.add(source)
            if open_ is not None and open_[1].kind is verdict.kind:
                open_[1] = verdict
                return
            if open_ is not None:
                open_[3] = now
            if not verdict.alive:
                self._episodes.append([source, verdict, now, None])

    def seen_up(self, source: str) -> bool:
        """Did `source` answer at any time in this run?"""
        with self._lock:
            return source in self._up

    def judge(self, text: str = "", since: float | None = None) -> StandVerdict:
        """The verdict for a cell that ran from `since` (default: now): its panic text and every watchdog episode open since."""
        t0 = self.mark() if since is None else since
        with self._lock:
            held = [v for s, v, _, end in self._episodes if s.startswith(WATCH) and (end is None or end >= t0)]
        return classify([from_text(text), *held])


BOOK = Book()


def judge(text: str = "", since: float | None = None) -> StandVerdict:
    """`BOOK.judge`: how a stage reads the stand for a live cell."""
    return BOOK.judge(text, since)




def self_test() -> None:
    """A recovery-mode reply and a dead socket are the state DB down, an auth request is not; a container OOM or death is DOWN and an unreadable docker UNREADABLE; a cell reads the stand through one verdict; a target is proven ready by one probe with a deadline."""
    assert classify([]) == ALIVE and classify([ALIVE, ALIVE]) == ALIVE
    assert classify([ALIVE, unreadable("a")]).kind is Kind.UNREADABLE
    assert classify([unreadable("a"), down("b"), down("c")]) == down("b; c"), "DOWN outranks UNREADABLE"
    assert from_text("thread 't' panicked at x.rs:1:1:\nRIVET-STAND-DOWN postgres-state: live test requires Postgres reachable on 127.0.0.1:5433.").kind is Kind.DOWN
    assert from_text("live test requires Postgres reachable.").alive, "the words alone are not the mark"
    need_rs = (Path(__file__).resolve().parents[2] / "tests" / "common" / "need.rs").read_text()
    assert f'pub const DOWN_MARK: &str = "{DOWN_MARK}";' in need_rs, "need.rs and stand_health.DOWN_MARK spell the mark differently"
    assert from_text("assertion failed: rows == 3").alive, "a product panic is not the stand"
    for crash in ("oracle error: dev/release_oracle/rig_oracle.py grade exited exit status: 1 (an oracle bug, never a verdict)",
                  "rig oracle printed no JSON verdict (EOF while parsing a value):",
                  "oracle verdict has no `failures` array (the contract is `skip: str` or `failures: [str]`): {}",
                  "the rig oracle's pairs: boom; got {}"):
        assert from_text(crash).kind is Kind.UNREADABLE, f"the oracle's own crash graded nothing: {crash}"
    for verdict in ("rig oracle: COUNT(*): source 10, delivered 6", "Connection reset by peer (os error 104)"):
        assert from_text(verdict).alive, f"a finding or a product io error is a verdict: {verdict}"
    verify_rs = (Path(__file__).resolve().parents[2] / "tests" / "common" / "verify.rs").read_text()
    assert all(text in verify_rs for text in ORACLE_PANIC_TEXTS), "tests/common/verify.rs no longer panics with every text the classifier reads"
    assert f"const ORACLE_UNAVAILABLE_EXIT: i32 = {UNAVAILABLE_EXIT};" in verify_rs, "verify.rs and stand_health.UNAVAILABLE_EXIT name different exit statuses"
    assert from_text("oracle crashed: dev/release_oracle/rig_oracle.py grade exited exit status: 1 after 1.2s: _duckdb.InvalidInputException").alive, \
        "an oracle that crashed on a stand that answered is a finding about the harness, never INFRA"
    assert ORACLE_CRASH_TEXT in verify_rs and ORACLE_CRASH_TEXT not in "".join(ORACLE_PANIC_TEXTS)
    crashed = "thread 't' panicked at tests/x.rs:1:1:\nwrapped:\n  oracle crashed: dev/release_oracle/rig_oracle.py grade exited 1\n"
    assert ORACLE_LINE.search(crashed).group(0).strip().startswith(ORACLE_CRASH_TEXT), "the gate summary keeps the crash line"

    ticks = [0.0]
    book = Book(lambda: ticks[0])
    book.note(WATCH + "state DB", down("57P03 recovery"))
    t0 = book.mark()
    assert book.judge("", t0).kind is Kind.DOWN, "a cell that runs while an episode is open is graded by it"
    ticks[0] = 10.0
    book.note(WATCH + "state DB", ALIVE)
    ticks[0] = 20.0
    assert book.judge("", 15.0).alive, "an episode that closed before the cell began does not touch it"
    assert book.judge("", 5.0).kind is Kind.DOWN, "an episode that closed while the cell ran does"
    book.note(WATCH + "containers", unreadable("docker events exited 1"))
    assert book.judge("", 20.0).kind is Kind.UNREADABLE
    book.note("tcp 127.0.0.1:1", down("not ready"))
    assert "not ready" not in book.judge("", 0.0).reason, "a store that no cell used is not the verdict of every cell"

    print("stand_health self-test: ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    else:
        print(__doc__)
