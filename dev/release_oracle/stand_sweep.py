"""Drop replication slots a dead gate left on the stand's PostgreSQL servers, before the gate starts.

A killed run leaves its slot behind (1.2 GB of WAL on 2026-10-22), and every later `rivet doctor`
on that server fails on "inactive slot(s) are pinning WAL" — a red with no product cause. A slot is
stale when it is inactive, the one object-name grammar (`dev/pytools/registry.py::owner`) names its
owner, and that owner is gone or the slot has been seen inactive for `MAX_AGE_H` hours: a live pid may
be a reused one (PostgreSQL 16 keeps no slot age, so the age is the sweep's own record). Until
`legacy_object_names.until`, `registry.legacy_gate` also judges every other name by main's gate rule: an
inactive `upg_`/`rivet_` slot goes when its trailing pid is gone, or after its age. Any other name is never dropped.

    python3 -m dev.release_oracle.stand_sweep --self-test
"""

from __future__ import annotations

import json
import os
import socket
import sys
import time

from ..pytools import registry
from .core import ROOT

__all__ = ["stale_slots", "sweep"]

MAX_AGE_H = 24
SEEN = ROOT / "target" / "stand-slots-seen.json"
URLS = ("RIVET_CDC_POSTGRES_URL", "RIVET_ORACLE_POSTGRES_URL")


def _judged(name: str, orphaned) -> bool | None:
    """Whether the gate sweep drops `name` at once, waits for its age, or (None) never judges it: the grammar, then main's gate rule."""
    if registry.owner(name) is not None:
        return orphaned(name)
    return registry.legacy_gate(name)


def stale_slots(slots: list[tuple[str, bool]], seen: dict[str, float], now: float,
                orphaned=registry.orphaned, max_age_h: float = MAX_AGE_H) -> tuple[list[str], dict[str, float]]:
    """(slots to drop, the inactive judged slots' first-seen times to keep) from (name, active) rows."""
    drop, keep = [], {}
    for name, active in slots:
        gone = None if active else _judged(name, orphaned)
        if gone is None:
            continue
        first = seen.get(name, now)
        if gone or now - first >= max_age_h * 3600:
            drop.append(name)
        else:
            keep[name] = first
    return drop, keep


def sweep() -> list[str]:
    """Drop the stale slots on each stand PostgreSQL the gate names; one line per server and per drop."""
    from .cdc import _psql

    try:
        seen = json.loads(SEEN.read_text())
    except (OSError, ValueError):
        seen = {}
    said, kept, now = [], {}, time.time()
    for var in URLS:
        url = os.environ.get(var, "")
        if not url:
            continue
        p = _psql(url, "-Atc", "SELECT slot_name, active FROM pg_replication_slots ORDER BY slot_name")
        if not p.ok:
            said.append(f"slot sweep: {var} unreadable ({(p.stderr or p.stdout or '').strip()[:120]})")
            continue
        rows = [(n, a == "t") for n, _, a in (ln.partition("|") for ln in p.out.splitlines() if "|" in ln)]
        drop, keep = stale_slots(rows, {k.split(" ", 1)[1]: v for k, v in seen.items() if k.startswith(var + " ")}, now)
        kept.update({f"{var} {k}": v for k, v in keep.items()})
        for name in drop:
            q = _psql(url, "-Atc", f"SELECT pg_drop_replication_slot('{name}') FROM pg_replication_slots "
                                   f"WHERE slot_name = '{name}' AND NOT active")
            said.append(f"slot sweep: {var} dropped stale slot {name}" if q.ok
                        else f"slot sweep: {var} could not drop {name}: {(q.stderr or '').strip()[:120]}")
    SEEN.parent.mkdir(parents=True, exist_ok=True)
    SEEN.write_text(json.dumps(kept, sort_keys=True))
    return said


def self_test() -> None:
    """Only inactive grammar-owned slots go: a gone owner at once, any owner after its age; an active or unminted slot stays."""
    now, dead, live, day = 1_000_000.0, 2**22 + 12345, os.getpid(), 25 * 3600
    away = f"perf_pg_h{registry.host_tag_of(b'another-host')}_{live}r4"
    mine = f"hints_h{registry.host_tag_of(socket.gethostname().encode())}_{dead}r6"
    rows = [(f"upg_po_{dead}r0", False), (f"upg_po_{live}r1", False), (f"upg_po_{dead}r2", True),
            (f"rivet_cdc_{live}r3", False), (away, False), (f"soak_pg_{live}r5", False), (mine, False),
            ("perf_pg", False), ("app_slot", False), ("app_2024_1", False), (f"app_{dead}", False)]
    seen = {away: now - day, f"rivet_cdc_{live}r3": now - 3600, f"soak_pg_{live}r5": now - day,
            "app_2024_1": now - day, f"app_{dead}": now - day}
    drop, keep = stale_slots(rows, seen, now)
    assert drop == [f"upg_po_{dead}r0", away, f"soak_pg_{live}r5", mine], drop
    assert keep == {f"upg_po_{live}r1": now, f"rivet_cdc_{live}r3": now - 3600}, keep
    assert stale_slots([("rivet_x_1r0", False)], {}, now)[0] == [], "a live owner's slot first seen now is kept"
    assert stale_slots([("rivet_x_1r0", False)], {"rivet_x_1r0": now - day}, now)[0] == ["rivet_x_1r0"], \
        "a slot whose pid a live process reused is dropped after its age"
    _legacy_self_test(now, dead, live, day)
    print("stand_sweep self-test: ok")


def _legacy_self_test(now: float, dead: int, live: int, day: int) -> None:
    """Each slot name main minted gets main's verdict from the gate sweep and the slot sweep: now, after 24 h, or kept."""
    from unittest import mock

    from ..pytools import sweep as slot_sweep

    rows = [  # name, active, main's gate sweep, main's slot sweep (sweep.py `_pg_slots`)
        (f"upg_po_{dead}", False, "now", "kept"), (f"upg_po_{live}", False, "24h", "kept"),
        (f"upg_potzn_{dead}", False, "now", "kept"), (f"upg_pone_{dead}", False, "now", "kept"),
        (f"upg_poabaspo{dead}", False, "24h", "kept"), (f"upg_po_{dead}", True, "kept", "kept"),
        (f"rivet_pgd_scan_x_{dead}_slot", False, "24h", "kept"), ("rivet_rivet_public_cdc", False, "24h", "kept"),
        ("rivet_state_identity", False, "24h", "kept"), ("rivet_state_identity_snap", False, "24h", "kept"),
        ("rivet_matrix_soak", False, "24h", "now"), (f"rivet_matrix_soak_{dead}_0", False, "24h", "now"),
        (f"rivet_x_slot_{dead}_0", False, "24h", "now"), (f"rivet_x_slot_{live}_0", False, "24h", "kept"),
        ("app_2024_1", False, "kept", "now"), ("app_slot", False, "kept", "kept"), ("pg_extra_11", False, "kept", "kept"),
    ]

    def gate(name: str, active: bool) -> str:
        """The gate sweep's verdict on one slot: dropped at first sight, after its age, or kept."""
        if stale_slots([(name, active)], {}, now)[0]:
            return "now"
        return "24h" if stale_slots([(name, active)], {name: now - day}, now)[0] else "kept"

    with mock.patch.object(registry, "_gone", lambda pid: pid != live):
        got = [(n, a, gate(n, a), "now" if not a and slot_sweep._orphaned(n) else "kept") for n, a, _, _ in rows]
    assert got == rows, [(g, r) for g, r in zip(got, rows) if g != r]


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    else:
        print("\n".join(sweep()) or "slot sweep: nothing stale")
