"""Drop replication slots a dead gate left on the stand's PostgreSQL servers, before the gate starts.

A killed run leaves its slot behind (1.2 GB of WAL on 2026-10-22), and every later `rivet doctor`
on that server fails on "inactive slot(s) are pinning WAL" — a red with no product cause. A slot is
stale when it is inactive, the one object-name grammar (`dev/pytools/registry.py::owner`) names its
owner, and that owner is gone, or another machine minted it and the slot has been seen inactive for
`MAX_AGE_H` hours (PostgreSQL 16 keeps no slot age, so the age is the sweep's own record).

    python3 -m dev.release_oracle.stand_sweep --self-test
"""

from __future__ import annotations

import json
import os
import sys
import time

from ..pytools import registry
from .core import ROOT

__all__ = ["stale_slots", "sweep"]

MAX_AGE_H = 24
SEEN = ROOT / "target" / "stand-slots-seen.json"
URLS = ("RIVET_CDC_POSTGRES_URL", "RIVET_ORACLE_POSTGRES_URL")


def stale_slots(slots: list[tuple[str, bool]], seen: dict[str, float], now: float,
                orphaned=registry.orphaned, max_age_h: float = MAX_AGE_H) -> tuple[list[str], dict[str, float]]:
    """(slots to drop, the inactive grammar-owned slots' first-seen times to keep) from (name, active) rows."""
    drop, keep = [], {}
    for name, active in slots:
        o = registry.owner(name)
        if active or o is None:
            continue
        first = seen.get(name, now)
        if orphaned(name) or (not registry.judged_here(o) and now - first >= max_age_h * 3600):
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
    """Only inactive grammar-owned slots go: a gone owner at once, another machine's after its age; an active, live-owned or unowned slot stays."""
    now, dead, live = 1_000_000.0, 2**22 + 12345, os.getpid()
    away = f"perf_pg_h{registry.host_tag_of(b'another-host')}_{live}_4"
    rows = [(f"upg_po_{dead}_0", False), (f"upg_po_{live}_1", False), (f"upg_po_{dead}_2", True),
            (f"rivet_cdc_{live}_3", False), (away, False), (f"soak_pg_{live}_5", False), ("rivet_rivet_public_cdc", False),
            ("perf_pg", False), ("rivet_matrix_soak", False), ("app_slot", False)]
    seen = {away: now - 25 * 3600, f"rivet_cdc_{live}_3": now - 3600, f"soak_pg_{live}_5": now - 25 * 3600,
            "rivet_rivet_public_cdc": now - 25 * 3600}
    drop, keep = stale_slots(rows, seen, now)
    assert drop == [f"upg_po_{dead}_0", away], drop
    assert keep == {f"upg_po_{live}_1": now, f"rivet_cdc_{live}_3": now - 3600, f"soak_pg_{live}_5": now - 25 * 3600}, \
        f"a slot whose owner runs on this machine is never dropped by age: {keep}"
    assert stale_slots([(f"rivet_x_{live}_0", False)], {}, now)[0] == [], "a live owner's slot first seen now is kept"
    print("stand_sweep self-test: ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    else:
        print("\n".join(sweep()) or "slot sweep: nothing stale")
