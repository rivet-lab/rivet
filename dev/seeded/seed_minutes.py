"""The measured minutes of every switched seed, read from the shard logs of finished Nightly Recall runs, and what a seed costs a shard.

    python3 -m dev.seeded.seed_minutes refresh RUN_ID [RUN_ID ...]    read the shard logs of the runs and rewrite seed_minutes.json
    python3 -m dev.seeded.seed_minutes --self-test
"""

from __future__ import annotations

import functools
import json
import re
import statistics
import subprocess
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

TABLE_PATH = Path(__file__).resolve().parent / "seed_minutes.json"
REPO = "rivet-lab/rivet"
PHASE_LINE = re.compile(r"^\ufeff?(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)\S*Z (?:▸ (SWITCHED BUILD|SWITCH) (?:— |(\S+) — )|\s+seeded-defect recall took )", re.M)


@dataclass(frozen=True)
class Table:
    """Per-switch minutes of the switched run, and the work minutes (control included) one such minute stands for."""

    switches: dict[str, float]
    work_per_minute: float


def parse_log(text: str) -> tuple[float, dict[str, float]]:
    """(control minutes, minutes per switch) of one shard log: a phase lasts until the next one starts."""
    marks = [(datetime.fromisoformat(at), kind, switch) for at, kind, switch in PHASE_LINE.findall(text)]
    control, switches = 0.0, {}
    for (start, kind, switch), (end, _, _) in zip(marks, marks[1:], strict=False):
        minutes = (end - start).total_seconds() / 60
        if kind == "SWITCH":
            switches[switch] = minutes
        elif kind:
            control += minutes
    return control, switches


def build_table(logs: Iterable[str], runs: Sequence[str]) -> dict:
    """The table JSON of the shard `logs` of `runs`: the median minutes of each switch, and all work minutes over the switched ones."""
    seen: dict[str, list[float]] = {}
    control = 0.0
    for log in logs:
        c, switches = parse_log(log)
        control += c
        for s, m in switches.items():
            seen.setdefault(s, []).append(m)
    switched = sum(sum(v) for v in seen.values())
    if not switched:
        raise SystemExit("no switch phase in the logs of " + ", ".join(runs))
    return {"runs": list(runs), "work_per_minute": round((control + switched) / switched, 3),
            "switches": {s: round(statistics.median(v), 2) for s, v in sorted(seen.items())}}


def render(table: Mapping) -> str:
    """The table JSON, one switch per line."""
    head = ",\n".join(f" {json.dumps(k)}: {json.dumps(v)}" for k, v in table.items() if k != "switches")
    return "{\n" + head + ',\n "switches": {\n' + ",\n".join(f"  {json.dumps(s)}: {m}" for s, m in table["switches"].items()) + "\n }\n}\n"


@functools.cache
def load(path: Path = TABLE_PATH) -> Table:
    """The committed table."""
    raw = json.loads(path.read_text())
    return Table(raw["switches"], raw["work_per_minute"])


def work_minutes(table: Table, switches: Iterable[str]) -> float | None:
    """The work minutes of a seed graded through `switches`, or None when one of them was never measured."""
    mine = [table.switches.get(s) for s in switches]
    return None if not mine or None in mine else sum(m for m in mine if m is not None) * table.work_per_minute


def shard_logs(run: str) -> list[str]:
    """The log text of every green recall shard of `run`."""
    def api(path: str) -> str:
        """One GitHub API answer as text."""
        return subprocess.run(["gh", "api", f"repos/{REPO}/actions/{path}"], check=True, capture_output=True, text=True).stdout
    jobs = json.loads(api(f"runs/{run}/jobs?per_page=100"))["jobs"]
    return [api(f"jobs/{j['id']}/logs") for j in jobs if j["name"].startswith("Recall shard ") and j["conclusion"] == "success"]


def self_test() -> int:
    """The log parser, the median over runs, the unmeasured seed and the committed table."""
    def log(control: int, a: int, b: int) -> str:
        """A shard log whose control and two switches last the given minutes."""
        at, out = 0, []
        for took, line in ((control, "▸ SWITCHED BUILD — one `seeded` build, 2 switch(es), 3 cell(s)"), (a, "▸ SWITCH s-a — postgres (2 control-green cell(s))"),
                           (b, "▸ SWITCH s-b — mysql (1 control-green cell(s))"), (0, "  seeded-defect recall took 9.0 min; logs under x")):
            out.append(f"2026-12-22T06:{at:02}:00.1234567Z {line}\n2026-12-22T06:{at:02}:01.0000000Z   ✓ switched control t: PASS\n")
            at += took
        return "".join(out)
    assert parse_log(log(5, 2, 3)) == (5.0, {"s-a": 2.0, "s-b": 3.0}), parse_log(log(5, 2, 3))
    built = build_table([log(5, 2, 3), log(5, 4, 3), log(5, 3, 3)], ["1", "2", "3"])
    assert built["switches"] == {"s-a": 3.0, "s-b": 3.0} and built["work_per_minute"] == 1.833, built
    assert json.loads(render(built)) == built, "the rendered table does not read back"
    t = Table({"s-a": 3.0, "s-b": 1.0}, 2.0)
    assert work_minutes(t, ["s-a", "s-b"]) == 8.0 and work_minutes(t, ["s-a", "s-new"]) is None and work_minutes(t, []) is None, "an unmeasured seed is priced as measured"
    real = load()
    assert real.switches and real.work_per_minute > 1, "the committed table is empty or prices no control"
    print(f"self-test ok: seed minutes — {len(real.switches)} measured switch(es), an unmeasured one is not priced here")
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "refresh":
        TABLE_PATH.write_text(render(build_table([log for run in sys.argv[2:] for log in shard_logs(run)], sys.argv[2:])))
    elif sys.argv[1:] == ["--self-test"]:
        sys.exit(self_test())
    else:
        raise SystemExit("usage: python3 -m dev.seeded.seed_minutes refresh RUN_ID [RUN_ID ...] | --self-test")
