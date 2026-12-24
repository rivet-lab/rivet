#!/usr/bin/env python3
"""The evidence ledger of a night, from the runs that stay nightly: E2E, the release run of nightly-live.yml, and the newest hosted gate half on main.

    nightly_evidence.py NIGHT GATE      record the junit files under NIGHT, then the nextest logs of the newest graded gate run, fetched into GATE
    nightly_evidence.py --self-test

E2E leaves out the property_no_debris_after_stop modules and the content fixture; the hosted gate half runs both every night.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools import evidence  # noqa: E402

GATE_WORKFLOW = "gate-hosted.yml"


def graded_gate_run(dest: Path, run=subprocess.run) -> dict | None:
    """The newest finished gate run on main that left slices, fetched into `dest`; None when none of the last ten did."""
    listed = run(["gh", "run", "list", "--workflow", GATE_WORKFLOW, "--branch", "main", "--status", "completed", "--limit", "10",
                  "--json", "databaseId,headSha,createdAt"], capture_output=True, text=True, check=True).stdout
    for r in json.loads(listed):
        got = run(["gh", "run", "download", str(r["databaseId"]), "--pattern", "slice-*", "--dir", str(dest)], capture_output=True, text=True)
        if got.returncode == 0:
            return r
    return None


def commands(junits: list[Path], gate: dict | None, logs: list[Path], sha: str) -> list[list[str]]:
    """The `evidence.py record` arguments of the night: its junit files at `sha`, the gate's logs at the gate's own commit and date."""
    out = [["--junit", *map(str, junits), "--by", "nightly", "--at", sha[:8]]] if junits else []
    if gate and logs:
        out.append(["--nextest-log", *map(str, logs), "--by", "gate", "--at", gate["headSha"][:8], "--on", gate["createdAt"][:10]])
    return out


def main(argv: list[str]) -> int:
    """Record the night; exit 1 when either source left nothing to record."""
    if argv == ["--self-test"]:
        return self_test()
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    night, dest = map(Path, argv)
    junits = sorted(night.rglob("junit.xml"))
    gate = graded_gate_run(dest)
    logs = sorted(dest.glob("*/nextest/*.log"))
    print(f"{len(junits)} junit file(s); gate run {gate and gate['databaseId']}, {len(logs)} log(s)")
    sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
    recorded = commands(junits, gate, logs, sha)
    for args in recorded:
        evidence.cmd_record(args)
    if len(recorded) < 2:
        print("::error title=Evidence ledger::the night's junit files or the gate's logs are missing, so the ledger lacks their rows")
    return 0 if len(recorded) == 2 else 1


def self_test() -> int:
    """A gate run without slices is passed over for an older one that has them, and each source is recorded at its own commit and date."""
    runs = [{"databaseId": 2, "headSha": "b" * 40, "createdAt": "2026-12-23T06:00:00Z"}, {"databaseId": 1, "headSha": "a" * 40, "createdAt": "2026-12-22T06:00:00Z"}]

    def fake(having: set[str]):
        """A `subprocess.run` whose downloads succeed only for the runs in `having`."""
        return lambda cmd, **_: subprocess.CompletedProcess(cmd, 0 if cmd[2] == "list" or cmd[3] in having else 1, json.dumps(runs), "")

    assert graded_gate_run(Path("x"), fake({"1", "2"})) == runs[0]
    assert graded_gate_run(Path("x"), fake({"1"})) == runs[1]
    assert graded_gate_run(Path("x"), fake(set())) is None
    both = commands([Path("j.xml")], runs[1], [Path("g.log")], "c" * 40)
    assert both == [["--junit", "j.xml", "--by", "nightly", "--at", "c" * 8],
                    ["--nextest-log", "g.log", "--by", "gate", "--at", "a" * 8, "--on", "2026-12-22"]], both
    assert len(commands([], runs[1], [Path("g.log")], "c" * 40)) == 1 == len(commands([Path("j.xml")], None, [], "c" * 40))
    print("self-test ok: the newest gate run with slices is read, and each source keeps its own commit and date")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
