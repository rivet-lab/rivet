"""The seconds each recall cell and switch took in the last green Nightly Recall runs, read from their nextest logs; the shard dealer prices with them.

    python -m dev.seeded.recall_seconds fetch OUT.json
    python -m dev.seeded.recall_seconds --self-test
"""

from __future__ import annotations

import functools
import io
import json
import subprocess
import sys
import zipfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from dev.release_oracle.module_minutes import SUMMARY_LINE, parse_nextest
from dev.seeded.recall import LIB

#: Green runs averaged: one hosted runner is up to a third faster or slower than the next.
RUNS = 3
#: Green runs of each event looked at for them: a run of a few named seeds is green too and measures little.
LOOKED_AT = 20
#: The events that start a run over the whole ledger; a pull request's run grades a few seeds.
EVENTS = ("schedule", "workflow_dispatch")
CONTROL, SWITCH, LOGS = "switched.control", "switch__", "recall-logs-"


@dataclass(frozen=True)
class Seconds:
    """Mean seconds of each control cell (`module::test`) and mean wall seconds of each switch; a name no run measured costs the mean of the others."""

    cells: Mapping[str, float]
    switches: Mapping[str, float]

    def cell(self, name: str) -> float:
        """The control seconds of a cell as the ledger spells it; a `lib:` test costs nothing."""
        if name.startswith(LIB):
            return 0.0
        return self.cells.get(name, self._bare.get(name, self._other_cell))

    def switch(self, name: str) -> float:
        """The wall seconds of one switch's own run."""
        return self.switches.get(name, self._other_switch)

    @functools.cached_property
    def _bare(self) -> dict[str, float]:
        """The same seconds keyed by the bare test name, as the ledger spells an ordinary cell."""
        return {k.split("::", 1)[1]: v for k, v in self.cells.items()}

    @functools.cached_property
    def _other_cell(self) -> float:
        """The price of a cell no run measured."""
        return _mean(self.cells.values())

    @functools.cached_property
    def _other_switch(self) -> float:
        """The price of a switch no run measured."""
        return _mean(self.switches.values())


def _mean(xs: Iterable[float]) -> float:
    """The mean of a non-empty `xs`."""
    xs = list(xs)
    return sum(xs) / len(xs)


def build(logs: Iterable[tuple[str, str, str]]) -> Seconds | None:
    """The seconds in `(run, log file name, log text)`: a cell is the mean over the controls it ran in, a switch the mean over the runs of all its logs; None when either is empty."""
    cells: dict[str, list[float]] = {}
    walls: dict[str, dict[str, float]] = {}
    for run, name, text in logs:
        if name.startswith(CONTROL):
            for (module, test), secs in parse_nextest(text)[0].items():
                cells.setdefault(f"{module}::{test}", []).append(secs)
        elif name.startswith(SWITCH):
            per_run = walls.setdefault(name.removeprefix(SWITCH).split(".")[0], {})
            per_run[run] = per_run.get(run, 0.0) + sum(float(s) for s in SUMMARY_LINE.findall(text))
    if not cells or not walls:
        return None
    return Seconds({k: _mean(v) for k, v in cells.items()}, {k: _mean(v.values()) for k, v in walls.items()})


def load(path: Path) -> Seconds | None:
    """The seconds `fetch` wrote, or None when the file is absent or is not such a table."""
    try:
        raw = json.loads(path.read_text())
        cells, switches = ({str(k): float(v) for k, v in raw[part].items()} for part in ("cells", "switches"))
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None
    return Seconds(cells, switches) if cells and switches else None


def _api(path: str) -> bytes:
    """One GitHub API answer for this repository."""
    return subprocess.run(["gh", "api", f"repos/{{owner}}/{{repo}}/{path}"], check=True, capture_output=True).stdout


def whole(shards: Mapping[str, Sequence[int]]) -> list[str]:
    """The first `RUNS` runs, newest first, that left logs of more than half as many shards as the widest one."""
    widest = max(map(len, shards.values()), default=0)
    return [run for run, arts in shards.items() if len(arts) * 2 > widest][:RUNS]


def fetch(out: Path) -> None:
    """Write the seconds of the last `RUNS` green Nightly Recall runs over the whole ledger, read from their log artifacts."""
    found = [r for e in EVENTS for r in json.loads(_api(f"actions/workflows/nightly-recall.yml/runs?status=success&event={e}&per_page={LOOKED_AT}"))["workflow_runs"]]
    runs = sorted(found, key=lambda r: -r["id"])[:LOOKED_AT]
    shards = {str(r["id"]): [a["id"] for a in json.loads(_api(f"actions/runs/{r['id']}/artifacts?per_page=100"))["artifacts"] if a["name"].startswith(LOGS) and not a["expired"]] for r in runs}
    logs: list[tuple[str, str, str]] = []
    for run in whole(shards):
        for art in shards[run]:
            with zipfile.ZipFile(io.BytesIO(_api(f"actions/artifacts/{art}/zip"))) as z:
                logs += [(run, PurePosixPath(n).name, z.read(n).decode(errors="replace")) for n in z.namelist() if n.endswith(".log")]
        print(f"read run {run}")
    seconds = build(logs)
    if seconds is None:
        raise SystemExit("no green Nightly Recall run left logs to read")
    out.write_text(json.dumps({"cells": seconds.cells, "switches": seconds.switches}))
    print(f"{len(seconds.cells)} cells and {len(seconds.switches)} switches measured")


def self_test() -> None:
    """Two runs' logs give the means, an unmeasured name costs the mean of the others, and a file that is no table reads as none."""
    import tempfile

    line = "        PASS [  {s:.3f}s] (1/2) rivet-cli::live_suite {n}\n"
    wall = "     Summary [  {:.3f}s] 1 test run\n".format

    def control(*cells: tuple[str, float]) -> str:
        """A control log over `cells`."""
        return "".join(line.format(s=s, n=n) for n, s in cells) + wall(99.0)

    got = build([("1", "switched.control.log", control(("m::slow", 40.0), ("m::fast", 2.0))),
                 ("1", "switched.control.log", control(("m::slow", 60.0))),
                 ("1", "switched.control.exclusive.log", control(("n::hook::postgres", 32.0))),
                 ("1", "switch__a.log", wall(30.0)), ("1", "switch__a.exclusive.log", wall(20.0)), ("2", "switch__a.log", wall(70.0)),
                 ("1", "switch__b.log", wall(6.0)), ("1", "switched.build.log", "Compiling")])
    assert got is not None and got.cells == {"m::slow": 50, "m::fast": 2, "n::hook::postgres": 32} and got.switches == {"a": 60, "b": 6}, got
    assert [got.cell(c) for c in ("slow", "n::hook::postgres", "renamed", f"{LIB}x")] == [50, 32, 28, 0]
    assert (got.switch("a"), got.switch("new")) == (60, 33)
    assert build([("1", "switched.control.log", control(("m::slow", 1.0)))]) is None, "logs with no switch run are no table"
    assert whole({"5": [1], "4": [1] * 8, "3": [], "2": [1] * 7, "1": [1] * 8, "0": [1] * 8}) == ["4", "2", "1"], "a run of a few seeds is averaged in"
    assert whole({}) == whole({"1": []}) == []
    with tempfile.TemporaryDirectory() as td:
        f = Path(td) / "s.json"
        assert load(f) is None, "an absent file is no table"
        for bad in ("", "[]", '{"cells": {}}', '{"cells": {"a::b": "x"}, "switches": {"a": 1}}', '{"cells": {}, "switches": {}}'):
            f.write_text(bad)
            assert load(f) is None, f"read as a table: {bad!r}"
        f.write_text(json.dumps({"cells": got.cells, "switches": got.switches}))
        assert load(f) == got
    print("self-test ok: recall seconds — means over runs, an unmeasured name at the mean, a broken file is no table")


if __name__ == "__main__":
    if sys.argv[1:2] == ["fetch"] and len(sys.argv) == 3:
        fetch(Path(sys.argv[2]))
    elif sys.argv[1:] == ["--self-test"]:
        self_test()
    else:
        raise SystemExit(__doc__)
