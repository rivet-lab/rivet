#!/usr/bin/env python3
"""Pilot: generate a coverage matrix from code axes, the nextest test list and JUnit run facts.

    python3 dev/pytools/matrix_gen_pilot.py --list nextest-list-all.txt \
        --scope 'crash|resum|clobber|rapid|checkpoint|sigkill|outage|unwritable|cut_in|retries_a_connection' \
        --exceptions dev/pytools/matrix_pilot_exceptions.json --junit RUN1.xml RUN2.xml ...
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def engines(root: Path = ROOT) -> list[str]:
    """Engine labels from the SourceType enum variants, lowercased."""
    src = (root / "src/config/source.rs").read_text()
    body = re.search(r"pub enum SourceType \{(.*?)\n\}", src, re.S).group(1)
    return [v.lower() for v in re.findall(r"^\s+([A-Z][A-Za-z0-9]*),\s*$", body, re.M)]


def listed_tests(path: Path) -> list[tuple[str, str]]:
    """(binary, test path) for every line of `cargo nextest list --message-format oneline`."""
    return [tuple(line.split(" ", 1)) for line in path.read_text(errors="replace").splitlines() if " " in line]


def engine_of(test: str, engs: list[str]) -> tuple[str | None, str]:
    """Engine by name convention: an engine token in the fn name, else in the module name."""
    fn = test.rsplit("::", 1)[-1]
    hits = [e for e in engs if e in fn.split("_")]
    if len(hits) == 1:
        return hits[0], "fn-name"
    module = test.split("::")[0] if "::" in test else ""
    mhits = [e for e in engs if e in module.split("_")]
    if len(mhits) == 1 and not hits:
        return mhits[0], "module"
    return None, "unmapped"


def scenario_key(test: str, engs: list[str]) -> str:
    """The fn name with its engine tokens removed: the convention's scenario identity."""
    fn = test.rsplit("::", 1)[-1]
    return "_".join(t for t in fn.split("_") if t not in engs)


def junit_status(paths: list[Path]) -> dict[str, list[tuple[str, str]]]:
    """fn -> [(run file, passed|failed|skipped)] from every JUnit file given."""
    seen: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for p in paths:
        for tc in ET.parse(p).getroot().iter("testcase"):
            kids = {c.tag for c in tc}
            status = "failed" if kids & {"failure", "error"} else "skipped" if "skipped" in kids else "passed"
            seen[tc.attrib["name"].rsplit("::", 1)[-1]].append((p.parent.name, status))
    return seen


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(prog="matrix_gen_pilot")
    ap.add_argument("--list", type=Path, required=True)
    ap.add_argument("--scope", required=True, help="regex over fn names: the tests this matrix is about")
    ap.add_argument("--binary", default="rivet-cli::live_suite")
    ap.add_argument("--exceptions", type=Path, required=True)
    ap.add_argument("--junit", type=Path, nargs="+", required=True)
    a = ap.parse_args(argv)
    engs = engines()
    exc = {(x["scenario"], x["engine"]): x for x in json.loads(a.exceptions.read_text())}
    runs = junit_status(a.junit)
    cells: dict[tuple[str, str], list[str]] = defaultdict(list)
    unmapped = []
    scope = re.compile(a.scope)
    for binary, test in listed_tests(a.list):
        fn = test.rsplit("::", 1)[-1]
        if binary != a.binary or not scope.search(fn):
            continue
        eng, _ = engine_of(test, engs)
        if eng is None:
            unmapped.append(fn)
            continue
        cells[(scenario_key(test, engs), eng)].append(fn)
    keys = sorted({k for k, _ in cells} | {k for k, _ in exc})
    print(f"engines (from code): {engs}")
    print(f"in-scope tests: {sum(len(v) for v in cells.values()) + len(unmapped)}; mapped: {sum(len(v) for v in cells.values())}; unmapped: {len(unmapped)}")
    print("| scenario | " + " | ".join(engs) + " |")
    print("|---|" + "---|" * len(engs))
    holes = []
    for k in keys:
        row = []
        for e in engs:
            if (k, e) in exc:
                row.append(exc[(k, e)]["kind"].upper())
                continue
            fns = cells.get((k, e), [])
            if not fns:
                row.append("HOLE")
                holes.append((k, e, "no test, no exception"))
                continue
            passed = {r for f in fns for r, s in runs.get(f, []) if s == "passed"}
            seen = [f for f in fns if f in runs]
            if passed:
                row.append(f"PASS {len(passed)}/{len(a.junit)}")
            elif seen:
                row.append("FAIL")
                holes.append((k, e, "test ran, no pass"))
            else:
                row.append("HOLE")
                holes.append((k, e, "test mapped, no JUnit record"))
        print(f"| {k[:60]} | " + " | ".join(row) + " |")
    print(f"holes: {len(holes)}")
    for k, e, why in holes:
        print(f"  HOLE {k} / {e}: {why}")
    print("unmapped in-scope tests:")
    for fn in unmapped:
        print(f"  {fn}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
