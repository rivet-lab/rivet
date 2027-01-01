"""Apply each canonical product fault in dev/fault_catalog.yaml, run its detectors, record who caught it.

A fault is DETECTED only when at least one of its detector tests RAN and FAILED against it;
a clean pass is an escape, a build failure means the catalog entry is broken (not a verdict).
Every fault is applied from a snapshot of the working tree and restored from it (never
`git checkout`, which would drop uncommitted work), and the tree is verified afterwards.

    uv run python dev/pytools/fault_catalog.py [--only id,id] [--out report.md]
    python3 dev/pytools/fault_catalog.py --self-test
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CARGO = os.environ.get("CARGO", "cargo")
sys.path.insert(0, str(ROOT))


def load(path: Path) -> list[dict]:
    """The catalog's fault entries."""
    import yaml

    return yaml.safe_load(path.read_text()) or []


def detector_pattern(name: str) -> str:
    """The regex a test id ends in when it is detector `name` or one of the `<runner>` cells a generated body unfolds into."""
    return rf"::{name}(?:::\w+)?$"


def detectors_command(suite: str, names: list[str]) -> list[str]:
    """The cargo invocation that runs exactly `names` in `suite`."""
    target = ["--lib"] if suite == "lib" else ["--test", suite]
    return [CARGO, "nextest", "run", *target, "--run-ignored", "all", "--no-fail-fast",
            "-E", " | ".join(f"test(/{detector_pattern(n)}/)" for n in names)]


def verdict(outcomes: dict[str, str], names: list[str], built: bool) -> str:
    """detected / escaped / unviable / not-run for one fault."""
    if not built:
        return "unviable"
    seen = {n: [v for k, v in outcomes.items() if re.search(detector_pattern(n), k)] for n in names}
    seen = {n: vs for n, vs in seen.items() if vs}
    if not seen:
        return "not-run"
    return "detected" if any(v.startswith("FAIL") for vs in seen.values() for v in vs) else "escaped"


def run_fault(f: dict) -> tuple[str, str]:
    """Apply one fault, run its detectors, restore; (verdict, detail)."""
    from dev.release_oracle.core import nextest_outcomes

    path = ROOT / f["file"]
    snap = path.read_bytes()
    text = snap.decode()
    if text.count(f["old"]) != 1:
        return "unviable", f"anchor matches {text.count(f['old'])} times in {f['file']}"
    try:
        path.write_text(text.replace(f["old"], f["new"], 1))
        os.utime(path, None)
        by_suite: dict[str, list[str]] = {}
        for d in f["detectors"]:
            by_suite.setdefault(d["suite"], []).append(d["test"])
        outcomes: dict[str, str] = {}
        built = True
        tail = ""
        for suite, names in by_suite.items():
            p = subprocess.run(detectors_command(suite, names), cwd=ROOT, capture_output=True, text=True)
            out = p.stdout + p.stderr
            if "error[E" in out or "could not compile" in out:
                built = False
                tail = out[-400:]
            outcomes.update(nextest_outcomes(out))
        names = [d["test"] for d in f["detectors"]]
        v = verdict(outcomes, names, built)
        return v, tail or json.dumps(outcomes)
    finally:
        path.write_bytes(snap)
        os.utime(path, None)


def watched_status() -> list[str]:
    """The git status command over every product source root of the workspace, where the faults are applied."""
    from dev.pytools.workspace import product_src

    return ["git", "status", "--porcelain", "--", *product_src(ROOT)]


def self_test() -> int:
    """The verdict rules: a run failure is detection, a clean run an escape, nothing run is not a verdict."""
    assert verdict({"live_suite::m::t": "FAIL"}, ["t"], True) == "detected"
    assert verdict({"live_suite::m::t": "PASS"}, ["t"], True) == "escaped"
    assert verdict({"live_suite::m::other": "FAIL"}, ["t"], True) == "not-run"
    assert verdict({"live_suite::m::t::pg": "PASS", "live_suite::m::t::my": "FAIL"}, ["t"], True) == "detected", "a cell of a generated body is its detector"
    assert verdict({"live_suite::m::t::pg": "PASS"}, ["t"], True) == "escaped" and verdict({"live_suite::m::tt::pg": "FAIL"}, ["t"], True) == "not-run"
    assert verdict({}, ["t"], False) == "unviable"
    assert "--no-fail-fast" in detectors_command("live_suite", ["a"])
    from dev.pytools.workspace import is_product, product_src

    outside = [f["file"] for f in load(ROOT / "dev" / "fault_catalog.yaml") if not is_product(f["file"], product_src(ROOT))]
    assert not outside, f"a fault outside the watched roots is never seen unrestored: {outside}"
    assert watched_status()[4:] == list(product_src(ROOT)), watched_status()
    print("fault_catalog self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    if "--self-test" in argv:
        return self_test()
    faults = load(ROOT / "dev" / "fault_catalog.yaml")
    if "--only" in argv:
        keep = set(argv[argv.index("--only") + 1].split(","))
        faults = [f for f in faults if f["id"] in keep]
    status = watched_status()
    before = subprocess.run(status, cwd=ROOT, capture_output=True, text=True).stdout
    rows = []
    for f in faults:
        v, detail = run_fault(f)
        rows.append((f["id"], f["class"], v, detail))
        print(f"{v:9} {f['id']}: {detail[:160]}", flush=True)
    after = subprocess.run(status, cwd=ROOT, capture_output=True, text=True).stdout
    if after != before:
        print(f"TREE NOT RESTORED — the product source differs from before the run:\n{after}")
        return 2
    report = ["| fault | class | verdict |", "|---|---|---|"]
    report += [f"| `{i}` | {c} | {v} |" for i, c, v, _ in rows]
    detected = sum(1 for r in rows if r[2] == "detected")
    report.append(f"\n{detected} of {len(rows)} detected.")
    if "--out" in argv:
        Path(argv[argv.index("--out") + 1]).write_text("\n".join(report) + "\n")
    print("\n".join(report))
    return 0 if detected == len(rows) else 1


if __name__ == "__main__":
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv))
