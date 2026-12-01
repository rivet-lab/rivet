#!/usr/bin/env python3
"""Fails a job whose measured wall time comes within a fraction of its own `timeout-minutes`, read from the workflow and never kept here.

    job_budget.py check WORKFLOW JOB --started EPOCH_SECONDS   exit 1 when the job has used more than RATIO of its timeout
    job_budget.py --self-test

The job clock is the step `echo "JOB_STARTED_AT=$(date +%s)" >> "$GITHUB_ENV"`; a job cancelled by its timeout also fails here.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
LIVE = ".github/workflows/nightly-live.yml"
RATIO = 0.7
GITHUB_MAX_MIN = 360


def timeout_minutes(workflow_text: str, job: str) -> float:
    """The `timeout-minutes` of `job`; a job without a number is an error, never an unbounded pass."""
    value = yaml.safe_load(workflow_text)["jobs"][job].get("timeout-minutes")
    if not isinstance(value, (int, float)) or value <= 0:
        raise ValueError(f"job {job} has no numeric timeout-minutes: {value!r}")
    return float(value)


def verdict(elapsed_min: float, timeout_min: float, ratio: float = RATIO) -> tuple[bool, str]:
    """`(within budget, one line)` for a job that has run `elapsed_min` of `timeout_min`."""
    used = elapsed_min / timeout_min
    line = f"job used {elapsed_min:.0f} of {timeout_min:.0f} min ({used:.0%}); the budget line is {ratio:.0%} ({ratio * timeout_min:.0f} min)"
    return used <= ratio, line


def check(workflow: str, job: str, started: float, now: float) -> int:
    """Print the verdict, mirror it into the step summary, exit 1 when over the line."""
    ok, line = verdict((now - started) / 60, timeout_minutes((ROOT / workflow).read_text(), job))
    print(line if ok else f"::error title=Job budget::{job}: {line}; split the job or raise its timeout before a night is cancelled")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as fh:
            fh.write(f"### Job budget ({job})\n{line}\n")
    return 0 if ok else 1


def wired(workflow_text: str, job: str) -> list[str]:
    """What is missing from `job` for the guard to run: its clock step, its check step."""
    steps = yaml.safe_load(workflow_text)["jobs"][job]["steps"]
    runs = [(s.get("run") or "", s.get("if")) for s in steps]
    missing = []
    if not any("JOB_STARTED_AT=$(date +%s)" in r and "GITHUB_ENV" in r for r, _ in runs):
        missing.append("the clock step")
    if not any("job_budget.py check" in r and str(c).startswith("always()") for r, c in runs):
        missing.append("the `if: always()` check step")
    return missing


def self_test() -> int:
    """The live job is wired and inside its line; planted clocks and workflows are caught."""
    text = (ROOT / LIVE).read_text()
    assert wired(text, "live-full") == [], wired(text, "live-full")
    t = timeout_minutes(text, "live-full")
    assert t <= GITHUB_MAX_MIN, f"the live job's timeout {t} is past GitHub's {GITHUB_MAX_MIN} min limit"
    assert verdict(0.5 * t, t)[0] and verdict(RATIO * t, t)[0], "within the line passes"
    assert not verdict(RATIO * t + 1, t)[0] and not verdict(t, t)[0], "past the line and at the timeout fail"
    assert check(LIVE, "live-full", 0.0, 60 * 60) == 0
    assert check(LIVE, "live-full", 0.0, 60 * t) == 1, "a job at its timeout fails"
    stripped = text.replace("job_budget.py check", "true")
    assert wired(stripped, "live-full") == ["the `if: always()` check step"], "a removed check step is named"
    assert "the clock step" in wired(text.replace("JOB_STARTED_AT", "X"), "live-full"), "a removed clock is named"
    try:
        timeout_minutes(text.replace("timeout-minutes: 300", "timeout-minutes: ${{ vars.T }}", 1), "live-full")
        raise AssertionError("a non-numeric timeout must raise")
    except ValueError:
        pass
    print(f"self-test ok: live-full holds {t:.0f} min with the line at {RATIO * t:.0f}; a job past it, a removed step and a non-numeric timeout all fail")
    return 0


def main(argv: list[str]) -> int:
    """Dispatch `check` or `--self-test`."""
    if argv == ["--self-test"]:
        return self_test()
    if len(argv) == 5 and argv[0] == "check" and argv[3] == "--started":
        return check(argv[1], argv[2], float(argv[4]), time.time())
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
