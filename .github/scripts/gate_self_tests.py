#!/usr/bin/env python3
"""Run the `--self-test` of every gate script the tree holds, found rather than listed, and ask every dev/pytools tool for its usage.

    gate_self_tests.py            run each, print one verdict line per script, exit 1 if any failed
    gate_self_tests.py --list     print the scripts that would run
"""

from __future__ import annotations

import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HANDLES = re.compile(r"""["']--self-test["']|--self-test\)""")
TIMEOUT_S = 300
USAGE_TIMEOUT_S = 60


def discovered(root: Path = ROOT) -> list[tuple[str, list[str]]]:
    """`(path, argv)` for every script under the gate directories of `root` that handles `--self-test`."""
    found = []
    for rel in (".github/scripts", ".githooks", "dev/pytools"):
        for path in sorted((root / rel).iterdir()):
            if not path.is_file() or path.suffix not in ("", ".py") or path.name == Path(__file__).name:
                continue
            if not HANDLES.search(path.read_text(errors="replace")):
                continue
            name = path.relative_to(root).as_posix()
            if rel == "dev/pytools":
                argv = [sys.executable, "-m", f"dev.pytools.{path.stem}", "--self-test"]
            elif path.suffix == ".py":
                argv = [sys.executable, name, "--self-test"]
            else:
                argv = [name, "--self-test"]
            found.append((name, argv))
    return found


def usage_breaches(root: Path = ROOT) -> tuple[int, list[str]]:
    """How many dev/pytools tools were asked, and those that do not exit 0 on `--help` and 2 on an unknown flag, both without a traceback."""
    tools = [p.stem for p in sorted((root / "dev/pytools").glob("*.py")) if "\nif __name__ == " in p.read_text()]

    def ask(case: tuple[str, str, int]) -> str | None:
        """The breach of one call, or None."""
        tool, flag, want = case
        try:
            p = subprocess.run([sys.executable, "-m", f"dev.pytools.{tool}", flag], cwd=root, capture_output=True, text=True, timeout=USAGE_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            return f"{tool} {flag}: no answer in {USAGE_TIMEOUT_S}s"
        said = p.stdout + p.stderr
        broken = p.returncode != want or "Traceback" in said or not said.strip()
        return f"{tool} {flag}: exit {p.returncode}, expected {want}: {said[-200:]}" if broken else None

    with ThreadPoolExecutor() as pool:
        asked = pool.map(ask, [(t, f, w) for t in tools for f, w in (("--help", 0), ("--no-such-flag", 2))])
        return len(tools), [b for b in asked if b]


def main(argv: list[str]) -> int:
    """List or run the discovered self-tests, then the usage check."""
    scripts = discovered()
    if not scripts:
        print("no script under the gate directories handles --self-test", file=sys.stderr)
        return 1
    if argv == ["--list"]:
        print("\n".join(name for name, _ in scripts))
        return 0
    failed = []
    for name, cmd in scripts:
        try:
            p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=TIMEOUT_S)
            code, out = p.returncode, p.stdout + p.stderr
        except subprocess.TimeoutExpired as e:
            code, out = 124, f"timed out after {TIMEOUT_S}s\n{e.stdout or ''}"
        print(f"{'ok  ' if code == 0 else 'FAIL'} {name}", flush=True)
        if code != 0:
            failed.append(name)
            print(out[-2000:], file=sys.stderr)
    print(f"{len(scripts) - len(failed)}/{len(scripts)} self-tests passed")
    asked, breaches = usage_breaches()
    print("\n".join(breaches), file=sys.stderr)
    print(f"{asked} dev/pytools tools asked for --help and given an unknown flag, {len(breaches)} breach(es)")
    return 1 if failed or breaches or not asked else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
