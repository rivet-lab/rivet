#!/usr/bin/env python3
"""Shrink-only census of the Rust rules: clippy violations per (lint, file) against a committed ledger.

    rust_rules.py check            run clippy over lib+bins, fail when any count is above its pin or a new file has one
    rust_rules.py bless            lower the pins to what clippy measures now (never raises, never adds)
    rust_rules.py init             write the first ledger from a measurement (refuses when one exists)
    rust_rules.py report           print the measured counts per lint: total and top files
    rust_rules.py --self-test

The lints are the keys of `[lints.clippy]` in Cargo.toml; the census turns each into a warning. Stdlib only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LEDGER = ROOT / "dev/pytools/rust_rules_ledger.toml"
CARGO = str(Path.home() / ".cargo/bin/cargo")
if not Path(CARGO).exists():
    CARGO = shutil.which("cargo") or "cargo"
PIN = "ratchet" "-pin:"
BLIND_CODES = ("unknown_lints", "clippy::unknown_clippy_lints", "renamed_and_removed_lints")
Counts = dict[str, dict[str, int]]


def lint_names(cargo_toml: Path) -> list[str]:
    """The clippy lints the Rust rules enforce: the keys of `[lints.clippy]`."""
    table = tomllib.loads(cargo_toml.read_text()).get("lints", {}).get("clippy", {})
    if not table:
        raise ValueError(f"{cargo_toml}: [lints.clippy] is empty, so the census has nothing to count")
    return list(table)


def local_file(span: dict) -> str | None:
    """The workspace-relative file of a span, following macro expansions out to their call site."""
    while span:
        name = span["file_name"]
        if not os.path.isabs(name) and not name.startswith(".."):
            return name
        span = (span.get("expansion") or {}).get("span")
    return None


def measure(stream: str, lints: list[str]) -> Counts:
    """Violations per lint then file from clippy's JSON lines; a shape it cannot read is an error."""
    wanted = {f"clippy::{n}": n for n in lints}
    seen: set[tuple[str, str, int, int]] = set()
    built = None
    for number, line in enumerate(stream.splitlines(), 1):
        if not line.strip():
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError as e:
            raise ValueError(f"line {number}: not JSON ({e})") from e
        if msg.get("reason") == "build-finished":
            built = msg.get("success")
        if msg.get("reason") != "compiler-message":
            continue
        diag = msg["message"]
        code = (diag.get("code") or {}).get("code")
        if diag.get("level") == "error":
            raise ValueError(f"line {number}: clippy reported an error: {diag.get('message')}")
        if code in BLIND_CODES:
            raise ValueError(f"line {number}: {code}: {diag.get('message')} (a lint the census asked for is not applied)")
        if code not in wanted:
            continue
        primary = [s for s in diag.get("spans", []) if s.get("is_primary")]
        if len(primary) != 1:
            raise ValueError(f"line {number}: {code} has {len(primary)} primary spans, expected 1")
        name = local_file(primary[0])
        if name is None:
            raise ValueError(f"line {number}: {code} at {primary[0]['file_name']} is in no workspace file")
        seen.add((wanted[code], name, primary[0]["line_start"], primary[0]["column_start"]))
    if built is not True:
        raise ValueError(f"clippy did not finish its build (build-finished success={built!r}): no census")
    out: Counts = {}
    for lint, name, _, _ in seen:
        out.setdefault(lint, {}).setdefault(name, 0)
        out[lint][name] += 1
    return out


def read_ledger(path: Path) -> tuple[str, Counts]:
    """The ledger's header comment and its pins: lint -> file -> count."""
    text = path.read_text()
    lines = text.splitlines()
    opener = next((i for i, line in enumerate(lines) if line.startswith("#") and PIN in line and "end" not in line), None)
    if opener is None:
        raise ValueError(f"{path}: no pin marker line: the ratchet raise check would not see this ledger")
    header = "".join(line + "\n" for line in lines[: opener + 1])
    data = tomllib.loads(text)
    pins: Counts = {}
    for lint, files in data.items():
        if not isinstance(files, dict):
            raise ValueError(f"{path}: `{lint}` is not a table of file = count")
        for name, n in files.items():
            if not isinstance(n, int) or isinstance(n, bool) or n < 1:
                raise ValueError(f"{path}: {lint} {name} = {n!r} is not a positive integer")
        pins[lint] = dict(files)
    return header, pins


def render(header: str, pins: Counts, order: list[str]) -> str:
    """The ledger text: header (ending in the pin marker), the pins in Cargo.toml lint order and file order, the end marker."""
    unknown = [lint for lint in pins if lint not in order]
    if unknown:
        raise ValueError(f"ledger lints {unknown} are not in [lints.clippy]")
    body = []
    for lint in order:
        if pins.get(lint):
            body.append(f"[{lint}]")
            body += [f'"{name}" = {n}' for name, n in sorted(pins[lint].items())]
    body.append(f"# {PIN} end")
    return header + "\n".join(body) + "\n"


def compare(pins: Counts, measured: Counts) -> tuple[list[str], list[str]]:
    """Failures (a count above its pin, a file the ledger does not hold) and improvements (a count below its pin)."""
    failed, better = [], []
    for lint in sorted(set(pins) | set(measured)):
        for name in sorted(set(pins.get(lint, {})) | set(measured.get(lint, {}))):
            old, new = pins.get(lint, {}).get(name, 0), measured.get(lint, {}).get(name, 0)
            if new > old:
                failed.append(f"{name}: {lint} {old} -> {new}" + ("" if old else " (a file with no pin)"))
            elif new < old:
                better.append(f"{name}: {lint} {old} -> {new}")
    return failed, better


def lowered(pins: Counts, measured: Counts) -> Counts:
    """The pins after a bless: every pin that measured lower goes down, one at zero goes away, nothing rises or appears."""
    out: Counts = {}
    for lint, files in pins.items():
        for name, old in files.items():
            now = min(old, measured.get(lint, {}).get(name, 0))
            if now:
                out.setdefault(lint, {})[name] = now
    return out


def clippy_stream(lints: list[str]) -> str:
    """`cargo clippy --lib --bins` with every rule lint a warning; its JSON lines."""
    flags = [arg for n in lints for arg in ("-W", f"clippy::{n}")]
    cmd = [CARGO, "clippy", "--lib", "--bins", "--message-format=json", "--", *flags]
    with tempfile.TemporaryFile("w+") as out:
        rc = subprocess.run(cmd, cwd=ROOT, stdout=out, stderr=subprocess.PIPE, text=True)
        out.seek(0)
        text = out.read()
    if rc.returncode != 0:
        raise ValueError(f"cargo clippy exited {rc.returncode}: {rc.stderr.strip()[-400:]}")
    return text


def census() -> tuple[list[str], Counts]:
    """The lint list from Cargo.toml and the measurement of the tree."""
    lints = lint_names(ROOT / "Cargo.toml")
    return lints, measure(clippy_stream(lints), lints)


def verdict(pins: Counts, measured: Counts) -> tuple[str, str]:
    """(PASS | FAIL, one line) for a measurement against the ledger."""
    if not any(measured.values()) and any(pins.values()):
        return "FAIL", "clippy reported no violation anywhere while the ledger holds some: the census is blind, not clean"
    failed, better = compare(pins, measured)
    total = sum(sum(f.values()) for f in measured.values())
    if failed:
        return "FAIL", "; ".join(failed[:8]) + (f"; +{len(failed) - 8} more" if len(failed) > 8 else "")
    hint = f"; {len(better)} pin(s) can drop: python3 dev/pytools/rust_rules.py bless" if better else ""
    return "PASS", f"{total} violations, none above its pin{hint}"


def run_check() -> tuple[str, str]:
    """Measure the tree and grade it against the ledger."""
    try:
        _, measured = census()
        _, pins = read_ledger(LEDGER)
    except (ValueError, OSError) as e:
        return "FAIL", str(e)
    return verdict(pins, measured)


def tables(measured: Counts, top: int = 10) -> str:
    """Per lint: the total and its top files."""
    lines = []
    for lint in sorted(measured, key=lambda k: -sum(measured[k].values())):
        files = sorted(measured[lint].items(), key=lambda kv: (-kv[1], kv[0]))
        lines.append(f"{lint}: {sum(measured[lint].values())} in {len(files)} files")
        lines += [f"    {n:>5}  {name}" for name, n in files[:top]]
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    """The command line."""
    if argv == ["--self-test"]:
        self_test()
        print("rust_rules self-test: ok")
        return 0
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("check", "bless", "init", "report"))
    args = ap.parse_args(argv)
    try:
        lints, measured = census()
    except ValueError as e:
        print(f"rust_rules: {e}", file=sys.stderr)
        return 1
    if args.command == "report":
        print(tables(measured))
        return 0
    if args.command == "init":
        if LEDGER.exists():
            print(f"rust_rules: {LEDGER} exists; init refuses to replace a ledger", file=sys.stderr)
            return 1
        sha = subprocess.run(["/usr/bin/git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
        review = (dt.date.today() + dt.timedelta(days=90)).isoformat()
        header = f"# 2026-12-07 baseline at {sha}: existing violations before the Rust rules; closed by refactoring.\n# {PIN} rust-rules (review {review}) sum\n"
        LEDGER.write_text(render(header, measured, lints))
        print(f"wrote {LEDGER}")
        return 0
    header, pins = read_ledger(LEDGER)
    if args.command == "bless":
        LEDGER.write_text(render(header, lowered(pins, measured), lints))
        failed, _ = compare(pins, measured)
        print("pins lowered" + (f"; NOT raised (hand edit, declared under Ratchets raised): {'; '.join(failed)}" if failed else ""))
        return 1 if failed else 0
    state, line = verdict(pins, measured)
    print(f"rust rules census: {state} {line}")
    return 0 if state == "PASS" else 1


def clippy_line(lint: str, name: str, line: int = 1, col: int = 1, primary: bool = True, expansion: dict | None = None) -> str:
    """One clippy JSON warning as cargo prints it."""
    span = {"file_name": name, "line_start": line, "column_start": col, "is_primary": primary, "expansion": expansion}
    msg = {"level": "warning", "message": "x", "code": {"code": lint}, "spans": [span]}
    return json.dumps({"reason": "compiler-message", "message": msg})


def self_test() -> None:
    """The measurement, the comparison, the bless and the shape errors, on fixture JSON."""
    done = json.dumps({"reason": "build-finished", "success": True})
    fixture = "\n".join([
        clippy_line("clippy::unwrap_used", "src/a.rs", 1), clippy_line("clippy::unwrap_used", "src/a.rs", 2),
        clippy_line("clippy::unwrap_used", "src/a.rs", 2), clippy_line("clippy::as_conversions", "src/b.rs", 5),
        clippy_line("clippy::needless_return", "src/c.rs"), json.dumps({"reason": "compiler-artifact"}),
        clippy_line("clippy::todo", "/reg/dep.rs", expansion={"span": {"file_name": "src/m.rs", "line_start": 9, "column_start": 1, "is_primary": True}}),
        done,
    ])
    lints = ["unwrap_used", "as_conversions", "todo"]
    got = measure(fixture, lints)
    assert got == {"unwrap_used": {"src/a.rs": 2}, "as_conversions": {"src/b.rs": 1}, "todo": {"src/m.rs": 1}}, got
    pins = {"unwrap_used": {"src/a.rs": 2}, "as_conversions": {"src/b.rs": 1, "src/gone.rs": 4}}
    assert compare(pins, got) == (["src/m.rs: todo 0 -> 1 (a file with no pin)"], ["src/gone.rs: as_conversions 4 -> 0"])
    assert verdict(pins, got)[0] == "FAIL"
    up = {"unwrap_used": {"src/a.rs": 1}}
    assert compare(up, {"unwrap_used": {"src/a.rs": 3}})[0] == ["src/a.rs: unwrap_used 1 -> 3"]
    assert lowered({"unwrap_used": {"src/a.rs": 5, "src/z.rs": 2}}, {"unwrap_used": {"src/a.rs": 3, "src/y.rs": 9}}) == {"unwrap_used": {"src/a.rs": 3}}
    assert lowered({"unwrap_used": {"src/a.rs": 2}}, {"unwrap_used": {"src/a.rs": 7}}) == {"unwrap_used": {"src/a.rs": 2}}, "bless never raises"
    assert verdict({"unwrap_used": {"src/a.rs": 2}}, {})[0] == "FAIL", "a census that sees nothing is blind, not clean"
    assert verdict({"unwrap_used": {"src/a.rs": 2}}, {"unwrap_used": {"src/a.rs": 1}})[1].endswith("bless")
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "ledger.toml"
        head = f"# 2026-12-07 baseline at abc: reason.\n# {PIN} rust-rules (review 2027-03-01) sum\n"
        path.write_text(render(head, pins, lints))
        assert read_ledger(path) == (head, pins)
        assert render(*read_ledger(path), lints) == path.read_text()
        path.write_text('[unwrap_used]\n"src/a.rs" = 1\n')
        try:
            read_ledger(path)
            raise AssertionError("a ledger with no pin marker must be an error")
        except ValueError:
            pass
        path.write_text(head + '[unwrap_used]\n"src/a.rs" = 0\n')
        try:
            read_ledger(path)
            raise AssertionError("a zero pin must be an error")
        except ValueError:
            pass
    for broken, why in (
        (clippy_line("clippy::todo", "src/a.rs") + "\nnot json\n" + done, "a line that is not JSON"),
        (clippy_line("clippy::todo", "src/a.rs"), "a build that never finished"),
        (clippy_line("clippy::todo", "src/a.rs", primary=False) + "\n" + done, "a lint with no primary span"),
        (clippy_line("clippy::todo", "/reg/dep.rs") + "\n" + done, "a lint in no workspace file"),
        (clippy_line("unknown_lints", "src/a.rs") + "\n" + done, "a lint clippy does not know"),
        (json.dumps({"reason": "compiler-message", "message": {"level": "error", "message": "x", "code": None, "spans": []}}) + "\n" + done, "a compile error"),
    ):
        try:
            measure(broken, lints)
            raise AssertionError(f"must be an error: {why}")
        except ValueError:
            pass
    with tempfile.TemporaryDirectory() as d:
        toml = Path(d) / "Cargo.toml"
        toml.write_text('[lints.clippy]\nunwrap_used = "allow"\ntodo = "allow"\n')
        assert lint_names(toml) == ["unwrap_used", "todo"]
        toml.write_text("[lints.rust]\nx = 1\n")
        try:
            lint_names(toml)
            raise AssertionError("an empty lint table must be an error")
        except ValueError:
            pass
    assert re.search(r"^\[lints\.clippy\]$", (ROOT / "Cargo.toml").read_text(), re.M), "Cargo.toml carries the lint table"
    assert set(read_ledger(LEDGER)[1]) <= set(lint_names(ROOT / "Cargo.toml")), "the ledger names only lints Cargo.toml holds"


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
