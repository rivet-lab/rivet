#!/usr/bin/env python3
"""Shrink-only census of the Rust rules: clippy violations per (lint, file) against a committed ledger.

    rust_rules.py check            fail when a count is above or below its pin, a file has none, or a lint's total in the ledger rose
                                   against the merge-base; NOT RUN (exit 2) off Linux x86_64, the CI host
    rust_rules.py bless            set the pins to what clippy measures now, for every lint whose total across all files does not rise
    rust_rules.py init             write the first ledger from a measurement (refuses when one exists)
    rust_rules.py report           print the measured counts per lint: total and top files
    rust_rules.py --self-test

The lints are the keys of `[lints.clippy]` in Cargo.toml; the census forces each to a warning, over any `allow` in the source. The feature sets are the
`cargo clippy ... -- -D warnings` lines of .github/workflows/ci.yml; a violation counts once however many sets compile it.
Stdlib only.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import io
import json
import os
import platform
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LEDGER_REL = "dev/pytools/rust_rules_ledger.toml"
LEDGER = ROOT / LEDGER_REL
CARGO_TOML = ROOT / "Cargo.toml"
WORKFLOW = ROOT / ".github/workflows/ci.yml"
CARGO = str(Path.home() / ".cargo/bin/cargo")
if not Path(CARGO).exists():
    CARGO = shutil.which("cargo") or "cargo"
GIT = "/usr/bin/git" if Path("/usr/bin/git").exists() else (shutil.which("git") or "git")
PIN = "ratchet" "-pin:"
BLIND_CODES = {"E0602": "an unknown lint", "unknown_lints": "an unknown lint", "renamed_and_removed_lints": "a removed or renamed lint"}
SHELL_PUNCTUATION = "();<>|&"
PIN_LINE = re.compile(r"#\s*" + re.escape(PIN) + r"\s*(\S+)")
CLIPPY_FLAGS = ("--no-default-features", "--all-features")
Counts = dict[str, dict[str, int]]
Position = tuple[str, str, int, int]


def git(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    """Run git in the repo; a failure is a ValueError unless the caller reads the code."""
    p = subprocess.run([GIT, *args], cwd=ROOT, capture_output=True, text=True)
    if check and p.returncode != 0:
        raise ValueError(f"git {' '.join(args)} exited {p.returncode}: {p.stderr.strip() or '(no stderr)'}")
    return p


def lint_names(cargo_toml: str) -> list[str]:
    """The clippy lints the Rust rules enforce: the keys of `[lints.clippy]` in the text of Cargo.toml."""
    table = tomllib.loads(cargo_toml).get("lints", {}).get("clippy", {})
    if not table:
        raise ValueError("Cargo.toml: [lints.clippy] is empty, so the census has nothing to count")
    return list(table)


def clippy_commands(line: str) -> list[list[str]]:
    """The shell commands of one workflow line that run `cargo` with a `clippy` word, each as its tokens from `cargo` on; a variant it cannot read is an error."""
    try:
        lexer = shlex.shlex(line, posix=False, punctuation_chars=SHELL_PUNCTUATION)
        lexer.whitespace_split = True
        lexer.commenters = ""
        tokens = list(lexer)
    except ValueError as e:
        raise ValueError(f"ci.yml line the census cannot read ({e}): {line.strip()!r}") from e
    tokens = tokens[: next((i for i, token in enumerate(tokens) if token.startswith("#")), len(tokens))]
    if any("clippy" in token for token in tokens) and any("cargo" in token and token != "cargo" for token in tokens):
        raise ValueError(f"ci.yml clippy line the census cannot read (a word holds `cargo` but is not `cargo`: a quote, a backtick or a path): {line.strip()!r}")
    out: list[list[str]] = []
    command: list[str] = []
    for token in [*tokens, ";"]:
        if token and set(token) <= set(SHELL_PUNCTUATION):
            if "cargo" in command and "clippy" in command[command.index("cargo") :]:
                out.append(command[command.index("cargo") :])
            command = []
        else:
            command.append(token)
    return out


def clippy_features(command: list[str], line: str) -> list[str]:
    """The cargo feature arguments of one `cargo [+toolchain] clippy ... -- -D warnings` command; any other shape is an error."""
    rest = command[1:]
    while rest and rest[0].startswith("+"):
        rest = rest[1:]
    if rest[:1] != ["clippy"] or "--" not in rest or rest[rest.index("--") + 1 : rest.index("--") + 3] != ["-D", "warnings"]:
        raise ValueError(f"ci.yml clippy line the census cannot read (it needs `cargo [+toolchain] clippy ... -- -D warnings`): {line.strip()!r}")
    kept, tokens = [], iter(rest[1 : rest.index("--")])
    for token in tokens:
        if token == "--features":
            kept += [token, next(tokens, "")]
        elif token in CLIPPY_FLAGS:
            kept.append(token)
        elif token != "--all-targets":
            raise ValueError(f"ci.yml clippy line has an argument the census does not know: {token!r}")
    return kept


def feature_sets(workflow: str) -> list[list[str]]:
    """The cargo feature arguments of every `cargo clippy ... -- -D warnings` command of the CI workflow, every command of every line."""
    out: list[list[str]] = []
    for line in re.sub(r"\\\n\s*", " ", workflow).splitlines():
        if "cargo" not in line or "clippy" not in line:
            continue
        for command in clippy_commands(line):
            kept = clippy_features(command, line)
            if kept not in out:
                out.append(kept)
    if not out:
        raise ValueError("ci.yml has no `cargo clippy ... -- -D warnings` line: the census has no feature set to count")
    return out


def local_file(span: dict) -> str | None:
    """The workspace-relative file of a span, following macro expansions out to their call site."""
    while span:
        name = span["file_name"]
        if not os.path.isabs(name) and not name.startswith(".."):
            return name
        span = (span.get("expansion") or {}).get("span")
    return None


def positions(stream: str, lints: list[str]) -> set[Position]:
    """The distinct (lint, file, line, column) of clippy's JSON lines; a shape it cannot read is an error."""
    wanted = {f"clippy::{n}": n for n in lints}
    seen: set[Position] = set()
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
            where = "".join(f" at {s['file_name']}:{s['line_start']}" for s in diag.get("spans", [])[:1])
            raise ValueError(f"line {number}: {code}: {diag.get('message')}{where} ({BLIND_CODES[code]}, named on the command line or in the source: the count cannot be trusted)")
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
    return seen


def tally(seen: set[Position]) -> Counts:
    """Violations per lint then file."""
    out: Counts = {}
    for lint, name, _, _ in seen:
        out.setdefault(lint, {}).setdefault(name, 0)
        out[lint][name] += 1
    return out


def measure(stream: str, lints: list[str]) -> Counts:
    """Violations per lint then file from one clippy stream."""
    return tally(positions(stream, lints))


def parse_ledger(text: str, where: str, lints: list[str] | None = None) -> tuple[str, Counts]:
    """The ledger's header comment and its pins (lint -> file -> count); `lints` is what Cargo.toml holds."""
    lines = text.splitlines()
    opener = next((i for i, line in enumerate(lines) if (m := PIN_LINE.match(line)) and m.group(1) != "end"), None)
    if opener is None:
        raise ValueError(f"{where}: no pin marker line: the ratchet raise check would not see this ledger")
    header = "".join(line + "\n" for line in lines[: opener + 1])
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as e:
        raise ValueError(f"{where}: not TOML ({e})") from e
    pins: Counts = {}
    for lint, files in data.items():
        if not isinstance(files, dict):
            raise ValueError(f"{where}: `{lint}` is not a table of file = count")
        if lints is not None and lint not in lints:
            raise ValueError(f"{where}: lint `{lint}` is not in [lints.clippy] of Cargo.toml: the census would not count it")
        for name, n in files.items():
            if not isinstance(n, int) or isinstance(n, bool) or n < 1:
                raise ValueError(f"{where}: {lint} {name} = {n!r} is not a positive integer")
        pins[lint] = dict(files)
    return header, pins


def read_ledger(path: Path, lints: list[str] | None = None) -> tuple[str, Counts]:
    """`parse_ledger` over a file."""
    return parse_ledger(path.read_text(), str(path), lints)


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


def compare(pins: Counts, measured: Counts, moved: dict[str, str] | None = None) -> tuple[list[str], list[str]]:
    """Failures (a count above its pin, a file the ledger does not hold) and improvements (a count below its pin)."""
    moved = moved or {}
    failed, better = [], []
    for lint in sorted(set(pins) | set(measured)):
        for name in sorted(set(pins.get(lint, {})) | set(measured.get(lint, {}))):
            old, new = pins.get(lint, {}).get(moved.get(name, name), 0), measured.get(lint, {}).get(name, 0)
            if new > old:
                failed.append(f"{name}: {lint} {old} -> {new}" + ("" if old else " (a file with no pin)"))
            elif new < old:
                better.append(f"{name}: {lint} {old} -> {new}")
    return failed, better


def rose(was: Counts, now: Counts) -> set[str]:
    """The lints whose total across all files is higher in `now` than in `was`."""
    return {lint for lint in set(was) | set(now) if sum(now.get(lint, {}).values()) > sum(was.get(lint, {}).values())}


def raised(was: Counts, now: Counts, moved: dict[str, str] | None = None) -> list[str]:
    """The one ratchet rule: an entry above its old pin, or a new file, is a raise only in a lint whose total rose; a violation may move between files."""
    out: list[str] = []
    for lint in sorted(rose(was, now)):
        found = compare({lint: was.get(lint, {})}, {lint: now.get(lint, {})}, moved)[0]
        out += found or [f"{lint} total {sum(was.get(lint, {}).values())} -> {sum(now.get(lint, {}).values())}"]
    return out


def blessed(pins: Counts, measured: Counts) -> Counts:
    """The pins after a bless: a lint whose total did not rise takes the measured counts (a moved violation moves its pin); one that rose only has its falls taken."""
    grew = rose(pins, measured)
    out: Counts = {}
    for lint in set(pins) | set(measured):
        for name in set(pins.get(lint, {})) | set(measured.get(lint, {})):
            old, new = pins.get(lint, {}).get(name, 0), measured.get(lint, {}).get(name, 0)
            keep = min(old, new) if lint in grew else new
            if keep:
                out.setdefault(lint, {})[name] = keep
    return out


def moves(base: str) -> dict[str, str]:
    """New path -> old path of every rename between `base` and HEAD."""
    out = {}
    for line in git("diff", "-M", "--name-status", base, "HEAD").stdout.splitlines():
        parts = line.split("\t")
        if parts[0].startswith("R") and len(parts) == 3:
            out[parts[2]] = parts[1]
    return out


def against_base(pins: Counts, lints: list[str], base: str) -> list[str]:
    """What this branch raised against the ledger and the lint list at the merge-base with `base`: an entry up or new in a lint whose total rose (`raised`), any lint removed."""
    mb = git("merge-base", base, "HEAD").stdout.strip()
    if not git("ls-tree", "--name-only", mb, "--", LEDGER_REL).stdout.strip():
        return []
    _, was = parse_ledger(git("show", f"{mb}:{LEDGER_REL}").stdout, f"{mb[:8]}:{LEDGER_REL}")
    out = [f"ledger raises {f}" for f in raised(was, pins, moves(mb))]
    then = git("show", f"{mb}:Cargo.toml").stdout
    out += [f"lint `{n}` was removed from [lints.clippy]" for n in lint_names(then) if n not in lints]
    return out


def authority() -> str | None:
    """Why this host cannot count, or None on Linux x86_64: the CI host, where cfg(target_os) code is the code CI builds."""
    if platform.system() == "Linux" and platform.machine() == "x86_64":
        return None
    return (
        f"the census counts on Linux x86_64 only, as the CI Clippy job does (this host is {platform.system()} {platform.machine()}, "
        "where cfg(target_os) code differs and a cross-compile needs a C toolchain); run `python3 dev/pytools/rust_rules.py check` "
        "on a Linux x86_64 host, or read the CI Clippy job"
    )


def clippy_stream(lints: list[str], features: list[str]) -> str:
    """`cargo clippy --lib --bins` over one feature set with every rule lint forced to a warning; its JSON lines."""
    flags = [arg for n in lints for arg in ("--force-warn", f"clippy::{n}")]
    cmd = [CARGO, "clippy", "--lib", "--bins", *features, "--message-format=json", "--", *flags]
    with tempfile.TemporaryFile("w+") as out:
        rc = subprocess.run(cmd, cwd=ROOT, stdout=out, stderr=subprocess.PIPE, text=True)
        out.seek(0)
        text = out.read()
    if rc.returncode != 0:
        raise ValueError(f"cargo clippy {' '.join(features)} exited {rc.returncode}: {rc.stderr.strip()[-400:]}")
    return text


def census(lints: list[str]) -> Counts:
    """The measurement of the tree: the union of the violations of every feature set CI compiles."""
    seen: set[Position] = set()
    for features in feature_sets(WORKFLOW.read_text()):
        seen |= positions(clippy_stream(lints, features), lints)
    return tally(seen)


def verdict(pins: Counts, measured: Counts) -> tuple[str, str]:
    """(PASS | FAIL, one line): a count above its pin fails, and so does one below it until the pin is blessed down."""
    if not any(measured.values()) and any(pins.values()):
        return "FAIL", "clippy reported no violation anywhere while the ledger holds some: the census is blind, not clean"
    failed = raised(pins, measured)
    up, down = compare(pins, measured)
    better = [f for f in up if f not in failed] + down
    total = sum(sum(f.values()) for f in measured.values())
    if failed:
        return "FAIL", "; ".join(failed[:8]) + (f"; +{len(failed) - 8} more" if len(failed) > 8 else "")
    if better:
        return "FAIL", f"{len(better)} pin(s) can drop or move, run `python3 dev/pytools/rust_rules.py bless` in this change: " + "; ".join(better[:8]) + (f"; +{len(better) - 8} more" if len(better) > 8 else "")
    return "PASS", f"{total} violations, every count at its pin"


def run_check(base: str = "origin/main") -> tuple[str, str]:
    """(PASS | FAIL | NOT RUN, one line): the ledger and the sources first, then the measurement on the CI host."""
    try:
        lints = lint_names(CARGO_TOML.read_text())
        _, pins = read_ledger(LEDGER, lints)
        bad = against_base(pins, lints, base)
        if bad:
            return "FAIL", "; ".join(bad[:8]) + (f"; +{len(bad) - 8} more" if len(bad) > 8 else "")
        refusal = authority()
        if refusal:
            return "NOT RUN", refusal
        return verdict(pins, census(lints))
    except (ValueError, OSError) as e:
        return "FAIL", str(e)


def tables(measured: Counts, top: int = 10) -> str:
    """Per lint: the total and its top files."""
    lines = []
    for lint in sorted(measured, key=lambda k: -sum(measured[k].values())):
        files = sorted(measured[lint].items(), key=lambda kv: (-kv[1], kv[0]))
        lines.append(f"{lint}: {sum(measured[lint].values())} in {len(files)} files")
        lines += [f"    {n:>5}  {name}" for name, n in files[:top]]
    return "\n".join(lines)


def command(args: argparse.Namespace) -> int:
    """One command of the line; a ValueError or OSError is the caller's coded failure."""
    if args.command == "check":
        state, line = run_check(args.base)
        print(f"rust rules census: {state} {line}")
        return {"PASS": 0, "FAIL": 1}.get(state, 2)
    lints = lint_names(CARGO_TOML.read_text())
    refusal = authority()
    if refusal:
        print(f"rust_rules: {args.command} refused: {refusal}", file=sys.stderr)
        return 2
    if args.command == "init" and LEDGER.exists():
        print(f"rust_rules: {LEDGER} exists; init refuses to replace a ledger", file=sys.stderr)
        return 1
    if args.command == "init":
        measured = census(lints)
        sha = git("rev-parse", "--short", git("merge-base", args.base, "HEAD").stdout.strip()).stdout.strip()
        today = dt.datetime.now(dt.timezone.utc).date()
        review = (today + dt.timedelta(days=90)).isoformat()
        head = f"# {today.isoformat()} baseline at {sha}: existing violations before the Rust rules; closed by refactoring.\n# {PIN} rust-rules (review {review}) sum\n"
        LEDGER.write_text(render(head, measured, lints))
        print(f"wrote {LEDGER}: {sum(sum(f.values()) for f in measured.values())} violations")
        return 0
    header, pins = read_ledger(LEDGER, lints)
    measured = census(lints)
    if args.command == "report":
        print(tables(measured))
        return 0
    LEDGER.write_text(render(header, blessed(pins, measured), lints))
    failed = raised(pins, measured)
    print("pins lowered or moved" + (f"; NOT raised (the total of its lint across all files is above the pins; remove the violation): {'; '.join(failed)}" if failed else ""))
    return 1 if failed else 0


def main(argv: list[str]) -> int:
    """The command line."""
    if argv == ["--self-test"]:
        self_test()
        print("rust_rules self-test: ok")
        return 0
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("check", "bless", "init", "report"))
    ap.add_argument("--base", default="origin/main", help="the ref whose merge-base holds the ledger a branch may not raise")
    args = ap.parse_args(argv)
    try:
        return command(args)
    except (ValueError, OSError) as e:
        print(f"rust_rules: {e}", file=sys.stderr)
        return 1


def clippy_line(lint: str, name: str, line: int = 1, col: int = 1, primary: bool = True, expansion: dict | None = None) -> str:
    """One clippy JSON warning as cargo prints it."""
    span = {"file_name": name, "line_start": line, "column_start": col, "is_primary": primary, "expansion": expansion}
    msg = {"level": "warning", "message": "x", "code": {"code": lint}, "spans": [span]}
    return json.dumps({"reason": "compiler-message", "message": msg})


UNKNOWN_LINT = json.dumps(
    {
        "reason": "compiler-message",
        "message": {
            "rendered": "warning[E0602]: unknown lint: `clippy::no_such_lint_xyz`\n",
            "children": [{"children": [], "code": None, "level": "note", "message": "requested on the command line with `-W clippy::no_such_lint_xyz`", "rendered": None, "spans": []}],
            "level": "warning",
            "message": "unknown lint: `clippy::no_such_lint_xyz`",
            "spans": [],
            "code": {"code": "E0602", "explanation": "An unknown or invalid lint was used on the command line."},
        },
    }
)


def self_test() -> None:
    """The measurement, the comparison, the bless, the base check and the shape errors, on fixtures."""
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
    other = "\n".join([clippy_line("clippy::unwrap_used", "src/a.rs", 2), clippy_line("clippy::unwrap_used", "src/n.rs", 4), done])
    assert tally(positions(fixture, lints) | positions(other, lints))["unwrap_used"] == {"src/a.rs": 2, "src/n.rs": 1}, "a violation counts once across feature sets"
    pins = {"unwrap_used": {"src/a.rs": 2}, "as_conversions": {"src/b.rs": 1, "src/gone.rs": 4}}
    assert compare(pins, got) == (["src/m.rs: todo 0 -> 1 (a file with no pin)"], ["src/gone.rs: as_conversions 4 -> 0"])
    assert verdict(pins, got)[0] == "FAIL"
    up = {"unwrap_used": {"src/a.rs": 1}}
    assert compare(up, {"unwrap_used": {"src/a.rs": 3}})[0] == ["src/a.rs: unwrap_used 1 -> 3"]
    assert compare({"unwrap_used": {"src/old.rs": 2}}, {"unwrap_used": {"src/new.rs": 2}}, {"src/new.rs": "src/old.rs"})[0] == [], "a renamed file keeps its pin"
    assert compare({"unwrap_used": {"src/a.rs": 5}}, {"unwrap_used": {"src/a.rs": 4, "src/b.rs": 1}})[0] == ["src/b.rs: unwrap_used 0 -> 1 (a file with no pin)"], "a fall in one file never pays for a rise in another"
    one = lambda **files: {"unwrap_used": {f"src/{k}.rs": v for k, v in files.items()}}
    assert blessed(one(a=5, z=2), one(a=3, y=9)) == one(a=3), "a lint whose total rose takes only the falls"
    assert blessed(one(a=2), one(a=7)) == one(a=2), "bless never raises a total"
    assert blessed(one(a=2), one(a=1, b=1)) == one(a=1, b=1), "a violation that moved to a new file moves its pin"
    assert blessed(one(a=2), one(a=1, b=2)) == one(a=1), "a split that adds one is not blessed"
    assert blessed(one(a=2), {"expect_used": {"src/a.rs": 1}, "unwrap_used": {"src/a.rs": 1}}) == one(a=1), "a swap across lints is not blessed"
    assert raised(one(a=2), one(n=2, a=1), {"src/n.rs": "src/a.rs"}) == ["unwrap_used total 2 -> 3"], "a rename that counts one old pin twice still raises the total"
    assert raised(one(a=2), one(a=1, b=1)) == [] and raised(one(a=2), one(a=2, b=1)) == ["src/b.rs: unwrap_used 0 -> 1 (a file with no pin)"]
    assert raised(one(a=2), {"unwrap_used": {"src/a.rs": 1}, "expect_used": {"src/b.rs": 1}}) == ["src/b.rs: expect_used 0 -> 1 (a file with no pin)"], "a cross-lint swap raises"
    assert verdict({"unwrap_used": {"src/a.rs": 2}}, {})[0] == "FAIL", "a census that sees nothing is blind, not clean"
    below = verdict({"unwrap_used": {"src/a.rs": 2}}, {"unwrap_used": {"src/a.rs": 1}})
    assert below[0] == "FAIL" and "bless" in below[1], "a count below its pin fails until the pin is blessed down"
    moved = verdict({"unwrap_used": {"src/a.rs": 2}}, {"unwrap_used": {"src/a.rs": 1, "src/b.rs": 1}})
    assert moved[0] == "FAIL" and "can drop or move" in moved[1], "a moved violation asks for a bless"
    grew = verdict({"unwrap_used": {"src/a.rs": 2}}, {"unwrap_used": {"src/a.rs": 2, "src/b.rs": 1}})
    assert grew[0] == "FAIL" and "no pin" in grew[1] and "can drop or move" not in grew[1], "a new violation is a failure, not a move"
    assert verdict({"unwrap_used": {"src/a.rs": 2}}, {"unwrap_used": {"src/a.rs": 2}})[0] == "PASS"
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "ledger.toml"
        head = f"# 2026-12-07 baseline at abc: reason.\n# {PIN} rust-rules (review 2027-03-01) sum\n"
        path.write_text(render(head, pins, lints))
        assert read_ledger(path) == (head, pins)
        assert render(*read_ledger(path), lints) == path.read_text()
        for text, why in (
            ('[unwrap_used]\n"src/a.rs" = 1\n', "a ledger with no pin marker"),
            (head + '[unwrap_used]\n"src/a.rs" = 0\n', "a zero pin"),
            (head + '[unwrap_used\n"src/a.rs" = 1\n', "a ledger that is not TOML"),
            (head + '[expect_used]\n"src/a.rs" = 1\n', "a ledger lint Cargo.toml does not hold"),
        ):
            path.write_text(text)
            try:
                read_ledger(path, lints)
                raise AssertionError(f"must be an error: {why}")
            except ValueError:
                pass
        path.write_text(head + '[unwrap_used\n"src/a.rs" = 1\n')
        saved = globals()["LEDGER"]
        globals()["LEDGER"] = path
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                assert main(["check"]) == 1, "a malformed ledger is a coded failure, exit 1"
        finally:
            globals()["LEDGER"] = saved
    for broken, why in (
        (clippy_line("clippy::todo", "src/a.rs") + "\nnot json\n" + done, "a line that is not JSON"),
        (clippy_line("clippy::todo", "src/a.rs"), "a build that never finished"),
        (clippy_line("clippy::todo", "src/a.rs", primary=False) + "\n" + done, "a lint with no primary span"),
        (clippy_line("clippy::todo", "/reg/dep.rs") + "\n" + done, "a lint in no workspace file"),
        (clippy_line("unknown_lints", "src/a.rs") + "\n" + done, "a lint clippy does not know"),
        (UNKNOWN_LINT + "\n" + done, "rustc's E0602 for a lint asked for on the command line"),
        (json.dumps({"reason": "compiler-message", "message": {"level": "error", "message": "x", "code": None, "spans": []}}) + "\n" + done, "a compile error"),
    ):
        try:
            measure(broken, lints)
            raise AssertionError(f"must be an error: {why}")
        except ValueError:
            pass
    assert lint_names('[lints.clippy]\nunwrap_used = "allow"\ntodo = "allow"\n') == ["unwrap_used", "todo"]
    try:
        lint_names("[lints.rust]\nx = 1\n")
        raise AssertionError("an empty lint table must be an error")
    except ValueError:
        pass
    ci = "      - run: cargo clippy --all-targets -- -D warnings\n        run: cargo clippy --all-targets --no-default-features --features jemalloc -- -D warnings\n      # cargo clippy --all-features -- -D warnings\n      - run: cargo clippy --all-targets -- -D warnings\n"
    assert feature_sets(ci) == [[], ["--no-default-features", "--features", "jemalloc"]], feature_sets(ci)
    block = "      - run: |\n          cargo clippy --all-targets \\\n            -- -D warnings\n          cargo clippy --all-targets --no-default-features \\\n            --features jemalloc -- -D warnings\n"
    assert feature_sets(block) == [[], ["--no-default-features", "--features", "jemalloc"]], "a command split over lines with a backslash is read whole"
    jem = ["--no-default-features", "--features", "jemalloc"]
    for text, want in (
        ("run: make && cargo clippy --all-targets -- -D warnings && cargo clippy --no-default-features --features jemalloc -- -D warnings\n", [[], jem]),
        ("run: cargo clippy --all-targets -- -D warnings; cargo clippy --no-default-features --features jemalloc -- -D warnings\n", [[], jem]),
        ("run: cargo +nightly clippy --all-targets -- -D warnings\n", [[]]),
        ("run: cargo  clippy --all-targets -- -D warnings\n", [[]]),
        ("run: cargo clippy --all-targets -- -D warnings # cargo clippy --all-features -- -D warnings\n", [[]]),
        ("run: echo a#b; cargo clippy --no-default-features --features jemalloc -- -D warnings\n", [jem]),
        ("run: echo \"#x\"; cargo clippy --no-default-features --features jemalloc -- -D warnings\n", [jem]),
        ("run: out=$(cargo clippy --all-features -- -D warnings)\n", [["--all-features"]]),
    ):
        assert feature_sets(text) == want, (text, feature_sets(text))
    assert parse_ledger("# x\n# " + PIN + " weekend-rules (review 2027-01-01) sum\n[todo]\n\"a.rs\" = 1\n", "t")[1] == {"todo": {"a.rs": 1}}, "a pin named with `end` inside is a pin"
    try:
        git("rev-parse", "--verify", "no-such-ref-xyz")
        raise AssertionError("a git failure must be an error")
    except ValueError as e:
        assert "exited" in str(e) and "rev-parse" in str(e), e
    for text, why in (
        ("run: cargo hack clippy --all-targets -- -D warnings\n", "a cargo subcommand in front of clippy"),
        ("run: cargo +nightly hack clippy -- -D warnings\n", "a toolchain and a subcommand in front of clippy"),
        ("run: 'cargo clippy --all-targets -- -D warnings'\n", "the command quoted as one word"),
        ("run: cargo clippy --all-targets -- -D warnings && cargo clippy --all-features\n", "a second clippy command with no -D warnings"),
        ("run: cargo build\n", "no clippy line"),
        ("run: cargo clippy --target x -- -D warnings\n", "an argument the census does not know"),
        ("run: cargo clippy --all-targets\n  -- -D warnings\n", "a clippy command split without a continuation"),
        ("run: out=`cargo clippy --all-features -- -D warnings`\n", "a command in backticks"),
    ):
        try:
            feature_sets(text)
            raise AssertionError(f"must be an error: {why}")
        except ValueError:
            pass
    assert feature_sets(WORKFLOW.read_text()), "the CI workflow names the feature sets the census counts"
    assert re.search(r"^\[lints\.clippy\]$", CARGO_TOML.read_text(), re.M), "Cargo.toml carries the lint table"
    assert set(read_ledger(LEDGER)[1]) <= set(lint_names(CARGO_TOML.read_text())), "the ledger names only lints Cargo.toml holds"
    try:
        against_base({}, [], "no-such-ref")
        raise AssertionError("a git failure must not skip the base check")
    except ValueError:
        pass


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
