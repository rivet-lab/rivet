#!/usr/bin/env python3
"""The mechanical PR rules: text hygiene, raised ratchets, CHANGELOG, and the local `make pr-ready` run.

    pr_ready.py run [--fast] [--base REV] [--body FILE]   everything a PR must pass; prints the summary block
    pr_ready.py ci --base SHA --event PATH [--body FILE]  CI: commits, PR text, raised ratchets, CHANGELOG
    pr_ready.py text --message FILE | --staged | --commits RANGE   the hooks
    pr_ready.py pins [--rev REV]                          every ratchet pin and its measured value (working tree by default)
    pr_ready.py --self-test

Stdlib only, so the hooks and CI run it on a bare `python3`.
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
from unittest import mock

if __package__:
    from . import review_dates
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import review_dates  # type: ignore[no-redef]

if __package__:
    from . import lint_tools
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import lint_tools  # type: ignore[no-redef]

if __package__:
    from . import rust_attrs
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import rust_attrs  # type: ignore[no-redef]

if __package__:
    from . import dev_reach
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import dev_reach  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.seeded import run_record  # noqa: E402
GIT = "/usr/bin/git" if Path("/usr/bin/git").exists() else (shutil.which("git") or "git")
CARGO = str(Path.home() / ".cargo/bin/cargo")
if not Path(CARGO).exists():
    CARGO = shutil.which("cargo") or "cargo"

CYRILLIC = re.compile(r"[\u0400-\u04ff]")
CLOSING = re.compile(r"\b(fix|fixe[sd]|close[sd]?|resolve[sd]?):?\s+(?:[\w.-]+/[\w.-]+#|https?://github\.com/[\w.-]+/[\w.-]+/(?:issues|pull)/|#)[0-9]+", re.I)
TRAILER = re.compile(r"^\s*(co-authored-by|claude-session):", re.I)
BYTE_SLICE = re.compile(r"\[\s*\.\.\s*[A-Za-z_][\w.]*\.len\(\)\s*\]|\[\s*[A-Za-z_]\w*\s*\.\.\s*[A-Za-z_]\w*\s*\+\s*\w+\s*\]")
SQL_PARSER = re.compile(r"^\+?\s*(sqlparser|sqlformat|sql-parse|pg_query|sqlparse)\b")
BINARY = re.compile(r"\.(gif|png|jpg|jpeg|parquet|ico|pdf)$")
MARK = re.compile(review_dates.MARKER + r"(?:\s+(sum|strings|lines|count|rows))?(?:\s+(min))?")
STRING = re.compile(r'"(?:[^"\\]|\\.)*"')
NUMBER = re.compile(r"(?<!\w)\d\w*")
# Definitions that look like a pin by name; each must carry a `ratchet-pin:` marker.
PIN_NAME = re.compile(
    r"^\s*(?:pub(?:\([a-z]+\))?\s+)?(?:const\s+|static\s+)?"
    r"([A-Za-z0-9_]*(?:CEILING|RATCHET|BASELINE|FLOOR|ceiling|ratchet)|PIN_[A-Z0-9_]+|KNOWN_DEFECTS)\b"
    r"\s*(?::[^=\n]*)?[:=]\s*[\[{(\d&]"
)
GUARD_HOMES = ("tests/", "dev/pytools/", "dev/release_oracle/", ".github/", "docs/")
NO_CHANGE = re.compile(r"no user-visible change", re.I)
RATCHET_HEADING = re.compile(r"^\s*(?:#+\s*|\*\*)ratchets raised", re.I)
HEADING = re.compile(r"^\s*(?:#+\s|\*\*[^*]+\*\*\s*$)")
INVARIANTS_HEADING = re.compile(r"^\s*(?:#+\s*|\*\*)invariants\b", re.I)
FIGURE = re.compile(r"(\d+)\s*(?:->|\u2192)\s*(\d+)|(?<![\w.])\+(\d+)\b")
DECLARED = re.compile(r"[\s:=|]*(?:" + FIGURE.pattern + ")")
DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
ANSWERED = re.compile(r"\bI([1-5])\b(.*)")
SEAMS = (
    ("src/cli/", "a command"),
    ("src/config/", "a config field"),
    ("src/source/", "a source or a type converter"),
    ("src/types/", "a type converter"),
    ("src/destination/", "a destination or an output sink"),
    ("src/format/", "an output sink"),
    ("src/load/", "a write leg"),
)


def git(*args: str, check: bool = True) -> str:
    """Run git in the repo and return stdout."""
    p = subprocess.run([GIT, *args], cwd=ROOT, capture_output=True, text=True)
    if check and p.returncode != 0:
        raise SystemExit(f"git {' '.join(args)} failed: {p.stderr.strip()}")
    return p.stdout


# ── text hygiene ────────────────────────────────────────────────────────────


def text_violations(text: str, where: str, *, message: bool = False) -> list[str]:
    """Cyrillic, a closing keyword before `#N`, or an attribution trailer in commit or PR text."""
    out = []
    for i, line in enumerate(text.splitlines(), 1):
        if message and line.startswith("#"):
            continue
        if CYRILLIC.search(line):
            out.append(f"{where}:{i}: Cyrillic (English only): {line.strip()[:100]}")
        m = CLOSING.search(line)
        if m:
            out.append(f"{where}:{i}: closing keyword `{m.group(0)}` (write `see #N`): {line.strip()[:100]}")
        if TRAILER.match(line):
            out.append(f"{where}:{i}: attribution trailer: {line.strip()[:100]}")
    return out


def _in(pattern: re.Pattern[str]):
    """A line matcher for a regex: (path, line) -> does the pattern occur in the line."""
    return lambda _path, line: bool(pattern.search(line))


FLAG_FILES = re.compile(r"^(?:Makefile|[^/]*\.mk|\.github/.*|\.githooks/.*|\.cargo/.*|.*\.ya?ml)$")
CARGO_CONFIG = re.compile(r"^\.cargo/config(?:\.toml)?$")
LINT_FLAG = re.compile(r"(?<![\w-])(?:-[AW] ?|--allow[= ]|--warn[= ])(?:clippy|warnings)\b|--cap-lints\b")
RUSTFLAGS_KEY = re.compile(r"rustflags|rustdocflags|cap-lints", re.I)
HUNK = re.compile(r"@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")
DENY_LEVELS = ("deny", "forbid")


# (path test, (path, line) matcher, marker that allows the line, rule) for the lines a commit adds.
ADDED_LINE_RULES = (
    (lambda p: not BINARY.search(p), _in(CYRILLIC), "allow-cyrillic", "Cyrillic"),
    (lambda p: p.startswith("src/") and p.endswith(".rs"), _in(re.compile(r"\bcatch_unwind\b")), "allow-catch-unwind",
     "catch_unwind in src/ (the release is panic=abort: prevent the panic before the call)"),
    (lambda p: p.startswith("src/") and p.endswith(".rs"), _in(BYTE_SLICE), "allow-byte-slice",
     "a slice at a computed offset (a &str is cut only at an offset a str search returned, or via get/split_at_checked)"),
    (lambda p: p.endswith("Cargo.toml"), _in(SQL_PARSER), None, "an SQL parser/lexer dependency (query text is read by src/sql.rs)"),
    (lambda p: bool(FLAG_FILES.match(p)), _in(LINT_FLAG), None,
     "a -A/-W/--allow/--warn/--cap-lints flag that lowers a lint in a build, CI or hook file (the clippy lints are denied in Cargo.toml)"),
    (lambda p: bool(CARGO_CONFIG.match(p)), _in(RUSTFLAGS_KEY), None, "rustflags in .cargo/config (they can lower the denied clippy lints)"),
)


def clippy_entries(cargo_toml: str) -> dict[str, tuple[str, int]]:
    """The clippy lint tables of a Cargo.toml text (package and workspace): lint or group name to (level, priority)."""
    doc = tomllib.loads(cargo_toml)
    table = {**doc.get("lints", {}).get("clippy", {}), **doc.get("workspace", {}).get("lints", {}).get("clippy", {})}
    return {n: ((v, 0) if isinstance(v, str) else (str(v.get("level", "")), int(v.get("priority", 0)))) for n, v in table.items()}


def clippy_levels(cargo_toml: str) -> dict[str, str]:
    """The clippy lint tables of a Cargo.toml text: lint name to level."""
    return {n: level for n, (level, _) in clippy_entries(cargo_toml).items()}


def denied_lints(rev: str) -> frozenset[str]:
    """The clippy lints Cargo.toml denies at `rev` (what the clippy rules start from)."""
    levels = clippy_levels(git("show", f"{rev}:Cargo.toml"))
    return frozenset(name for name, level in levels.items() if level in DENY_LEVELS)


def lowered_lints(base: str, head: str) -> list[str]:
    """The lints the base Cargo.toml denies that the head Cargo.toml no longer denies."""
    was, now = clippy_levels(base), clippy_levels(head)
    return sorted(n for n, level in was.items() if level in DENY_LEVELS and now.get(n) not in DENY_LEVELS)


def lint_table_violations(base: str, head: str) -> list[str]:
    """A denied lint lowered, or a clippy group set below deny at a priority that overrides a denied lint."""
    now = clippy_entries(head)
    out = [f"Cargo.toml lowers the denied clippy lint {n}" for n in lowered_lints(base, head)]
    floor = min((p for level, p in now.values() if level in DENY_LEVELS), default=None)
    for name, (level, priority) in sorted(now.items()):
        if name in rust_attrs.CLIPPY_GROUPS and level not in DENY_LEVELS and floor is not None and priority >= floor:
            out.append(f"Cargo.toml sets the clippy group {name} to {level or 'allow'} at priority {priority}, which overrides the denied lints")
    return out


def lowered_row(base_rev: str, head_rev: str) -> tuple[str, str, str]:
    """A summary row: no lint denied at `base_rev` is lowered, and no group overrides one, in `head_rev`'s Cargo.toml."""
    bad = lint_table_violations(git("show", f"{base_rev}:Cargo.toml"), git("show", f"{head_rev}:Cargo.toml"))
    return ("denied lints stay denied", "FAIL" if bad else "PASS", "; ".join(bad) or "no denied clippy lint lowered or overridden")


def added_line_violations(diff: str, denied: frozenset[str] = frozenset(), read=None) -> list[str]:
    """ADDED_LINE_RULES over the lines a unified diff ADDS, a new shell script, and (once `denied` lints exist) the attributes `read(path)` returns."""
    out, path, new_file, cur, added = [], None, False, None, {}
    for line in diff.splitlines():
        if line.startswith("--- "):
            new_file = line == "--- /dev/null"
        elif line.startswith("+++ "):
            path, cur = (line[6:] if line.startswith("+++ b/") else None), None
            if path and new_file and path.endswith(".sh"):
                out.append(f"{path}: a new shell script (write it in Python under dev/pytools)")
        elif line.startswith("@@"):
            m = HUNK.match(line)
            cur = int(m.group(1)) if m else None
        elif line.startswith("+") and path:
            if cur is not None:
                added.setdefault(path, set()).add(cur)
                cur += 1
            for applies, matches, marker, rule in ADDED_LINE_RULES:
                if applies(path) and matches(path, line) and not (marker and marker in line):
                    out.append(f"{path}: {rule} in an added line: {line[1:].strip()[:100]}")
        elif line.startswith(" ") and cur is not None:
            cur += 1
    for rs, lines in added.items() if denied and read else ():
        text = read(rs) if rs.endswith(".rs") else None
        if text:
            out += rust_attrs.violations(rs, text, lines, denied, "allow-clippy-attr")
        elif rs.endswith(".rs"):
            out.append(f"{rs}: cannot read the file to grade its attributes")
    return out


def commit_violations(rng: str) -> list[str]:
    """Text violations in every non-merge commit message of `rng`."""
    out = []
    for sha in git("rev-list", "--no-merges", *rng.split()).split():
        out += text_violations(git("log", "-1", "--format=%B", sha), f"commit {sha[:10]}")
    return out


# ── ratchet pins ────────────────────────────────────────────────────────────


def _code(line: str) -> tuple[str, int]:
    """The line with string literals blanked and any trailing comment cut, plus its string count."""
    n = len(STRING.findall(line))
    code = STRING.sub('""', line)
    for opener in ("//", "#"):
        if opener in code:
            code = code[: code.index(opener)]
    return code, n


def numbers(code: str, where: str) -> list[int]:
    """Every numeric literal in `code`; one that is not plain decimal digits (`1_000`, `0x10`, `14usize`) is an error."""
    out = []
    for token in NUMBER.findall(code):
        if not token.isdigit():
            raise ValueError(f"{where}: numeric literal {token!r} is not plain decimal digits")
        out.append(int(token))
    return out


def pins(text: str, path: str, census=None) -> dict[str, tuple[int, bool]]:
    """Every `ratchet-pin:` in a file: name → (measured value, is_floor). A shape it cannot read is an error."""
    lines = text.splitlines()
    out: dict[str, tuple[int, bool]] = {}
    for i, line in enumerate(lines):
        m = MARK.search(line)
        if not m or m.group(1) == "end":
            continue
        name, _, measure, floor = m.groups()
        if name in out:
            raise ValueError(f"{path}:{i + 1}: ratchet-pin {name} declared twice")
        where = f"{path}:{i + 1}: ratchet-pin {name}"
        if measure is None:
            ints = numbers(_code(line[: m.start()])[0], where)
            if len(ints) != 1:
                raise ValueError(f"{where} needs exactly one integer on its line, found {len(ints)}")
            value = ints[0]
        elif measure in ("count", "rows"):
            spec = line[m.end() :].split(None, 1)
            if len(spec) != 2 or census is None:
                raise ValueError(f"{where} {measure} needs `<pathspec> <regex>` after it and a census to count with")
            if measure == "rows":
                parts = spec[1].strip().split(" || ", 1)
                if len(parts) != 2:
                    raise ValueError(f"{where} rows needs `<pathspec> <row start regex> || <regex a row holds>`")
                value = census(spec[0], parts[0], parts[1])
            else:
                value = census(spec[0], spec[1].strip())
            if value == 0:
                raise ValueError(f"{where} {measure} matched nothing in {spec[0]}: the census is blind, so a shrink would read as green")
        else:
            body, closed = [], False
            for later in lines[i + 1 :]:
                if MARK.search(later) and MARK.search(later).group(1) == "end":
                    closed = True
                    break
                body.append(later)
            if not closed and measure != "lines":
                raise ValueError(f"{where} {measure} has no `ratchet-pin: end`")
            if measure == "lines":
                value = sum(1 for b in body if b.strip() and not b.strip().startswith(("#", "//")))
            elif measure == "strings":
                value = sum(_code(b)[1] for b in body if not b.strip().startswith(("#", "//")))
            else:
                value = sum(sum(numbers(_code(b)[0], f"{where} sum")) for b in body)
        out[name] = (value, bool(floor))
    return out


def pin_files(rev: str | None) -> dict[str, str]:
    """Path → text of every tracked file holding a `ratchet-pin:` marker at `rev` (the working tree when None)."""
    out = {}
    if rev is None:
        for path in git("grep", "-l", "-e", review_dates.WORD, check=False).splitlines():
            if path not in review_dates.NOT_ENTRIES:
                out[path] = (ROOT / path).read_text()
        return out
    for hit in git("grep", "-l", "-e", review_dates.WORD, rev, check=False).splitlines():
        path = hit.split(":", 1)[1]
        if path not in review_dates.NOT_ENTRIES:
            out[path] = git("show", f"{rev}:{path}")
    return out


def rows_holding(text: str, start: str, within: str) -> int:
    """Blocks of `text`, each opened by a line matching `start`, in which some line matches `within`."""
    opens, holds = re.compile(start), re.compile(within)
    blocks: list[list[str]] = []
    for line in text.splitlines():
        if opens.search(line):
            blocks.append([])
        if blocks:
            blocks[-1].append(line)
    return sum(1 for b in blocks if any(holds.search(x) for x in b))


def census(rev: str | None):
    """The counter a `count` pin measures with: matches of an extended regex under a pathspec at `rev` (working tree when None)."""

    def count(pathspec: str, regex: str, within: str | None = None) -> int:
        if within is not None:
            text = git("show", f"{rev}:{pathspec}") if rev else (ROOT / pathspec).read_text()
            return rows_holding(text, regex, within)
        cmd = [GIT, "grep", "-o", "-h", "-E", "-e", regex, *([rev] if rev else []), "--", pathspec]
        p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
        if p.returncode > 1:
            raise ValueError(f"census `{regex}` under {pathspec}: {p.stderr.strip()}")
        return len(p.stdout.splitlines())

    return count


def all_pins(rev: str | None) -> dict[str, tuple[int, bool]]:
    """`path:NAME` → (value, is_floor) over the tree at `rev` (the working tree when None)."""
    return {f"{p}:{n}": v for p, t in pin_files(rev).items() for n, v in pins(t, p, census(rev)).items()}


def raised(base: dict, head: dict) -> list[str]:
    """Pins whose bound got looser since `base`: a ceiling that grew, a floor that fell, a pin removed."""
    out = [f"{key} {old} -> removed" for key, (old, _) in sorted(base.items()) if key not in head]
    for key, (new, floor) in sorted(head.items()):
        if key in base:
            old = base[key][0]
            if (new < old) if floor else (new > old):
                out.append(f"{key} {old} -> {new}")
    return out


def unmarked_pins() -> list[str]:
    """Definitions named like a pin (CEILING/RATCHET/BASELINE/FLOOR/PIN_) that carry no `ratchet-pin:` marker."""
    out = []
    for path in git("ls-files", *GUARD_HOMES).split():
        if not path.endswith((".rs", ".py", ".yml", ".yaml")) or path.startswith("tests/live/") or path.endswith("pr_ready.py"):
            continue
        lines = (ROOT / path).read_text(errors="ignore").splitlines() + [""]
        for i, line in enumerate(lines[:-1]):
            # rustfmt moves a trailing comment after `= &[` onto the next line.
            marked = review_dates.WORD in line or lines[i + 1].lstrip().startswith("// " + review_dates.WORD)
            if PIN_NAME.match(line) and not marked and not line.lstrip().startswith(("//", "#")):
                out.append(f"{path}:{i + 1}: {line.strip()[:90]}")
    return out


def section(body: str, heading: re.Pattern) -> str:
    """The text of the PR body's section under `heading` (empty when absent)."""
    lines, on, out = body.splitlines(), False, []
    for line in lines:
        if heading.match(line):
            on = True
            continue
        if on and HEADING.match(line):
            break
        if on:
            out.append(line)
    return "\n".join(out)


def mentions(name: str, line: str) -> list[re.Match]:
    """Every whole-word mention of pin `name` in `line`: a longer pin name that ends with it does not count."""
    return list(re.finditer(rf"(?<![\w-]){re.escape(name)}(?![\w-])", line))


def dated_reason(line: str, name: str) -> bool:
    """True when the declaration line carries a YYYY-MM-DD date and at least two words of reason beside the pin names and figures."""
    if not DATE.search(line):
        return False
    rest = re.sub(r"[\w-]+(?=" + DECLARED.pattern + ")", " ", DATE.sub(" ", line))
    return len(re.findall(r"[A-Za-z]{3,}", FIGURE.sub(" ", rest).replace(name, " "))) >= 2


def declaration_verdict(r: str, body: str) -> str:
    """Empty when the body's "Ratchets raised" section allows the raise `r`, else the reason it does not."""
    key, old, _, new = r.rsplit(" ", 3)
    name = key.rsplit(":", 1)[1]
    lines = [(line, mentions(name, line)) for line in section(body, RATCHET_HEADING).splitlines()]
    lines = [(line, hits) for line, hits in lines if hits]
    if not lines:
        return "the section does not name it"
    step = None if new == "removed" else int(new) - int(old)
    why = "no figure immediately after its name"
    for line, hits in lines:
        if step is None:
            if dated_reason(line, name):
                return ""
            why = "needs a date (YYYY-MM-DD) and a reason on its line"
            continue
        for hit in hits:
            m = DECLARED.match(line, hit.end())
            if not m:
                continue
            if m.group(3):
                size, ok = int(m.group(3)), int(m.group(3)) >= abs(step)
                why = f"the section allows +{size}, the raise is {abs(step)}"
            else:
                a, b = int(m.group(1)), int(m.group(2))
                ok = a == int(old) and ((b >= int(new)) if step > 0 else (b <= int(new)))
                why = f"the section says {a} -> {b}, the measured raise is {old} -> {new} (write +N when the base moved)"
            if ok and not dated_reason(line, name):
                why, ok = "needs a date (YYYY-MM-DD) and a reason on its line", False
            if ok:
                return ""
    return why


def undeclared(raises: list[str], body: str) -> list[str]:
    """Raised pins the body's "Ratchets raised" section does not allow, each with the reason."""
    return [f"{r} ({why})" for r in raises if (why := declaration_verdict(r, body))]


def invariants_verdict(changed: list[str], body: str | None, root: Path = ROOT) -> tuple[str, str]:
    """(verdict, line): a change where a command, source, destination, type, sink, write leg or config field lives answers I1-I5 under `## Invariants` (ADR 0040 D3)."""
    gone = [path for path, _ in SEAMS if not (root / path).is_dir()]
    if gone:
        return "FAIL", f"the seam paths {', '.join(gone)} are gone from the tree: update SEAMS in dev/pytools/pr_ready.py"
    hit = sorted({what for path, what in SEAMS for c in changed if c.startswith(path)})
    if not hit:
        return "N/A", "no change where a command, source, destination, type, sink, write leg or config field lives"
    where = f"{len([c for c in changed if c.startswith(tuple(p for p, _ in SEAMS))])} file(s) where {' / '.join(hit)} lives changed"
    remedy = ("add `## Invariants` to the PR body with one line per I1-I5: does the change touch it, which seam holds it,"
              " which property matrix cell grades it ('not applicable' is an answer, silence is not; ADR 0040 D3)")
    if body is None:
        return "DECLARE", f"{where}: {remedy}"
    answered = {m.group(1) for line in section(body, INVARIANTS_HEADING).splitlines()
                if (m := ANSWERED.search(line)) and re.search(r"\w", m.group(2))}
    missing = [f"I{n}" for n in range(1, 6) if str(n) not in answered]
    if missing:
        return "FAIL", f"{where}; {', '.join(missing)} not answered: {remedy}"
    return "PASS", f"{where}; I1-I5 answered"


# ── CHANGELOG ───────────────────────────────────────────────────────────────


def unreleased(text: str) -> str:
    """The body of CHANGELOG's `## Unreleased` section."""
    m = re.search(r"^## Unreleased[ \t]*\n(.*?)(?=^## )", text, re.M | re.S)
    if not m:
        raise ValueError("CHANGELOG.md has no `## Unreleased` section ending at a `## ` heading")
    return m.group(1)


def changelog_verdict(changed: list[str], base_log: str, head_log: str, body: str | None) -> tuple[str, str]:
    """(verdict, line): a src/ change needs a changelog.d/ fragment (or an Unreleased entry) or an explicit "No user-visible change"."""
    src = [p for p in changed if p.startswith("src/")]
    if not src:
        return "N/A", "no change under src/"
    fragments = [p for p in changed if p.startswith("changelog.d/") and p.endswith(".md") and p != "changelog.d/README.md"]
    if fragments:
        return "PASS", f"{len(src)} src/ file(s) changed; changelog fragment {', '.join(fragments)}"
    if unreleased(base_log) != unreleased(head_log):
        return "PASS", f"{len(src)} src/ file(s) changed; CHANGELOG Unreleased has an entry"
    if body is not None and NO_CHANGE.search(body):
        return "PASS", f"{len(src)} src/ file(s) changed; PR body declares No user-visible change"
    if body is None:
        return "DECLARE", f"{len(src)} src/ file(s) changed and no changelog entry: add a fragment under changelog.d/ (see its README), or write 'No user-visible change' in the PR body"
    return "FAIL", f"{len(src)} src/ file(s) changed, no changelog.d/ fragment or CHANGELOG Unreleased entry, and no 'No user-visible change' line in the PR body"


# ── the branch checks (CI and local) ────────────────────────────────────────


def review_row(expiry: bool) -> tuple[str, str, str]:
    """The review-dates row; `expiry` also fails a date that has passed (`make pr-ready`), CI grades the shape and the horizon only."""
    bad, counted = review_dates.tree_problems(ROOT, dt.date.today(), expiry)
    return "review dates", "FAIL" if bad else "PASS", "; ".join(bad[:5]) or counted


def branch_rows(base: str, body: str | None, expiry: bool) -> list[tuple[str, str, str]]:
    """(check, verdict, line) for every rule graded off git alone; `expiry` also fails a review date that has passed."""
    mb = git("merge-base", base, "HEAD").strip()
    rows = []
    bad = commit_violations(f"{mb}..HEAD")
    n = len(git("rev-list", "--no-merges", f"{mb}..HEAD").split())
    rows.append(("commit messages", "FAIL" if bad else "PASS", "; ".join(bad) or f"{n} commit(s): no Cyrillic, closing keyword or trailer"))
    if body is not None:
        bad = text_violations(body, "PR text")
        rows.append(("PR title/body", "FAIL" if bad else "PASS", "; ".join(bad) or "no Cyrillic, closing keyword or trailer"))
    diff = git("diff", "-U0", "--no-color", "--no-ext-diff", f"{mb}...HEAD")
    bad = added_line_violations(diff, denied_lints(mb), lambda p: git("show", f"HEAD:{p}", check=False))
    added = sum(1 for d in diff.splitlines() if d.startswith("+") and not d.startswith("+++ "))
    rows.append(("added lines (Cyrillic, clippy attributes, lint flags)", "FAIL" if bad else "PASS", "; ".join(bad[:5]) or f"none refused in {added} added lines"))
    rows.append(lowered_row(mb, "HEAD"))
    rows.append(review_row(expiry))
    loose = unmarked_pins()
    rows.append(("pins carry a marker", "FAIL" if loose else "PASS", "; ".join(loose[:5]) or f"{len(all_pins('HEAD'))} ratchet pins discovered"))
    up = raised(all_pins(mb), all_pins("HEAD"))
    if not up:
        rows.append(("ratchets raised", "PASS", "none"))
    elif body is None:
        rows.append(("ratchets raised", "DECLARE", "declare under 'Ratchets raised' in the PR body, each pin with its step, a date and a reason (`name +N (YYYY-MM-DD): reason`, or `name old -> new` with old the base value): " + "; ".join(up)))
    else:
        missing = undeclared(up, body)
        rows.append(("ratchets raised", "FAIL" if missing else "PASS", ("not allowed by the PR body's 'Ratchets raised': " + "; ".join(missing)) if missing else "declared: " + "; ".join(up)))
    changed = git("diff", "--name-only", f"{mb}...HEAD").split()
    head_log = git("show", "HEAD:CHANGELOG.md")
    base_log = git("show", f"{mb}:CHANGELOG.md")
    rows.append(("CHANGELOG", *changelog_verdict(changed, base_log, head_log, body)))
    rows.append(("invariants declared", *invariants_verdict(changed, body)))
    rows.append(("deleted tests re-seeded", *recall_owed_row(mb, expiry)))
    return rows


TEST_FN = re.compile(r"#\[(?:\w+::)*test\b[^\]]*\]\s*(?:#\[[^\]]*\]\s*)*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)")


def deleted_tests(mb: str) -> dict[str, set[str]]:
    """path -> the `#[test]` fn names the branch removes from that .rs file since `mb`."""
    out = {}
    for path in git("diff", "--name-only", "--diff-filter=DM", f"{mb}...HEAD", "--", "*.rs").split():
        gone = set(TEST_FN.findall(git("show", f"{mb}:{path}", check=False))) - set(TEST_FN.findall(git("show", f"HEAD:{path}", check=False)))
        if gone:
            out[path] = gone
    return out


def owed_seeds(seeds: list[dict], deleted: dict[str, set[str]]) -> list[str]:
    """The seeds with a cell in a scenario a deleted test lived in, or naming a deleted test fn."""
    scenarios = {Path(p).stem for p in deleted}
    names = set().union(*deleted.values()) if deleted else set()
    owed = []
    for seed in seeds:
        cells = list(seed.get("cells") or [])
        for e in (seed.get("engines") or {}).values():
            cells += (e or {}).get("cells") or []
        if any((c.get("scenario") in scenarios) if isinstance(c, dict) else (c.split("::")[0] in scenarios or c.removeprefix("lib:").split("::")[-1] in names) for c in cells):
            owed.append(seed["name"])
    return owed


def recall_owed_row(mb: str, expiry: bool, record: Path | None = None) -> tuple[str, str]:
    """(verdict, line): the seeds a deleted #[test] fn's scenario carries need a green seeded-recall record at HEAD; graded where the record lives (`make pr-ready`), N/A in CI."""
    deleted = deleted_tests(mb)
    if not deleted:
        return "PASS", "no #[test] fn deleted"
    import yaml
    scenarios = sorted(Path(p).stem for p in deleted)
    count = sum(len(v) for v in deleted.values())
    owed = owed_seeds(yaml.safe_load((ROOT / "dev/seeded/seeds.yaml").read_text())["seeds"], deleted)
    where = f"{count} #[test] fn(s) deleted from {', '.join(scenarios)}"
    if not owed:
        return "N/A", f"{where}; no seed row selects those scenarios or names those fns, so no recall verdict is owed"
    if not expiry:
        return "N/A", f"{where}; seeds owed ({len(owed)}): graded against the seeded-recall record by `make pr-ready`"
    why = run_record.refusal(git("rev-parse", "HEAD").strip(), record or run_record.seeded_dir() / run_record.RUNS_FILE, owed)
    return ("FAIL", f"{where}; seeds owed ({len(owed)}: {', '.join(owed[:4])}): {why}") if why else ("PASS", f"{where}; {len(owed)} owed seed(s) recorded green at HEAD")


def recall_owed_self_test() -> None:
    """A deleted fn owes the seeds of its scenario or name; the record at HEAD lifts the refusal, a red or other-sha record does not."""
    gone = TEST_FN.findall("#[test]\n#[ignore = \"x\"]\nfn a_cell() {}\n#[tokio::test]\nasync fn b_cell() {}\nfn helper() {}\n")
    assert gone == ["a_cell", "b_cell"], gone
    seeds = [{"name": "by-selector", "cells": [{"scenario": "scn", "boundary": "x", "engines": "all"}]},
             {"name": "by-name", "engines": {"postgres": {"cells": ["lib:a_cell", "other"]}}},
             {"name": "unrelated", "engines": {"mysql": {"cells": ["live_z::keep"]}}}]
    assert owed_seeds(seeds, {"tests/live/scn.rs": {"q"}}) == ["by-selector"]
    assert owed_seeds(seeds, {"tests/live/elsewhere.rs": {"a_cell"}}) == ["by-name"]
    assert owed_seeds(seeds, {}) == []
    with tempfile.TemporaryDirectory() as d:
        rec = Path(d) / run_record.RUNS_FILE
        sha = "a" * 40
        assert "no seeded-recall record" in (run_record.refusal(sha, rec, ["by-name"]) or "")
        run_record.append_run(rec, sha=sha, complete=False, green=False, dirty=False, seeds=["by-name"])
        assert run_record.refusal(sha, rec, ["by-name"]), "a red run does not lift the refusal"
        run_record.append_run(rec, sha="b" * 40, complete=False, green=True, dirty=False, seeds=["by-name"])
        assert run_record.refusal(sha, rec, ["by-name"]), "a green run of another sha does not lift it"
        run_record.append_run(rec, sha=sha, complete=False, green=True, dirty=False, seeds=["by-name"])
        assert run_record.refusal(sha, rec, ["by-name"]) is None


def print_rows(title: str, rows: list[tuple[str, str, str]]) -> None:
    """The summary block, one line per check, ready to paste into a PR body."""
    print("```")
    print(title)
    for name, verdict, line in rows:
        print(f"{name:<26} {verdict:<8} {line}")
    print("```")


# ── local steps (cargo) ─────────────────────────────────────────────────────


def target_dir() -> Path:
    """The cargo target dir this run builds into."""
    return Path(os.environ.get("CARGO_TARGET_DIR") or ROOT / "target")


def run_logged(cmd: list[str], log: Path, env: dict | None = None) -> int:
    """Run `cmd` with output to `log`; return its exit code."""
    with log.open("w") as fh:
        return subprocess.run(cmd, cwd=ROOT, stdout=fh, stderr=subprocess.STDOUT, env=env).returncode


def offline_suite(out: Path) -> tuple[str, str]:
    """Lib/bin unit tests (threaded) and the integration suites under nextest."""
    unit = out / "unit.log"
    rc1 = run_logged([CARGO, "test", "--lib", "--bins"], unit)
    results = re.findall(r"^test result: (\w+)\. (\d+) passed; (\d+) failed", unit.read_text(errors="ignore"), re.M)
    passed = sum(int(p) for _, p, _ in results)
    integ = out / "nextest.log"
    rc2 = run_logged([CARGO, "nextest", "run", "--no-fail-fast", "-E", "kind(test)"], integ)
    summary = re.findall(r"^\s*Summary \[.*$", integ.read_text(errors="ignore"), re.M)
    m = re.search(r"(\d+) tests? run: (\d+) passed", summary[-1]) if summary else None
    line = f"unit: {passed} passed in {len(results)} binaries; integration: {summary[-1].strip() if summary else 'NO Summary line'}"
    ok = rc1 == 0 and rc2 == 0 and passed > 0 and results and all(r[0] == "ok" for r in results) and m and int(m.group(2)) > 0
    return ("PASS" if ok else "FAIL"), line + ("" if ok else f" (exit {rc1}/{rc2}; logs {out})")


def clippy(out: Path, label: str, extra: list[str]) -> tuple[str, str]:
    """`cargo clippy --all-targets -D warnings` with `extra` feature flags."""
    log = out / f"clippy-{label}.log"
    rc = run_logged([CARGO, "clippy", "--all-targets", *extra, "--", "-D", "warnings"], log)
    text = log.read_text(errors="ignore")
    fin = re.findall(r"^\s*Finished .*$", text, re.M)
    errs = len(re.findall(r"^error", text, re.M))
    if rc == 0 and fin:
        return "PASS", fin[-1].strip()
    return "FAIL", f"exit {rc}, {errs} error line(s); log {log}"


COMPILED = re.compile(r"^\s*Compiling rivet-cli\b", re.M)
# cargo-mutants says "1 mutant tested", "2 mutants tested": a one-mutant diff must still have a verdict.
DONE = re.compile(r"(\d+) mutants? tested in [^:]*: (.*)")
COUNTED = re.compile(r"(\d+) (missed|timeouts?)\b")


def mutant_verdict(mdir: Path, rc: int, log_text: str) -> tuple[str, str]:
    """Grade a finished `cargo mutants` output dir: every mutant compiled, none missed, none timed out."""
    if rc not in (0, 2, 3):
        return "FAIL", f"cargo-mutants exited {rc}: the tool or the tree broke, not a verdict"
    done = DONE.search(log_text)
    if not done:
        return "FAIL", "no `N mutants tested` summary line: the run has no verdict"
    # The test phase legitimately prints `Fresh` after the build phase compiled the mutant; a log with no `Compiling` was never built.
    fresh = [p.name for p in sorted((mdir / "log").glob("*.log")) if p.name != "baseline.log" and not COMPILED.search(p.read_text(errors="ignore"))]
    if fresh:
        return "FAIL", f"{len(fresh)} mutant build(s) were Fresh (never compiled): {', '.join(fresh[:3])}"
    listed = {n: [m for m in (mdir / n).read_text().splitlines() if m] if (mdir / n).exists() else [] for n in ("missed.txt", "timeout.txt")}
    counted = {("timeout" if k.startswith("timeout") else k): int(n) for n, k in COUNTED.findall(done.group(2))}
    missed, timeout = listed["missed.txt"], listed["timeout.txt"]
    if missed or timeout or counted.get("missed") or counted.get("timeout"):
        return "FAIL", f"{done.group(0)} | missed: {'; '.join(missed[:5]) or counted.get('missed', 0)} {('| timeout: ' + ('; '.join(timeout[:3]) or str(counted['timeout']))) if timeout or counted.get('timeout') else ''}".strip()
    if rc != 0:
        return "FAIL", f"cargo-mutants exited {rc} (missed or timed-out mutants) but neither the summary nor missed.txt/timeout.txt names one: {done.group(0)}"
    return "PASS", done.group(0)


def mutants(out: Path, base: str, jobs: int) -> tuple[str, str]:
    """`cargo mutants --in-diff` over the branch diff, `-- --lib --bins` as CI runs it, never on a shared target dir."""
    mb = git("merge-base", base, "HEAD").strip()
    diff = git("diff", f"{mb}...HEAD")
    if not re.search(r"^\+\+\+ b/.*\.rs$", diff, re.M):
        return "N/A", "no .rs file in the diff"
    (out / "pr.diff").write_text(diff)
    env = {k: v for k, v in os.environ.items() if k != "CARGO_TARGET_DIR"}
    listing = out / "mutants-list.log"
    with listing.open("w") as fh, (out / "mutants-list.err").open("w") as err:
        rc = subprocess.run([CARGO, "mutants", "--in-diff", str(out / "pr.diff"), "--list", "--colors=never"],
                            cwd=ROOT, env=env, stdout=fh, stderr=err).returncode
    if rc != 0:
        return "FAIL", f"cargo mutants --list exited {rc}: cannot tell 'no mutants' from a broken tool; log {listing}"
    count = sum(1 for line in listing.read_text().splitlines() if line.strip())
    budget = int(re.search(r"MUTANTS_DIFF_BUDGET:\s*(\d+)", (ROOT / ".github/workflows/ci.yml").read_text()).group(1))
    if count == 0:
        return "PASS", "0 mutants in the diff"
    if count > budget:
        return "NOT RUN", f"{count} mutants > CI budget {budget}: CI does not grade this diff either; split the PR"
    log = out / "mutants.log"
    rc = run_logged([CARGO, "mutants", "--in-diff", str(out / "pr.diff"), "-o", str(out), "-j", str(jobs),
                     "--colors=never", "--", "--lib", "--bins"], log, env=env)
    verdict, line = mutant_verdict(out / "mutants.out", rc, log.read_text(errors="ignore"))
    return verdict, f"{line} (whole diff; CI may excuse a miss in a function the offline suite never executes)"


def secrets_tree() -> tuple[str, str]:
    """The pinned gitleaks over every tracked file; NOT RUN when it is absent or not the pin."""
    rc = subprocess.run([sys.executable, str(ROOT / "dev/pytools/secrets_scan.py"), "tree"], capture_output=True, text=True)
    if rc.returncode == 2:
        return "NOT RUN", rc.stderr.strip().splitlines()[-1] if rc.stderr.strip() else "gitleaks not run"
    return ("PASS", "no findings in the tracked tree") if rc.returncode == 0 else ("FAIL", "gitleaks found a secret: python3 dev/pytools/secrets_scan.py tree")


def dev_reach_verdict() -> tuple[str, str]:
    """(verdict, line) of the dev/ reachability check over the working tree."""
    bad, counted = dev_reach.problems(ROOT, dt.date.today())
    return ("FAIL", "; ".join(bad[:5])) if bad else ("PASS", counted)


def run_local(args: argparse.Namespace) -> int:
    """`make pr-ready`: every check, then one summary block."""
    out = Path(tempfile.mkdtemp(prefix="pr-ready-"))
    shutil.rmtree(target_dir() / "package", ignore_errors=True)
    body = Path(args.body).read_text() if args.body else None
    rows = []
    for name, step in (
        ("offline suite", lambda: offline_suite(out)),
        ("clippy default", lambda: clippy(out, "default", [])),
        ("clippy jemalloc", lambda: clippy(out, "jemalloc", ["--no-default-features", "--features", "jemalloc"])),
    ):
        print(f"pr-ready: {name} ...", file=sys.stderr, flush=True)
        rows.append((name, *step()))
    if args.fast:
        rows.append(("mutants in-diff", "NOT RUN", "--fast: mutation testing skipped; CI will grade it"))
    else:
        print("pr-ready: mutants in-diff ...", file=sys.stderr, flush=True)
        rows.append(("mutants in-diff", *mutants(out, args.base, args.jobs)))
    rows += [(name, *lint_tools.run(name)) for name in lint_tools.tools("pr")]
    rows.append(("secrets scan", *secrets_tree()))
    rows.append(("dev reachability", *dev_reach_verdict()))
    rows += branch_rows(args.base, body, expiry=True)
    sha = git("rev-parse", "--short", "HEAD").strip()
    print_rows(f"make pr-ready @ {sha} (base {args.base}){' --fast' if args.fast else ''}; logs {out}", rows)
    return 1 if any(v == "FAIL" for _, v, _ in rows) else 0


def run_ci(args: argparse.Namespace) -> int:
    """The PR-rules CI job: every branch rule, graded against the PR's own title and body."""
    if args.body:
        body = Path(args.body).read_text()
    else:
        pr = json.loads(Path(args.event).read_text())["pull_request"]
        body = f"{pr.get('title') or ''}\n\n{pr.get('body') or ''}"
    rows = branch_rows(args.base, body, expiry=False)
    print_rows(f"PR rules (base {args.base})", rows)
    return 1 if any(v in ("FAIL", "DECLARE") for _, v, _ in rows) else 0


def run_pins(args: argparse.Namespace) -> int:
    """Print `path:NAME value` for every ratchet pin at `--rev` (the working tree by default)."""
    for key, (value, floor) in sorted(all_pins(args.rev).items()):
        print(f"{key} {value}{' min' if floor else ''}")
    return 0


def run_text(args: argparse.Namespace) -> int:
    """The hooks: a commit message, the staged added lines, or a commit range."""
    if args.message:
        bad = text_violations(Path(args.message).read_text(), "commit message", message=True)
    elif args.staged:
        bad = added_line_violations(git("diff", "--cached", "-U0", "--no-color", "--no-ext-diff"), denied_lints("HEAD"), lambda p: git("show", f":{p}", check=False))
        bad += lint_table_violations(git("show", "HEAD:Cargo.toml"), git("show", ":Cargo.toml"))
    else:
        bad = commit_violations(args.commits)
    for b in bad:
        print(f"REFUSING: {b}", file=sys.stderr)
    if bad:
        print("Commits and PR text are English, carry no attribution trailer, and say `see #N`, never `fixes #N`."
              " Cyrillic TEST DATA stays with `allow-cyrillic` on its line; a deliberate catch_unwind or byte slice"
              " carries `allow-catch-unwind` / `allow-byte-slice` on its line.", file=sys.stderr)
    return 1 if bad else 0


# ── self-test ───────────────────────────────────────────────────────────────


def self_test() -> int:
    """Each rule goes RED on the violation it exists for and stays green on its near miss."""
    cyr = "\u041f\u0440\u0438\u0432\u0435\u0442"
    seen: list[tuple[str, ...]] = []
    real_git = globals()["git"]
    globals()["git"] = lambda *a, **k: seen.append(a) or ""
    try:
        commit_violations("HEAD --not --remotes")
    finally:
        globals()["git"] = real_git
    assert seen == [("rev-list", "--no-merges", "HEAD", "--not", "--remotes")], f"a multi-word range must reach git as separate arguments: {seen}"
    assert text_violations(f"feat: x\n\n{cyr}\n", "m"), "Cyrillic in a message must fail"
    assert text_violations("feat: x\n\nThis fixes #413.\n", "m"), "closing keyword must fail"
    assert text_violations("x\n\nResolved: #9\n", "m"), "closing keyword with a colon must fail"
    for spelling in ("Fixes rivet-lab/rivet#9", "closes https://github.com/rivet-lab/rivet/issues/9", "Fixes\t#9"):
        assert text_violations(f"x\n\n{spelling}\n", "m"), f"closing keyword spelled `{spelling}` must fail (#1099 S11)"
    assert not text_violations("x\n\nsee rivet-lab/rivet#9 and https://github.com/rivet-lab/rivet/issues/9\n", "m")
    assert text_violations("x\n\nCo-Authored-By: A <a@b>\n", "m"), "trailer must fail"
    assert text_violations("x\n\nClaude-Session: https://x\n", "m"), "trailer must fail"
    assert not text_violations("x\n\nSee #413; hotfixes #3; the fixture #4.\n", "m"), "a keyword inside a word is not one"
    assert not text_violations("x\n\nSee #413. Mentions Co-Authored-By: inline.\n", "m"), "near miss must pass"
    assert not text_violations(f"x\n# {cyr} comment\n", "m", message=True), "git comment lines are not the message"
    d = f"+++ b/tests/a.rs\n+let t = \"{cyr}\"; // allow-cyrillic\n+++ b/docs/b.md\n+{cyr}\n+++ b/x.png\n+{cyr}\n"
    assert added_line_violations(d) == [f"docs/b.md: Cyrillic in an added line: {cyr}"], added_line_violations(d)
    rules = (
        "+++ b/src/a.rs\n+let x = std::panic::catch_unwind(f);\n+if s[..p.len()] == *p {}\n+v.push_str(&s[i..i + n]);\n"
        "+let ok = catch_unwind(f); // allow-catch-unwind\n+let b = &buf[at..at + 4]; // allow-byte-slice\n"
        "+let y = s.get(..p.len());\n+let z = &s[a..b];\n"
        "+++ b/tests/t.rs\n+catch_unwind(|| s[..p.len()]);\n"
        "+++ b/Cargo.toml\n+sqlparser = \"0.50\"\n+serde = \"1\"\n"
        "--- /dev/null\n+++ b/dev/new.sh\n+echo hi\n--- a/dev/old.sh\n+++ b/dev/old.sh\n+echo hi\n"
    )
    got = [v.split(" in an added line")[0] for v in added_line_violations(rules)]
    assert got == [
        "src/a.rs: catch_unwind in src/ (the release is panic=abort: prevent the panic before the call)",
        "src/a.rs: a slice at a computed offset (a &str is cut only at an offset a str search returned, or via get/split_at_checked)",
        "src/a.rs: a slice at a computed offset (a &str is cut only at an offset a str search returned, or via get/split_at_checked)",
        "Cargo.toml: an SQL parser/lexer dependency (query text is read by src/sql.rs)",
        "dev/new.sh: a new shell script (write it in Python under dev/pytools)",
    ], got

    denied = frozenset({"unwrap_used", "expect_used", "as_conversions", "wildcard_enum_match_arm", "dbg_macro", "todo", "unimplemented", "undocumented_unsafe_blocks"})

    def graded(path: str, text: str, on: bool = True) -> list[str]:
        """The attribute verdicts for a file whose every line a commit adds."""
        n = len(text.splitlines())
        diff = f"+++ b/{path}\n@@ -0,0 +1,{n} @@\n" + "".join(f"+{ln}\n" for ln in text.splitlines())
        return added_line_violations(diff, denied if on else frozenset(), {path: text}.get)

    refused_src = {
        "plain": "#[expect(clippy::unwrap_used)]\nfn f() {}\n",
        "space before paren": "#[allow (clippy::x)]\nfn f() {}\n",
        "spaced path": "#[allow(clippy :: x)]\nfn f() {}\n",
        "space after hash": "# [allow(clippy::x)]\nfn f() {}\n",
        "bracket on the next line": "#\n[allow(clippy::x)]\nfn f() {}\n",
        "lint on a later line": "#[allow(dead_code,\n    clippy::x)]\nfn f() {}\n",
        "multi-line expect": "#[expect(\n    clippy::unwrap_used,\n)]\nfn f() {}\n",
        "inner": "#![allow(clippy::as_conversions)]\n",
        "cfg_attr": "#[cfg_attr(test, allow(clippy::unimplemented))]\nfn f() {}\n",
        "nested cfg_attr": "#[cfg_attr(a, cfg_attr(b, expect(clippy::x)))]\nfn f() {}\n",
        "group": "#![allow(clippy::restriction)]\n",
        "warn group": "#[warn(clippy::pedantic)]\nfn f() {}\n",
        "trailing reason": "#[allow(clippy::x, reason = \"y\")]\nfn f() {}\n",
    }
    for name, text in refused_src.items():
        assert graded("src/a.rs", text) and not graded("src/a.rs", text, on=False), f"src/ must refuse: {name}"
    for name, text in {
        "plain": "#[allow(dead_code)]\nfn f() {}\n",
        "comment": "// #[allow(clippy::x)]\n/* #[expect(clippy::y)] */\nfn f() {}\n",
        "string": "const S: &str = \"#[allow(clippy::x)]\";\nconst R: &str = r#\"#![allow(clippy::y)]\"#;\n",
        "marker": "#[expect(clippy::unwrap_used)] // allow-clippy-attr\nfn f() {}\n",
        "deny": "#![deny(clippy::restriction)]\n#![forbid(clippy::unwrap_used)]\n",
    }.items():
        assert not graded("src/a.rs", text), f"src/ must pass: {name}"
    marker_later = "#[allow(\n    clippy::x, // allow-clippy-attr\n)]\nfn f() {}\n"
    assert not graded("src/a.rs", marker_later), "a marker on any line of the attribute keeps it"

    refused_tests = {
        "crate as_conversions": "#![allow(clippy::as_conversions)]\n",
        "crate mixed": "#![allow(clippy::unwrap_used, clippy::as_conversions)]\n",
        "crate expect": "#![expect(clippy::unwrap_used)]\n",
        "crate warn": "#![warn(clippy::todo)]\n",
        "outer allow": "#[allow(clippy::wildcard_enum_match_arm)]\nfn f() {}\n",
        "outer allow spaced": "#[allow (clippy :: wildcard_enum_match_arm)]\nfn f() {}\n",
        "outer allow later line": "#[allow(dead_code,\n  clippy::as_conversions)]\nfn f() {}\n",
        "cfg_attr allow": "#[cfg_attr(all(), allow(clippy::unwrap_used))]\nfn f() {}\n",
        "crate cfg_attr allow": "#![cfg_attr(all(), allow(clippy::unwrap_used, clippy::expect_used))]\n",
        "group restriction": "#![allow(clippy::restriction)]\n",
        "group all": "#[allow(clippy::all)]\nfn f() {}\n",
        "group pedantic expect": "#[expect(clippy::pedantic)]\nfn f() {}\n",
        "group warn": "#![warn(clippy::nursery)]\n",
        "bare clippy": "#![allow(clippy)]\n",
    }
    for name, text in refused_tests.items():
        assert graded("tests/t.rs", text) and not graded("tests/t.rs", text, on=False), f"tests/ must refuse: {name}"
    assert graded("fuzz/f.rs", "#![allow(clippy::unwrap_used)]\n"), "outside the test roots the unwrap/expect crate allow is refused"
    for name, text in {
        "crate unwrap expect": "#![allow(clippy::unwrap_used, clippy::expect_used)]\n",
        "crate unwrap expect multi-line": "#![allow(\n    clippy::unwrap_used,\n    clippy::expect_used\n)]\n",
        "outer expect": "#[expect(clippy::as_conversions)]\nfn f() {}\n",
        "outer cfg_attr expect": "#[cfg_attr(feature = \"oracle\", expect(clippy::wildcard_enum_match_arm))]\nfn f() {}\n",
        "other lint": "#[allow(clippy::too_many_arguments)]\nfn f() {}\n",
        "rustc allow": "#![allow(dead_code)]\n",
        "deny": "#![deny(clippy::restriction)]\n",
        "marker": "#![allow(clippy::as_conversions)] // allow-clippy-attr\n",
    }.items():
        assert not graded("tests/t.rs", text), f"tests/ must pass: {name}"
    assert not graded("docs/x.md", "#![allow(clippy::as_conversions)]\n"), "only Rust files carry attributes"
    old_attr = "#[expect(clippy::unwrap_used)]\nfn old() {}\nfn changed() {}\n"
    assert not added_line_violations("+++ b/src/a.rs\n@@ -3,0 +3,1 @@\n+fn changed() {}\n", denied, {"src/a.rs": old_attr}.get), "an attribute whose lines the diff does not add stays"
    assert added_line_violations("+++ b/src/a.rs\n@@ -1,0 +1,1 @@\n+#[expect(clippy::unwrap_used)]\n", denied, {"src/a.rs": old_attr}.get)
    assert added_line_violations("+++ b/src/a.rs\n@@ -1,0 +1,1 @@\n+#[expect(clippy::unwrap_used)]\n", denied, {}.get) == ["src/a.rs: cannot read the file to grade its attributes"]

    flags = (
        "+++ b/Makefile\n+\tcargo clippy -- -A clippy::as_conversions\n+\tcargo clippy -- -Aclippy::todo\n+\tcargo clippy -- -W clippy::pedantic\n"
        "+\tcargo clippy -- --allow warnings\n+\tcargo clippy -- --cap-lints allow\n+\tcargo clippy -- -D warnings\n+\tls -A\n"
        "+++ b/.github/workflows/ci.yml\n+      - run: cargo clippy -- -A clippy::unwrap_used\n+      - run: cargo clippy -- -D warnings\n"
        "+++ b/.cargo/config.toml\n+rustflags = [\"-D\", \"warnings\"]\n+[build]\n"
        "+++ b/.cargo/mutants.toml\n+rustflags = \"x\"\n"
        "+++ b/.githooks/pre-commit\n+cargo clippy -- --warn clippy::all\n"
    )
    got = [v.split(": ")[0] + ": " + v.split(" in an added line: ")[1] for v in added_line_violations(flags)]
    assert got == [
        "Makefile: cargo clippy -- -A clippy::as_conversions", "Makefile: cargo clippy -- -Aclippy::todo", "Makefile: cargo clippy -- -W clippy::pedantic",
        "Makefile: cargo clippy -- --allow warnings", "Makefile: cargo clippy -- --cap-lints allow",
        ".github/workflows/ci.yml: - run: cargo clippy -- -A clippy::unwrap_used", '.cargo/config.toml: rustflags = ["-D", "warnings"]',
        ".githooks/pre-commit: cargo clippy -- --warn clippy::all",
    ], got

    deny = '[lints.clippy]\nunwrap_used = "deny"\nas_conversions = {level = "forbid", priority = 1}\ntodo = "deny"\n'
    assert clippy_levels(deny) == {"unwrap_used": "deny", "as_conversions": "forbid", "todo": "deny"}
    assert lowered_lints(deny, deny) == [] and lowered_lints(deny, deny + 'dbg_macro = "warn"\n') == []
    for mutant in (
        deny.replace('unwrap_used = "deny"', 'unwrap_used = "warn"'),
        deny.replace('todo = "deny"', 'todo = "allow"'),
        deny.replace('todo = "deny"\n', ""),
        deny.replace('{level = "forbid"', '{level = "allow"'),
        deny.replace("[lints.clippy]", "[lints.rust]"),
    ):
        assert lowered_lints(deny, mutant), f"a lowered level must be found: {mutant!r}"
    assert lowered_lints(deny, deny.replace('"deny"', '"forbid"')) == []

    groups = deny + 'restriction = {level = "allow", priority = 1}\n'
    for mutant in (groups, deny + 'restriction = "allow"\n', deny + 'pedantic = "warn"\n', deny + '[workspace.lints.clippy]\nrestriction = "warn"\n'):
        assert lint_table_violations(deny, mutant), f"a group that overrides a denied lint must be found: {mutant!r}"
    assert "restriction" in lint_table_violations(deny, groups)[0]
    for fine in (deny, deny + 'pedantic = {level = "warn", priority = -1}\n', deny + 'restriction = "deny"\n', deny + 'all = {level = "allow", priority = -1}\n'):
        assert not lint_table_violations(deny, fine), f"a group below the denied lints is fine: {fine!r}"
    assert lint_table_violations(deny, deny.replace('todo = "deny"', 'todo = "warn"')) == ["Cargo.toml lowers the denied clippy lint todo"]

    rs = (
        "const CEILING: usize = 39; // ratchet-pin: silent\n"
        "const PIN_I: usize = 106; // ratchet-pin: independent min\n"
        "const T: &[(&str, usize)] = &[ // ratchet-pin: table sum\n"
        '    ("a 7", 2), // 2026\n    ("b", 3),\n'
        "]; // ratchet-pin: end\n"
        "const S: &[&str] = &[ // ratchet-pin: set strings\n"
        '    "x", "y",\n    // "z"\n'
        "]; // ratchet-pin: end\n"
    )
    p = pins(rs, "t.rs")
    assert p == {"silent": (39, False), "independent": (106, True), "table": (5, False), "set": (2, False)}, p
    assert pins("const X: usize = 14; // ratchet-pin: x // was 5\n", "a.rs") == {"x": (14, False)}
    assert pins("# head\n# ratchet-pin: rows lines\nsrc/a.rs:1: x\n\nsrc/b.rs:2: y\n", "b.txt") == {"rows": (2, False)}
    assert pins("  FIRST_RUN_CEILING: 304  # +14 on #411 ratchet-pin: first-run\n", "ci.yml") == {"first-run": (304, False)}
    seen = []

    def fake(pathspec: str, regex: str) -> int:
        seen.append((pathspec, regex))
        return {"tests/live/": 32, "tests/none/": 0}[pathspec]

    counted = "// ratchet-pin: opt-outs count tests/live/ \\.no_oracle\\(|NO_ORACLE_ENV\n"
    assert pins(counted, "r.rs", fake) == {"opt-outs": (32, False)} and seen == [("tests/live/", "\\.no_oracle\\(|NO_ORACLE_ENV")], seen
    seen_rows = []

    def fake_rows(pathspec: str, regex: str, within: str | None = None) -> int:
        seen_rows.append((pathspec, regex, within))
        return 7

    rowed = "// ratchet-pin: held (review 2027-02-01) rows d/m.yaml ^  - id: || \\{ gap:|^    contradicted_by:\n"
    assert pins(rowed, "r.rs", fake_rows) == {"held": (7, False)} and seen_rows == [("d/m.yaml", "^  - id:", "\\{ gap:|^    contradicted_by:")], seen_rows
    try:
        pins("// ratchet-pin: held rows d/m.yaml ^  - id:\n", "r.rs", fake_rows)
        raise AssertionError("a rows pin without its second regex must be an error")
    except ValueError:
        pass
    here = census(None)
    assert here("dev/pytools/pr_ready.py", "def (census|pins)\\(") == 2, "a census counts every match of an extended regex"
    try:
        here("dev/pytools/pr_ready.py", "(")
        raise AssertionError("an unreadable regex must be an error, not a count of zero")
    except ValueError:
        pass
    for broken in (
        "// ratchet-pin: o count tests/none/ x\n",
        "// ratchet-pin: o count tests/live/\n",
        "const X: usize = N; // ratchet-pin: x\n",
        "const T: &[u8] = &[ // ratchet-pin: t sum\n 1,\n",
        "const X: usize = 14 + 5; // ratchet-pin: x\n",
        "const X: usize = 4 * 2; // ratchet-pin: x\n",
        "const X: usize = 1_000; // ratchet-pin: x\n",
        "const X: usize = 0x10; // ratchet-pin: x\n",
        "const T: &[usize] = &[ // ratchet-pin: t sum\n 1_000,\n]; // ratchet-pin: end\n",
    ):
        try:
            pins(broken, "b.rs", fake)
            raise AssertionError(f"an unreadable pin must be an error: {broken!r}")
        except ValueError:
            pass
    base = {"f:silent": (39, False), "f:independent": (106, True), "f:gone": (1, False)}
    keep = {"f:gone": (1, False)}
    assert raised(base, {"f:silent": (40, False), "f:independent": (106, True), **keep}) == ["f:silent 39 -> 40"]
    assert raised(base, {"f:silent": (38, False), "f:independent": (107, True), "f:new": (9, False), **keep}) == []
    assert raised(base, {"f:silent": (39, False), "f:independent": (105, True), **keep}) == ["f:independent 106 -> 105"]
    assert raised(base, {"f:silent": (39, False), "f:independent": (106, True)}) == ["f:gone 1 -> removed"]
    up = ["tests/offline/s.rs:silent 39 -> 40"]
    sec = lambda s: "## Ratchets raised\n" + s + "\n## Evidence\nsilent\n"
    assert len(undeclared(up, "## Why\nx\n")) == 1, "an undeclared raise must fail"
    assert undeclared(up, sec("- silent 39 -> 40 (2026-11-27): a sibling entry")) == []
    assert len(undeclared(up, "## Ratchets raised\nnone\n## Evidence\nsilent\n")) == 1, "a mention outside the section does not declare"
    assert len(undeclared(up, sec("- silent: a sibling entry 2026-11-27"))) == 1, "a name with no figure allows nothing"
    assert undeclared(up, sec("- silent +1 (2026-11-27): a sibling entry")) == []
    assert undeclared(up, sec("| silent | 39 \u2192 40 | 2026-11-27 | a sibling entry |")) == []
    assert len(undeclared(up, sec("- silent 39 -> 40: a sibling entry"))) == 1, "a declaration without a date must fail"
    assert len(undeclared(up, sec("- silent +1 (2026-11-27)"))) == 1, "a declaration without a reason must fail"
    assert len(undeclared(up, sec("- silent 40 -> 39 (2026-11-27): a sibling entry"))) == 1, "a step in the other direction allows nothing"
    big = ["tests/offline/s.rs:silent 39 -> 41"]
    assert len(undeclared(big, sec("- silent +1 (2026-11-27): a sibling entry"))) == 1, "a raise of 2 over a declared +1 must fail"
    assert len(undeclared(big, sec("- silent 39 -> 40 (2026-11-27): a sibling entry"))) == 1, "a target below the measured value must fail"
    assert undeclared(["tests/offline/s.rs:independent 106 -> 105"], sec("- independent 106 -> 105 (2026-11-27): a sibling entry")) == [], "a floor loosens downwards"
    pre = ["tests/offline/s.rs:matrix-gaps 5 -> 6"]
    assert len(undeclared(pre, sec("- perf-matrix-gaps +1 (2026-11-27): a sibling entry"))) == 1, "a longer pin name ending with this one does not declare it"
    assert len(undeclared(pre, sec("- matrix-gaps: a sibling entry 2026-11-27; other-pin 5 -> 9"))) == 1, "a neighbour pin's figure does not declare this one"
    assert len(undeclared(pre, sec("- matrix-gaps grew because 5 -> 9 files moved (2026-11-27)"))) == 1, "a figure in an ordinary sentence does not declare"
    assert len(undeclared(["tests/offline/s.rs:matrix-gaps 33 -> 34"], sec("- matrix-gaps 10 -> 34 (2026-11-27): a stale old number"))) == 1, "an old figure that is not the base must fail"
    two = ["f:a 1 -> 3", "f:b 5 -> 6"]
    assert undeclared(two, sec("- a +2; b +1 (2026-11-27): one shared reason")) == [], "each pin takes the step written after its own name"
    assert len(undeclared(two, sec("- a +1; b +1 (2026-11-27): one shared reason"))) == 1, "a neighbour's larger step does not allow a pin more"
    assert undeclared(["f:gone 1 -> removed"], sec("- gone (2026-11-27): moved to another guard")) == []
    assert len(undeclared(["f:gone 1 -> removed"], sec("- gone: moved"))) == 1, "a removal needs a dated reason too"
    assert rows_holding("# h\n  - id: a\n    x: { gap: 1 }\n    y: { gap: 2 }\n  - id: b\n    z: 1\n  - id: c\n    contradicted_by:\n", "^  - id:", "gap:|contradicted_by:") == 2
    assert PIN_NAME.match("const NO_ORACLE_CEILING: usize = 21;") and PIN_NAME.match("gap_ratchet: 2")
    assert PIN_NAME.match("const BASELINE: &[(&str, usize)] = &[") and PIN_NAME.match("CONN_CEILING = {")
    assert not PIN_NAME.match("    let ceiling = x;") and not PIN_NAME.match("fn ratchet() {")
    assert not PIN_NAME.match("BASELINE_TARGETS = {") and PIN_NAME.match("const KNOWN_DEFECTS: &[&str] = &[")

    dated = "// ratchet-pin: opt-outs (review 2027-02-01) count tests/live/ \\.no_oracle\\(|NO_ORACLE_ENV\n"
    assert pins(dated, "r.rs", fake) == {"opt-outs": (32, False)}, "the review date sits between the name and the kind"
    assert pins("const X: usize = 14; // ratchet-pin: x (review 2027-02-01) min\n", "a.rs") == {"x": (14, True)}
    assert pins("const T: &[u8] = &[ // ratchet-pin: t (review 2027-02-01) sum\n 1, 2,\n]; // ratchet-pin: end\n", "a.rs") == {"t": (3, False)}

    me = sys.modules[__name__]
    graded = []
    stubs = dict(
        offline_suite=lambda out: ("PASS", "stub"), clippy=lambda *a: ("PASS", "stub"), secrets_tree=lambda: ("PASS", "stub"),
        target_dir=lambda: Path(tempfile.gettempdir()) / "pr-ready-self-test-none", print_rows=lambda title, rows: None,
        branch_rows=lambda base, body, expiry: graded.append(expiry) or [],
    )
    with mock.patch.multiple(me, **stubs), tempfile.NamedTemporaryFile("w", suffix=".md") as body:
        run_local(argparse.Namespace(body=None, fast=True, base="origin/main", jobs=1))
        run_ci(argparse.Namespace(body=body.name, event=None, base="origin/main"))
    assert graded == [True, False], f"make pr-ready grades a passed review date, the CI job does not: {graded}"
    asked = []
    with mock.patch.object(review_dates, "tree_problems", lambda root, today, expiry: asked.append(expiry) or ([], "stub")):
        names = [r[0] for r in branch_rows("HEAD", None, expiry=True)]
    assert "review dates" in names and asked == [True], f"the branch rules carry the review-dates row, graded as asked: {names} {asked}"

    seam = ["src/source/mysql/arrow_convert.rs", "tests/a.rs"]
    full = ("## Invariants\n| # | touches |\n|---|---|\n| I1 | no credential |\n- I2: refused by code\n- I3: not applicable\n"
            "- I4: coded\n- I5: not applicable\n## Evidence\nx\n")
    assert invariants_verdict(["tests/a.rs", "dev/x.py"], "")[0] == "N/A", "a change off the seams needs no section"
    assert invariants_verdict(seam, None)[0] == "DECLARE", "make pr-ready without --body asks for the section"
    assert invariants_verdict(seam, "## Why\nx\n")[0] == "FAIL", "a seam change with no Invariants section must fail"
    assert invariants_verdict(seam, full) == ("PASS", "1 file(s) where a source or a type converter lives changed; I1-I5 answered"), invariants_verdict(seam, full)
    assert "I3 not answered" in invariants_verdict(seam, full.replace("I3: not applicable", "I3:"))[1], "a blank answer is silence"
    assert invariants_verdict(seam, "## Why\nI1 a I2 b I3 c I4 d I5 e\n## Invariants\nnone\n")[0] == "FAIL", "answers outside the section do not count"
    with tempfile.TemporaryDirectory() as t:
        assert "gone from the tree" in invariants_verdict(seam, full, Path(t))[1], "a renamed seam path must not empty the check"
    log = "# C\n\n## Unreleased\n\n### Fixed\n- a\n\n## 0.30.0\n- old\n"
    new = log.replace("- a\n", "- a\n- b\n")
    assert changelog_verdict(["src/a.rs"], log, log, "## Why\n")[0] == "FAIL"
    assert changelog_verdict(["src/a.rs"], log, new, "## Why\n")[0] == "PASS"
    assert changelog_verdict(["src/a.rs"], log, log, "No user-visible change: a refactor.")[0] == "PASS"
    assert changelog_verdict(["tests/a.rs"], log, log, "")[0] == "N/A"
    assert changelog_verdict(["src/a.rs"], log, log, None)[0] == "DECLARE"
    assert changelog_verdict(["src/a.rs", "changelog.d/fix-a.md"], log, log, "## Why\n")[0] == "PASS"
    assert changelog_verdict(["src/a.rs", "changelog.d/README.md"], log, log, "## Why\n")[0] == "FAIL", "the README is not a fragment"

    with tempfile.TemporaryDirectory() as t:
        m = Path(t) / "mutants.out"
        (m / "log").mkdir(parents=True)
        (m / "log/baseline.log").write_text("       Fresh rivet-cli v1 (/x)\n")
        (m / "log/src_a.rs_line_3.log").write_text("   Compiling rivet-cli v1 (/x)\n*** cargo test\n       Fresh rivet-cli v1 (/x)\n")
        (m / "missed.txt").write_text("")
        ok = "3 mutants tested in 1m: 3 caught"
        assert mutant_verdict(m, 0, ok)[0] == "PASS", mutant_verdict(m, 0, ok)
        (m / "missed.txt").write_text("src/a.rs:3:5: replace f -> bool with true\n")
        assert mutant_verdict(m, 2, "3 mutants tested in 1m: 1 missed, 2 caught")[0] == "FAIL"
        (m / "missed.txt").write_text("")
        (m / "log/src_a.rs_line_4.log").write_text("       Fresh rivet-cli v1 (/x)\n")
        assert "Fresh" in mutant_verdict(m, 0, ok)[1], "a Fresh mutant build must fail"
        assert mutant_verdict(m, 0, "")[0] == "FAIL", "no summary line is no verdict"
        assert mutant_verdict(m, 1, ok)[0] == "FAIL", "a tool error is no verdict"
        (m / "log/src_a.rs_line_4.log").unlink()
        for rc, summary in ((2, "3 mutants tested in 1m: 2 missed, 1 caught"), (3, "3 mutants tested in 1m: 1 timeout, 2 caught"), (0, "3 mutants tested in 1m: 1 missed, 2 caught")):
            (m / "missed.txt").unlink()
            assert mutant_verdict(m, rc, summary)[0] == "FAIL", f"rc {rc} with no missed.txt and `{summary}` must fail"
            (m / "missed.txt").write_text("")
        assert mutant_verdict(m, 2, ok)[0] == "FAIL", "rc 2 with nothing missed anywhere is a contradiction"
        assert mutant_verdict(m, 3, ok)[0] == "FAIL", "rc 3 with nothing timed out anywhere is a contradiction"
        one = "1 mutant tested in 11m: 1 unviable"
        assert mutant_verdict(m, 0, one) == ("PASS", one), "one mutant is still a verdict"
    assert branch_rows.__code__.co_names.count("recall_owed_row") == 1, "the branch rules grade the tests a branch deletes"
    recall_owed_self_test()
    print("pr_ready self-test: ok")
    return 0


def main() -> int:
    """Dispatch the subcommands."""
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--fast", action="store_true", help="skip mutation testing (reported NOT RUN)")
    r.add_argument("--base", default="origin/main")
    r.add_argument("--body", help="the PR body draft, to grade the declarations against")
    r.add_argument("--jobs", type=int, default=2, help="cargo-mutants -j")
    c = sub.add_parser("ci")
    c.add_argument("--base", required=True)
    c.add_argument("--event", help="the pull_request event payload ($GITHUB_EVENT_PATH)")
    c.add_argument("--body", help="a PR body file instead of the event payload")
    n = sub.add_parser("pins")
    n.add_argument("--rev", default=None)
    t = sub.add_parser("text")
    g = t.add_mutually_exclusive_group(required=True)
    g.add_argument("--message")
    g.add_argument("--staged", action="store_true")
    g.add_argument("--commits")
    args = ap.parse_args()
    if args.cmd == "ci" and not (args.event or args.body):
        ap.error("ci needs --event or --body")
    return {"run": run_local, "ci": run_ci, "pins": run_pins, "text": run_text}[args.cmd](args)


if __name__ == "__main__":
    raise SystemExit(main())
