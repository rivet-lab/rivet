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
import functools
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unicodedata
from collections.abc import Callable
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

if __package__:
    from . import named_cells
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import named_cells  # type: ignore[no-redef]

if __package__:
    from . import md_visible
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import md_visible  # type: ignore[no-redef]

if __package__:
    from . import seam_map
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import seam_map  # type: ignore[no-redef]

if __package__:
    from . import no_change_claim
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import no_change_claim  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.seeded import run_record  # noqa: E402
SHELL_SUFFIXES = (".sh", ".bash", ".zsh", ".ksh", ".ash", ".dash", ".mksh", ".bats", ".fish", ".csh", ".tcsh")
NON_SHELL = re.compile(r"python[\d.]*|node|perl|ruby|uv|deno|lua|php|Rscript")
NEW_SHELL = "a new shell script (write it in Python under dev/pytools)"
CHANGED_SHELL = "an existing file changed to a shell script (write it in Python under dev/pytools)"
ENV_VALUE_OPTS = frozenset({"-u", "--unset", "-C", "--chdir", "-P", "-a", "--argv0"})
ENV_SPLIT_OPTS = frozenset({"-S", "--split-string"})
GIT = "/usr/bin/git" if Path("/usr/bin/git").exists() else (shutil.which("git") or "git")
CARGO = str(Path.home() / ".cargo/bin/cargo")
if not Path(CARGO).exists():
    CARGO = shutil.which("cargo") or "cargo"

CYRILLIC = re.compile(r"[\u0400-\u04ff]")
CLOSING = re.compile(r"\b(fix|fixe[sd]|close[sd]?|resolve[sd]?):?\s+(?:[\w.-]+/[\w.-]+#|https?://github\.com/[\w.-]+/[\w.-]+/(?:issues|pull)/|#)[0-9]+", re.I)
BYTE_SLICE = re.compile(r"\[\s*\.\.\s*[A-Za-z_][\w.]*\.len\(\)\s*\]|\[\s*[A-Za-z_]\w*\s*\.\.\s*[A-Za-z_]\w*\s*\+\s*\w+\s*\]")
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
ADR_LIKE = re.compile(r"(?<![\w-])(?P<word>adrs?(?:['\u2019]s)?)(?P<sep>[\s_.:/#(\[-]*)(?P<num>\d+)", re.I)
SEAM_MAP_UNCHANGED = re.compile(r"^Seam map: unchanged \((?P<why>.+)\)\s*$")
SEAM_MAP_DOC = seam_map.MAP_PATH
SEAM_MAP_SCOPE = re.compile(r"^(?:docs/adr/|tests/[^/]+\.rs$)")
REASON_REF = re.compile(r"\bADR-(?P<adr>\d{4})\b|(?<![\w./-])(?P<path>\w[\w.-]*(?:/[\w.-]+)+)")
SEAMS = (
    ("src/cli/", "a command"),
    ("crates/rivet-config/src/config/", "a config field"),
    ("crates/rivet-source/src/source/", "a source or a type converter"),
    *((f"{p.relative_to(ROOT).as_posix()}/", "a source or a type converter") for p in sorted(ROOT.glob("crates/rivet-source-*/src"))),
    ("crates/rivet-core/src/types/", "a type converter"),
    ("crates/rivet-delivery/src/destination/", "a destination or an output sink"),
    ("crates/rivet-delivery/src/format/", "an output sink"),
    *((f"{p.relative_to(ROOT).as_posix()}/", "a write leg") for p in sorted(ROOT.glob("crates/rivet-load*/src"))),
)


def git(*args: str, check: bool = True, cwd: Path | str | None = None) -> str:
    """Run git in `cwd` (the repo by default) and return stdout decoded as UTF-8 with no newline translation, so a lone CR stays a character."""
    p = subprocess.run([GIT, *args], cwd=cwd or ROOT, capture_output=True)
    if check and p.returncode != 0:
        raise SystemExit(f"git {' '.join(args)} failed: {p.stderr.decode('utf-8', 'replace').strip()}")
    return p.stdout.decode("utf-8", "replace")


def product_moves(revs: str, run=git) -> list[tuple[str, str]]:
    """(old, new) of every file `revs` moves from one product `src/` root to another (ADR-0044 crate moves); a move from any other root is not one."""
    out = []
    for line in run("-c", "core.quotePath=false", "diff", "--name-status", "--find-renames", "--diff-filter=R", revs).splitlines():
        _, old, new = line.split("\t")
        if PRODUCT_SRC.match(old) and PRODUCT_SRC.match(new):
            out.append((old, new))
    return out


def graded_diff(revs: str, run=git) -> str:
    """The diff whose `+` lines a PR adds: `DIFF`, except that a file moved between product `src/` roots shows only its edits, so a moved line is not an added one."""
    moves = product_moves(revs, run)
    plain = run(*DIFF, revs, "--", ".", *(f":(exclude){new}" for _, new in moves))
    renamed = tuple(a if a != "--no-renames" else "--find-renames" for a in DIFF)
    return plain + "".join(run(*renamed, revs, "--", old, new) for old, new in moves)


# ── text hygiene ────────────────────────────────────────────────────────────


def text_violations(text: str, where: str, *, message: bool = False) -> list[str]:
    """Cyrillic or a closing keyword before `#N` in commit or PR text."""
    out = []
    for i, line in enumerate(text.splitlines(), 1):
        if message and line.startswith("#"):
            continue
        if CYRILLIC.search(line):
            out.append(f"{where}:{i}: Cyrillic (English only): {line.strip()[:100]}")
        m = CLOSING.search(line)
        if m:
            out.append(f"{where}:{i}: closing keyword `{m.group(0)}` (write `see #N`): {line.strip()[:100]}")
    return out


def _in(pattern: re.Pattern[str]):
    """A line matcher for a regex: (path, line) -> does the pattern occur in the line."""
    return lambda _path, line: bool(pattern.search(line))


LINT_FLAG = re.compile(r"(?<![\w-])(?:-[AW] ?|--allow[= ]|--warn[= ])(?:clippy|warnings)\b|--cap-lints\b")
LINT_WORDS = re.compile(
    r"rustflags|rustdocflags|cap-lints|force-warn|CLIPPY_CONF_DIR|CLIPPY_ARGS|renamed_and_removed_lints|crate[-_]attr"
    r"|rustc[_-](?:workspace[_-])?wrapper|continue-on-error"
    r"|\bclippy\b.*(?:\|\| ?(?:true\b|:(?!:)|echo\b|exit 0\b)|; ?(?:true\b|:(?!:)|exit 0\b))"
    r"|\b(?:cargo|clippy|rustc)\b(?:(?! -- ).)*--config\b",
    re.I,
)
CLIPPY_CMD = re.compile(
    r"\bcargo(?: [-+]\S*(?: [^-+\s]\S*)?)* clippy\b(?!(?:(?!&&|\|\||;|\|).)*(?:--all-targets|--version|--help| -V\b| -h\b))"
)
SHELL_COMMENT = re.compile(r"(?:^| )#.*$")
CLIPPY_CMD_FILES = re.compile(r"^(?:Makefile|[^/]*\.mk|\.github/.*|\.githooks/.*)$")
FLAG_WAITS = re.compile(r"(?:^|\s)(?:-[AW]|--allow|--warn)\s*$")
ENTRY = re.compile(r"^\s*(?:[-*+]|\d+[.)])?\s*[`*]*(?P<path>[^\s`*:,;]+)[`*]*\s*[:\u2013\u2014-]?\s*(?P<why>.*)$")
HTML_COMMENT = re.compile(r"<!--.*?(?:-->|\Z)", re.S)
LINT_CONFIG_FILES = re.compile(r"(?:^|/)\.?clippy\.toml$|^\.cargo/config(?:\.toml)?$|(?:^|/)\.gitattributes$")
LINT_WORD_FILES = re.compile(r"^(?:Makefile|[^/]*\.mk|\.github/.*|\.githooks/.*|\.cargo/.*|dev/.*)$")
LINT_CONFIG_HEADING = re.compile(r"^\s*(?:#+\s*|\*\*)?lint config changed\b", re.I)
HUNK = re.compile(r"@@ -\d+(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
OLD_START = re.compile(r"@@ -(\d+)")
LINK_MODE = re.compile(r"(?:new file mode|new mode) 120000|index [0-9a-f]+\.\.[0-9a-f]+ 120000")
DENY_LEVELS = ("deny", "forbid")
DIFF = ("-c", "core.quotePath=false", "diff", "-U0", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", "--text")
PRODUCT_SRC = re.compile(r"^(?:src/|crates/[^/]+/src/)")
C_ESCAPES = {"n": 10, "t": 9, "\\": 92, '"': 34, "a": 7, "b": 8, "f": 12, "r": 13, "v": 11}


# (path test, (path, line) matcher, marker that allows the line, rule) for the lines a commit adds.
ADDED_LINE_RULES = (
    (lambda p: not BINARY.search(p), _in(CYRILLIC), "allow-cyrillic", "Cyrillic"),
    (lambda p: p.startswith(("src/", "crates/")) and p.endswith(".rs"), _in(BYTE_SLICE), "allow-byte-slice",
     "a slice at a computed offset (a &str is cut only at an offset a str search returned, or via get/split_at_checked)"),
)


def unquote_c(text: str) -> str:
    """A git C-quoted path body (`\\t`, `\\"`, `\\303\\251`) as the path it names."""
    raw, out, i = text.encode(), bytearray(), 0
    while i < len(raw):
        nxt = chr(raw[i + 1]) if i + 1 < len(raw) else ""
        if raw[i] == 92 and nxt in C_ESCAPES:
            out.append(C_ESCAPES[nxt])
            i += 2
        elif raw[i] == 92 and nxt in "01234567" and nxt:
            j = i + 1
            while j < len(raw) and j < i + 4 and chr(raw[j]) in "01234567":
                j += 1
            out.append(int(raw[i + 1:j], 8) & 255)
            i = j
        else:
            out.append(raw[i])
            i += 1
    return out.decode(errors="replace")


def header_path(line: str) -> str | None:
    """The new-side path of a `+++ ` header (`None` for /dev/null or one that names no `b/` path)."""
    raw = line[4:].rstrip("\t")
    if raw.startswith('"') and raw.endswith('"') and len(raw) > 1:
        raw = unquote_c(raw[1:-1])
    return raw[2:] if raw.startswith("b/") else None


def shebang_interpreter(line: str) -> str:
    """The program a `#!` line runs: `env` is resolved past its flags, their separate values, `-S` strings and VAR=val words, `busybox` to its applet."""
    text = line[2:] if line.startswith("#!") else ""
    try:
        words = shlex.split(text)
    except ValueError:
        words = text.split()
    while words and words[0].rsplit("/", 1)[-1] in ("env", "busybox"):
        applet = words[0].rsplit("/", 1)[-1] == "busybox"
        words = words[1:]
        while not applet and words and (words[0].startswith("-") or "=" in words[0]):
            head = words.pop(0)
            if head in ENV_VALUE_OPTS and words:
                words.pop(0)
            elif head in ENV_SPLIT_OPTS and words:
                words = words.pop(0).split() + words
            elif head.startswith("-S") and len(head) > 2:
                words = head[2:].split() + words
            elif head.startswith("--split-string="):
                words = head.split("=", 1)[1].split() + words
    return words[0].rsplit("/", 1)[-1] if words else ""


def shell_shebang(line: str) -> bool:
    """Whether a first line is a `#!` line whose interpreter is not a known non-shell: anything unresolved counts as a shell; a Rust `#![` attribute is no shebang."""
    return line.startswith("#!") and not line.startswith("#![") and not NON_SHELL.fullmatch(shebang_interpreter(line))


def added_lines(diff: str) -> tuple[list[tuple[str, int | None, str]], list[str], set[str]]:
    """(path, new-file line number, text) for every line a unified diff adds, a note for each new shell script or unreadable diff, and the paths added or changed as symlinks; a file header is read only between hunks, whose line counts say where each ends."""
    out, notes, links = [], [], set()
    path, new_file, link, cur, old_left, new_left = None, False, False, None, 0, 0
    old_cur, old_first = 0, None
    flagged: set[str] = set()
    rows = diff.split("\n")
    if rows[-1] == "":
        rows.pop()
    for line in rows:
        if line.startswith("\\"):
            continue
        if old_left or new_left:
            tag = line[:1]
            if tag == "+" and new_left:
                new_left -= 1
                if path:
                    out.append((path, cur, line[1:]))
                was_shell = old_first is not None and shell_shebang(old_first)
                if path and cur == 1 and not was_shell and path not in flagged and shell_shebang(line[1:]):
                    notes.append(f"{path}: {NEW_SHELL if new_file else CHANGED_SHELL}")
                    flagged.add(path)
                cur = cur + 1 if cur is not None else None
                continue
            if tag == "-" and old_left:
                old_left -= 1
                if old_cur == 1:
                    old_first = line[1:]
                old_cur += 1
                continue
            if tag == " " and old_left and new_left:
                old_left, new_left = old_left - 1, new_left - 1
                old_cur += 1
                cur = cur + 1 if cur is not None else None
                continue
            notes.append(f"a hunk of {path} ends before its line count: {line[:100]}")
            old_left = new_left = 0
        if line.startswith("diff --git "):
            path, new_file, link = None, False, False
        elif LINK_MODE.fullmatch(line):
            link = True
        elif line.startswith("Binary files ") and line.endswith(" differ"):
            notes.append(f"git printed `{line[:100]}`, so its lines are not graded")
        elif line.startswith("--- "):
            new_file = line == "--- /dev/null"
        elif line.startswith("+++ "):
            path = header_path(line)
            if path is None and line != "+++ /dev/null":
                notes.append(f"cannot read the path of a diff header: {line[:100]}")
            elif path and new_file and path.lower().endswith(SHELL_SUFFIXES):
                notes.append(f"{path}: {NEW_SHELL}")
                flagged.add(path)
            if path and link:
                links.add(path)
            link = False
        elif line.startswith("@@"):
            m = HUNK.match(line)
            if not m:
                notes.append(f"cannot read a hunk header: {line[:100]}")
                continue
            cur = int(m.group(2))
            old_cur, old_first = int(OLD_START.match(line).group(1)), None
            old_left = int(m.group(1)) if m.group(1) is not None else 1
            new_left = int(m.group(3)) if m.group(3) is not None else 1
        elif line[:1] in ("+", "-", " ") and line.strip():
            notes.append(f"a diff line outside any hunk: {line[:100]}")
    if old_left or new_left:
        notes.append(f"the diff ends inside a hunk of {path}")
    return out, notes, links


def logical_lines(texts: list[str]) -> list[str]:
    """The added lines of one file as the shell and YAML read them: a trailing `\\` or a flag waiting for its value joins the next line, quotes are dropped and whitespace is collapsed."""
    out, buf = [], ""
    for text in texts:
        buf = f"{buf} {text}" if buf else text
        if buf.rstrip().endswith("\\"):
            buf = buf.rstrip()[:-1]
        elif not FLAG_WAITS.search(buf):
            out.append(re.sub(r"\s+", " ", buf.replace('"', "").replace("'", "")).strip())
            buf = ""
    return out + ([re.sub(r"\s+", " ", buf.replace('"', "").replace("'", "")).strip()] if buf else [])


def lint_config_line(path: str, text: str) -> bool:
    """True when a logical line added at `path` changes how lints are configured or lowered outside the Rust sources (a flag, an env var, a config key, a clippy.toml line, a clippy run narrowed or made non-fatal)."""
    if LINT_CONFIG_FILES.search(path):
        return True
    (line,) = logical_lines([text]) or [""]
    narrowed = CLIPPY_CMD_FILES.match(path) and CLIPPY_CMD.search(SHELL_COMMENT.sub("", line))
    return bool(LINT_WORD_FILES.match(path) and (LINT_WORDS.search(line) or LINT_FLAG.search(line) or narrowed))


def declares(entry: str, path: str) -> bool:
    """True when a declaration line opens with exactly `path` and gives a reason of at least three words."""
    m = ENTRY.match(entry)
    return bool(m and m.group("path") == path and len(re.findall(r"[A-Za-z]{3,}", m.group("why"))) >= 3)


def lint_config_verdict(diff: str, body: str | None) -> tuple[str, str]:
    """(verdict, line): every file whose added lines touch lint flags or lint config is declared under 'Lint config changed:' in the PR body."""
    lines, _, _ = added_lines(diff)
    texts: dict[str, list[str]] = {}
    for p, _, t in lines:
        texts.setdefault(p, []).append(t)
    paths = sorted(p for p, ts in texts.items() if LINT_CONFIG_FILES.search(p) or any(lint_config_line(p, t) for t in logical_lines(ts)))
    if not paths:
        return "PASS", "no added line touches lint flags or lint config"
    remedy = "declare each file under 'Lint config changed:' in the PR body, one line per file opening with its exact path and giving its reason"
    if body is None:
        return "DECLARE", f"{', '.join(paths)}: {remedy}"
    entries = section(body, LINT_CONFIG_HEADING).splitlines()
    missing = [p for p in paths if not any(declares(e, p) for e in entries)]
    if missing:
        return "FAIL", f"not declared: {', '.join(missing)}: {remedy}"
    return "PASS", f"declared: {', '.join(paths)}"


def norm(name: str) -> str:
    """A lint key as cargo and clippy read it: hyphens are underscores."""
    return name.replace("-", "_")


def lint_table(text: str, root: str, tool: str = "clippy") -> dict[str, list[tuple[str, int]]]:
    """The effective `tool` lint table of a manifest (`lints.workspace = true` reads the root's `[workspace.lints]`): normalised name to every (level, priority) written for it."""
    lints = tomllib.loads(text).get("lints", {})
    if lints.get("workspace") is True:
        lints = tomllib.loads(root).get("workspace", {}).get("lints", {})
    out: dict[str, list[tuple[str, int]]] = {}
    for name, v in lints.get(tool, {}).items():
        out.setdefault(norm(name), []).append((v, 0) if isinstance(v, str) else (str(v.get("level", "")), int(v.get("priority", 0))))
    return out


def denies(entries: list[tuple[str, int]]) -> bool:
    """True when a lint is written and every entry for it denies."""
    return bool(entries) and all(level in DENY_LEVELS for level, _ in entries)


def cargo_manifests(rev: str | None, cwd: Path | str | None = None) -> dict[str, str]:
    """Every Cargo.toml in the tree at `rev` (the index when None): path to text, so a member or a new crate is read like the root."""
    listing = git("ls-tree", "-r", "--name-only", "-z", rev, cwd=cwd) if rev else git("ls-files", "-z", cwd=cwd)
    names = [n for n in listing.split("\0") if n == "Cargo.toml" or n.endswith("/Cargo.toml")]
    return {n: git("show", f"{rev or ''}:{n}", cwd=cwd) for n in names}


def denied_lints(rev: str, cwd: Path | str | None = None) -> frozenset[str]:
    """The clippy lints the root Cargo.toml denies at `rev` (what the clippy rules start from)."""
    root = git("show", f"{rev}:Cargo.toml", cwd=cwd)
    return frozenset(name for name, entries in lint_table(root, root).items() if denies(entries))


def lint_table_violations(base: dict[str, str], head: dict[str, str]) -> list[str]:
    """Per package manifest in `head`: a lint the base root denies that it lowers (or, in a new package, never denies), a clippy group below deny that overrides a denied lint, a lowered renamed_and_removed_lints."""
    root_base, root_head = base["Cargo.toml"], head["Cargo.toml"]
    wanted = sorted(n for n, entries in lint_table(root_base, root_base).items() if denies(entries))
    out = []
    for path, text in sorted(head.items()):
        if "package" not in tomllib.loads(text):
            continue
        now = lint_table(text, root_head)
        was = lint_table(base[path], root_base) if path in base else None
        for name in wanted:
            if denies(now.get(name, [])) or (was is not None and not denies(was.get(name, []))):
                continue
            out.append(f"{path} lowers the denied clippy lint {name}" if was is not None else f"{path} is a new package that does not deny the clippy lint {name}")
        floor = min((p for entries in now.values() for level, p in entries if level in DENY_LEVELS), default=None)
        for name, entries in sorted(now.items()):
            for level, priority in entries:
                if name in rust_attrs.CLIPPY_GROUPS and level not in DENY_LEVELS and floor is not None and priority >= floor:
                    out.append(f"{path} sets the clippy group {name} to {level or 'allow'} at priority {priority}, which overrides the denied lints")
        for level, _ in lint_table(text, root_head, "rust").get(rust_attrs.NEVER_LOWERED, []):
            if level in ("allow", "expect"):
                out.append(f"{path} sets {rust_attrs.NEVER_LOWERED} to {level}, which lets a lint be switched off under a renamed name")
    return out


def lowered_row(base_rev: str, head_rev: str) -> tuple[str, str, str]:
    """A summary row: no manifest at `head_rev` lowers a lint the base denies, overrides one with a group, or opens a renamed-lint escape."""
    bad = lint_table_violations(cargo_manifests(base_rev), cargo_manifests(head_rev))
    return ("denied lints stay denied", "FAIL" if bad else "PASS", "; ".join(bad) or "no denied clippy lint lowered or overridden")


def merge_own_lines(own, parents: list) -> tuple[list[tuple[str, int | None, str]], list[str], set[str]]:
    """`own` (added_lines of a diff against one parent) cut to what every other parent's diff also adds, keyed by path and text: what a merge brings from a parent is not the merge's own."""
    lines, notes, links = own
    for other_lines, other_notes, other_links in parents:
        seen = {(path, text) for path, _, text in other_lines}
        lines = [row for row in lines if (row[0], row[2]) in seen]
        notes = [n for n in notes if n in other_notes]
        links = links & other_links
    return lines, notes, links


def added_line_violations(diff: str, denied: frozenset[str] = frozenset(), read=None, against: tuple[str, ...] = ()) -> list[str]:
    """ADDED_LINE_RULES over the lines a unified diff ADDS (only those every diff in `against` also adds), a new shell script, and (once `denied` lints exist) the attributes `read(path)` returns."""
    lines, out, links = merge_own_lines(added_lines(diff), [added_lines(d) for d in against])
    numbers: dict[str, set[int]] = {}
    for path, number, text in lines:
        if number is not None:
            numbers.setdefault(path, set()).add(number)
        for applies, matches, marker, rule in ADDED_LINE_RULES:
            if applies(path) and matches(path, text) and not (marker and marker in text):
                out.append(f"{path}: {rule} in an added line: {text.strip()[:100]}")
    for path, rows in numbers.items() if denied and read else ():
        if not rust_attrs.graded(path):
            continue
        text = read(path)
        if text:
            out += rust_attrs.violations(path, text, rows, denied, path in links)
        else:
            out.append(f"{path}: cannot read the file to grade its attributes")
    return out


def merge_parents(cwd: Path | str | None = None) -> list[str]:
    """The merge parents besides HEAD while a merge is in progress (every line of MERGE_HEAD), else none."""
    path = Path(git("rev-parse", "--path-format=absolute", "--git-path", "MERGE_HEAD", cwd=cwd).strip())
    return path.read_text().split() if path.is_file() else []


def staged_violations(cwd: Path | str | None = None) -> list[str]:
    """The refusals for the staged change: its added lines and manifests, and during a merge only those that hold against every parent."""
    parents = merge_parents(cwd)
    bad = added_line_violations(
        graded_diff("--cached", lambda *a: git(*a, cwd=cwd)), denied_lints("HEAD", cwd), lambda p: git("show", f":{p}", check=False, cwd=cwd),
        tuple(git(*DIFF, "--cached", sha, cwd=cwd) for sha in parents),
    )
    staged = cargo_manifests(None, cwd)
    manifests = [lint_table_violations(cargo_manifests(rev, cwd), staged) for rev in ["HEAD", *parents]]
    return bad + [v for v in manifests[0] if all(v in m for m in manifests[1:])]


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
    for path in git("ls-files", "-z", *GUARD_HOMES).split("\0"):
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
    lines, on, out = HTML_COMMENT.sub("", body).splitlines(), False, []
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
                size, ok = int(m.group(3)), int(m.group(3)) == abs(step)
                why = f"the section says +{size}, the raise is {abs(step)}"
            else:
                a, b = int(m.group(1)), int(m.group(2))
                ok = (a, b) == (int(old), int(new))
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


def map_rows(doc: str) -> tuple[seam_map.Row, ...]:
    """The rows of a design-rules document; none when it holds no readable Seam map."""
    try:
        return seam_map.parse(doc)
    except seam_map.MapError:
        return ()


def seam_map_paths(rows: tuple[seam_map.Row, ...]) -> tuple[set[str], tuple[str, ...]]:
    """(files, directories) the rows name: each path itself, and the directory of a named source file."""
    files = {path for row in rows for path, _ in row.seams}
    dirs = {p.rsplit("/", 1)[0] + "/" for p in files if "/" in p and p.endswith((".rs", ".py"))}
    return files, tuple(sorted(dirs))


class AdrTitleError(ValueError):
    """A PR title holds an `ADR-` token whose number is not four digits above zero."""


def adr_step(title: str, held: Callable[[str], bool] | None = None) -> str | None:
    """`ADR-00NN` when the title names an ADR `held` confirms, else None; a malformed `ADR-` token raises AdrTitleError."""
    held = held or repo_holds
    kept = "".join(c for c in unicodedata.normalize("NFKD", title) if unicodedata.category(c) not in ("Cf", "Mn"))
    flat = "".join("-" if unicodedata.category(c) == "Pd" or c == "\u2212" else c for c in kept)
    for m in ADR_LIKE.finditer(flat):
        digits, upper = m.group("num"), m.group("word")[:3] == "ADR"
        explicit = m.group("word").lower() == "adr" and m.group("sep") == "-"
        if not (upper or (explicit and len(digits) == seam_map.ADR_DIGITS)):
            continue
        if len(digits) > seam_map.ADR_DIGITS or int(digits) == 0 or re.match(r"[^\W_]", flat[m.end():m.end() + 1]):
            if explicit:
                raise AdrTitleError(f"`{m.group(0)}` in the title is not `ADR-NNNN` with a number of {seam_map.ADR_DIGITS} digits above zero: retitle it as `ADR-NNNN` for a file of docs/adr, or drop the token")
            continue
        step = f"ADR-{int(digits):04d}"
        if held(step):
            return step
        if explicit and digits.startswith("0"):
            raise AdrTitleError(f"`{m.group(0)}` in the title names no file of docs/adr: retitle it as the `ADR-NNNN` of an existing file, or drop the token")
    return None


@functools.cache
def tracked(root: Path) -> frozenset[str]:
    """Every path `git ls-files` lists under `root` and each directory holding one."""
    files = git("ls-files", "-z", cwd=root).split("\0")
    return frozenset(p for f in files if f for p in (f, *(str(d) for d in Path(f).parents if str(d) != ".")))


def repo_holds(ref: str, root: Path = ROOT) -> bool:
    """Whether git tracks the path `ref` (or a directory of tracked files), or for `ADR-NNNN` a tracked file of that number in docs/adr; an untracked or ignored path is not held."""
    held = tracked(root)
    if m := re.fullmatch(r"ADR-(\d{4})", ref):
        return any(f.startswith(f"docs/adr/{m.group(1)}-") for f in held)
    return ".." not in ref.split("/") and ref.rstrip("/") in held


def reason_refers(reason: str, held: Callable[[str], bool]) -> bool:
    """Whether a reason names where the seam is or went: a repository path or an ADR number `held` confirms."""
    for m in REASON_REF.finditer(reason.replace("`", " ")):
        if held(f"ADR-{m.group('adr')}" if m.group("adr") else m.group("path")):
            return True
    return False


def seam_map_declarations(body: str, held: Callable[[str], bool]) -> list[str]:
    """The reasons of every `Seam map: unchanged (<reason>)` paragraph line of the body whose reason names a place `held` confirms."""
    found = (SEAM_MAP_UNCHANGED.match(line) for line in md_visible.declared_lines(body))
    return [m.group("why") for m in found if m and reason_refers(m.group("why"), held)]


def removal_declared(body: str, concern: str, held: Callable[[str], bool]) -> bool:
    """Whether the body holds the paragraph line `Seam map: removed <concern> (<reason>)` with a reason naming a place `held` confirms."""
    prefix = f"Seam map: removed {concern} ("
    for line in md_visible.declared_lines(body):
        flat = seam_map.squash(line)
        if flat.startswith(prefix) and flat.endswith(")") and reason_refers(flat[len(prefix):-1], held):
            return True
    return False


def seam_map_kept_verdict(base_doc: str, head_doc: str, body: str | None, held: Callable[[str], bool],
                          head_defines: Callable[[str, str], bool], base_defines: Callable[[str, str], bool]) -> tuple[str, str]:
    """(verdict, line): the Seam map only grows; a base row whose concern no longer names every one of its items, or whose item is named at a path that already defined it at the merge base or while the old path still defines it, is declared with `Seam map: removed <concern> (<reason>)`."""
    base = map_rows(base_doc)
    try:
        head = seam_map.parse(head_doc)
    except seam_map.NoSection:
        head = ()
    except seam_map.MapError as why:
        return "FAIL", f"the Seam map of {SEAM_MAP_DOC} cannot be read: {why}"
    if not base and not head:
        return "N/A", "no Seam map at the base or the head"
    gone = seam_map.dropped(base, head, head_defines, base_defines)
    if not gone:
        return "PASS", f"{len(base)} base row(s) kept or rewritten, {len(head)} row(s) at the head"
    names = "; ".join(f"{concern} ({why})" for concern, why in gone)
    remedy = "write `Seam map: removed <concern> (<reason naming the path or ADR-NNNN where the seam went>)` as a plain paragraph line of the PR body for each"
    if body is None:
        return "DECLARE", f"{len(gone)} row(s) removed from the Seam map ({names}): {remedy}"
    open_ = [f"{concern} ({why})" for concern, why in gone if not removal_declared(body, concern, held)]
    if open_:
        return "FAIL", f"{len(open_)} row(s) removed from the Seam map without a declaration ({'; '.join(open_)}): {remedy}"
    return "PASS", f"{len(gone)} row(s) removed and declared ({names})"


def seam_map_verdict(changed: list[str], title: str, base_doc: str, head_doc: str, body: str | None, held: Callable[[str], bool] = repo_holds) -> tuple[str, str]:
    """(verdict, line): a PR titled for an ADR step that changes a path the Seam map names or sits beside (or an ADR doc or a suite root) changes the map, or says `Seam map: unchanged (<reason>)`."""
    try:
        step = adr_step(title, held)
    except AdrTitleError as why:
        return "FAIL", str(why)
    if not step:
        return "N/A", "the title names no ADR step"
    try:
        head = seam_map.parse(head_doc)
    except seam_map.MapError as why:
        return "FAIL", f"{step} step: the Seam map of {SEAM_MAP_DOC} cannot be read: {why}"
    base = map_rows(base_doc)
    files, dirs = seam_map_paths(base + head)
    code = [c for c in changed if c in files or c.startswith(dirs) or SEAM_MAP_SCOPE.match(c)]
    if not code:
        return "N/A", f"{step} step with no change to a path the Seam map names or sits beside"
    where = f"{step} step changed {len(code)} file(s) the Seam map names or sits beside"
    if base != head:
        return "PASS", f"{where}; the Seam map rows of {SEAM_MAP_DOC} changed"
    remedy = f"change a row of the `## Seam map` section of {SEAM_MAP_DOC} (a step that adds a seam adds its row), or write `Seam map: unchanged (<reason>)` in the PR body"
    if body is None:
        return "DECLARE", f"{where}: {remedy}"
    why = seam_map_declarations(body, held)
    if why:
        return "PASS", f"{where}; the PR body declares `Seam map: unchanged ({why[0]})`"
    return "FAIL", f"{where}: the Seam map rows did not change and the body has no `Seam map: unchanged (<reason naming the path or ADR-NNNN that already holds the seam>)` paragraph line: {remedy}"


# ── CHANGELOG ───────────────────────────────────────────────────────────────


def unreleased(text: str) -> str:
    """The body of CHANGELOG's `## Unreleased` section."""
    m = re.search(r"^## Unreleased[ \t]*\n(.*?)(?=^## )", text, re.M | re.S)
    if not m:
        raise ValueError("CHANGELOG.md has no `## Unreleased` section ending at a `## ` heading")
    return m.group(1)


def changelog_verdict(changed: list[str], base_log: str, head_log: str, body: str | None) -> tuple[str, str]:
    """(verdict, line): a src/ change needs a changelog.d/ fragment (or an Unreleased entry) or an explicit "No user-visible change"."""
    src = [p for p in changed if p.startswith(("src/", "crates/"))]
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


def no_change_verdict(changed: list[str], body: str | None, base: Callable[[str], str], head: Callable[[str], str]) -> tuple[str, str]:
    """(verdict, line): a body that says "No user-visible change", beside no changelog fragment, is refused when the diff changes what a user reads."""
    if body is None or not NO_CHANGE.search(body):
        return "N/A", "the PR body does not say No user-visible change"
    if any(p == "CHANGELOG.md" or (p.startswith("changelog.d/") and p != "changelog.d/README.md") for p in changed):
        return "N/A", "the change has a changelog entry"
    bad = no_change_claim.contradictions(changed, base, head)
    if bad:
        return "FAIL", f"the PR body says No user-visible change, the diff says otherwise ({len(bad)}): {'; '.join(bad[:5])}. Add a fragment under changelog.d/ that tells it, or keep the text, code and value as they were"
    return "PASS", "no generated page, message, error code or constant differs; control flow and statements are not read"


# ── the branch checks (CI and local) ────────────────────────────────────────


def review_row(expiry: bool) -> tuple[str, str, str]:
    """The review-dates row; `expiry` also fails a date that has passed (`make pr-ready`), CI grades the shape and the horizon only."""
    bad, counted = review_dates.tree_problems(ROOT, dt.date.today(), expiry)
    return "review dates", "FAIL" if bad else "PASS", "; ".join(bad[:5]) or counted


def branch_rows(base: str, body: str | None, expiry: bool, title: str | None = None) -> list[tuple[str, str, str]]:
    """(check, verdict, line) for every rule graded off git alone; `expiry` also fails a review date that has passed; `title` is the PR title, else the branch's commit subjects."""
    mb = git("merge-base", base, "HEAD").strip()
    rows = []
    bad = commit_violations(f"{mb}..HEAD")
    n = len(git("rev-list", "--no-merges", f"{mb}..HEAD").split())
    rows.append(("commit messages", "FAIL" if bad else "PASS", "; ".join(bad) or f"{n} commit(s): no Cyrillic or closing keyword"))
    if body is not None:
        bad = text_violations(body, "PR text")
        rows.append(("PR title/body", "FAIL" if bad else "PASS", "; ".join(bad) or "no Cyrillic or closing keyword"))
    diff = graded_diff(f"{mb}...HEAD")
    bad = added_line_violations(diff, denied_lints(mb), lambda p: git("show", f"HEAD:{p}", check=False))
    added = len(added_lines(diff)[0])
    rows.append(("added lines (Cyrillic, clippy attributes)", "FAIL" if bad else "PASS", "; ".join(bad[:5]) or f"none refused in {added} added lines"))
    rows.append(("lint config declared", *lint_config_verdict(diff, body)))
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
    changed = git("diff", "--name-only", "--no-renames", f"{mb}...HEAD").split()
    head_log = git("show", "HEAD:CHANGELOG.md")
    base_log = git("show", f"{mb}:CHANGELOG.md")
    rows.append(("CHANGELOG", *changelog_verdict(changed, base_log, head_log, body)))
    rows.append(("no user-visible change", *no_change_verdict(changed, body, *(functools.cache(lambda p, rev=rev: git("show", f"{rev}:{p}", check=False)) for rev in (mb, "HEAD")))))
    rows.append(("invariants declared", *invariants_verdict(changed, body)))
    names = title if title is not None else git("log", "--no-merges", "--format=%s", f"{mb}..HEAD")
    base_doc = git("show", f"{mb}:{SEAM_MAP_DOC}", check=False)
    head_doc = git("show", f"HEAD:{SEAM_MAP_DOC}", check=False)
    rows.append(("seam map kept", *seam_map_kept_verdict(base_doc, head_doc, body, repo_holds, seam_map.defines_in(ROOT, "HEAD"), seam_map.defines_in(ROOT, mb))))
    rows.append(("seam map declared", *seam_map_verdict(changed, names, base_doc, head_doc, body)))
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
        rc = subprocess.run([CARGO, "mutants", "--workspace", "--in-diff", str(out / "pr.diff"), "--list", "--colors=never"],
                            cwd=ROOT, env=env, stdout=fh, stderr=err).returncode
    if rc != 0:
        return "FAIL", f"cargo mutants --list exited {rc}: cannot tell 'no mutants' from a broken tool; log {listing}"
    count = sum(1 for line in listing.read_text().splitlines() if line.strip())
    budget = int(re.search(r"MUTANTS_DIFF_BUDGET:\s*(\d+)", (ROOT / ".github/workflows/mutants.yml").read_text()).group(1))
    if count == 0:
        return "PASS", "0 mutants in the diff"
    if count > budget:
        return "NOT RUN", f"{count} mutants > CI budget {budget}: CI does not grade this diff either; split the PR"
    log = out / "mutants.log"
    rc = run_logged([CARGO, "mutants", "--workspace", "--in-diff", str(out / "pr.diff"), "-o", str(out), "-j", str(jobs),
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


def named_cells_verdict() -> tuple[str, str]:
    """(verdict, line) of every test a ledger, seed, gate list or nextest filter names against the nextest listing."""
    try:
        bad, counted = named_cells.check(ROOT, named_cells.listing_doc(ROOT))
    except RuntimeError as e:
        return "FAIL", str(e)[:200]
    return ("FAIL", f"{len(bad)} dangling: " + "; ".join(bad[:3])) if bad else ("PASS", f"{counted} named tests all resolve")


def lint_ast() -> tuple[str, str]:
    """(verdict, line) of `make lint-ast` with the pinned ast-grep; NOT RUN when it is absent or not the pin."""
    exe, why = lint_tools.verified("ast-grep")
    if exe is None:
        return "NOT RUN", f"{why} ({lint_tools.INSTALL})"
    rc = subprocess.run(["make", "-s", "lint-ast", f"AST_GREP={exe}"], cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode
    return ("PASS", "make lint-ast exit 0") if rc == 0 else ("FAIL", f"make lint-ast exit {rc}: run it to see the matches")


def hooks_verdict(hooks: str, root: Path = ROOT) -> tuple[str, str]:
    """(verdict, line) of the directory git runs this clone's hooks from, `hooks` as `git rev-parse --git-path hooks` prints it."""
    want, got = (root / ".githooks").resolve(), (root / hooks).resolve()
    return ("PASS", ".githooks of this checkout") if got == want else ("FAIL", f"git runs the hooks of {got}, not of this checkout: git config core.hooksPath .githooks")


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
        ("clippy seeded", lambda: clippy(out, "seeded", ["--workspace", "--features", "seeded,fuzzing"])),
        ("ast-grep rules", lint_ast),
    ):
        print(f"pr-ready: {name} ...", file=sys.stderr, flush=True)
        rows.append((name, *step()))
    if args.fast:
        rows.append(("mutants in-diff", "NOT RUN", "--fast: mutation testing skipped; CI will grade it"))
    else:
        print("pr-ready: mutants in-diff ...", file=sys.stderr, flush=True)
        rows.append(("mutants in-diff", *mutants(out, args.base, args.jobs)))
    rows += [(name, *lint_tools.run(name)) for name in lint_tools.tools("pr")]
    rows.append(("git hooks", *hooks_verdict(git("rev-parse", "--git-path", "hooks").strip())))
    rows.append(("secrets scan", *secrets_tree()))
    rows.append(("dev reachability", *dev_reach_verdict()))
    rows.append(("named cells", *named_cells_verdict()))
    rows += branch_rows(args.base, body, expiry=True)
    sha = git("rev-parse", "--short", "HEAD").strip()
    print_rows(f"make pr-ready @ {sha} (base {args.base}){' --fast' if args.fast else ''}; logs {out}", rows)
    return 1 if any(v == "FAIL" for _, v, _ in rows) else 0


def run_ci(args: argparse.Namespace) -> int:
    """The PR-rules CI job: every branch rule, graded against the PR's own title and body."""
    if not Path(args.body or args.event or "").is_file():
        print(f"pr_ready ci: no PR text: --body or --event names no file: {args.body or args.event}", file=sys.stderr)
        return 2
    title = None
    if args.body:
        body = Path(args.body).read_text()
    else:
        pr = json.loads(Path(args.event).read_text())["pull_request"]
        title = pr.get("title") or ""
        body = f"{title}\n\n{pr.get('body') or ''}"
    rows = branch_rows(args.base, body, expiry=False, title=title)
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
        bad = staged_violations()
    else:
        bad = commit_violations(args.commits)
    for b in bad:
        print(f"REFUSING: {b}", file=sys.stderr)
    if bad:
        print("Commits and PR text are English, and say `see #N`, never `fixes #N`."
              " Cyrillic TEST DATA stays with `allow-cyrillic` on its line; a deliberate byte slice"
              " carries `allow-byte-slice` on its line.", file=sys.stderr)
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
    globals()["git"] = lambda *a, **k: "abc1234567\n" if a[0] == "rev-list" else "feat: x\n\nThis fixes #413.\n"
    try:
        refused = commit_violations("base..HEAD")
    finally:
        globals()["git"] = real_git
    assert refused == ["commit abc1234567:3: closing keyword `fixes #413` (write `see #N`): This fixes #413."], f"a commit with a closing keyword must fail: {refused}"
    here = Path("/w/here")
    assert hooks_verdict(".githooks", here)[0] == hooks_verdict("/w/here/.githooks", here)[0] == "PASS", "the hooks of this checkout pass"
    for stale in ("/w/old/.githooks", ".git/hooks"):
        assert hooks_verdict(stale, here)[0] == "FAIL", f"hooks run from {stale} must fail (#1099 S14)"
    assert text_violations(f"feat: x\n\n{cyr}\n", "m"), "Cyrillic in a message must fail"
    assert text_violations("feat: x\n\nThis fixes #413.\n", "m"), "closing keyword must fail"
    assert text_violations("x\n\nResolved: #9\n", "m"), "closing keyword with a colon must fail"
    for spelling in ("Fixes rivet-lab/rivet#9", "closes https://github.com/rivet-lab/rivet/issues/9", "Fixes\t#9"):
        assert text_violations(f"x\n\n{spelling}\n", "m"), f"closing keyword spelled `{spelling}` must fail (#1099 S11)"
    assert not text_violations("x\n\nsee rivet-lab/rivet#9 and https://github.com/rivet-lab/rivet/issues/9\n", "m")
    assert not text_violations("x\n\nCo-Authored-By: A <a@b>\nClaude-Session: https://x\n", "m"), "an attribution trailer is allowed"
    assert not text_violations("x\n\nSee #413; hotfixes #3; the fixture #4.\n", "m"), "a keyword inside a word is not one"
    assert not text_violations("t\n\n## Why\nx\n\n\U0001f916 Generated with [Claude Code](https://claude.com/claude-code)\n", "PR text"), "the Generated-with footer is allowed"
    assert not text_violations(f"x\n# {cyr} comment\n", "m", message=True), "git comment lines are not the message"
    def mk(*files: tuple[str, list[str]], new: tuple[str, ...] = (), links: tuple[str, ...] = ()) -> str:
        """A unified diff with one all-added hunk per (path, lines) file, in the shape `git diff -U0` prints."""
        out = ""
        for p, rows in files:
            mode = "new file mode 120000\n" if p in links else ""
            out += f"diff --git a/{p} b/{p}\n{mode}--- {'/dev/null' if p in new else f'a/{p}'}\n+++ b/{p}\n@@ -0,0 +1,{len(rows)} @@\n" + "".join(f"+{r}\n" for r in rows)
        return out

    d = mk(("tests/a.rs", [f'let t = "{cyr}"; // allow-cyrillic']), ("docs/b.md", [cyr]), ("x.png", [cyr]))
    assert added_line_violations(d) == [f"docs/b.md: Cyrillic in an added line: {cyr}"], added_line_violations(d)
    rules = mk(
        ("src/a.rs", [
            "if s[..p.len()] == *p {}", "v.push_str(&s[i..i + n]);",
            "let b = &buf[at..at + 4]; // allow-byte-slice",
            "let y = s.get(..p.len());", "let z = &s[a..b];",
        ]),
        ("tests/t.rs", ["f(|| s[..p.len()]);"]),
        ("dev/new.sh", ["echo hi"]),
        ("dev/new.bash", ["echo hi"]),
        ("dev/old.sh", ["echo hi"]),
        ("dev/UPPER.SH", ["echo hi"]),
        ("dev/new.zsh", ["echo hi"]),
        ("dev/tool", ["#!/usr/bin/env bash", "echo hi"]),
        ("dev/tool2", ["#!/bin/sh", "echo hi"]),
        ("dev/tool3", ["#! /bin/zsh -e", "echo hi"]),
        ("dev/tool4", ["#!/usr/bin/env python3", "echo hi"]),
        ("dev/tool5", ["echo hi", "#!/bin/bash"]),
        ("dev/oldtool", ["#!/bin/bash"]),
        ("dev/t6", ["#!/usr/bin/env -S bash -e", "echo hi"]),
        ("dev/t7", ["#!/usr/bin/env -S VAR=1 sh", "echo hi"]),
        ("dev/t8", ["#!/usr/bin/env FOO=bar dash", "echo hi"]),
        ("dev/t9", ["#!/bin/dash", "echo hi"]),
        ("dev/t10", ["#!/bin/ksh -x", "echo hi"]),
        ("dev/t11", ["#!/usr/bin/busybox sh", "echo hi"]),
        ("dev/t12", ["#!/usr/bin/env busybox ash", "echo hi"]),
        ("dev/t13", ["#!/usr/bin/env -u FOO python3", "echo hi"]),
        ("dev/t14", ["#!/usr/bin/env -Sbash -e", "echo hi"]),
        ("dev/new.ksh", ["echo hi"]),
        ("dev/t15", ["#!/usr/bin/env -S 'bash' -e", "echo hi"]),
        ("dev/t16", ["#!/usr/bin/env -P /bin bash", "echo hi"]),
        ("dev/t17", ["#!/usr/bin/env -C /tmp bash", "echo hi"]),
        ("dev/t18", ["#!/usr/bin/env --chdir /tmp bash", "echo hi"]),
        ("dev/t19", ["#!/usr/bin/env --unset FOO bash", "echo hi"]),
        ("dev/t20", ["#!/usr/bin/env nice bash", "echo hi"]),
        ("dev/new.ash", ["echo hi"]),
        ("dev/new.dash", ["echo hi"]),
        ("dev/t21", ["#!/usr/bin/env -C perl sh", "echo hi"]),
        ("dev/t22", ["#!/usr/bin/env -P /bin perl", "print 1"]),
        ("dev/t23", ["#!/usr/bin/env -S perl -w", "print 1"]),
        ("dev/t24", ["#!/usr/bin/env --chdir /tmp perl", "print 1"]),
        ("dev/t25", ["#!/usr/bin/env --chdir=/tmp sh", "echo hi"]),
        ("dev/t26", ["#!/usr/bin/env -S 'perl -w'", "print 1"]),
        ("dev/t27", ["#!/usr/bin/env -S 'sh -e'", "echo hi"]),
        ("dev/t28", ["#!/usr/bin/env --split-string=perl -w", "print 1"]),
        ("dev/t29", ["#!/usr/bin/env -a name perl", "print 1"]),
        ("dev/t30", ["#!/usr/bin/env -Sperl -w", "print 1"]),
        ("dev/new.bats", ["echo hi"]),
        ("dev/new.fish", ["echo hi"]),
        ("dev/new.csh", ["echo hi"]),
        ("dev/new.tcsh", ["echo hi"]),
        ("dev/attr.rs", ["#![forbid(unsafe_code)]", "fn a() {}"]),
        new=("dev/new.sh", "dev/new.bash", "dev/UPPER.SH", "dev/new.zsh", "dev/tool", "dev/tool2", "dev/tool3", "dev/tool4", "dev/tool5", "dev/t6", "dev/t7", "dev/t8", "dev/t9", "dev/t10", "dev/t11", "dev/t12", "dev/t13", "dev/t14", "dev/new.ksh", "dev/t15", "dev/t16", "dev/t17", "dev/t18", "dev/t19", "dev/t20", "dev/new.ash", "dev/new.dash", "dev/t21", "dev/t22", "dev/t23", "dev/t24", "dev/t25", "dev/t26", "dev/t27", "dev/t28", "dev/t29", "dev/t30", "dev/new.bats", "dev/new.fish", "dev/new.csh", "dev/new.tcsh", "dev/attr.rs"),
    )
    got = [v.split(" in an added line")[0] for v in added_line_violations(rules)]
    shell = NEW_SHELL
    assert got == [
        f"dev/new.sh: {shell}",
        f"dev/new.bash: {shell}",
        f"dev/UPPER.SH: {shell}",
        f"dev/new.zsh: {shell}",
        f"dev/tool: {shell}",
        f"dev/tool2: {shell}",
        f"dev/tool3: {shell}",
        f"dev/oldtool: {CHANGED_SHELL}",
        f"dev/t6: {shell}",
        f"dev/t7: {shell}",
        f"dev/t8: {shell}",
        f"dev/t9: {shell}",
        f"dev/t10: {shell}",
        f"dev/t11: {shell}",
        f"dev/t12: {shell}",
        f"dev/t14: {shell}",
        f"dev/new.ksh: {shell}",
        f"dev/t15: {shell}",
        f"dev/t16: {shell}",
        f"dev/t17: {shell}",
        f"dev/t18: {shell}",
        f"dev/t19: {shell}",
        f"dev/t20: {shell}",
        f"dev/new.ash: {shell}",
        f"dev/new.dash: {shell}",
        f"dev/t21: {shell}",
        f"dev/t25: {shell}",
        f"dev/t27: {shell}",
        f"dev/new.bats: {shell}",
        f"dev/new.fish: {shell}",
        f"dev/new.csh: {shell}",
        f"dev/new.tcsh: {shell}",
        "src/a.rs: a slice at a computed offset (a &str is cut only at an offset a str search returned, or via get/split_at_checked)",
        "src/a.rs: a slice at a computed offset (a &str is cut only at an offset a str search returned, or via get/split_at_checked)",
    ], got

    def changed(old_first: str, new_first: str, path: str = "dev/old.py") -> list[str]:
        """The notes for an existing file whose first line `old_first` a commit replaces with `new_first`."""
        body = f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -1,2 +1,2 @@\n-{old_first}\n+{new_first}\n x\n"
        return added_lines(body)[1]

    assert changed("#!/usr/bin/env python3", "#!/usr/bin/env bash") == [f"dev/old.py: {CHANGED_SHELL}"], "an existing file turned into a shell script is refused"
    assert changed("print(1)", "#!/bin/sh") == [f"dev/old.py: {CHANGED_SHELL}"], "an existing file given a shell shebang is refused"
    assert not changed("#!/bin/bash", "#!/usr/bin/env bash"), "a shell script that stays a shell script is not a new one"
    assert not changed("#!/bin/sh", "#!/usr/bin/env python3"), "a shell script turned into Python is fine"
    assert not changed("fn a() {}", "#![forbid(unsafe_code)]", "src/a.rs"), "a Rust inner attribute is no shebang"
    assert added_lines("diff --git a/dev/old.py b/dev/old.py\n--- a/dev/old.py\n+++ b/dev/old.py\n@@ -1,1 +1,2 @@\n+#!/bin/sh\n x\n")[1] == [f"dev/old.py: {CHANGED_SHELL}"], "a shebang inserted above the first line is refused"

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
        "macros on a fn": "#[expect(clippy::disallowed_macros)]\nfn f() { anyhow::bail!(\"x\") }\n",
        "types inner": "#![expect(clippy::disallowed_types)]\n",
        "methods at the crate root under test": "#![cfg_attr(test, expect(clippy::disallowed_methods))]\n",
        "types on a mod": "#[expect(clippy::disallowed_types)]\nmod m {}\n",
        "methods on an impl": "#[expect(clippy::disallowed_methods)]\nimpl S {}\n",
        "types on a fn": "#[expect(clippy::disallowed_types, reason = \"r\")]\nfn f() {}\n",
        "types on a type alias": "#[expect(clippy::disallowed_types)]\npub type R6 = zeroize::Zeroizing<String>;\n",
    }.items():
        assert graded("src/a.rs", text), f"src/ must refuse a disallowed-* expect beyond one item: {name}"
    for name, text in {
        "methods on a fn in an impl": "impl S {\n    #[expect(clippy::disallowed_methods)]\n    fn f() {}\n}\n",
        "methods on a let": "fn f() {\n    #[expect(clippy::disallowed_methods)]\n    let x = 1;\n}\n",
    }.items():
        assert not graded("src/a.rs", text), f"src/ lets one item expect a disallowed method: {name}"
    for name, text in {
        "plain": "#[allow(dead_code)]\nfn f() {}\n",
        "comment": "// #[allow(clippy::x)]\n/* #[expect(clippy::y)] */\nfn f() {}\n",
        "string": "const S: &str = \"#[allow(clippy::x)]\";\nconst R: &str = r#\"#![allow(clippy::y)]\"#;\n",
        "deny": "#![deny(clippy::restriction)]\n#![forbid(clippy::unwrap_used)]\n",
    }.items():
        assert not graded("src/a.rs", text) and not graded("tests/t.rs", text), f"must pass: {name}"
    for name, text in {
        "marker": "#[allow(clippy::as_conversions)] // allow-clippy-attr\nfn f() {}\n",
        "marker on a later line": "#[allow(\n    clippy::x, // allow-clippy-attr\n)]\nfn f() {}\n",
    }.items():
        assert graded("src/a.rs", text) and graded("tests/t.rs", text.replace("clippy::x", "clippy::as_conversions")), f"no free-text marker lets an attribute stay: {name}"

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
    assert not graded("crates/rivet-state/tests/t.rs", "#![allow(clippy::unwrap_used, clippy::expect_used)]\n"), "crates/*/tests/ is test code"
    assert graded("crates/rivet-state/tests/t.rs", "#![allow(clippy::as_conversions)]\n") and graded("crates/rivet-core/src/a.rs", "#![allow(clippy::unwrap_used)]\n"), "crates/*/tests/ refuses what tests/ refuses; crates/*/src/ stays product"
    for name, text in {
        "crate unwrap expect": "#![allow(clippy::unwrap_used, clippy::expect_used)]\n",
        "crate unwrap expect multi-line": "#![allow(\n    clippy::unwrap_used,\n    clippy::expect_used\n)]\n",
        "outer expect": "#[expect(clippy::as_conversions)]\nfn f() {}\n",
        "outer cfg_attr expect": "#[cfg_attr(feature = \"oracle\", expect(clippy::wildcard_enum_match_arm))]\nfn f() {}\n",
        "other lint": "#[allow(clippy::too_many_arguments)]\nfn f() {}\n",
        "rustc allow": "#![allow(dead_code)]\n",
        "deny": "#![deny(clippy::restriction)]\n",
    }.items():
        assert not graded("tests/t.rs", text), f"tests/ must pass: {name}"
    assert not graded("docs/x.md", "#![allow(clippy::as_conversions)]\n"), "only Rust files carry attributes"
    old_attr = "#[expect(clippy::unwrap_used)]\nfn old() {}\nfn changed() {}\n"
    assert not added_line_violations("+++ b/src/a.rs\n@@ -3,0 +3,1 @@\n+fn changed() {}\n", denied, {"src/a.rs": old_attr}.get), "an attribute whose lines the diff does not add stays"
    assert added_line_violations("+++ b/src/a.rs\n@@ -1,0 +1,1 @@\n+#[expect(clippy::unwrap_used)]\n", denied, {"src/a.rs": old_attr}.get)
    assert added_line_violations("+++ b/src/a.rs\n@@ -1,0 +1,1 @@\n+#[expect(clippy::unwrap_used)]\n", denied, {}.get) == ["src/a.rs: cannot read the file to grade its attributes"]

    for name, text in {
        "matcher capture": "macro_rules! q { ($(#[$m:meta])* $i:item) => { $i }; }\n",
        "doc literal": "macro_rules! q { ($(#[doc = $d:literal])* $i:item) => { $(#[doc = $d])* $i }; }\n",
        "ignore reason": "macro_rules! q { ($t:ident, $why:literal) => { #[test]\n#[ignore = $why]\nfn $t() {} }; }\n",
        "no variable": "macro_rules! q { () => { #[inline] fn f() {} }; }\n",
    }.items():
        assert not graded("src/a.rs", text) and not graded("tests/t.rs", text), f"must pass: {name}"

    for name, text in {
        "impl": "#[expect(clippy::as_conversions)]\nimpl S {\n    fn a() {}\n}\n",
        "pub(crate) unsafe impl behind a second attribute": "#[expect(clippy::as_conversions)]\n#[inline]\npub(crate) unsafe impl S {}\n",
        "mod": "#[expect(clippy::as_conversions)]\nmod m {}\n",
        "trait": "#[expect(clippy::as_conversions)]\npub trait T {}\n",
        "extern block": "#[expect(clippy::as_conversions)]\nunsafe extern \"C\" {\n    fn f();\n}\n",
        "cfg_attr on an impl": "#[cfg_attr(unix, expect(clippy::as_conversions))]\nimpl S {}\n",
    }.items():
        assert graded("tests/t.rs", text) and not graded("tests/t.rs", text, on=False), f"tests/ must refuse an expect on a whole {name}"
    for name, text in {
        "fn": "#[expect(clippy::as_conversions)]\nfn f() {}\n",
        "pub const fn": "#[expect(clippy::as_conversions)]\npub const fn f() {}\n",
        "fn inside an impl": "impl S {\n    #[expect(clippy::as_conversions)]\n    pub fn f() {}\n}\n",
        "const": "#[expect(clippy::as_conversions)]\nconst X: u8 = 1;\n",
        "let": "fn f() {\n    #[expect(clippy::as_conversions)]\n    let x = 1u64 as u8;\n}\n",
    }.items():
        assert not graded("tests/t.rs", text), f"tests/ must pass an expect on one item: {name}"

    for name, text in {
        "renamed lint with its escape": "#[allow(renamed_and_removed_lints, clippy::option_unwrap_used)]\nfn f() {}\n",
        "the escape alone": "#![allow(renamed_and_removed_lints)]\n",
        "expect": "#[expect(renamed_and_removed_lints)]\nfn f() {}\n",
        "under cfg_attr": "#[cfg_attr(all(), allow(renamed_and_removed_lints))]\nfn f() {}\n",
    }.items():
        assert graded("tests/t.rs", text) and graded("src/a.rs", text) and graded("fuzz/f.rs", text), f"a renamed-lint escape must be refused everywhere: {name}"
    assert not graded("tests/t.rs", "#![warn(renamed_and_removed_lints)]\n"), "warn is the default level"

    for path in ("src/types/probe_inc.in", "src/types/probe_mod.txt", "tests/common/probe_inc.in", "benches/b.dat", "examples/e.txt", "fuzz/f.rs"):
        assert graded(path, "#![allow(clippy::restriction)]\n"), f"{path} can be include!d or #[path]-ed, so its attributes are graded"
    for path in ("docs/x.md", "dev/pytools/x.py", "Cargo.toml", "changelog.d/x.md"):
        assert not graded(path, "#![allow(clippy::restriction)]\n"), f"{path} is not under a Rust root"

    assert header_path("+++ /dev/null") is None and header_path("+++ junk") is None
    assert header_path("+++ b/src/é.rs") == "src/é.rs" and header_path("+++ b/src/a b.rs\t") == "src/a b.rs"
    assert header_path('+++ "b/src/a\\tb\\"c\\\\d.rs"') == 'src/a\tb"c\\d.rs' and header_path('+++ "b/src/probe_\\303\\251.rs"') == "src/probe_é.rs"
    quoted = '+++ "b/src/probe_\\303\\251.rs"\n@@ -0,0 +1,1 @@\n+#![allow(clippy::restriction)]\n'
    assert added_line_violations(quoted, denied, {"src/probe_é.rs": "#![allow(clippy::restriction)]\n"}.get), "a quoted path is graded"
    assert added_line_violations("+++ junk\n@@ -0,0 +1 @@\n+x\n", denied, {}.get) == ["cannot read the path of a diff header: +++ junk"], "an unreadable header is a refusal"

    hostile = "/*\n++ /dev/null\n*/\n#[allow(clippy::as_conversions)]\nfn f() {}\n"
    assert graded("src/probe.rs", hostile), "an added `++ /dev/null` line is not a file header"
    assert graded("src/probe.rs", hostile.replace("++ /dev/null", "++ b/docs/x.md")), "an added `++ b/docs/x.md` line is not a file header"
    assert graded("src/probe.rs", "// x +++ /dev/null\n#[allow(clippy::as_conversions)]\nfn f() {}\n"), "U+2028 does not end a diff line"
    assert {p for p, _, _ in added_lines(mk(("src/a.rs", ["++ b/docs/x.md", "x"]), ("docs/y.md", ["y"])))[0]} == {"src/a.rs", "docs/y.md"}
    assert added_lines("+++ b/src/a.rs\n+x\n")[1], "an added line outside a hunk is a note"
    assert added_lines("+++ b/src/a.rs\n@@ -0,0 +1,3 @@\n+x\n")[1], "a hunk that ends before its count is a note"
    assert added_lines("+++ b/src/a.rs\n@@ -0,0 +1 @@\n+x\n\\ No newline at end of file\n")[1] == []

    def real(base: dict[str, str | bytes], head) -> tuple[str, str]:
        """A temp git repo holding `base`, then `head(repo)` committed: (repo, `git diff` of the pair as pr_ready reads it)."""
        repo = tempfile.mkdtemp(prefix="pr-ready-self-test-")
        git_in = lambda *a: git("-c", "user.name=t", "-c", "user.email=t@t", *a, cwd=repo)
        git_in("init", "-q", "-b", "main")
        for rel, body in base.items():
            Path(repo, rel).parent.mkdir(parents=True, exist_ok=True)
            Path(repo, rel).write_bytes(body if isinstance(body, bytes) else body.encode())
        git_in("add", "-A")
        git_in("commit", "-q", "-m", "base")
        git_in("checkout", "-q", "-b", "head")
        head(repo, git_in)
        git_in("add", "-A")
        git_in("commit", "-q", "-m", "head")
        return repo, git_in(*DIFF, "main...HEAD")

    allow = "#![allow(clippy::as_conversions)]\nfn f() {}\n"

    def moved(repo: str, git_in) -> None:
        git_in("mv", "tests/x.rs", "src/probe.rs")

    repo, diff = real({"tests/x.rs": allow, "src/lib.rs": "fn a() {}\n"}, moved)
    assert added_line_violations(diff, denied, lambda p: (Path(repo) / p).read_text()), "a file moved into src/ is graded as added"
    in_repo = lambda *a: git(*a, cwd=repo)
    assert added_line_violations(graded_diff("main...HEAD", in_repo), denied, lambda p: (Path(repo) / p).read_text()), \
        "a file moved from tests/ into src/ is graded as added by graded_diff too"
    shutil.rmtree(repo)

    kept = "#[expect(clippy::as_conversions)]\nfn f() -> u8 { 1u16 as u8 }\n" + "".join(f"fn g{i}() {{}}\n" for i in range(20))

    def crate_move(repo: str, git_in) -> None:
        Path(repo, "crates/c/src").mkdir(parents=True)
        git_in("mv", "src/core.rs", "crates/c/src/core.rs")
        p = Path(repo, "crates/c/src/core.rs")
        p.write_text(p.read_text() + "#[expect(clippy::as_conversions)]\nfn h() -> u8 { 2u16 as u8 }\n")

    repo, _ = real({"src/core.rs": kept, "src/lib.rs": "fn a() {}\n"}, crate_move)
    in_repo = lambda *a: git(*a, cwd=repo)
    assert product_moves("main...HEAD", in_repo) == [("src/core.rs", "crates/c/src/core.rs")]
    found = added_line_violations(graded_diff("main...HEAD", in_repo), denied, lambda p: (Path(repo) / p).read_text())
    assert [v.split(": ")[0] for v in found] == ["crates/c/src/core.rs:23"], f"a crate move grades only the lines it adds: {found}"
    shutil.rmtree(repo)

    manifest = '[package]\nname = "t"\nversion = "0.0.0"\n\n[lints.clippy]\nas_conversions = "deny"\nunwrap_used = "deny"\n'
    attr = "#[expect(clippy::as_conversions)]\nfn h() -> u8 { 2u16 as u8 }\n"

    def merging(main_edit, merge_edit=None) -> str:
        """A temp repo with `main_edit` committed on main, an unrelated commit on a branch, and `git merge --no-commit` of main in progress after `merge_edit`."""
        repo = tempfile.mkdtemp(prefix="pr-ready-self-test-")
        git_in = lambda *a: git("-c", "user.name=t", "-c", "user.email=t@t", *a, cwd=repo)
        git_in("init", "-q", "-b", "main")
        for rel, body in {"Cargo.toml": manifest, "src/core.rs": kept, "src/lib.rs": "fn a() {}\n"}.items():
            Path(repo, rel).parent.mkdir(parents=True, exist_ok=True)
            Path(repo, rel).write_text(body)
        git_in("add", "-A")
        git_in("commit", "-q", "-m", "base")
        git_in("checkout", "-q", "-b", "branch")
        Path(repo, "src/lib.rs").write_text("fn a() {}\nfn b() {}\n")
        git_in("commit", "-q", "-am", "branch")
        git_in("checkout", "-q", "main")
        Path(repo, "main.txt").write_text("main\n")
        main_edit(repo, git_in)
        git_in("add", "-A")
        git_in("commit", "-q", "-m", "main")
        git_in("checkout", "-q", "branch")
        git_in("merge", "-q", "--no-commit", "--no-ff", "main")
        if merge_edit:
            merge_edit(repo, git_in)
            git_in("add", "-A")
        return repo

    def move_core(repo: str, git_in) -> None:
        Path(repo, "crates/c/src").mkdir(parents=True)
        git_in("mv", "src/core.rs", "crates/c/src/core.rs")

    repo = merging(move_core)
    assert merge_parents(repo), "a merge in progress names its parent"
    assert added_line_violations(git(*DIFF, "--cached", cwd=repo), denied, lambda p: git("show", f":{p}", check=False, cwd=repo)), \
        "against HEAD alone the merge's moved attribute is an added line"
    assert not staged_violations(repo), f"a line main moved is not the merge's own: {staged_violations(repo)}"
    shutil.rmtree(repo)

    def add_attr(repo: str, git_in) -> None:
        Path(repo, "crates/c/src/new.rs").write_text(attr)

    repo = merging(move_core, add_attr)
    found = staged_violations(repo)
    assert [v.split(": ")[0] for v in found] == ["crates/c/src/new.rs:1"], f"an attribute the merge itself adds is refused: {found}"
    shutil.rmtree(repo)

    def lower_in_merge(repo: str, git_in) -> None:
        Path(repo, "Cargo.toml").write_text(manifest.replace('as_conversions = "deny"\n', ""))

    repo = merging(lower_in_merge)
    assert not staged_violations(repo), "a lint main lowered is not the merge's own"
    shutil.rmtree(repo)
    repo = merging(lambda repo, git_in: None, lower_in_merge)
    assert any("lowers the denied clippy lint as_conversions" in v for v in staged_violations(repo)), "a lint the merge itself lowers is refused"
    shutil.rmtree(repo)

    repo = merging(lambda repo, git_in: None)
    Path(repo, "src/new.rs").write_text(attr)
    git("add", "-A", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "merge", cwd=repo)
    Path(repo, "src/more.rs").write_text(attr)
    git("add", "-A", cwd=repo)
    assert merge_parents(repo) == [] and [v.split(": ")[0] for v in staged_violations(repo)] == ["src/more.rs:1"], "a normal commit grades every added line"
    shutil.rmtree(repo)

    def staged_move(extra: str) -> str:
        """A temp repo with `src/core.rs` moved to `crates/c/src/core.rs` in the index, `extra` appended to it, nothing committed."""
        repo = merging(lambda repo, git_in: None)
        git("merge", "--abort", cwd=repo)
        Path(repo, "crates/c/src").mkdir(parents=True)
        git("mv", "src/core.rs", "crates/c/src/core.rs", cwd=repo)
        if extra:
            q = Path(repo, "crates/c/src/core.rs")
            q.write_text(q.read_text() + extra)
        git("add", "-A", cwd=repo)
        return repo

    repo = staged_move("")
    assert added_line_violations(git(*DIFF, "--cached", cwd=repo), denied, lambda p: git("show", f":{p}", check=False, cwd=repo)), \
        "against the plain staged diff a pure move shows its attribute as added"
    assert not staged_violations(repo), f"a pure move of a file holding an attribute is no violation: {staged_violations(repo)}"
    shutil.rmtree(repo)
    repo = staged_move(attr)
    assert [v.split(": ")[0] for v in staged_violations(repo)] == ["crates/c/src/core.rs:23"], f"a move that adds an attribute is refused at that line: {staged_violations(repo)}"
    shutil.rmtree(repo)
    repo = staged_move("")
    Path(repo, "crates/c/src/new.rs").write_text(attr)
    git("add", "-A", cwd=repo)
    assert [v.split(": ")[0] for v in staged_violations(repo)] == ["crates/c/src/new.rs:1"], f"a new file with an attribute is refused: {staged_violations(repo)}"
    shutil.rmtree(repo)

    def linked(repo: str, git_in) -> None:
        os.symlink("../gen/x.in", Path(repo, "src/link.rs"))

    repo, diff = real({"src/lib.rs": "fn a() {}\n"}, linked)
    assert added_lines(diff)[2] == {"src/link.rs"}, "a symlink is read from its diff mode"
    shutil.rmtree(repo)

    allow_fn = "#[allow(clippy::as_conversions)]\nfn f() {}\n"

    def grades(base: dict[str, str | bytes], add: dict[str, str | bytes]) -> tuple[list[str], list[str]]:
        """(violations, diff notes) for a real commit that adds `add` on top of `base`, read as pr_ready reads a PR."""
        def put(repo: str, git_in) -> None:
            for rel, body in add.items():
                Path(repo, rel).parent.mkdir(parents=True, exist_ok=True)
                Path(repo, rel).write_bytes(body if isinstance(body, bytes) else body.encode())

        repo, diff = real(base, put)
        found = added_line_violations(diff, denied, lambda p: git("show", f"HEAD:{p}", check=False, cwd=repo))
        shutil.rmtree(repo)
        return found, added_lines(diff)[1]

    found, _ = grades({"src/lib.rs": "fn a() {}\n"}, {"src/nul.rs": allow_fn.encode() + b"\0"})
    assert any(v.startswith("src/nul.rs:1:") for v in found), "a NUL byte must not take a src file out of grading"
    for attr in ("binary", "-diff"):
        found, _ = grades({".gitattributes": f"src/**/*.rs {attr}\n"}, {"src/a.rs": allow_fn})
        assert any(v.startswith("src/a.rs:1:") for v in found), f"a .gitattributes `{attr}` must not take a src file out of grading"
    assert added_lines("diff --git a/src/a.rs b/src/a.rs\nBinary files a/src/a.rs and b/src/a.rs differ\n")[1], "a Binary files line is a note"
    assert lint_config_verdict(mk((".gitattributes", ["src/**/*.rs binary"])), None)[0] == "DECLARE", ".gitattributes is lint config"
    assert lint_config_verdict(mk(("dev/.gitattributes", ["*.rs -diff"])), None)[0] == "DECLARE", "a nested .gitattributes is lint config"

    cr_header = "/* \r+x\n++ b/docs/probe.md\r@@ -0,0 +1,4 @@ */\n" + allow_fn
    found, notes = grades({"src/lib.rs": "fn a() {}\n"}, {"src/cr.rs": cr_header})
    assert any(v.startswith("src/cr.rs:") and "allow(clippy::as_conversions)" in v for v in found) and not notes, (found, notes)
    found, notes = grades({"src/lib.rs": "fn a() {}\n"}, {"src/cr2.rs": "fn a() {}\n/* x\ry */\nfn b() {}\n"})
    assert not found and not notes, "a lone CR in a comment grades without a hunk note"
    found, notes = grades({"src/lib.rs": "fn a() {}\n"}, {"src/crlf.rs": "fn a() {}\r\n" + allow_fn.replace("\n", "\r\n")})
    assert any(v.startswith("src/crlf.rs:2:") for v in found) and not notes, "CRLF source keeps its line numbers"

    for name, text in {
        "path to a text file": '#[path = "../gen/m.txt"]\nmod m;\n',
        "path in cfg_attr": '#[cfg_attr(unix, path = "../gen/m.txt")]\nmod m;\n',
        "path out of the tree": '#[path = "../../../gen/m.txt"]\nmod m;\n',
        "absolute path": '#[path = "/etc/x.rs"]\nmod m;\n',
        "raw string path": '#[path = r"../gen/m.txt"]\nmod m;\n',
        "inner path": 'mod m {\n    #![path = "../gen/m.txt"]\n}\n',
    }.items():
        assert graded("tests/t.rs", text) and graded("tests/t.in", text) and not graded("tests/t.rs", text, on=False), f"test code must refuse a pointer no graded root holds: {name}"
    pointers = {
        "include outside": 'include!("../gen/x.in");\n',
        "include computed": 'include!(concat!(env!("OUT_DIR"), "/x.rs"));\n',
        "include escaped": 'include!("a\\x2fb.rs");\n',
    }
    for name, text in pointers.items():
        assert graded("src/a.rs", text) and not graded("src/a.rs", text, on=False), f"src/ must refuse a pointer: {name}"
    for name, text in {
        "path below": '#[path = "sub/m.rs"]\nmod m;\n',
        "path up and back": '#[path = "../src/m.rs"]\nmod m;\n',
        "include below": 'include!("sub/x.in");\n',
        "not a pointer": 'let include = 1;\n#[path_like = "../gen/x"]\nmod m;\n',
    }.items():
        assert not graded("src/a.rs", text), f"src/ must pass: {name}"
    assert graded("tests/t.rs", 'include!("../common/x.in");\n') and not graded("tests/t.rs", 'include!("common/x.in");\n'), "a test file names only graded files"
    assert not graded("tests/t.rs", '#[path = "../src/m.rs"]\nmod m;\n'), "a test file may name a src file"
    linked_diff = mk(("src/link.rs", ["../gen/x.in"]), links=("src/link.rs",))
    assert added_line_violations(linked_diff, denied, {"src/link.rs": "../gen/x.in"}.get), "a symlink out of src/ is refused"
    assert not added_line_violations(mk(("src/link.rs", ["sub/x.rs"]), links=("src/link.rs",)), denied, {"src/link.rs": "sub/x.rs"}.get)

    for path in ("gen/m.rs", "build.rs", "crates/foo/src/lib.rs", "src/a.rs"):
        for text in ("#[allow(clippy::too_many_arguments)]\nfn f() {}\n", "#[expect(clippy::unwrap_used)]\nfn f() {}\n"):
            assert graded(path, text), f"{path} is product code and gets the src rule"
    assert not graded("tests/t.rs", "#[allow(clippy::too_many_arguments)]\nfn f() {}\n") and not graded("benches/b.rs", "#[expect(clippy::unwrap_used)]\nfn f() {}\n")

    for kind in ("const _: () = {", "static S: () = {", "pub(crate) const _: () = {"):
        assert graded("tests/t.rs", f"#[expect(clippy::as_conversions)]\n{kind}\n    impl S {{ fn a() {{}} }}\n}};\n"), f"an expect on a whole `{kind}` block is refused"
    assert not graded("tests/t.rs", "#[expect(clippy::as_conversions)]\nconst X: u8 = 1;\n#[expect(clippy::as_conversions)]\nstatic Y: u8 = 2;\n"), "an expect on a plain const or static stays"

    for name, text in {
        "matcher capture": "macro_rules! m { ($($(#[$doc:meta])* $v:ident),+) => {}; }\n",
        "cfg in a matcher": "macro_rules! m { ($(#[cfg($($g:tt)*)])? $k:ident) => {}; }\n",
        "cfg in a transcriber": "macro_rules! m { ($($g:tt)*) => { $(#[cfg($($g)*)])? fn f() {} }; }\n",
        "doc forwarded": "macro_rules! m { ($d:expr) => { #[doc = $d] fn f() {} }; }\n",
        "field named include": "struct F { include: Vec<String> }\nfn f(include: Vec<String>) { assert_eq!(include, vec![]); }\n",
        "callback macro": "macro_rules! m { ($cb:ident) => { $cb! { [] a, b } }; }\n",
        "plain const array": "const X: [u8; 2] = [1, 2];\nconst F: fn(u8) -> u8 = id;\n",
    }.items():
        assert not graded("tests/t.rs", text) and not graded("src/a.rs", text), f"must pass: {name}"
    assert not graded("tests/t.rs", "#[expect(clippy::as_conversions)]\nconst _: () = unsafe { call() };\n"), "an unsafe const initializer that defines no item is one site"
    for name, text in {
        "include renamed": "use core::include as x;\nx!(\"a.rs\");\n",
        "include renamed in a group": "use core::{include as x};\n",
        "include through a macro variable": "macro_rules! m { ($i:ident) => { $i!(\"a.rs\"); }; }\nm!(include);\n",
    }.items():
        assert graded("src/a.rs", text) and graded("tests/t.rs", text), f"must be refused: {name}"
    for name, text in {
        "const array holding an item": "#[expect(clippy::as_conversions)]\nconst _: [(); 1] = [{\n    impl S { fn a() {} }\n    ()\n}];\n",
        "unsafe const block": "#[expect(clippy::as_conversions)]\nconst _: () = unsafe {\n    impl S { fn a() {} }\n};\n",
        "static holding a named fn": "#[expect(clippy::as_conversions)]\nstatic S: () = ({ fn inner() {} });\n",
    }.items():
        assert graded("tests/t.rs", text), f"an expect on a whole initializer holding an item is refused: {name}"

    for path, line in (
        (".github/workflows/ci.yml", "          RUSTFLAGS: -Aclippy::as_conversions"),
        (".github/workflows/ci.yml", "          RUSTFLAGS: >-"),
        (".github/workflows/ci.yml", '          CARGO_ENCODED_RUSTFLAGS: "-A\\x1fclippy::as_conversions"'),
        (".github/workflows/ci.yml", "      - run: cargo clippy -- -D warnings --force-warn clippy::x"),
        (".github/workflows/ci.yml", "      - run: cargo clippy --config dev/lint.toml --all-targets"),
        (".github/workflows/ci.yml", "      - run: cargo clippy -- -A  clippy::x"),
        ("Makefile", "\tcargo clippy -- -A clippy::as_conversions"),
        ("Makefile", "\tcargo clippy -- --cap-lints allow"),
        ("Makefile", "\tCLIPPY_CONF_DIR=dev/clippy cargo clippy"),
        ("dev/pytools/x.py", "env['RUSTDOCFLAGS'] = flags"),
        ("dev/pytools/x.py", "env['CLIPPY_CONF_DIR'] = d"),
        (".githooks/pre-commit", "cargo clippy -- --warn clippy::all"),
        (".cargo/config.toml", "[env]"),
        (".cargo/config", "anything"),
        (".cargo/mutants.toml", 'rustflags = "x"'),
        ("clippy.toml", "allow-dbg-in-tests = true"),
        ("dev/clippy/clippy.toml", "x = 1"),
        (".clippy.toml", "x = 1"),
    ):
        assert lint_config_line(path, line), f"{path}: {line!r} touches lint config"
    for path, line in (
        (".github/workflows/ci.yml", "      - run: cargo clippy --all-targets -- -D warnings"),
        ("Makefile", "\tcargo run -- run --config rivet.yaml"),
        ("Makefile", "\tls -A"),
        (".cargo/mutants.toml", 'exclude_re = ["x"]'),
        ("dev/pytools/x.py", "print('hello')"),
        ("src/a.rs", "let rustflags = 1;"),
        ("docs/x.md", "set RUSTFLAGS here"),
        ("tests/t.rs", "-A clippy::x"),
    ):
        assert not lint_config_line(path, line), f"{path}: {line!r} is not lint config"
    cfg_diff = "+++ b/.cargo/config.toml\n@@ -0,0 +1,1 @@\n+[build]\n+++ b/Makefile\n@@ -0,0 +1,1 @@\n+\tcargo clippy -- --cap-lints allow\n"
    assert lint_config_verdict("+++ b/src/a.rs\n@@ -0,0 +1,1 @@\n+x\n", None)[0] == "PASS"
    assert lint_config_verdict(cfg_diff, None)[0] == "DECLARE" and lint_config_verdict(cfg_diff, "nothing here\n")[0] == "FAIL"
    declared = "## Lint config changed:\n- .cargo/config.toml: names the shared target dir for the runner\n- Makefile: the docs build caps lints\n\n## Other\n"
    assert lint_config_verdict(cfg_diff, declared)[0] == "PASS"
    assert lint_config_verdict(cfg_diff, "Lint config changed:\n- .cargo/config.toml: names the shared target dir for the runner\n")[1].startswith("not declared: Makefile")
    assert lint_config_verdict(cfg_diff, "## Lint config changed:\n- .cargo/config.toml\n- Makefile: why\n")[0] == "FAIL", "a bare path is not a reason"
    assert lint_config_verdict(cfg_diff, "## Other\n- .cargo/config.toml: names the target dir\n- Makefile: caps lints for docs\n")[0] == "FAIL", "only the named section declares"

    yml, mk_file = ".github/workflows/ci.yml", "Makefile"
    for name, path, rows_ in (
        ("-A then a tab", yml, ["      - run: cargo clippy -- -A\tclippy::as_conversions"]),
        ("quoted pair", yml, ['      - run: cargo clippy -- "-A" "clippy::as_conversions"']),
        ("quote inside the flag", yml, ['      - run: cargo clippy -- -A"clippy::as_conversions"']),
        ("crate-attr", mk_file, ["\tcargo +nightly clippy -- -Zcrate-attr=allow(clippy::as_conversions)"]),
        ("cap-lints", mk_file, ["\tcargo clippy -- --cap-lints warn"]),
        ("rustc wrapper", yml, ["          RUSTC_WRAPPER: dev/wrap"]),
        ("rustc workspace wrapper", mk_file, ["\tRUSTC_WORKSPACE_WRAPPER=dev/wrap cargo clippy --all-targets"]),
        ("continue-on-error", yml, ["        continue-on-error: true"]),
        ("clippy || true", yml, ["      - run: cargo clippy --all-targets -- -D warnings || true"]),
        ("clippy without --all-targets", yml, ["      - run: cargo clippy --lib -- -D warnings"]),
        ("crate_attr with an underscore", mk_file, ["\tcargo +nightly clippy --all-targets -- -Zcrate_attr=allow(clippy::as_conversions)"]),
        ("-Z crate_attr", mk_file, ["\tcargo +nightly clippy --all-targets -- -Z crate_attr=allow(clippy::as_conversions)"]),
        ("clippy || :", yml, ["      - run: cargo clippy --all-targets -- -D warnings || :"]),
        ("clippy || echo", yml, ["      - run: cargo clippy --all-targets -- -D warnings || echo ignored"]),
        ("a global option before clippy", yml, ["      - run: cargo --locked clippy --lib -- -D warnings"]),
        ("a shell comment naming --all-targets", yml, ["      - run: cargo clippy --lib -- -D warnings # --all-targets"]),
        ("--all-targets of another command", mk_file, ["\tcargo clippy --lib && cargo build --all-targets"]),
        ("continuation", mk_file, ["\tcargo clippy --all-targets -- -A \\", "\t  clippy::as_conversions"]),
        ("folded value", yml, ["          run: cargo clippy --all-targets -- -A", "            clippy::as_conversions"]),
    ):
        assert lint_config_verdict(mk((path, rows_)), None)[0] == "DECLARE", f"a clippy run narrowed as `{name}` must be declared"
    for name, path, rows_ in (
        ("ls -A", mk_file, ["\tls -A"]),
        ("all targets", yml, ["      - run: cargo clippy --all-targets -- -D warnings"]),
        ("rm || true", mk_file, ["\trm -rf target/x || true"]),
        ("a global option with all targets", yml, ["      - run: cargo --locked clippy --all-targets -- -D warnings"]),
        ("a comment after all targets", yml, ["      - run: cargo clippy --all-targets -- -D warnings # keep"]),
        ("echo of another command", mk_file, ["\tcargo build --lib || echo skipped"]),
        ("a clippy path with ::", mk_file, ["\tcargo clippy --all-targets -- -D clippy::all || exit 1"]),
        ("two flags on separate lines", mk_file, ["\tcargo build \\", "\t  --release"]),
    ):
        assert lint_config_verdict(mk((path, rows_)), None)[0] == "PASS", f"a near miss passes: {name}"

    toml_diff = mk(("clippy.toml", ["allow-dbg-in-tests = true"]))
    both_diff = mk(("clippy.toml", ["x = 1"]), ("Makefile", ["\tcargo clippy -- --cap-lints warn"]))
    why = "allows dbg in the tests crate"
    for name, body in {
        "html comment": f"<!--\nLint config changed:\n- clippy.toml: {why}\n-->\n",
        "one-line html comment": f"<!-- Lint config changed:\n- clippy.toml: {why} -->\n",
        "backup name": f"Lint config changed:\n- clippy.toml.bak: {why}\n",
        "other directory": f"Lint config changed:\n- dev/clippy.toml: {why}\n",
    }.items():
        assert lint_config_verdict(toml_diff, body)[0] == "FAIL", f"the declaration must be refused: {name}"
    assert lint_config_verdict(both_diff, "Lint config changed:\n- clippy.toml, Makefile: both relax the doc build lints\n")[0] == "FAIL", "one file per line"
    assert lint_config_verdict(both_diff, f"Lint config changed:\n- clippy.toml: {why}\n- Makefile: the doc build caps lints\n")[0] == "PASS"
    assert lint_config_verdict(toml_diff, f"Lint config changed:\n- `clippy.toml`: {why}\n")[0] == "PASS"

    spaced, _ = real({"tests/a b.rs": "const CEILING: usize = 3;\n"}, lambda r, g: Path(r, "tests/c.rs").write_text("fn c() {}\n"))
    with mock.patch.object(sys.modules[__name__], "ROOT", Path(spaced)):
        assert unmarked_pins() == ["tests/a b.rs:1: const CEILING: usize = 3;"], "a path with a space is read whole"
    shutil.rmtree(spaced)

    deny = '[lints.clippy]\nunwrap_used = "deny"\nas_conversions = {level = "forbid", priority = 1}\ntodo = "deny"\n'
    pkg = '[package]\nname = "a"\n'
    base = {"Cargo.toml": pkg + deny, "scenarios/Cargo.toml": pkg}

    def vs(root: str, extra: dict[str, str] | None = None, was: dict[str, str] | None = None) -> list[str]:
        """The manifest verdicts for a head tree with this root, optional further manifests and optional extra base manifests."""
        return lint_table_violations({**base, **(was or {})}, {"Cargo.toml": root, "scenarios/Cargo.toml": pkg, **(extra or {})})

    assert lint_table(pkg + deny, pkg + deny) == {"unwrap_used": [("deny", 0)], "as_conversions": [("forbid", 1)], "todo": [("deny", 0)]}
    assert vs(pkg + deny) == [] and vs(pkg + deny + 'dbg_macro = "warn"\n') == [], "a lint the base never denied may be written at any level; a member that never denied stays"
    assert vs(pkg + deny.replace('"deny"', '"forbid"')) == []
    for mutant in (
        deny.replace('unwrap_used = "deny"', 'unwrap_used = "warn"'),
        deny.replace('todo = "deny"', 'todo = "allow"'),
        deny.replace('todo = "deny"\n', ""),
        deny.replace('{level = "forbid"', '{level = "allow"'),
        deny.replace("[lints.clippy]", "[lints.rust]"),
        deny + 'as-conversions = {level = "allow", priority = 1}\n',
    ):
        assert vs(pkg + mutant), f"a lowered level must be found: {mutant!r}"
    assert vs(pkg + deny + 'as-conversions = {level = "allow", priority = 1}\n') == ["Cargo.toml lowers the denied clippy lint as_conversions"], "hyphens are underscores"

    groups = deny + 'restriction = {level = "allow", priority = 1}\n'
    for mutant in (groups, deny + 'restriction = "allow"\n', deny + 'pedantic = "warn"\n', deny + 'all = "warn"\n'):
        assert vs(pkg + mutant), f"a group that overrides a denied lint must be found: {mutant!r}"
    assert "restriction" in vs(pkg + groups)[0]
    for fine in (deny, deny + 'pedantic = {level = "warn", priority = -1}\n', deny + 'restriction = "deny"\n', deny + 'all = {level = "allow", priority = -1}\n'):
        assert not vs(pkg + fine), f"a group below the denied lints is fine: {fine!r}"
    assert vs(pkg + deny.replace('todo = "deny"', 'todo = "warn"')) == ["Cargo.toml lowers the denied clippy lint todo"]
    assert not vs(pkg + deny + '[workspace.lints.clippy]\nrestriction = "warn"\n'), "[workspace.lints] applies only where a package inherits it"
    inherit = pkg + '[lints]\nworkspace = true\n[workspace.lints.clippy]\nunwrap_used = "deny"\nas_conversions = "forbid"\ntodo = "deny"\n'
    assert vs(inherit) == [] and vs(inherit.replace('todo = "deny"', 'todo = "allow"')) == ["Cargo.toml lowers the denied clippy lint todo"]
    assert vs(pkg + deny, {"crates/new/Cargo.toml": pkg}) == [f"crates/new/Cargo.toml is a new package that does not deny the clippy lint {n}" for n in ("as_conversions", "todo", "unwrap_used")]
    assert vs(inherit, {"crates/new/Cargo.toml": pkg + "[lints]\nworkspace = true\n"}) == []
    assert vs(pkg + deny, {"crates/new/Cargo.toml": pkg + deny.replace('unwrap_used = "deny"', 'unwrap_used = "allow"')}) == ["crates/new/Cargo.toml is a new package that does not deny the clippy lint unwrap_used"]
    assert vs(pkg + deny, {"m/Cargo.toml": pkg + deny.replace('todo = "deny"', 'todo = "warn"')}, was={"m/Cargo.toml": pkg + deny}) == ["m/Cargo.toml lowers the denied clippy lint todo"]
    assert vs(pkg + deny, {"v/Cargo.toml": '[workspace]\nmembers = []\n'}) == [], "a manifest with no package holds no code"
    escape = '[lints.rust]\nrenamed_and_removed_lints = "allow"\n'
    assert vs(pkg + deny + escape) == ["Cargo.toml sets renamed_and_removed_lints to allow, which lets a lint be switched off under a renamed name"]
    assert vs(pkg + deny + escape.replace("allow", "warn")) == [] and vs(pkg + deny, {"scenarios/Cargo.toml": pkg + escape})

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
    assert len(undeclared(up, sec("- silent +5 (2026-11-27): a sibling entry"))) == 1, "a declared +5 over a raise of 1 is not the raise"
    assert len(undeclared(up, sec("- silent 39 -> 44 (2026-11-27): a sibling entry"))) == 1, "a target above the measured value is not the raise"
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
        offline_suite=lambda out: ("PASS", "stub"), named_cells_verdict=lambda: ("PASS", "stub"), clippy=lambda *a: ("PASS", "stub"), secrets_tree=lambda: ("PASS", "stub"),
        target_dir=lambda: Path(tempfile.gettempdir()) / "pr-ready-self-test-none", print_rows=lambda title, rows: None,
        branch_rows=lambda base, body, expiry, title=None: graded.append(expiry) or [],
    )
    with mock.patch.multiple(me, **stubs), tempfile.NamedTemporaryFile("w", suffix=".md") as body:
        run_local(argparse.Namespace(body=None, fast=True, base="origin/main", jobs=1))
        run_ci(argparse.Namespace(body=body.name, event=None, base="origin/main"))
    assert graded == [True, False], f"make pr-ready grades a passed review date, the CI job does not: {graded}"
    asked = []
    with mock.patch.object(review_dates, "tree_problems", lambda root, today, expiry: asked.append(expiry) or ([], "stub")):
        names = [r[0] for r in branch_rows("HEAD", None, expiry=True)]
    assert "review dates" in names and asked == [True], f"the branch rules carry the review-dates row, graded as asked: {names} {asked}"

    seam = ["crates/rivet-source-mysql/src/mysql/arrow_convert.rs", "tests/a.rs"]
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
    was, now = ({"src/a.rs": f'fn f() {{ warn!("the slot {{}} {end}"); }}'}.get for end in ("is gone", "was dropped"))
    for name, changed, text, want in (
        ("a claim the diff contradicts", ["src/a.rs"], "No user-visible change.", "FAIL"),
        ("the same diff with its entry", ["src/a.rs", "changelog.d/a.md"], "No user-visible change beyond the entry.", "N/A"),
        ("the same diff beside a README edit", ["src/a.rs", "changelog.d/README.md"], "No user-visible change.", "FAIL"),
        ("no claim", ["src/a.rs"], "## Why\n", "N/A"),
        ("no body", ["src/a.rs"], None, "N/A"),
    ):
        got = no_change_verdict(changed, text, lambda p: was(p, ""), lambda p: now(p, ""))
        assert got[0] == want, (name, got)
    assert no_change_verdict(["src/a.rs"], "No user-visible change.", lambda p: was(p, ""), lambda p: was(p, ""))[0] == "PASS"
    assert changelog_verdict(["src/a.rs"], log, log, None)[0] == "DECLARE"
    assert changelog_verdict(["src/a.rs", "changelog.d/fix-a.md"], log, log, "## Why\n")[0] == "PASS"
    assert changelog_verdict(["src/a.rs", "changelog.d/README.md"], log, log, "## Why\n")[0] == "FAIL", "the README is not a fragment"
    head = f"{seam_map.HEADER}\n{seam_map.SEPARATOR}\n"
    row = "| a concern | `src/sql/dialect.rs`: `SqlEngine`; `tests/live/x.rs`: `x`; `docs/seams.yaml`: `seams` | a copy | ADR-0042 | product |\n"
    docs = f"# D\n\n## Seam map\n{head}{row}\n## Enforcement\nx\n"
    more = docs.replace(row, row + "| b concern | `src/engine.rs`: `SourceType` | a copy | ADR-0042 | product |\n")
    step, code = "harness: one dialect (ADR-0042 D5)", ["src/sql/dialect.rs", "tests/a.rs"]
    here = {"src/sql/dialect.rs", "src/load/mod.rs", "ADR-0003", "ADR-0007", "ADR-0042", "ADR-0043", "ADR-0044"}.__contains__

    def sm(title: str, base: str, now: str, body: str | None = "") -> str:
        return seam_map_verdict(code, title, base, now, body, here)[0]

    def kept(base: str, now: str, body: str | None = "", defines: Callable[[str, str], bool] = lambda path, item: False,
             at_base: Callable[[str, str], bool] = lambda path, item: False) -> str:
        return seam_map_kept_verdict(base, now, body, here, defines, at_base)[0]

    assert sm("fix: a bug", docs, docs) == "N/A", "a title with no ADR step is not graded"
    for spelled in ("ADR-42 x", "adr-0042 x", "ADR 0042 x", "ADR_0042 x", "ADR\u20110042 x", "ADR\u20130043 x", "(ADR-0043 H1)", "ADR-0044 x", "ADR #42 x",
                    "ADR.0042 x", "ADR:42 x", "ADR/42 x", "AD\u200bR-0042 x", "ADR\u00ad-0042 x", "A\u2060DR\ufeff-42 x", "ADR - 42", "ADR\u00a0#\u00a042",
                    "ADRs 0042", "ADR's 0042", "ADR\u22120042", "ADR(42)", "ADR[0042]", "ADR\u03010042", "AD\u0301R-0042", "ADR\uff0d\uff10\uff10\uff14\uff12", "notes (ADR 0042)"):
        assert adr_step(spelled), f"{spelled!r} names an ADR step"
        assert sm(spelled, docs, docs) == "FAIL", f"{spelled!r} must be graded"
    assert adr_step("ADR-0044 x") == "ADR-0044" and adr_step("ADR #7") == "ADR-0007", "any ADR number is a step"
    for other in ("MADR-0042", "x-adr-1", "my_adr 1", "caf\u00e9adr 1", "notes adr 2026-12-12", "adrenaline 5", "ADR", "an adr is a record", "fix: a bug", "bump adr 3 deps",
                  "bump adr-3 deps", "adr_0042 note", "ADR-2026 plan", "ADR 2026-12", "ADR 2026-12-12", "adr 1st", "ADR 1st", "ADR 12345", "ADR #0", "adr-00042 x"):
        assert adr_step(other, here) is None and sm(other, docs, docs) == "N/A", f"{other!r} names no ADR step"
    for ungraded in ("ADR=42", "ADR+42", "ADR\u00b70042", "ADR*42", "ADR~42", "ADR|42", "\u0410DR-0042", "AD\u0420-0042", "\u0391DR-0042", "ADR\u200b\u00b70042"):
        assert adr_step(ungraded, here) is None, f"{ungraded!r} is an escape the title rule accepts as not graded"
    assert adr_step("adr-0042 x", here) == "ADR-0042", "a lower-case token counts in the explicit four-digit form"
    for refused in ("ADR-0099 x", "adr-0099 x", "ADR-0000 x", "ADR-00042 x", "ADR-00420 x", "ADR-0042x", "ADR-3rd"):
        try:
            adr_step(refused, here)
        except AdrTitleError as why:
            assert "retitle" in str(why), f"{refused!r} is refused with its remedy"
            assert sm(refused, docs, docs) == "FAIL", f"{refused!r} is refused, never passed"
            continue
        raise AssertionError(f"{refused!r} claims to be an ADR number that is not one and must be refused")
    assert seam_map_verdict(["docs/a.md", "tests/offline/z.rs"], step, docs, docs, "", here)[0] == "N/A", "a path the map neither names nor sits beside is not graded"
    for graded in ("tests/live/other.rs", "docs/seams.yaml", "src/sql/other.rs", "docs/adr/0044-x.md", "tests/offline_suite.rs"):
        assert seam_map_verdict([graded], step, docs, docs, "", here)[0] == "FAIL", f"{graded} is a path the map names, sits beside or grades"
    assert seam_map_verdict(["src/pipeline/job.rs"], step, more, more, "", here)[0] == "FAIL", "a map that names a file of src/ grades all of src/"
    assert sm(step, docs, docs, "## Why\n") == "FAIL", "an ADR step on mapped paths that leaves the map and says nothing must fail"
    assert sm(step, docs, docs, None) == "DECLARE", "make pr-ready without --body asks"
    assert sm(step, docs, more) == "PASS", "a changed map row passes"
    assert sm(step, docs, docs.replace("x\n", "y\n")) == "FAIL", "a change outside the map section is not a map change"
    spaced = docs.replace("| a concern |", "|  a   concern  |").replace("`SqlEngine`; ", "`SqlEngine`;   ")
    assert sm(step, docs, spaced) == "FAIL", "a whitespace-only edit of a row is not a map change"
    assert sm(step, docs, docs.replace("a copy", "a second copy")) == "PASS", "a changed cell is a map change"
    assert sm(step, docs, docs.replace(head, "| x |\n")) == "FAIL", "a head map the reader refuses fails the step"
    assert sm(step, docs, docs + "\n## Seam map\n") == "FAIL", "a second Seam map section fails the step"
    assert sm(step, docs, f"<!--\n{docs}\n-->\n") == "FAIL", "a map wrapped in a comment is no map at the head"
    unchanged = "Seam map: unchanged (the `src/sql/dialect.rs` row already names it)"
    assert sm(step, docs, docs, unchanged) == "PASS"
    assert sm(step, docs, docs, "Seam map: unchanged (ADR-0042 holds it: the dialect (D5) row names it)") == "PASS", "a reason may hold parentheses and name an ADR"
    for thin in ("none", "x y z", "lorem ipsum dolor", "none of this", "the dialect row already names it", "see src/nowhere/at/all.rs", "ADR-0099 holds it", "2026 12 12", "n/a, tbd, none", "../src/sql/dialect.rs"):
        assert sm(step, docs, docs, f"Seam map: unchanged ({thin})") == "FAIL", f"{thin!r} names no place the repository holds"
    assert sm(step, docs, docs, f"<!-- {unchanged} -->") == "FAIL", "the template comment is not a declaration"
    fenced = f"```\n{unchanged}\n```\n"
    assert sm(step, docs, docs, fenced) == "FAIL", "a line inside a fence is an example, not a declaration"
    assert sm(step, docs, docs, f"~~~\n{unchanged}\n") == "FAIL", "an unclosed fence runs to the end"
    assert sm(step, docs, docs, f"{fenced}\n{unchanged}\n") == "PASS", "a declaration after a fence counts"
    assert sm(step, docs, docs, f"```\n<!--\n```\n\n{unchanged}\n") == "PASS", "a fence holding a comment opener does not swallow the declaration after it"
    for hidden in (f"    {unchanged}\n", f"\t{unchanged}\n", f"> {unchanged}\n", f"- {unchanged}\n", f"text\n{unchanged}\n", f" {unchanged}\n",
                   f"<pre>\n{unchanged}\n</pre>\n", f"<details>\n{unchanged}\n</details>\n", f"<DETAILS><summary>s</summary>\n{unchanged}\n</DETAILS>\n", f"<pre>\n{unchanged}\n",
                   f"<div hidden>\n{unchanged}\n</div>\n", f"<code>\n{unchanged}\n</code>\n", f"<sub>x\n{unchanged}\n</sub>\n", f"<div hidden>\n\n{unchanged}\n\n</div>\n",
                   f"<span\nstyle='display:none'>\n\n{unchanged}\n"):
        assert sm(step, docs, docs, hidden) == "FAIL", f"{hidden!r} is not a top-level paragraph line of the author"
    for hidden_html in (f"<?php\n{unchanged}\n?>\n", f"<![CDATA[\n{unchanged}\n]]>\n", f"<!DOCTYPE x\n{unchanged}\n>\n", f"<?x\n\n{unchanged}\n",
                        f"<?php\n\n{unchanged}\n\n?>\n", f"<![CDATA[\n\n{unchanged}\n\n]]>\n", f"<!DOCTYPE x\n\n{unchanged}\n\n>\n"):
        assert sm(step, docs, docs, hidden_html) == "FAIL", f"{hidden_html!r} shows as nothing"
    assert sm(step, docs, docs, f"<?php ?>\n\n{unchanged}\n") == "PASS", "a closed processing instruction hides only itself"
    for generic in ("Vec<u8>", "Option<String>", "Result<Vec<u8>, E>", "Box<dyn Seam>", "HashMap<K, V>", "Cow<'a, str>"):
        assert sm(step, docs, docs, f"The seam returns {generic} and more.\n\n{unchanged}\n") == "PASS", f"an unbackticked {generic} is no HTML element and hides no declaration"
        assert sm(step, docs, docs, f"{generic}\n\n{unchanged}\n") == "PASS", f"a paragraph starting with an unbackticked {generic} hides no declaration"
    with tempfile.TemporaryDirectory() as t:
        root = Path(t)
        for cmd in (["init", "-q"], ["config", "user.email", "t@t"], ["config", "user.name", "t"]):
            git(*cmd, cwd=root)
        (root / "docs/adr").mkdir(parents=True)
        (root / "docs/adr/0042-x.md").write_text("x\n")
        (root / "src").mkdir()
        (root / "src/a.rs").write_text("x\n")
        (root / "target/debug").mkdir(parents=True)
        (root / "ignored.rs").write_text("x\n")
        git("add", "docs", "src", cwd=root)
        for ref in ("src/a.rs", "src", "src/", "docs/adr", "ADR-0042"):
            assert repo_holds(ref, root), f"{ref} is tracked"
        for ref in ("target", "target/debug", "ignored.rs", "src/b.rs", "ADR-0043", "../src/a.rs"):
            assert not repo_holds(ref, root), f"{ref} is not tracked, though it may exist on this disk"
    for shown in (f"<pre>x</pre>\n\n{unchanged}\n", f"## Seam map\n{unchanged}\n", f"a paragraph\n\n{unchanged}\nmore of the paragraph\n", f"<br>\n\n{unchanged}\n", f"use `<div>` here\n\n{unchanged}\n",
                  f"<b>x</b>\n\n{unchanged}\n", f"<img src='x'/>\n\n{unchanged}\n"):
        assert sm(step, docs, docs, shown) == "PASS", f"{shown!r} is a top-level paragraph line of the author"

    keep = f"# D\n\n## Seam map\n{head}| load | `src/load/mod.rs`: `TargetLoader`, `run_load` | a loop | ADR-0035 | product |\n{row}\n## Enforcement\nx\n"
    without = keep.replace("| load | `src/load/mod.rs`: `TargetLoader`, `run_load` | a loop | ADR-0035 | product |\n", "")
    gone = "Seam map: removed load (the load seam moved to `src/load/mod.rs`)"
    assert kept(keep, keep) == "PASS", "an untouched map is kept"
    assert kept("# D\n", "# D\n") == "N/A", "a tree with no map has nothing to keep"
    assert kept("# D\n", keep) == "PASS", "the first map has nothing to lose"
    assert kept(keep, without) == "FAIL", "a deleted row with no declaration fails"
    assert kept(keep, without, None) == "DECLARE", "make pr-ready without --body asks"
    assert kept(keep, "# D\n") == "FAIL", "a deleted section removes every row"
    assert kept(keep, f"<!--\n{keep}\n-->\n") == "FAIL", "a map hidden in a comment removes every row"
    assert kept(keep, without, gone) == "PASS", "a declared removal passes"
    assert kept(keep, without, gone.replace("removed load", "removed other")) == "FAIL", "a declaration names the concern"
    for thin in ("moved", "n/a tbd none", "x y z", "lorem ipsum dolor", "none of this", "the load seam moved to the new crate", "moved to src/nowhere/at/all.rs"):
        assert kept(keep, without, f"Seam map: removed load ({thin})") == "FAIL", f"{thin!r} names no place the repository holds"
    assert kept(keep, without, f"```\n{gone}\n```\n") == "FAIL", "a fenced line is an example"
    assert kept(keep, without, f"<pre>\n{gone}\n</pre>") == "FAIL", "a pre block is not the author's own line"
    assert kept(keep, without, f"<div hidden>\n{gone}\n</div>") == "FAIL", "a hidden element is not the author's own line"
    assert kept(keep, without, f"    {gone}") == "FAIL", "an indented code block is not the author's own line"
    assert kept(keep, without, "Seam map: removed load (the load (and run) seam moved to ADR-0042)") == "PASS", "a reason may hold parentheses"
    assert kept(keep, keep.replace("| load |", "| load a warehouse target |")) == "FAIL", "a reworded concern is a removal"
    assert kept(keep, keep.replace("`src/load/mod.rs`", "`src/load/moved.rs`")) == "PASS", "a row whose items moved to another path is kept"
    def old_holds(path: str, item: str) -> bool:
        return (path, item) == ("src/load/mod.rs", "TargetLoader")

    moved_over = keep.replace("`src/load/mod.rs`", "`src/load/moved.rs`")
    assert kept(keep, moved_over, defines=old_holds) == "FAIL", "an item moved to a path while the old path still defines it is a removal"
    assert kept(keep, moved_over, defines=old_holds, body="Seam map: removed load (the target is a new definition in `src/load/mod.rs`)") == "PASS", "that removal can be declared"
    assert kept(keep, moved_over, defines=lambda path, item: False) == "PASS", "a true move: the old path no longer defines the item"
    assert kept(keep, moved_over, at_base=lambda path, item: path == "src/load/moved.rs") == "FAIL", "an item the new path already defined at the merge base is a repoint"
    assert kept(keep, moved_over, at_base=lambda path, item: path == "src/load/moved.rs", body="Seam map: removed load (the target is a new definition in `src/load/mod.rs`)") == "PASS", "that repoint can be declared"
    for at_new, want in (("pub struct TargetLoader;\n", "FAIL"), ("pub struct Other;\n", "PASS")):
        with seam_map.git_pair({"src/load/mod.rs": "pub struct TargetLoader;\npub fn run_load() {}\n", "src/load/moved.rs": at_new},
                               {"src/load/mod.rs": "pub struct Left;\n", "src/load/moved.rs": "pub struct TargetLoader;\npub fn run_load() {}\n"}) as (tree, mb):
            verdict = seam_map_kept_verdict(keep, moved_over, "", here, seam_map.defines_in(tree, "HEAD"), seam_map.defines_in(tree, mb))[0]
            assert verdict == want, f"on git trees a new path that held {at_new!r} at the merge base: {want}"
    elsewhere = keep.replace("`src/load/mod.rs`: `TargetLoader`, `run_load`", "`src/error.rs`: `ExitClass`, `ExitClass::stop_rank`")
    assert kept(keep, elsewhere) == "FAIL", "a concern kept over another seam is a removal"
    absorbed = without.replace(row, row.replace("`seams`", "`seams`; `src/load/mod.rs`: `TargetLoader`, `run_load`"))
    assert kept(keep, absorbed) == "FAIL", "a row absorbed into an unrelated row is a removal"
    shrunk = keep.replace("`TargetLoader`, `run_load`", "`run_load`")
    assert kept(keep, shrunk) == "FAIL", "a row that lost an item is a removal"
    assert kept(keep, without.replace(f"{row}\n## Enforcement", f"{row}| other | `src/load/mod.rs`: `run_load` | a loop | ADR-0035 | product |\n\n## Enforcement")) == "FAIL", "a new row taking one item does not stand in for a removed row"
    assert kept(keep, keep + "\n## Seam map\n") == "FAIL", "a map the reader refuses fails the row"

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
