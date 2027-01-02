"""A fix cell must fail on the previous release.

A live cell that a `fix` commit added or edited, and that passes on the release
WITHOUT the fix, does not see the defect it was written for: it would have been
green before the fix and it will be green after a regression.

The set is derived, never listed: every `fix…` commit since the baseline's tag
(the tag is the downloaded binary's own `--version`) that touches `src/`, and in
it every `#[test]` of `tests/live/` whose text is new or changed. A pull request is one commit however it was
merged: a squash, or a merge commit read against its first parent and named by the title in its body, whose branch
commits then count no more on their own. Each is run
through the downloaded previous-release binary (`RIVET_BIN_OVERRIDE`) and must
FAIL there. One that passes is a VACUOUS FIX CELL and fails the stage, unless
GREEN_ON_PREV names it with a reason. `open_defect_*` cells are known_red's.

The cells run on the SQLite state only: the previous binary must neither migrate
nor be refused by the gate's Postgres state. A cell that needs one self-skips
there; it then runs once more with that state and a `rivet` that only fails. Green there, it never starts the binary,
so no release can turn it red: it is no fix cell and its commit needs another. Red there, it runs on the previous
release over an empty state database made for it; where none can be made, it stays SKIP with its reason.

A `fix` commit touching `src/` that credits no live cell (its test is a lib test, or the cell changed only
through a helper) proves nothing on the previous release: it is NOT PROVEN and fails the stage unless NO_LIVE_CELL
names the test that sees its defect, with a dated reason; that row is a SKIP, never a PASS.
A selection on the command line that matches no fix cell fails, naming what it did not match.

A test that names its fix in its docstring, `Fix cell of #1935.`, is a cell of the commit that landed that pull
request, whenever the test was written. The docstring is the test's own or that of the shared body it calls directly;
`Fix cell of #1959 (mysql, oracle).` keeps the tests of those engines; of a `state_cells!` pair the SQLite one is the
cell. A number that no commit carries, or a marker no test comes from, fails the derivation. A cell credited only by
its marker that skips itself proves nothing: its commit stays NOT PROVEN.

A fix commit that rewrote many cells mechanically (a port-env rename) credits
every body it changed; FIX_SCOPE names, per commit, the one pattern of cells that
commit is the fix for. A cell that fails on the previous release only because its
stand was down (a `RIVET-STAND-DOWN` panic, or the stand watchdog's
verdict over its run) is NOT PROVEN: INFRA, so the gate is NOT GRADED; bring the stand up and run it again.

Each ledger entry is keyed by its fix commit. When the baseline moves to the next release the tag moves with it:
the set starts again from the fixes made after that release, and an entry whose commit is in the new tag's history
is inert (its fix shipped), never red. An entry whose commit is after the tag but touches nothing is STALE.

    RIVET_PREV_RELEASE_BIN=<old rivet> python3 -m dev.release_oracle.fix_cells [cell ...]
    python3 -m dev.release_oracle.fix_cells --self-test
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

from dev.pytools.workspace import is_product, product_src

from . import stand_health
from .core import HOSTED, ROOT, Ledger, SkipCause, isolate_state_db, run

__all__ = ["verify_fix_cells", "GREEN_ON_PREV", "FIX_SCOPE", "NO_LIVE_CELL"]

SCEN = "fix_cells"
V = TypeVar("V")
GIT = "/usr/bin/git" if Path("/usr/bin/git").exists() else "git"
FIX = re.compile(r"fix[(:!]")
SQUASHED = re.compile(r"\(#(\d+)\)$")
MERGED = re.compile(r"Merge pull request #(\d+) from ")
TEST = re.compile(r"^#\[test\]\n(?:#\[[^\n]*\n)*(?:pub )?fn (\w+)\(\) \{\n(.*?)^\}", re.M | re.S)
MARK = re.compile(r"Fix cell of ((?:#\d+(?:, )?)+)(?: \(([a-z, ]+)\))?\.")
DOCUMENTED = re.compile(r"((?:^///[^\n]*\n)+)(?:^#\[[^\n]*\n)*(?:pub(?:\([^)]*\))? )?fn (\w+)\(", re.M)
STATE_FN = re.compile(r"^fn (\w+)\(state: &StateCell\) \{\n(.*?)^\}", re.M | re.S)
#: Fix cell allowed to pass on the previous release → (its fix commit, reason). Shrink-only.
GREEN_ON_PREV: dict[str, tuple[str, str]] = {  # ratchet-pin: fix-cells-green-on-previous-release (review 2027-02-01) strings
}  # ratchet-pin: end
#: Fix commit (short sha) → pattern of the only cells it is the fix for, with its reason. Shrink-only.
FIX_SCOPE: dict[str, tuple[str, str]] = {
    "a9f3aee7": (r"(sql|oracle)$", "2027-01-01: #2122 keeps a NUL of a text key in the PostgreSQL state; 0.35.0 stores a MongoDB key without one, and a PostgreSQL text holds none, so its cell guards the new escape; measured on 0.35.0; closes when the baseline moves past 0.35.0"),
    "ee41f400": (r"^(?!a_silent_read_ends_only_with_its_server_mongo$)", "2027-01-01: #2135 ends the wait for a silent server; the MongoDB driver of 0.35.0 ends it already; measured on 0.35.0; closes when the baseline moves past 0.35.0"),
    "82a3f6dc": (r"^(?!quality_gate_fails_a_short_mongo_parallel_export$)", "2027-01-01: #2150 fails a run whose end is not stored, and its commit edits the rig of one quality-gate cell, which 0.35.0 passes too; measured on 0.35.0; closes when the baseline moves past 0.35.0"),
    "8824ccd3": (r"^(?!mssql_check_still_types_|the_axes_come_from_the_code$)", "2027-01-01: #2152 moves the fixture of one type-report cell, which 0.35.0 passes too, and edits the list of an in-process cell that never runs the baseline binary; measured on 0.35.0; closes when the baseline moves past 0.35.0"),
    "8ff90743": (r"^(?!incremental_database_differs_only_in_case_(mssql|oracle)$)", "2027-01-02: #2183 binds progress to the database; 0.35.0 tells two names that differ in case apart on SQL Server and Oracle already; measured on 0.35.0; approved by the owner 2027-01-02; closes when the baseline moves past 0.35.0"),
    "41eeb5ee": (r"^(?!mongo_cdc_crash_after_the_checkpoint_still_delivers_every_change$|mongo_cdc_resumes_from_an_event_of_a_collection_no_longer_captured$)", "2027-01-02: #2189 delivers a change made during a MongoDB run; two of its cells guard a resume 0.35.0 does right; measured on 0.35.0; approved by the owner 2027-01-02; closes when the baseline moves past 0.35.0"),
    "86fc48d5": (r"^(?!(an_oracle_number_infinity_is_refused_by_code_and_to_char_delivers_the_server_text|oracle_cdc_a_number_infinity_is_refused_by_code)$)", "2027-01-02: #2231 names an infinity; 0.35.0 refuses an Oracle NUMBER infinity already; measured on 0.35.0; approved by the owner 2027-01-02; closes when the baseline moves past 0.35.0"),
    "18be5dbb": (r"^(?!(postgres|mysql|mssql|oracle|mongo)_cdc_whose_lease_nobody_took_goes_on$)", "2027-01-02: #2230 stops a stream that lost its lease; a stream whose lease nobody took goes on in 0.35.0 too; measured on 0.35.0; approved by the owner 2027-01-02; closes when the baseline moves past 0.35.0"),
    "0163944e": (r"^(?!a_run_again_delivers_what_a_lost_store_cut_off_(postgres|mysql|mssql|oracle)$)", "2027-01-02: #2206 rewrites hints; the hint to run again after a lost store holds in 0.35.0 too; measured on 0.35.0; approved by the owner 2027-01-02; closes when the baseline moves past 0.35.0"),
    "ec22d456": (r"^(?!a_live_run_keeps_its_upload_and_delivers$)", "2027-01-02: #2197 aborts an upload nobody finished; 0.35.0 aborts none, so a live run keeps its own; measured on 0.35.0; approved by the owner 2027-01-02; closes when the baseline moves past 0.35.0"),
}
#: Fix commit (short sha) → (a test that sees its defect, reason) for a fix that credits no live cell. Shrink-only.
NO_LIVE_CELL: dict[str, tuple[str, str]] = {}


def git(*args: str) -> str:
    """git's stdout; a failing git is an error, never an empty answer."""
    return subprocess.run([GIT, *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout


def is_ancestor(sha: str, tag: str) -> bool:
    """True when commit `sha` is in the history of `tag`; an unknown commit is not."""
    return subprocess.run([GIT, "merge-base", "--is-ancestor", sha, tag], cwd=ROOT, capture_output=True).returncode == 0


def unshipped(ledger: dict[str, V], sha_of: Callable[[str, V], str], tag: str, ancestor: Callable[[str, str], bool] = is_ancestor) -> dict[str, V]:
    """`ledger` without the entries whose fix commit is in `tag`: that fix shipped, so the entry has done its job."""
    return {k: v for k, v in ledger.items() if not ancestor(sha_of(k, v), tag)}


def active_ledgers(tag: str, ancestor: Callable[[str, str], bool] = is_ancestor, ledgers: tuple[dict, dict, dict] | None = None) -> tuple[dict[str, str], dict[str, tuple[str, str]], dict[str, tuple[str, str]]]:
    """GREEN_ON_PREV (cell → reason), FIX_SCOPE and NO_LIVE_CELL cut to the fixes made after `tag`."""
    green, scope, nolive = ledgers or (GREEN_ON_PREV, FIX_SCOPE, NO_LIVE_CELL)
    kept = unshipped(green, lambda _, v: v[0], tag, ancestor)
    return {cell: why for cell, (_, why) in kept.items()}, unshipped(scope, lambda k, _: k, tag, ancestor), unshipped(nolive, lambda k, _: k, tag, ancestor)


def prev_tag(prev: Path) -> str:
    """The release tag of the baseline binary, from its own `--version`."""
    said = run([str(prev), "--version"]).stdout
    m = re.search(r"\b(\d+\.\d+\.\d+)\b", said)
    if not m:
        raise ValueError(f"{prev} --version printed no x.y.z: {said!r}")
    return f"v{m.group(1)}"


def tests_in(text: str) -> dict[str, str]:
    """Bare name → body of every top-level `#[test] fn name()` in a Rust file."""
    return dict(TEST.findall(text))


def touched(before: str, after: str) -> set[str]:
    """The tests of `after` that `before` does not have, or has with another body."""
    was = tests_in(before)
    return {name for name, body in tests_in(after).items() if was.get(name) != body}


def product_fix(subject: str, files: list[str], roots: tuple[str, ...]) -> bool:
    """True for a `fix` commit that touches a file under any product source root."""
    return bool(FIX.match(subject)) and any(is_product(f, roots) for f in files)


def landed(subject: str, body: str = "") -> tuple[int, str]:
    """(PR number, title) of the pull request a commit lands, by a squash subject ending in `(#N)` or GitHub's merge subject with the title first in `body`; number 0 and the subject for any other commit."""
    if m := MERGED.match(subject):
        return int(m.group(1)), f"{(body.strip().splitlines() or [subject])[0]} (#{m.group(1)})"
    m = SQUASHED.search(subject)
    return (int(m.group(1)) if m else 0), subject


def units(log: list[tuple[str, list[str], str, str]], between: Callable[[str, str], list[str]]) -> list[tuple[str, str]]:
    """(sha, title) of every change in `log` rows of (sha, parents, subject, body): each landed pull request once, and each plain commit no merged pull request brought; `between` lists the commits of its second argument that its first lacks."""
    inner = {c for _, parents, subject, body in log if len(parents) > 1 and landed(subject, body)[0] for c in between(parents[0], parents[1])}
    return [(sha, landed(subject, body)[1]) for sha, parents, subject, body in log
            if landed(subject, body)[0] or (len(parents) < 2 and sha not in inner)]


def fixes(tag: str) -> list[tuple[str, str, list[str]]]:
    """(full sha, subject, files) of every `fix` change since `tag` that touches a workspace member's `src/`."""
    out, roots = [], product_src(ROOT)
    rows = [r.strip("\n").split("\x02") for r in git("log", "--reverse", "--format=%H%x02%P%x02%s%x02%b%x03", f"{tag}..HEAD").split("\x03") if r.strip()]
    log = [(sha, parents.split(), subject, body) for sha, parents, subject, body in rows]
    for sha, subject in units(log, lambda old, new: git("rev-list", f"{old}..{new}").split()):
        if FIX.match(subject) and product_fix(subject, files := git("diff", "--name-only", f"{sha}^1", sha).split(), roots):
            out.append((sha, subject, files))
    return out


def credited(fixed: list[tuple[str, str, list[str]]]) -> list[tuple[str, str, str]]:
    """(full sha, subject, cell) for every live test the `fixed` commits added or edited."""
    out = []
    for sha, subject, files in fixed:
        for f in files:
            if f.startswith("tests/live/") and f.endswith(".rs"):
                before = subprocess.run([GIT, "show", f"{sha}^:{f}"], cwd=ROOT, capture_output=True, text=True).stdout
                out += [(sha, subject, name) for name in sorted(touched(before, git("show", f"{sha}:{f}")))]
    return out


def runnable(text: str) -> dict[str, str]:
    """[`tests_in`] and the SQLite half of every `state_cells!(fn name)` of a Rust file, by the name nextest gives it."""
    paired = set(re.findall(r"^state_cells!\(fn (\w+)\);", text, re.M))
    return tests_in(text) | {f"{name}::sqlite": body for name, body in STATE_FN.findall(text) if name in paired}


def marks_in(text: str) -> list[tuple[int, str, list[str]]]:
    """(PR number, marked fn, cells) of every `Fix cell of #N` in a Rust file: the cells are the marked test, or the tests that call the marked body."""
    out, tests = [], runnable(text)
    for doc, fn in DOCUMENTED.findall(text):
        for numbers, engines in MARK.findall(doc):
            cells = [n for n, body in tests.items() if n.split("::")[0] == fn or re.search(rf"\b{fn}\(", body)]
            if engines:
                cells = [n for n in cells if n.split("::")[0].endswith(tuple(f"_{e}" for e in engines.split(", ")))]
            out += [(int(n), fn, sorted(cells)) for n in re.findall(r"\d+", numbers)]
    return out


def marked(fixed: list[tuple[str, str, list[str]]], marks: list[tuple[int, str, list[str]]], subjects: list[str]) -> list[tuple[str, str, str]]:
    """(full sha, subject, cell) for every test a marker gives to one of the `fixed` commits; a marker for no commit of `subjects`, or with no cell, is a ValueError."""
    known, by_number = {landed(s)[0] for s in subjects}, {landed(subject)[0]: (sha, subject) for sha, subject, _ in fixed}
    wrong = [f"`Fix cell of #{n}` on {fn} names no commit" for n, fn, _ in marks if n not in known]
    wrong += [f"`Fix cell of #{n}` on {fn} reaches no live test" for n, fn, cells in marks if not cells]
    if wrong:
        raise ValueError("; ".join(wrong))
    return [(*by_number[n], cell) for n, _, cells in marks if n in by_number for cell in cells]


def bare_name(name: str) -> str:
    """nextest's `module::cell` without the module; the half of a `state_cells!` pair stays."""
    return re.sub(r"^.*?::(?=\w+(::(sqlite|postgres))?$)", "", name)


def live_texts() -> list[str]:
    """The text of every file of tests/live."""
    return [f.read_text() for f in sorted((ROOT / "tests" / "live").glob("*.rs"))]


def scoped(sha: str, name: str, scope: dict[str, tuple[str, str]]) -> bool:
    """False when `scope` names `sha` and `name` is not among the cells that commit is the fix for."""
    return all(re.search(pat, name) for known, (pat, _) in scope.items() if sha.startswith(known))


def live_cells(seen: list[tuple[str, str, str]], scope: dict[str, tuple[str, str]] | None = None) -> list[tuple[str, str, str]]:
    """The `seen` credits that are in scope, still in tests/live, and not an open defect's."""
    scope = FIX_SCOPE if scope is None else scope
    now = {n for text in live_texts() for n in runnable(text)}
    return [(sha, subject, name) for sha, subject, name in seen
            if scoped(sha, name, scope) and name in now and not name.startswith("open_defect_")]


def fix_cells(seen: list[tuple[str, str, str]], scope: dict[str, tuple[str, str]] | None = None) -> dict[str, str]:
    """Bare cell name → the `fix` commit that added or edited it (the last one wins)."""
    return {name: f"{sha[:8]} {subject}" for sha, subject, name in live_cells(seen, scope)}


def derive(tag: str) -> tuple[list, list, dict, dict, dict, dict[str, str]]:
    """(fix commits, credited cells, GREEN_ON_PREV, FIX_SCOPE, NO_LIVE_CELL, cells) since `tag`: what the stage runs and the stand preflight asks servers for."""
    fixed = fixes(tag)
    edited = credited(fixed)
    by_mark = marked(fixed, [m for text in live_texts() for m in marks_in(text)], git("log", "--format=%s", "HEAD").splitlines())
    seen = edited + [c for c in by_mark if c not in edited]
    green, scope, nolive = active_ledgers(tag)
    return fixed, seen, green, scope, nolive, fix_cells(seen, scope)


def proving(kept: list[tuple[str, str, str]], edited: list[tuple[str, str, str]], skipped: set[str]) -> list[tuple[str, str, str]]:
    """`kept` without the credits that only a marker gives and whose cell skipped itself."""
    return [c for c in kept if c in edited or c[2] not in skipped]


def uncelled(fixed: list[tuple[str, str, list[str]]], kept: list[tuple[str, str, str]]) -> list[tuple[str, str]]:
    """(sha, subject) of every `fixed` commit that has no cell among `kept`."""
    has = {sha for sha, _, _ in kept}
    return [(sha, subject) for sha, subject, _ in fixed if sha not in has]


def test_fns() -> set[str]:
    """Every `fn name(` under src/, crates/ and tests/."""
    return {n for d in ("src", "crates", "tests") for f in (ROOT / d).rglob("*.rs") for n in re.findall(r"\bfn (\w+)\(", f.read_text())}


def grade_uncelled(missing: list[tuple[str, str]], ledger: dict[str, tuple[str, str]], fns: set[str], tag: str) -> list[tuple[str, str, str]]:
    """(status, id, line) per fix commit with no live cell and per ledger entry that no such commit uses."""
    rows = []
    for sha, subject in missing:
        known = next((k for k in ledger if sha.startswith(k)), None)
        if known is None:
            rows.append(("FAIL", sha[:8], f"NOT PROVEN: {subject} touches src/ and credits no live cell, so nothing of it runs on {tag}. "
                         "Edit the live #[test] it is the fix for, or name the test that sees its defect in fix_cells.NO_LIVE_CELL"))
        elif ledger[known][0] not in fns:
            rows.append(("FAIL", sha[:8], f"NOT PROVEN: NO_LIVE_CELL names {ledger[known][0]}, which no file under src/ or tests/ defines"))
        else:
            rows.append(("SKIP", sha[:8], f"NOT RUN on {tag}: {subject} credits no live cell; its test is {ledger[known][0]} ({ledger[known][1]})"))
    used = {k for k in ledger for sha, _ in missing if sha.startswith(k)}
    rows += [("FAIL", k, f"STALE: no fix commit since {tag} lacks a live cell under it; remove it from NO_LIVE_CELL") for k in sorted(set(ledger) - used)]
    return rows


def select(cells: dict[str, str], allowed: dict[str, str], only: list[str] | None) -> tuple[dict[str, str], dict[str, str], list[str]]:
    """`cells` and `allowed` cut to the names in `only`, and the names in `only` that are in neither."""
    if not only:
        return cells, allowed, []
    return ({c: w for c, w in cells.items() if c in only}, {c: w for c, w in allowed.items() if c in only},
            sorted(n for n in set(only) if n not in cells and n not in allowed))


def placed(cells: dict[str, str], part: str | None, table: list[tuple[str, str, str]]) -> dict[str, str]:
    """The `cells` that the live-test `table` places in `part`; all of them when None, and one the table lacks is hosted."""
    places = {name: place for _, name, place in table}
    return {c: w for c, w in cells.items() if part is None or places.get(c, HOSTED) == part}


def stale_scope(seen: list[tuple[str, str, str]], scope: dict[str, tuple[str, str]]) -> list[str]:
    """FIX_SCOPE entries whose commit is not in `seen`, or whose pattern keeps none of its cells or drops none."""
    rows = []
    for known, (pat, _) in sorted(scope.items()):
        names = [n for sha, _, n in seen if sha.startswith(known)]
        if not any(re.search(pat, n) for n in names) or all(re.search(pat, n) for n in names):
            rows.append(known)
    return rows


def grade(cells: dict[str, str], verdicts: dict[str, str], skipped: dict[str, str], allowed: dict[str, str],
          tag: str, panics: dict[str, str] | None = None, stand: stand_health.StandVerdict = stand_health.ALIVE) -> list[tuple[str, str, str]]:
    """(status, cell, line) per fix cell and per ledger entry; `verdicts` is bare name → nextest status on `tag`, `panics` its first panic line, `stand` the watchdog's verdict over the run."""
    panics = panics or {}
    rows = []
    for cell, why in sorted(cells.items()):
        verdict = verdicts.get(cell)
        if cell in skipped:
            rows.append(("SKIP", cell, f"NOT GRADED on {tag}: self-skipped there ({skipped[cell]})"))
        elif verdict not in ("PASS", "LEAK") and not (seen := stand_health.classify([stand_health.from_text(panics.get(cell, "")), stand])).alive:
            rows.append(("INFRA", cell, f"NOT PROVEN: red on {tag} only because its stand was {seen.kind.value} ({seen.reason}); "
                         "bring the stand up and run it again"))
        elif verdict is None:
            rows.append(("FAIL", cell, f"NOT RUN on {tag}: nextest gave no verdict ({why})"))
        elif verdict in ("PASS", "LEAK"):
            if cell in allowed:
                rows.append(("PASS", cell, f"green on {tag}, allowed: {allowed[cell]}"))
            else:
                rows.append(("FAIL", cell, f"VACUOUS FIX CELL: passes on {tag}, the release without the fix ({why}). "
                             "Make it fail there, or give its reason in fix_cells.GREEN_ON_PREV"))
        elif cell in allowed:
            rows.append(("FAIL", cell, f"STALE: red on {tag} and listed in GREEN_ON_PREV; remove the entry"))
        else:
            rows.append(("PASS", cell, f"red on {tag}, as its fix requires ({why})"))
    for cell in sorted(set(allowed) - set(cells)):
        rows.append(("FAIL", cell, f"STALE: no fix commit since {tag} touches it; remove it from GREEN_ON_PREV"))
    return rows


def alone_again(first: tuple[dict, dict, dict], leg: Callable[[str], tuple[dict, dict, dict]]) -> tuple[dict, dict, dict]:
    """(verdicts, self-skips, panics) of `first`, with each cell that asked to run alone taken from a second `leg`."""
    verdicts, skipped, panics = first
    owed = sorted(n for n, why in skipped.items() if "RIVET_TEST_EXCLUSIVE" in why)
    if not owed:
        return first
    v2, s2, p2 = leg(" | ".join(f"test(={n})" for n in owed))
    return ({n: v for n, v in verdicts.items() if n not in owed} | v2,
            {n: w for n, w in skipped.items() if n not in owed} | s2, panics | p2)


def in_process(skipped: dict[str, str], leg: Callable[[str], tuple[dict, dict, dict]]) -> set[str]:
    """The cells that skipped for want of a Postgres state and pass a second `leg`, whose `rivet` only fails: they never start the binary."""
    owed = sorted(n for n, why in skipped.items() if "RIVET_TEST_STATE_URL" in why)
    if not owed:
        return set()
    verdicts, skips, _ = leg(" | ".join(f"test(={n})" for n in owed))
    return {n for n in owed if verdicts.get(n) in ("PASS", "LEAK") and n not in skips}


def with_own_state(first: tuple[dict, dict, dict], inside: set[str], leg: Callable[[str], tuple[dict, dict, dict]]) -> tuple[dict, dict, dict]:
    """(verdicts, self-skips, panics) of `first`, with each cell that skipped for want of a Postgres state, and is not `inside`, taken from a second `leg`."""
    verdicts, skipped, panics = first
    owed = sorted(n for n, why in skipped.items() if "RIVET_TEST_STATE_URL" in why and n not in inside)
    if not owed:
        return first
    v2, s2, p2 = leg(" | ".join(f"test(={n})" for n in owed))
    return ({n: v for n, v in verdicts.items() if n not in owed} | v2, {n: w for n, w in skipped.items() if n not in owed} | s2, panics | p2)


def failing_rivet(at: Path) -> Path:
    """A `rivet` in the directory `at` that exits 97 whatever it is asked."""
    at.mkdir(parents=True, exist_ok=True)
    stub = at / "rivet"
    stub.write_text("#!/bin/sh\nexit 97\n")
    stub.chmod(0o755)
    return stub


def verify_fix_cells(led: Ledger, only: list[str] | None = None, part: str | None = None) -> None:
    """Run the fix cells since the baseline's tag that `part` holds (all when None) through the baseline binary, one ledger row per cell; the rows with no cell are the hosted part's."""
    from .regression import _require_prev_binary
    from .live_modules import EXCLUSIVE_ENV, live_test_table
    from .scenarios import nextest_live, work_dir
    led.phase("fix cells · each must fail on the previous release")
    prev = _require_prev_binary(led, "all", "-", SCEN, "-", "fix cells")
    if prev is None:
        return
    try:
        tag = prev_tag(prev)
        fixed, seen, green, scope, nolive, cells = derive(tag)
    except (ValueError, subprocess.CalledProcessError) as e:
        led.failed("all", "-", SCEN, "-", f"fix cells: the set could not be derived: {e}", getattr(e, "stderr", "") or "")
        return
    cells, allowed, unmatched = select(cells, green, only)
    every, cells = cells, placed(cells, part, live_test_table())
    rest = part in (None, HOSTED) and not only
    allowed = {c: w for c, w in allowed.items() if c in cells or (part in (None, HOSTED) and c not in every)}
    if unmatched:
        led.failed("all", "-", SCEN, "-", f"fix cells: the selection names no fix cell since {tag}: {', '.join(unmatched)}")
    if not cells:
        n = len(git("log", "--no-merges", "--format=%h", f"{tag}..HEAD").split())
        if every:
            led.passed("all", "-", SCEN, "-", f"fix cells: none of the {len(every)} since {tag} needs the {part} part")
        elif not unmatched:
            led.passed("all", "-", SCEN, "-", f"fix cells: no fix commit among the {n} since {tag} adds or edits a live cell")
        verdicts, skipped, panics, inside = {}, {}, {}, set()
    else:
        since = stand_health.BOOK.mark()
        env = {"RIVET_BIN": str(prev), "RIVET_BIN_OVERRIDE": str(prev),
               "RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": "", "RIVET_TEST_STATE_URL": ""}

        def leg(log: str, expr: str, extra: dict[str, str], threads: int | None) -> tuple[dict, dict, dict]:
            """One nextest leg over the baseline binary: (verdicts, self-skips, panics)."""
            got, _, skips, first = nextest_live(work_dir() / log, expr, env=env | extra, threads=threads)
            return got, skips, first

        verdicts, skipped, panics = alone_again(
            leg("fix_cells_prev.log", "test(/::(" + "|".join(sorted(cells)) + ")$/)", {}, None),
            lambda expr: leg("fix_cells_prev_alone.log", expr, EXCLUSIVE_ENV, 1))
        state = os.environ.get("RIVET_GATE_STATE_URL") or os.environ.get("RIVET_TEST_STATE_URL")
        stub = str(failing_rivet(work_dir() / "fix_cells_no_rivet"))
        inside = in_process(skipped if state else {}, lambda expr: leg(
            "fix_cells_in_process.log", expr, {"RIVET_BIN": stub, "RIVET_BIN_OVERRIDE": stub, "RIVET_TEST_STATE_URL": state}, None))
        if own := state and isolate_state_db(state, f"fix_cells_{os.getpid()}"):
            verdicts, skipped, panics = with_own_state((verdicts, skipped, panics), inside, lambda expr: leg(
                "fix_cells_own_state.log", expr, {"RIVET_TEST_STATE_URL": own}, None))

    def bare(d: dict[str, str]) -> dict[str, str]:
        """`d` keyed by the bare cell name."""
        return {bare_name(name): v for name, v in d.items()}

    no_binary = {bare_name(n) for n in inside}
    for cell in sorted(no_binary):
        led.skipped("all", "-", SCEN, cell, f"fix cell · {cell} — NO FIX CELL: it passes with a rivet that only fails, so it never starts the binary "
                    f"({cells.pop(cell)})", cause=SkipCause.DESIGN)
    record = {"PASS": led.passed, "FAIL": led.failed, "INFRA": led.ungraded}
    stand = stand_health.judge("", since) if cells else stand_health.ALIVE
    for status, cell, line in grade(cells, bare(verdicts), bare(skipped), allowed, tag, bare(panics), stand):
        if status == "SKIP":
            led.skipped("all", "-", SCEN, cell, f"fix cell · {cell} — {line}", cause=SkipCause.ENV)
        else:
            record[status]("all", "-", SCEN, "-", f"fix cell · {cell} — {line}")
    for known in [] if not rest else stale_scope(seen, scope):
        led.failed("all", "-", SCEN, "-", f"fix scope · {known} — STALE: its commit is not among the fixes since {tag}, "
                   "or its pattern no longer separates the cells it credits; remove it from FIX_SCOPE")
    kept = [c for c in proving(live_cells(seen, scope), credited(fixed), set(bare(skipped))) if c[2] not in no_binary]
    for status, sha, line in [] if not rest else grade_uncelled(uncelled(fixed, kept), nolive, test_fns(), tag):
        if status == "SKIP":
            led.skipped("all", "-", SCEN, sha, f"fix commit · {sha} — {line}", cause=SkipCause.DESIGN)
        else:
            led.failed("all", "-", SCEN, "-", f"fix commit · {sha} — {line}")


def _a_merged_pull_request_is_one_change() -> None:
    """A pull request counts once by its title, squashed or merged; its branch commits do not, a commit of no pull request and a squash that a merge brought do."""
    log = [("s1", ["p"], "fix(a): squashed (#1)", ""), ("b1", ["s1"], "fix: first try", ""), ("b2", ["b1", "s1"], "Merge branch 'main' into x", ""),
           ("m2", ["s1", "b2"], "Merge pull request #2 from o/x", "fix(b): merged\n\nbody"), ("s3", ["s1"], "fix(c): of main (#3)", ""),
           ("m4", ["m2", "s3"], "Merge pull request #4 from o/main", "Merge main"), ("m5", ["m4", "b5"], "fix(d): merged under its title (#5)", ""),
           ("b5", ["m4"], "fix: inner", ""), ("w1", ["m5"], "fix: not in a pull request yet", "")]
    brought = {("s1", "b2"): ["b1", "b2"], ("m2", "s3"): ["s3"], ("m4", "b5"): ["b5"]}
    got = units(log, lambda old, new: brought[old, new])
    assert got == [("s1", "fix(a): squashed (#1)"), ("m2", "fix(b): merged (#2)"), ("s3", "fix(c): of main (#3)"), ("m4", "Merge main (#4)"),
                   ("m5", "fix(d): merged under its title (#5)"), ("w1", "fix: not in a pull request yet")], got
    fixed = [(sha, title, []) for sha, title in got if FIX.match(title)]
    subjects = [subject for _, _, subject, _ in log]
    assert marked(fixed, [(2, "f", ["cell"])], subjects) == [("m2", "fix(b): merged (#2)", "cell")]
    assert marked(fixed, [(4, "f", ["cell"])], subjects) == [], "a pull request that is no fix gets no cell"
    try:
        marked(fixed, [(6, "f", ["cell"])], subjects)
    except ValueError as e:
        assert "#6" in str(e) and "names no commit" in str(e), e
    else:
        raise AssertionError("a marker of a number that nothing landed must fail the derivation")


def _self_test() -> None:
    """The derivation and the grade on fixtures: a vacuous fix cell is the one row that fails."""
    before = '#[test]\n#[ignore = "live"]\nfn kept() {\n    a();\n}\n\n#[test]\nfn edited() {\n    assert!(x);\n}\n\nfn helper() {\n}\n'
    after = before.replace("assert!(x);", "assert_eq!(x, 1);") + '\n#[test]\n#[ignore = "live"]\npub fn added() {\n    if a {\n        b();\n    }\n}\n'
    assert set(tests_in(after)) == {"kept", "edited", "added"}, tests_in(after)
    assert touched(before, after) == {"edited", "added"} and touched("", before) == {"kept", "edited"}
    roots = product_src(ROOT)
    assert all(product_fix("fix(state): x", [f"{r}a.rs"], roots) for r in roots) and "crates/rivet-state/src/" in roots, roots
    assert not product_fix("fix(state): x", ["tests/a.rs", "docs/a.md"], roots) and not product_fix("docs: x", ["src/a.rs"], roots)
    assert FIX.match("fix(cdc): x") and FIX.match("fix: x") and not FIX.match("fixture: x") and not FIX.match("test(fix): x")
    _a_merged_pull_request_is_one_change()
    cells = {"red": "a1 fix(x): one", "green": "a1 fix(x): one", "control": "b2 fix(y): two", "skipped": "b2 fix(y): two", "gone": "b2 fix(y): two"}
    on_prev = {"red": "FAIL", "green": "PASS", "control": "LEAK", "skipped": "PASS"}
    rows = {c: (s, line) for s, c, line in grade(cells, on_prev, {"skipped": "no RIVET_TEST_STATE_URL"}, {"control": "a control"}, "v1.2.3")}
    assert rows["red"][0] == "PASS" and "red on v1.2.3" in rows["red"][1], rows["red"]
    assert rows["green"][0] == "FAIL" and rows["green"][1].startswith("VACUOUS FIX CELL: passes on v1.2.3"), rows["green"]
    assert rows["control"] == ("PASS", "green on v1.2.3, allowed: a control"), rows["control"]
    assert rows["skipped"] == ("SKIP", "NOT GRADED on v1.2.3: self-skipped there (no RIVET_TEST_STATE_URL)"), rows["skipped"]
    assert rows["gone"][0] == "FAIL" and "no verdict" in rows["gone"][1], rows["gone"]
    stale = grade({"red": "a1 fix"}, {"red": "FAIL"}, {}, {"red": "r", "old": "r"}, "v1.2.3")
    assert [(s, c, line.split(":")[0]) for s, c, line in stale] == [("FAIL", "red", "STALE"), ("FAIL", "old", "STALE")], stale
    down = {"red": "RIVET-STAND-DOWN mongos: live test requires MongoShard reachable on 127.0.0.1:27991."}
    proof = {c: (s, line) for s, c, line in grade({"red": "a1 fix"}, {"red": "FAIL"}, {}, {}, "v1.2.3", down)}
    assert proof["red"][0] == "INFRA" and proof["red"][1].startswith("NOT PROVEN: red on v1.2.3 only because its stand was DOWN"), proof
    watched = stand_health.down("the state DB stopped answering")
    gone = {c: (s, line) for s, c, line in grade({"red": "a1 fix", "ok": "a1 fix"}, {"red": "FAIL", "ok": "PASS"}, {}, {}, "v1.2.3", None, watched)}
    assert gone["red"][0] == "INFRA" and "the state DB stopped answering" in gone["red"][1], "a red that ran while the watchdog said DOWN is the stand's"
    assert gone["ok"][0] == "FAIL", "a pass is a pass, but a fix cell that passes on the previous release is still vacuous"
    unread = grade({"red": "a1 fix"}, {"red": "FAIL"}, {}, {}, "v1.2.3", None, stand_health.unreadable("docker events exited 1"))
    assert unread[0][0] == "INFRA" and "UNREADABLE" in unread[0][2], unread
    assert grade({"red": "a1 fix"}, {}, {}, {}, "v1.2.3", None, watched)[0][0] == "INFRA", "no verdict while the stand is down is the stand's"
    real = {"red": "assertion `left == right` failed: delivered 6 of 10"}
    assert grade({"red": "a1 fix"}, {"red": "FAIL"}, {}, {}, "v1.2.3", real)[0][0] == "PASS"
    scope = {"ab12": (r"^sharded_", "r")}
    assert scoped("ab12cd34", "sharded_a", scope) and not scoped("ab12cd34", "port_env", scope) and scoped("ff00", "port_env", scope)
    seen = [("ab12cd34", "fix: x", "sharded_a"), ("ab12cd34", "fix: x", "port_env")]
    assert stale_scope(seen, scope) == [] and stale_scope(seen[:1], scope) == ["ab12"] and stale_scope(seen[1:], scope) == ["ab12"]
    assert stale_scope([("ff00", "fix: y", "port_env")], scope) == ["ab12"]
    shipped = {"aa11", "bb22"}
    ledger = {"cell_a": ("aa11", "r"), "cell_b": ("cc33", "r")}
    assert unshipped(ledger, lambda _, v: v[0], "v1", lambda sha, tag: sha in shipped) == {"cell_b": ("cc33", "r")}, "a shipped fix leaves the ledger"
    mixed = ({"c1": ("aa11aa11", "r1"), "c2": ("cc33cc33", "r2")}, {"aa11aa11": ("p", "r"), "cc33cc33": ("q", "r")}, {"aa11aa11": ("f", "r"), "cc33cc33": ("g", "r")})
    kept = active_ledgers("v1", lambda sha, tag: sha.startswith("aa11"), mixed)
    assert kept == ({"c2": "r2"}, {"cc33cc33": ("q", "r")}, {"cc33cc33": ("g", "r")}), "every ledger drops the entries of a shipped fix and no other"
    body = "/// A shared body. Fix cell of #7, #8 (red, blue).\nfn shared(k: K) {\n}\n\n"
    wrapper = '#[test]\n#[ignore = "live"]\nfn stem_{0}() {{\n    shared(K::{0});\n}}\n\n'
    paired = "/// Fix cell of #9.\nfn one(state: &StateCell) {\n}\nstate_cells!(fn one);\n\n/// Fix cell of #9.\n#[test]\nfn plain() {\n}\n"
    source = body + "".join(wrapper.format(e) for e in ("green", "red", "blue")) + paired
    marks = marks_in(source)
    pair = ["stem_blue", "stem_red"]
    assert marks == [(7, "shared", pair), (8, "shared", pair), (9, "one", ["one::sqlite"]), (9, "plain", ["plain"])], marks
    ours, all_subjects = [("aa11", "fix: a (#7)", []), ("bb22", "fix: b (#9)", [])], ["fix: a (#7)", "fix: old (#8)", "fix: b (#9)"]
    credits = marked(ours, marks, all_subjects)
    assert credits == [("aa11", "fix: a (#7)", c) for c in pair] + [("bb22", "fix: b (#9)", c) for c in ("one::sqlite", "plain")], "a shipped number credits nothing"
    for bad, why in (((70, "f", ["c"]), "names no commit"), ((7, "f", []), "reaches no live test")):
        try:
            marked(ours, [bad], all_subjects)
        except ValueError as e:
            assert why in str(e), e
        else:
            raise AssertionError(f"a marker that {why} was taken")
    assert [c[2] for c in proving(credits, credits[:1], {"stem_blue", "plain"})] == ["stem_blue", "stem_red", "one::sqlite"], "a marked cell that skips proves nothing"
    assert [bare_name(n) for n in ("m::x", "m::x::sqlite", "a::m::x")] == ["x", "x::sqlite", "x"]
    asked = {"m::a": "run with RIVET_TEST_EXCLUSIVE=1", "m::b": "no server"}
    ran = alone_again(({"m::a": "PASS", "m::b": "PASS", "m::c": "FAIL"}, asked, {"m::c": "p"}), lambda expr: ({"m::a": "FAIL"} if expr == "test(=m::a)" else {}, {}, {"m::a": "q"}))
    assert ran == ({"m::a": "FAIL", "m::b": "PASS", "m::c": "FAIL"}, {"m::b": "no server"}, {"m::a": "q", "m::c": "p"}), ran
    owing = {"m::a": "RIVET_TEST_STATE_URL unset", "m::b": "RIVET_TEST_STATE_URL unset", "m::c": "RIVET_TEST_STATE_URL unset", "m::d": "no server"}
    stubbed = {"test(=m::a) | test(=m::b) | test(=m::c)": ({"m::a": "PASS", "m::b": "FAIL", "m::c": "PASS"}, {"m::c": "no server"}, {})}
    assert in_process(owing, stubbed.__getitem__) == {"m::a"}, "only a cell green beside a failing rivet runs in the test process"
    assert in_process({"m::d": "no server"}, stubbed.__getitem__) == set(), "no cell owes the state, so no leg runs"
    first = ({"m::a": "PASS", "m::b": "PASS", "m::d": "PASS"}, {n: w for n, w in owing.items() if n != "m::c"}, {})
    again = with_own_state(first, {"m::a"}, {"test(=m::b)": ({"m::b": "FAIL"}, {}, {"m::b": "q"})}.__getitem__)
    assert again == ({"m::a": "PASS", "m::d": "PASS", "m::b": "FAIL"}, {"m::a": owing["m::a"], "m::d": "no server"}, {"m::b": "q"}), again
    for text in live_texts():
        read = sum(len(MARK.findall(doc)) for doc, _ in DOCUMENTED.findall(text))
        assert text.count("Fix cell of #") == read, f"{text.count('Fix cell of #')} markers are written and {read} are read"
        assert all(cells for _, _, cells in marks_in(text)), "a marker of tests/live reaches no live test"
    assert is_ancestor("HEAD", "HEAD") and not is_ancestor("0" * 40, "HEAD"), "an unknown commit is never shipped"
    assert all(len(sha) == 8 and why.strip() for sha, why in GREEN_ON_PREV.values()), "a GREEN_ON_PREV entry has no commit or reason"
    assert all(pat and why.strip() for pat, why in FIX_SCOPE.values()), "a FIX_SCOPE entry has no pattern or reason"
    assert all(re.compile(pat) for pat, _ in FIX_SCOPE.values()), "a FIX_SCOPE pattern does not compile"
    here = {n for f in (ROOT / "tests" / "live").glob("*.rs") for n in tests_in(f.read_text())}
    assert len(here) > 1000, f"the test pattern reads {len(here)} live cells: it stopped matching"
    fixed = [("aa11aa11", "fix: a", ["src/a.rs"]), ("bb22bb22", "fix: b", ["src/b.rs"]), ("cc33cc33", "fix: c", ["src/c.rs"])]
    assert uncelled(fixed, [("aa11aa11", "fix: a", "cell_a")]) == [("bb22bb22", "fix: b"), ("cc33cc33", "fix: c")], "a fix with a cell is celled"
    assert uncelled(fixed, []) == [(sha, subject) for sha, subject, _ in fixed], "no cell at all leaves every fix uncelled"
    ledger = {"bb22": ("lib_b", "r"), "cc33": ("gone_fn", "r"), "ee55": ("lib_b", "r")}
    missing = [("bb22bb22", "fix: b"), ("cc33cc33", "fix: c"), ("dd44dd44", "fix: d")]
    credit = {i: (s, line) for s, i, line in grade_uncelled(missing, ledger, {"lib_b"}, "v1.2.3")}
    assert credit["bb22bb22"][0] == "SKIP" and credit["bb22bb22"][1].startswith("NOT RUN on v1.2.3"), credit["bb22bb22"]
    assert credit["cc33cc33"][0] == "FAIL" and "gone_fn" in credit["cc33cc33"][1], "a ledger entry naming no test is not a proof"
    assert credit["dd44dd44"][0] == "FAIL" and credit["dd44dd44"][1].startswith("NOT PROVEN"), "a fix that credits nothing and is not listed fails"
    assert credit["ee55"][0] == "FAIL" and credit["ee55"][1].startswith("STALE"), credit["ee55"]
    assert grade_uncelled([], {}, set(), "v1.2.3") == [], "no uncelled fix and no entry grades nothing"
    kept, free, unmatched = select({"x": "w", "y": "w"}, {"z": "r"}, ["x", "typo", "z"])
    assert (kept, free, unmatched) == ({"x": "w"}, {"z": "r"}, ["typo"]), "a name that is no fix cell is reported"
    assert select({"x": "w"}, {"z": "r"}, None) == ({"x": "w"}, {"z": "r"}, []) and select({"x": "w"}, {}, ["a", "b"])[2] == ["a", "b"]
    table = [("m", "a", HOSTED), ("m", "b", "devbox")]
    split = [placed({"a": "w", "b": "w", "new": "w"}, p, table) for p in (HOSTED, "devbox", "replicas")]
    assert split == [{"a": "w", "new": "w"}, {"b": "w"}, {}] and placed({"b": "w"}, None, table) == {"b": "w"}, "each cell runs in one part, one the table lacks in the hosted one"
    fns = test_fns()
    assert len(fns) > 1000, f"the fn pattern reads {len(fns)} functions: it stopped matching"
    assert all(len(k) == 8 and fn in fns for k, (fn, _) in NO_LIVE_CELL.items()), "a NO_LIVE_CELL entry names no test or a short sha"
    assert all(re.match(r"\d{4}-\d{2}-\d{2}: \S", why) for _, why in NO_LIVE_CELL.values()), "a NO_LIVE_CELL entry has no dated reason"
    print("self-test ok: a fix cell that passes on the previous release fails the stage; a listed control does not")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        _self_test()
        raise SystemExit(0)
    _led = Ledger()
    verify_fix_cells(_led, sys.argv[1:] or None)
    raise SystemExit(_led.report())
