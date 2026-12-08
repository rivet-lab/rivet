#!/usr/bin/env python3
"""Every `#[test]` fn a branch deletes is MAPPED to a successor no weaker than it, or carries a dated waiver.

    migrate_check.py check BASE [--head REV]   MAPPED / WEAKER / MISSING / WAIVED per deleted test; exit 1 on an unwaived WEAKER or MISSING
    migrate_check.py deleted BASE [--head REV] the deleted tests alone, one per line
    migrate_check.py --self-test

A `panic!` or `unwrap_err` counts only in the test's own body: in a helper it is plumbing ("could not spawn"), not a check.
Each helper fn the test reaches counts once, however often it is called.

A test is deleted when BASE has it and HEAD has no test of that path and name. Its successors are the tests of the same
name elsewhere at HEAD and the fns its row in `migrate_map.json` names. Strength is the number of assertion sites the
test reaches, helper fns included (the same two-level walk test_checks.py grades with), in three tiers:
EXACT (`assert_eq!`, `assert_ne!`, `assert!(a == b)`), BOUND (any other non-weak assertion, `panic!`, `unwrap_err`) and
WEAK (`assert!(x.is_ok())`). The successors are MAPPED when, at every tier and above, they reach at least as many as the
deleted test; otherwise WEAKER. No successor at all is MISSING.

This is a count, not a proof of equal meaning. It refuses a deletion that drops assertions or trades `==` for `>=`;
that the survivors fail on the same product defects is graded by running both against the same mutants (docs/mutation-plan.md).

`migrate_map.json`:
  maps     {deleted: "file::fn", to: ["file::fn", ...], date}   the successors of a deleted test
  waivers  {deleted, verdict: WEAKER|MISSING, reason (30+ chars), date, expires}   a typed, dated acceptance; an expired one is void
"""

from __future__ import annotations

import datetime as dt
import io
import json
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

if __package__:
    from . import test_checks as tc
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import test_checks as tc  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
GIT = "/usr/bin/git" if Path("/usr/bin/git").exists() else "git"
LEDGER = ROOT / "dev/pytools/migrate_map.json"
DEPTH = 3
TIERS = ("EXACT", "BOUND", "WEAK")
VERDICTS = ("WEAKER", "MISSING")
PLAIN_ASSERTS = ("assert", "debug_assert", "prop_assert")
COMPARES = re.compile(r"==|!=")
CALLS = re.compile(r"\b([a-z_][a-z0-9_]{3,})\s*(?:::<[^>(]*>)?\s*\(")
ID = re.compile(r"[\w/.\-]+\.rs::\w+")
MAP_KEYS = {"deleted", "to", "date"}
WAIVER_KEYS = {"deleted", "verdict", "reason", "date", "expires"}


class LedgerError(Exception):
    """A malformed row of migrate_map.json."""


def tree_at(rev: str, root: Path = ROOT) -> dict[str, str]:
    """Every Rust file under `src/` and `tests/` at `rev`."""
    p = subprocess.run([GIT, "archive", "--format=tar", rev, "src", "tests"], cwd=root, capture_output=True)
    if p.returncode != 0:
        raise SystemExit(f"git archive {rev} failed: {p.stderr.decode().strip()}")
    out = {}
    with tarfile.open(fileobj=io.BytesIO(p.stdout)) as tar:
        for m in tar.getmembers():
            if m.isfile() and m.name.endswith(".rs"):
                f = tar.extractfile(m)
                out[m.name] = f.read().decode("utf-8", "replace") if f else ""
    return out


def tests_of(files: dict[str, str]) -> set[str]:
    """`path::name` of every `#[test]` fn."""
    return {f"{path}::{name}" for path, text in files.items() for name, attrs, _, _ in tc.functions(tc.scrub(text)) if tc.is_test(attrs)}


def tier_counts(body: str, own: bool = False) -> list[int]:
    """[exact, bound, weak] assertion sites written directly in `body`; `panic!` and `unwrap_err` count only in the test's own body."""
    n = [0, 0, 0]
    n[1] += len(tc.STRONG.findall(body)) if own else 0
    for m in tc.ASSERT_OPEN.finditer(body):
        name, first = m.group(1), tc.first_arg(body, m)
        if name not in PLAIN_ASSERTS:
            n[0] += 1
        elif tc.WEAK_ARG.fullmatch(first):
            n[2] += 1
        elif COMPARES.search(first):
            n[0] += 1
        else:
            n[1] += 1
    return n


class Tree:
    """One revision's test code: fn bodies by (file, name) and the helper fns a call can resolve to."""

    def __init__(self, files: dict[str, str]):
        self.per_file, self.local, self.shared = tc.index(files)
        self.bodies = {(path, name): body for path, fns in self.per_file.items() for name, _, body, _ in fns}
        self.tests = tests_of(files)

    def helper(self, path: str, name: str) -> str | None:
        """The one body a call of `name` from `path` means: this file's, else the tree's only one."""
        here = self.local.get((path, name))
        if here:
            return here[0]
        every = self.shared[path.split("/")[0]].get(name, [])
        return every[0] if len(every) == 1 else None

    def strength(self, path: str, name: str) -> list[int]:
        """[exact, bound, weak] sites the fn reaches, every distinct helper fn counted once."""
        body = self.bodies.get((path, name))
        if body is None:
            return [0, 0, 0]
        total, seen, queue = tier_counts(body, own=True), {name}, [(body, 0)]
        while queue:
            text, depth = queue.pop()
            for call in (c for c in CALLS.findall(text) if c not in seen and depth < DEPTH):
                seen.add(call)
                callee = self.helper(path, call)
                if callee is not None:
                    total = [a + b for a, b in zip(total, tier_counts(callee))]
                    queue.append((callee, depth + 1))
        return total


def cumulative(n: list[int]) -> list[int]:
    """Sites at each tier or stronger."""
    return [n[0], n[0] + n[1], n[0] + n[1] + n[2]]


def load_ledger(path: Path = LEDGER, today: dt.date | None = None) -> dict:
    """The ledger parsed and typed; a row of another shape is a LedgerError."""
    doc = json.loads(path.read_text()) if path.exists() else {}
    today = today or dt.date.today()
    if set(doc) - {"maps", "waivers"}:
        raise LedgerError(f"unknown top-level keys {sorted(set(doc) - {'maps', 'waivers'})}")
    for row in doc.get("maps", []):
        if set(row) != MAP_KEYS or not ID.fullmatch(row["deleted"]) or not row["to"] or not all(ID.fullmatch(t) for t in row["to"]):
            raise LedgerError(f"map row must be exactly {sorted(MAP_KEYS)} with `file.rs::fn` ids: {row}")
        dt.date.fromisoformat(row["date"])
    for row in doc.get("waivers", []):
        if set(row) != WAIVER_KEYS or not ID.fullmatch(row["deleted"]) or row["verdict"] not in VERDICTS or len(row["reason"]) < 30:
            raise LedgerError(f"waiver row must be exactly {sorted(WAIVER_KEYS)}, verdict one of {VERDICTS}, a reason of 30+ chars: {row}")
        if not dt.date.fromisoformat(row["date"]) <= today:
            raise LedgerError(f"waiver dated in the future: {row}")
        dt.date.fromisoformat(row["expires"])
    return doc


def judge(old: Tree, new: Tree, deleted: str, ledger: dict, today: dt.date) -> tuple[str, str]:
    """(verdict, detail) of one deleted test: MAPPED, WEAKER or MISSING, then WAIVED(<verdict>) when a live waiver holds it."""
    path, name = deleted.rsplit("::", 1)
    named = [t for row in ledger.get("maps", []) if row["deleted"] == deleted for t in row["to"]]
    same_name = sorted(t for t in new.tests if t.endswith(f"::{name}"))
    found = [t for t in dict.fromkeys(named + same_name) if tuple(t.rsplit("::", 1)) in new.bodies]
    want = cumulative(old.strength(path, name))
    if not found:
        verdict, detail = "MISSING", "no successor: " + (f"{named} not at HEAD" if named else "no map row and no test of that name at HEAD")
    else:
        got = cumulative([sum(c) for c in zip(*(new.strength(*t.rsplit("::", 1)) for t in found))])
        short = [f"{TIERS[i]} {got[i]} < {want[i]}" for i in range(3) if got[i] < want[i]]
        verdict = "WEAKER" if short else "MAPPED"
        detail = f"{', '.join(short)} -> {', '.join(found)}" if short else f"{want} <= {got} -> {', '.join(found)}"
    if verdict != "MAPPED":
        for w in ledger.get("waivers", []):
            if w["deleted"] == deleted and w["verdict"] == verdict and dt.date.fromisoformat(w["expires"]) >= today:
                return f"WAIVED({verdict})", f"{detail}; waived {w['date']} until {w['expires']}: {w['reason']}"
    return verdict, detail


def deleted_tests(old_files: dict[str, str], new_files: dict[str, str]) -> list[str]:
    """Tests of the old tree with no test of that path and name in the new one."""
    return sorted(tests_of(old_files) - tests_of(new_files))


def grade(old_files: dict[str, str], new_files: dict[str, str], ledger: dict, today: dt.date) -> list[tuple[str, str, str]]:
    """(verdict, deleted test, detail) for every deleted test."""
    old, new = Tree(old_files), Tree(new_files)
    judged = [(d, *judge(old, new, d, ledger, today)) for d in sorted(old.tests - new.tests)]
    return [(verdict, d, detail) for d, verdict, detail in judged]


def failing(rows: list[tuple[str, str, str]]) -> list[str]:
    """The deleted tests an unwaived WEAKER or MISSING holds."""
    return [d for v, d, _ in rows if v in VERDICTS]


def run(base: str, head: str, root: Path = ROOT, today: dt.date | None = None) -> list[tuple[str, str, str]]:
    """The rows for the tests deleted between two revisions."""
    today = today or dt.date.today()
    return grade(tree_at(base, root), tree_at(head, root), load_ledger(LEDGER, today), today)


def row(base: str, head: str = "HEAD", root: Path = ROOT) -> tuple[str, str]:
    """(PASS|FAIL, line) for the PR-ready summary."""
    try:
        rows = run(base, head, root)
    except LedgerError as e:
        return "FAIL", f"migrate_map.json: {e}"
    if not rows:
        return "PASS", "no #[test] fn deleted"
    bad = failing(rows)
    counts = ", ".join(f"{sum(1 for v, _, _ in rows if v == k)} {k}" for k in dict.fromkeys(v for v, _, _ in rows))
    if bad:
        return "FAIL", f"{counts}: {', '.join(bad[:4])}: python3 dev/pytools/migrate_check.py check {base}"
    return "PASS", f"{counts}; same-defect parity is graded by the mutants (docs/mutation-plan.md)"


def self_test() -> int:
    """Fixture trees: each verdict, the waiver and its expiry, the ledger types."""
    today = dt.date(2026, 12, 8)
    old = {
        "tests/live/old.rs": "#[test]\nfn pg_crash() { let r = go(); assert_eq!(r.rows, 6); assert_eq!(r.parts, 2); check_state(); }\n"
        "fn check_state() { assert_ne!(cursor(), 0); }\n#[test]\nfn lost() { assert_eq!(1, 1); }\n#[test]\nfn weak_one() { assert_eq!(1, 1); }\n"
        "#[test]\nfn stays() { assert_eq!(1, 1); }\n#[test]\nfn moved_away() { assert_eq!(2, 2); }\n",
    }
    body = "pub fn crash_body() { let r = go(); assert_eq!(r.rows, 6); assert_eq!(r.parts, 2); helper_check(); }\nfn helper_check() { assert_ne!(cursor(), 0); }\n"
    new = {
        "tests/live/new.rs": body + "pub fn bounded() { assert!(go() >= 6); assert_eq!(go(), 2); }\n",
        "tests/live/old.rs": "#[test]\nfn stays() { assert_eq!(1, 1); }\n",
        "tests/live/elsewhere.rs": "#[test]\nfn moved_away() { assert_eq!(2, 2); assert!(true); }\n",
    }

    def maps(*pairs: tuple[str, str]) -> dict:
        return {"maps": [{"deleted": f"tests/live/old.rs::{d}", "to": [f"tests/live/new.rs::{t}"], "date": "2026-12-08"} for d, t in pairs]}

    def verdicts(ledger: dict) -> dict[str, str]:
        return {d.split("::")[1]: v for v, d, _ in grade(old, new, ledger, today)}

    got = verdicts(maps(("pg_crash", "crash_body"), ("weak_one", "bounded")))
    assert got == {"pg_crash": "MAPPED", "lost": "MISSING", "weak_one": "MAPPED", "moved_away": "MAPPED"}, got
    weaker = {"maps": [{"deleted": "tests/live/old.rs::pg_crash", "to": ["tests/live/new.rs::bounded"], "date": "2026-12-08"}]}
    assert verdicts(weaker)["pg_crash"] == "WEAKER", "a `>=` and a missing helper assertion is not the `==` it replaces"
    assert failing(grade(old, new, weaker, today)) == ["tests/live/old.rs::lost", "tests/live/old.rs::pg_crash", "tests/live/old.rs::weak_one"]
    waiver = {"deleted": "tests/live/old.rs::lost", "verdict": "MISSING", "reason": "x" * 30, "date": "2026-12-01", "expires": "2027-02-01"}
    assert verdicts({**weaker, "waivers": [waiver]})["lost"] == "WAIVED(MISSING)"
    assert verdicts({**weaker, "waivers": [{**waiver, "expires": "2026-12-07"}]})["lost"] == "MISSING", "an expired waiver is void"
    assert verdicts({**weaker, "waivers": [{**waiver, "verdict": "WEAKER"}]})["lost"] == "MISSING", "a waiver names the verdict it accepts"
    for bad in (
        {"maps": [{"deleted": "a.rs::t", "to": []}]},
        {"waivers": [{**waiver, "reason": "short"}]},
        {"waivers": [{**waiver, "verdict": "MAPPED"}]},
        {"waivers": [{**waiver, "date": "2027-01-01"}]},
        {"waivers": [{**waiver, "extra": 1}]},
        {"other": []},
    ):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "ledger.json"
            path.write_text(json.dumps(bad))
            try:
                load_ledger(path, today)
            except LedgerError:
                continue
        raise AssertionError(f"ledger accepted {bad}")
    assert tier_counts("assert_eq!(a, b); assert!(a == b); assert!(a >= b); assert!(r.is_ok()); r.unwrap_err();", own=True) == [2, 2, 1]
    assert tier_counts("r.unwrap_err(); panic!();") == [0, 0, 0]
    print("migrate_check self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    if "--self-test" in argv:
        return self_test()
    if len(argv) < 2 or argv[0] not in ("check", "deleted"):
        print(__doc__)
        return 2
    base = argv[1]
    head = argv[argv.index("--head") + 1] if "--head" in argv else "HEAD"
    if argv[0] == "deleted":
        print("\n".join(deleted_tests(tree_at(base), tree_at(head))))
        return 0
    try:
        rows = run(base, head)
    except LedgerError as e:
        print(f"migrate_map.json: {e}", file=sys.stderr)
        return 2
    for verdict, deleted, detail in rows:
        print(f"{verdict:<16} {deleted}  {detail}")
    bad = failing(rows)
    print(f"migrate-check {base}..{head}: {len(rows)} deleted test(s), {len(bad)} unwaived WEAKER/MISSING")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
