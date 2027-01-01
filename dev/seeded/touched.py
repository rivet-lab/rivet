"""The seeds a pull request can break: what the diff since a commit changes of their ledger entries, their plants, their cells and their patches."""

from __future__ import annotations

import re
from bisect import bisect_right
from collections.abc import Mapping, Sequence

import yaml

from dev.release_oracle.core import ROOT
from dev.release_oracle.live_needs import blank, fn_bodies
from dev.seeded.recall import HERE, LIB, SWITCH_SITE, Row, git, patch_files

LEDGER = "dev/seeded/seeds.yaml"
PATCHES = "dev/seeded/"
#: What the library cells are built from and graded by; a diff outside it cannot blind one.
LIBRARY = re.compile(r"^(?:src|crates|\.cargo)/|^Cargo\.(?:toml|lock)$|^build\.rs$|^rust-toolchain|^dev/seeded/")
HUNK = re.compile(r"^@@ -\S+ \+(\d+)(?:,(\d+))? @@", re.M)
FILE = re.compile(r"^\+\+\+ (?:b/(.+)|/dev/null)$", re.M)
ABOVE = re.compile(r"\s*(?:#\[|///)")


def changed_lines(diff: str) -> dict[str, set[int]]:
    """File -> the lines of its new side a zero-context diff changes; a pure deletion counts the lines on both sides of it."""
    out: dict[str, set[int]] = {}
    heads = list(FILE.finditer(diff))
    for head, after in zip(heads, [*heads[1:], None]):
        if not head.group(1):
            continue
        lines = out.setdefault(head.group(1).rstrip("\t"), set())
        for m in HUNK.finditer(diff, head.end(), after.start() if after else len(diff)):
            first, count = int(m[1]), int(m[2] or 1)
            lines.update(range(first, first + count) if count else (first, first + 1))
    return out


def fn_lines(text: str) -> list[tuple[str, int, int]]:
    """Every function of `text` with its first and last line, the attributes and docs above it included."""
    starts = [0, *(m.end() for m in re.finditer("\n", text))]
    rows = text.splitlines()
    out = []
    for m, _, end in fn_bodies(blank(text)):
        first, last = bisect_right(starts, m.start()), bisect_right(starts, end - 1)
        while first > 1 and ABOVE.match(rows[first - 2]):
            first -= 1
        out.append((m[1], first, last))
    return out


def in_source(text: str, lines: set[int]) -> tuple[set[str], set[str]]:
    """(switches, functions) the changed `lines` of one file reach: a switch by its innermost function, or by any line of the file when it stands in none."""
    spans = fn_lines(text)
    hit = {(n, a, b) for n, a, b in spans if any(a <= x <= b for x in lines)}
    switches = set()
    for m in SWITCH_SITE.finditer(text):
        at = text.count("\n", 0, m.start()) + 1
        around = [s for s in spans if s[1] <= at <= s[2]]
        if not around or max(around, key=lambda s: s[1]) in hit:
            switches.add(m[1])
    return switches, {n for n, _, _ in hit}


def touched(rows: Sequence[Row], entries: tuple[Mapping[str, dict], Mapping[str, dict]], changed: Mapping[str, set[int]], texts: Mapping[str, str], patches: Mapping[str, str]) -> set[str]:
    """The seeds of `rows` whose ledger entry differs between `entries` (base, head), whose plant or cell a changed function holds, whose generated cells' scenario file changed, or whose patch or a file it patches changed."""
    was, now = entries
    switches: set[str] = set()
    cells: set[str] = set()
    for path, lines in changed.items():
        if not path.endswith(".rs") or path not in texts:
            continue
        here, fns = in_source(texts[path], lines)
        switches |= here
        cells |= {LIB + n for n in fns} if "/src/" in f"/{path}" else fns
    scenarios = {m[1] for p in changed if (m := re.fullmatch(r"tests/live/(\w+)\.rs", p))}
    out = {n for n, e in now.items() if was.get(n) != e}
    for r in rows:
        if r.switch in switches or cells & set(r.cells) or any("::" in c and c.split("::")[0] in scenarios for c in r.cells):
            out.add(r.seed)
        elif r.patch and {PATCHES + r.patch, *patch_files(patches[r.patch])} & set(changed):
            out.add(r.seed)
    return out & {r.seed for r in rows}


def since(rows: Sequence[Row], base: str) -> tuple[set[str], bool]:
    """(the seeds the diff from `base` to HEAD touches, whether it changes what the library cells are built from)."""
    names = git(ROOT, "diff", "--name-only", "--no-renames", base, "HEAD").splitlines()
    changed = {**{n: set() for n in names}, **changed_lines(git(ROOT, "diff", "-U0", "--no-color", "--no-ext-diff", "-M", base, "HEAD"))}
    texts = {n: (ROOT / n).read_text() for n in changed if n.endswith(".rs") and (ROOT / n).is_file()}
    was, now = ({s["name"]: s for s in yaml.safe_load(git(ROOT, "show", f"{ref}:{LEDGER}"))["seeds"]} if LEDGER in changed else {} for ref in (base, "HEAD"))
    patches = {r.patch: (HERE / r.patch).read_text() for r in rows if r.patch}
    return touched(rows, (was, now), changed, texts, patches), any(LIBRARY.search(n) for n in names)


def self_test() -> None:
    """Each way a diff can reach a seed picks that seed alone, and a change beside them picks none."""
    diff = "--- a/x.rs\n+++ b/x.rs\n@@ -1 +1,2 @@ fn\n-a\n+b\n+c\n@@ -9,2 +10,0 @@\n-d\n-e\n--- a/gone.rs\n+++ /dev/null\n@@ -1 +0,0 @@\n-x\n--- a/y.rs\n+++ b/y.rs\n@@ -4 +4 @@\n-f\n+g\n"
    assert changed_lines(diff) == {"x.rs": {1, 2, 10, 11}, "y.rs": {4}}, changed_lines(diff)
    src = ('fn plain() {\n    1\n}\n\n/// Doc.\n#[test]\nfn planted() {\n    let s = "}";\n    seeded!("sw", 1, 2);\n}\n\nconst N: u8 = seeded!("loose", 1, 2);\n'
           'fn outer() {\n    fn inner() {\n        seeded!("deep", 1, 2)\n    }\n    0\n}\n')
    assert fn_lines(src)[:2] == [("plain", 1, 3), ("planted", 5, 10)], fn_lines(src)
    assert in_source(src, {2}) == ({"loose"}, {"plain"})
    assert in_source(src, {8}) == in_source(src, {6}) == ({"sw", "loose"}, {"planted"}), "a line of the function, an attribute above it"
    assert in_source(src, {17}) == ({"loose"}, {"outer"}), "a plant belongs to its innermost function"
    rows = [Row("plant", "postgres", switch="sw", cells=("t_other",)), Row("cell", "postgres", switch="s2", cells=("planted",)),
            Row("lib", "postgres", switch="s3", cells=(f"{LIB}planted",)), Row("gen", "postgres", switch="s4", cells=("grid::hook::postgres",)),
            Row("patched", "postgres", patch="patched/a.patch", cells=("t_other",)), Row("entry", "postgres", switch="s5", cells=("t_other",))]
    texts = dict.fromkeys(("crates/a/src/x.rs", "tests/live/t.rs", "tests/live/grid.rs", "src/p.rs"), src)
    patches = {"patched/a.patch": "--- a/src/p.rs\n+++ b/src/p.rs\n"}
    same = {"entry": {"class": "a"}}

    def picked(path: str, lines: set[int], now: Mapping[str, dict] = same) -> set[str]:
        """The seeds one changed file picks."""
        return touched(rows, (same, now), {path: lines}, texts, patches)

    assert picked("crates/a/src/x.rs", {9}) == {"plant", "lib"}, picked("crates/a/src/x.rs", {9})
    assert picked("crates/a/src/x.rs", {2}) == set(), "a function beside the plant picks its seed"
    assert picked("tests/live/t.rs", {8}) == {"plant", "cell"}, picked("tests/live/t.rs", {8})
    assert picked("tests/live/grid.rs", {2}) == {"gen"}
    assert picked("src/p.rs", {2}) == picked("dev/seeded/patched/a.patch", {1}) == {"patched"}
    assert picked(LEDGER, {1}, {"entry": {"class": "b"}}) == {"entry"} and picked(LEDGER, {1}) == set()
    assert LIBRARY.search("crates/rivet-error/src/lib.rs") and LIBRARY.search("Cargo.lock") and not LIBRARY.search("tests/live/t.rs") and not LIBRARY.search("docs/a.md")
    print("self-test ok: touched — a plant, a cell, a generated cell, a patch and a ledger entry each pick their own seed")
