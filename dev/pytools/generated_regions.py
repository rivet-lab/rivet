"""The `// @generated begin ... // @generated end` regions of the tree: one reader, one registry of the generators that own them.

A region is a run of lines from a line starting `// @generated begin` to the next line that is `// @generated end`. Every census
that leaves a region out of a count reads it through `strip`, which drops only a region whose begin line is a generator's marker;
a generator's own check reads every region of its marker and refuses one that is not its output, a second one in a file, one in a
file it does not own, and one whose marker no generator owns (`foreign`).

    python3 -m dev.pytools.generated_regions --self-test
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parents[2]
OPEN = "// @generated begin"
CLOSE = "// @generated end"
CONTRACT = "// @generated begin: python3 -m dev.pytools.contract_cells --write"
CYCLE = "// @generated begin: RIVET_CYCLE_MATRIX_WRITE=1 cargo test --test offline_suite cycle_matrix"
CYCLE_FILE = "tests/live/live_three_cycles.rs"
RULE = "// @generated begin: RIVET_RULE_MATRIX_WRITE=1 cargo test --test offline_suite rule_matrix"
RULE_FILE = "crates/rivet-config/src/config/tests/rules.rs"
SCENARIO = "// @generated begin: RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix"
SCENARIO_FILE = "tests/offline/scenario_cells.rs"
SCENARIO_LIVE = "// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix"
JOURNEY = "// @generated begin: RIVET_JOURNEY_CELLS_WRITE=1 cargo test --test offline_suite journey_registry"
MARKERS = (CONTRACT, CYCLE, RULE, SCENARIO, SCENARIO_LIVE, JOURNEY)
SKIP_DIRS = frozenset({"target", ".git", ".claude", ".venv", "node_modules"})


class Region(NamedTuple):
    """One region: its begin line, the lines between, the offsets it spans and whether an end line closed it."""

    marker: str
    body: str
    start: int
    stop: int
    closed: bool


def regions(text: str) -> list[Region]:
    """Every region of `text` in order; a begin line inside an open region is part of its body, an unclosed one runs to the end."""
    found: list[Region] = []
    at = 0
    open_at: int | None = None
    marker = ""
    inner_from = 0
    for line in text.splitlines(keepends=True):
        bare = line.rstrip("\n")
        if open_at is None and bare.startswith(OPEN) and (len(bare) == len(OPEN) or not (bare[len(OPEN)].isalnum() or bare[len(OPEN)] == "_")):
            open_at, marker, inner_from = at, bare, at + len(line)
        elif open_at is not None and bare == CLOSE:
            found.append(Region(marker, text[inner_from:at].strip("\n") + "\n", open_at, at + len(line), True))
            open_at = None
        at += len(line)
    if open_at is not None:
        found.append(Region(marker, text[inner_from:].strip("\n") + "\n", open_at, len(text), False))
    return found


def of(text: str, marker: str) -> list[Region]:
    """The regions of `text` that open with `marker`."""
    return [r for r in regions(text) if r.marker == marker]


def strip(text: str) -> str:
    """`text` without its closed regions whose marker a generator owns."""
    out, at = [], 0
    for r in regions(text):
        if r.closed and r.marker in MARKERS:
            out.append(text[at : r.start])
            at = r.stop
    out.append(text[at:])
    return "".join(out)


def cells(text: str) -> str:
    """The bodies of the closed owned regions of `text`, joined."""
    return "".join(r.body for r in regions(text) if r.closed and r.marker in MARKERS)


def rust_files(root: Path) -> list[Path]:
    """Every `.rs` file of the tree outside the build, VCS and worktree directories."""
    return sorted(p for p in root.rglob("*.rs") if not SKIP_DIRS & set(p.relative_to(root).parts))


def foreign(root: Path, owned: dict[str, set[Path]]) -> list[str]:
    """Each region of the tree no generator owns: an unknown marker, a file the marker's generator does not write, a second region, an unclosed one; a marker of `MARKERS` outside `owned` is graded by its own generator alone."""
    bad = []
    for path in rust_files(root):
        text = path.read_text()
        if OPEN not in text:
            continue
        rel = path.relative_to(root)
        seen: set[str] = set()
        for r in regions(text):
            line = text.count("\n", 0, r.start) + 1
            if r.marker not in owned and r.marker in MARKERS:
                continue
            if r.marker not in owned:
                bad.append(f"{rel}:{line}: `{r.marker}` is no generator's marker")
            elif path not in owned[r.marker]:
                bad.append(f"{rel}:{line}: the generator of `{r.marker}` writes no region into this file")
            elif r.marker in seen:
                bad.append(f"{rel}:{line}: a second `{r.marker}` region in one file")
            elif not r.closed:
                bad.append(f"{rel}:{line}: `{r.marker}` is never closed by `{CLOSE}`")
            seen.add(r.marker)
    return bad


def with_regions(text: str, marker: str, body: str | None) -> str:
    """`text` with every `marker` region dropped and `body` appended as the one region; unchanged tail text is kept; None only drops."""
    kept, at = [], 0
    for r in of(text, marker):
        if not r.closed:
            raise ValueError(f"`{marker}` is never closed by `{CLOSE}`")
        kept.append(text[at : r.start])
        at = r.stop
    kept.append(text[at:])
    if len(kept) == 1 and body is None:
        return text
    head = kept[0].rstrip("\n") + "\n"
    rest = "".join(kept[1:])
    if body is None:
        return head + rest
    return f"{head}\n{marker}\n\n{body}\n{CLOSE}\n{rest}"


def self_test() -> None:
    """The reader over regions of every shape."""
    two = f"a\n{CONTRACT}\n\nx\n{CLOSE}\nb\n// @generated begin: other\ny\n{CLOSE}\nc\n"
    rs = regions(two)
    assert [(r.marker, r.body, r.closed) for r in rs] == [(CONTRACT, "x\n", True), ("// @generated begin: other", "y\n", True)], rs
    assert strip(two) == f"a\nb\n// @generated begin: other\ny\n{CLOSE}\nc\n", "only an owned marker is dropped"
    assert strip(f"{CONTRACT}\nx\n") == f"{CONTRACT}\nx\n", "an unclosed region hides nothing"
    assert [r.closed for r in regions("// @generated begin\nx\n")] == [False]
    assert regions("// @generated beginner\n// @generated end\n") == [], "begin is a whole word"
    assert regions(f"{CONTRACT}\n{CONTRACT}\nz\n{CLOSE}\n{CLOSE}\n")[0].body.count("begin") == 1, "a begin inside a region is its body"
    assert cells(f"{CONTRACT}\nq\n{CLOSE}\n{CYCLE}\nr\n{CLOSE}\n") == "q\nr\n"
    again = with_regions(f"h\n{CONTRACT}\n\nold\n{CLOSE}\nt\n{CONTRACT}\n\nold2\n{CLOSE}\n", CONTRACT, "new\n")
    assert again == f"h\n\n{CONTRACT}\n\nnew\n\n{CLOSE}\nt\n", again
    assert with_regions(again, CONTRACT, None) == "h\nt\n"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "tests").mkdir()
        (root / "target").mkdir()
        mine, other = root / "tests/a.rs", root / "tests/b.rs"
        mine.write_text(f"{CONTRACT}\nx\n{CLOSE}\n")
        (root / "target/c.rs").write_text("// @generated begin: hidden\n")
        owned = {CONTRACT: {mine}, CYCLE: {root / CYCLE_FILE}}
        assert foreign(root, owned) == []
        mine.write_text(f"{CONTRACT}\nx\n{CLOSE}\n{CONTRACT}\ny\n{CLOSE}\n")
        assert "a second" in foreign(root, owned)[0], foreign(root, owned)
        mine.write_text("// @generated begin: x\nhand code\n// @generated end\n")
        assert "no generator's marker" in foreign(root, owned)[0], foreign(root, owned)
        mine.write_text(f"{CONTRACT}\nx\n")
        assert "never closed" in foreign(root, owned)[0], foreign(root, owned)
        mine.write_text(f"{CONTRACT}\nx\n{CLOSE}\n")
        other.write_text(f"{CONTRACT}\nhand code\n{CLOSE}\n")
        assert "writes no region into this file" in foreign(root, owned)[0], foreign(root, owned)
        other.write_text(f"{SCENARIO_LIVE}\nx\n{CLOSE}\n")
        assert foreign(root, owned) == [], "a marker its own generator grades is no other generator's finding"
        assert "writes no region into this file" in foreign(root, {**owned, SCENARIO_LIVE: {mine}})[0], "its own generator grades it"
    print("generated_regions self-test: ok")


if __name__ == "__main__":
    if sys.argv[1:] != ["--self-test"]:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    self_test()
