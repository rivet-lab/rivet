"""The engine cells of a scenario matrix, generated from its rows (ADR-0042 D8, ADR-0043 H9): one `#[test]` per engine a row grades.

A row that grades two or more engines names its body, `body: <fn>`, a plain `fn <fn>(kind: SourceType)` under tests/. Each
engine of `SourceType` (the product's `key_name` table) whose cell is `test: <fn>_<engine>` gets one generated cell in the
body's file, between the region markers, that calls the body with the engine as a value. A cell of an engine behind a cargo
feature of the same name carries that feature's `cfg`. `na`, `gap` and an absent cell (a capability the row `needs:` refuses)
get none. A row without a body that grades two or more engines is refused unless its matrix lists it under `hand_rows:`, the
debt the `harness-hand-cells` ceiling counts; a listed row that names a body, or a listed id no row holds, is refused too.
A cell's ignore reason is the stand, or under the matrix's `ignore_reason: service` the engine's primary stand service and the
row's `state:`.

    python3 -m dev.pytools.contract_cells            # every region equals the generator's output; the counts as JSON
    python3 -m dev.pytools.contract_cells --write    # rewrite the regions
    python3 -m dev.pytools.contract_cells --hand     # the hand `#[test]` fns an engine-axis row names, one per line
    python3 -m dev.pytools.contract_cells --self-test
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import NamedTuple

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools.engine_keys import ENGINE_TABLE, KEY_ARM  # noqa: E402

MATRICES = ("docs/operator-contract-matrix.yaml", "docs/mode-transition-matrix.yaml")
STAND = "dev/stand/stand.json"
BEGIN = "// @generated begin: python3 -m dev.pytools.contract_cells --write"
END = "// @generated end"
REASON = "live: requires docker compose stand"
MAX_WIDTH = 100
TEST_FN = re.compile(r"^#\[test\]\n(?:#\[[^\n]*\]\n)*(?:pub(?:\(crate\))? )?fn (\w+)\(", re.M)


class MatrixError(ValueError):
    """A matrix row the generator cannot turn into cells."""


class Cell(NamedTuple):
    """One generated cell: its body, the engine's key and `SourceType` variant, its ignore reason and feature gate."""

    body: str
    key: str
    variant: str
    reason: str
    feature: str | None

    @property
    def name(self) -> str:
        """The cell's test name: the body's name and the engine's key."""
        return f"{self.body}_{self.key}"

    def render(self) -> str:
        """The cell as rustfmt writes it."""
        gate = f'#[cfg(feature = "{self.feature}")]\n' if self.feature else ""
        call = f"    {self.body}(SourceType::{self.variant})"
        if len(call) > MAX_WIDTH:
            call = f"    {self.body}(\n        SourceType::{self.variant},\n    )"
        return f'{gate}#[test]\n#[ignore = "{self.reason}"]\nfn {self.name}() {{\n{call}\n}}\n'


def engines(root: Path) -> list[tuple[str, str]]:
    """`(variant, key)` of every `SourceType`, read from the product's `key_name` table."""
    text = (root / ENGINE_TABLE).read_text()
    start = text.find("fn key_name")
    return KEY_ARM.findall(text[start : text.find("\n    }\n", start)])


def features(root: Path) -> set[str]:
    """The cargo features of the root package."""
    return set(tomllib.loads((root / "Cargo.toml").read_text()).get("features", {}))


def services(root: Path) -> dict[str, str]:
    """The compose service of each engine key: the stand entry that is the engine's primary source."""
    entries = json.loads((root / STAND).read_text())["entries"]
    return {e["subject"]["engine"]: name for name, e in entries.items() if e.get("primary_source")}


def reason(matrix: dict, row: dict, key: str, served: dict[str, str]) -> str:
    """A cell's ignore reason: its own `ignore:`, else the stand, or under `ignore_reason: service` the engine's service and the row's `state:`."""
    if "ignore" in row[key]:
        return row[key]["ignore"]
    style = matrix.get("ignore_reason", "stand")
    if style not in ("stand", "service"):
        raise MatrixError(f"`ignore_reason: {style}` is neither stand nor service")
    if style == "stand":
        if "state" in row:
            raise MatrixError(f"row {row['id']}: a `state:` row needs `ignore_reason: service` to name it")
        return REASON
    if key not in served:
        raise MatrixError(f"row {row['id']}: engine {key} has no primary service in {STAND}")
    state = row.get("state")
    return f"live: requires {served[key]} + {state}" if state else f"live: requires docker compose {served[key]}"


def body_files(root: Path, body: str) -> list[Path]:
    """The files under tests/ that define `fn <body>(kind: SourceType)`."""
    head = re.compile(rf"^(?:pub(?:\(crate\))? )?fn {body}\(kind: SourceType\)", re.M)
    return sorted(p for p in (root / "tests").rglob("*.rs") if head.search(p.read_text()))


def row_cells(rel: str, matrix: dict, row: dict, keyed: list[tuple[str, str]], gated: set[str], served: dict[str, str]) -> list[Cell]:
    """The cells of one row: every engine whose cell is a `test:` named after the row's body; a row without one is listed in the matrix's `hand_rows`."""
    tests = {k: c["test"] for k, c in row.items() if isinstance(c, dict) and "test" in c}
    body = row.get("body")
    listed = row["id"] in matrix.get("hand_rows", ())
    if body is not None and listed:
        raise MatrixError(f"{rel} row {row['id']}: names `body: {body}` and is still listed in `hand_rows`; drop it from the list")
    if body is None:
        if len(tests) >= 2 and not listed:
            raise MatrixError(f"{rel} row {row['id']}: grades {len(tests)} engines by hand cells; name its `body:`")
        return []
    unknown = set(tests) - {k for _, k in keyed}
    if unknown:
        raise MatrixError(f"{rel} row {row['id']}: cells of no SourceType: {sorted(unknown)}")
    cells = []
    for variant, key in keyed:
        if key not in row and not row.get("needs"):
            raise MatrixError(f"{rel} row {row['id']}: no cell for engine {key}; give it a test, na or gap")
        if key not in tests:
            continue
        cell = Cell(body, key, variant, reason(matrix, row, key, served), key if key in gated else None)
        if tests[key] != cell.name:
            raise MatrixError(f"{rel} row {row['id']}: the {key} cell is `{tests[key]}`, the body's cell is `{cell.name}`")
        cells.append(cell)
    return cells


def generated(root: Path = ROOT) -> dict[Path, str]:
    """Each body file and the region the matrices generate into it."""
    keyed, gated, served = engines(root), features(root), services(root)
    out: dict[Path, list[str]] = {}
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        gone = sorted(set(matrix.get("hand_rows", ())) - {row["id"] for row in matrix["scenarios"]})
        if gone:
            raise MatrixError(f"{rel}: `hand_rows` lists rows the file does not hold: {gone}")
        for row in matrix["scenarios"]:
            cells = row_cells(rel, matrix, row, keyed, gated, served)
            if not cells:
                continue
            files = body_files(root, row["body"])
            if len(files) != 1:
                raise MatrixError(f"{rel} row {row['id']}: `fn {row['body']}(kind: SourceType)` is defined in {len(files)} files under tests/")
            out.setdefault(files[0], []).extend(c.render() for c in cells)
    return {path: "\n".join(cells) for path, cells in out.items()}


def region(text: str) -> str | None:
    """The generated region of a file's text, or None when it has none."""
    if BEGIN not in text:
        return None
    return text.split(BEGIN + "\n", 1)[1].split(END, 1)[0].strip("\n") + "\n"


def with_region(text: str, cells: str | None) -> str:
    """`text` with its region replaced by `cells`, appended at the end when absent, or removed when `cells` is None."""
    head = text.split(BEGIN, 1)[0].rstrip("\n") + "\n"
    tail = text.split(END + "\n", 1)[1] if END + "\n" in text else ""
    if cells is None:
        return head + tail
    return f"{head}\n{BEGIN}\n\n{cells}\n{END}\n{tail}"


def stale(root: Path = ROOT) -> list[str]:
    """Every file whose region differs from the generator's output."""
    want = generated(root)
    have = {p for p in (root / "tests").rglob("*.rs") if BEGIN in p.read_text()}
    return sorted(str(p.relative_to(root)) for p in want.keys() | have if region(p.read_text()) != want.get(p))


def write(root: Path = ROOT) -> None:
    """Rewrite every region to the generator's output."""
    want = generated(root)
    for path in want.keys() | {p for p in (root / "tests").rglob("*.rs") if BEGIN in p.read_text()}:
        text = path.read_text()
        new = with_region(text, want.get(path))
        if new != text:
            path.write_text(new)


def hand(root: Path = ROOT) -> list[str]:
    """The `#[test]` fns outside a generated region that a row grading two or more engines and not in its matrix's `hand_rows` names."""
    names = set()
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        for row in matrix["scenarios"]:
            tests = {c["test"] for c in row.values() if isinstance(c, dict) and "test" in c}
            if len(tests) >= 2 and row["id"] not in matrix.get("hand_rows", ()):
                names |= tests
    found = []
    for path in sorted((root / "tests").rglob("*.rs")):
        text = path.read_text()
        outside = with_region(text, None) if BEGIN in text else text
        found += [f"{path.relative_to(root)}::{n}" for n in TEST_FN.findall(outside) if n in names]
    return found


def counts(root: Path = ROOT) -> dict[str, int]:
    """The generated cells, the rows that generate them, the listed hand rows and the unlisted hand cells."""
    want = generated(root)
    cells = sum(len(TEST_FN.findall(text)) for text in want.values())
    rows = listed = 0
    for rel in MATRICES:
        matrix = yaml.safe_load((root / rel).read_text())
        rows += sum(1 for row in matrix["scenarios"] if row.get("body"))
        listed += len(matrix.get("hand_rows", ()))
    return {"generated_cells": cells, "body_rows": rows, "hand_cells": len(hand(root)), "hand_rows": listed}


FIXTURE_RS = """use crate::common::*;

/// A body.
fn holds(kind: SourceType) {
    let _ = kind;
}
"""


def fixture(root: Path, yaml_text: str) -> None:
    """A tree at `root` with two engines, an `oracle` feature, one body file and the matrix `yaml_text`."""
    (root / "crates/rivet-core/src").mkdir(parents=True)
    (root / ENGINE_TABLE).write_text(
        'fn key_name(self) -> &str {\n        match self {\n            SourceType::Postgres => "postgres",\n'
        '            SourceType::Oracle => "oracle",\n        }\n    }\n'
    )
    (root / "Cargo.toml").write_text('[features]\ndefault = ["oracle"]\noracle = []\n')
    (root / "tests/live").mkdir(parents=True)
    (root / "tests/live/a.rs").write_text(FIXTURE_RS)
    (root / "docs").mkdir()
    (root / MATRICES[0]).write_text(yaml_text)
    (root / MATRICES[1]).write_text("scenarios: []\n")
    (root / STAND).parent.mkdir(parents=True)
    stand = {"postgres": {"primary_source": True, "subject": {"engine": "postgres"}}, "orcl": {"primary_source": True, "subject": {"engine": "oracle"}}}
    (root / STAND).write_text(json.dumps({"entries": stand}))


def self_test() -> None:
    """The generator over fixtures: the cells it writes, a stale region, and each refused row."""
    good = (
        "scenarios:\n  - id: r\n    body: holds\n    postgres: { test: holds_postgres }\n    oracle: { test: holds_oracle }\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, good)
        assert stale(root) == ["tests/live/a.rs"], stale(root)
        write(root)
        text = (root / "tests/live/a.rs").read_text()
        assert text.startswith(FIXTURE_RS), text
        assert 'fn holds_postgres() {\n    holds(SourceType::Postgres)\n}' in text, text
        assert '#[cfg(feature = "oracle")]\n#[test]\n#[ignore = "live: requires docker compose stand"]\nfn holds_oracle()' in text, text
        assert stale(root) == [] and hand(root) == [], (stale(root), hand(root))
        assert counts(root) == {"generated_cells": 2, "body_rows": 1, "hand_cells": 0, "hand_rows": 0}, counts(root)
        (root / MATRICES[0]).write_text(good.replace("    oracle: { test: holds_oracle }\n", "    oracle: { na: none }\n"))
        assert stale(root) == ["tests/live/a.rs"], "a cell the row no longer grades leaves the region stale"
        (root / MATRICES[0]).write_text("scenarios: []\n")
        assert stale(root) == ["tests/live/a.rs"], "a deleted row leaves the region stale"
        write(root)
        assert (root / "tests/live/a.rs").read_text() == FIXTURE_RS
    refused = {
        "no body": good.replace("    body: holds\n", ""),
        "no cell": good.replace("    oracle: { test: holds_oracle }\n", ""),
        "a cell named otherwise": good.replace("holds_oracle", "holds_it_oracle"),
        "an engine that is not a SourceType": good + "    mongo: { test: holds_mongo }\n",
        "a body no file defines": good.replace("body: holds", "body: elsewhere").replace("holds_", "elsewhere_"),
    }
    for case, text in refused.items():
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp), text)
            try:
                generated(Path(tmp))
            except MatrixError:
                continue
            raise AssertionError(f"{case}: generated without a refusal")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, good.replace("    body: holds\n", ""))
        (root / "tests/live/a.rs").write_text(FIXTURE_RS + '\n#[test]\n#[ignore = "x"]\nfn holds_oracle() {\n    holds(k)\n}\n')
        assert hand(root) == ["tests/live/a.rs::holds_oracle"], hand(root)
    hand_row = "  - id: h\n    postgres: { test: h_postgres }\n    oracle: { test: h_oracle }\n"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, "hand_rows: [h]\nscenarios:\n" + hand_row)
        (root / "tests/live/a.rs").write_text(FIXTURE_RS + '\n#[test]\n#[ignore = "x"]\nfn h_oracle() {\n    holds(k)\n}\n')
        assert stale(root) == [] and hand(root) == [], (stale(root), hand(root))
        assert counts(root)["hand_rows"] == 1, counts(root)
    listed = {
        "an unlisted hand row": "scenarios:\n" + hand_row,
        "a listed row that names its body": "hand_rows: [r]\n" + good,
        "a listed row the matrix does not hold": "hand_rows: [gone]\n" + good,
        "an unknown ignore_reason": "ignore_reason: compose\n" + good,
        "a state row without ignore_reason service": good + "    state: postgres-state\n",
    }
    for case, text in listed.items():
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp), text)
            try:
                generated(Path(tmp))
            except MatrixError:
                continue
            raise AssertionError(f"{case}: generated without a refusal")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, "ignore_reason: service\n" + good + "    state: postgres-state\n")
        write(root)
        text = (root / "tests/live/a.rs").read_text()
        assert '#[ignore = "live: requires postgres + postgres-state"]\nfn holds_postgres()' in text, text
        assert '#[ignore = "live: requires orcl + postgres-state"]\nfn holds_oracle()' in text, text
        (root / MATRICES[0]).write_text("ignore_reason: service\n" + good)
        write(root)
        assert '#[ignore = "live: requires docker compose orcl"]\nfn holds_oracle()' in (root / "tests/live/a.rs").read_text()
    wide = Cell("b" * 80, "postgres", "Postgres", REASON, None).render()
    assert wide.endswith(f"    {'b' * 80}(\n        SourceType::Postgres,\n    )\n}}\n"), wide
    print("contract_cells self-test: ok")


def main(argv: list[str]) -> int:
    """Check, write, list the hand cells, or self-test."""
    try:
        if argv == ["--self-test"]:
            self_test()
        elif argv == ["--write"]:
            write()
        elif argv == ["--hand"]:
            print("\n".join(hand()))
        elif not argv:
            bad = stale()
            if bad:
                print(f"generated cells differ from the matrix in {bad}: python3 -m dev.pytools.contract_cells --write", file=sys.stderr)
                return 1
            print(json.dumps(counts(), sort_keys=True))
        else:
            print(__doc__, file=sys.stderr)
            return 2
    except MatrixError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
