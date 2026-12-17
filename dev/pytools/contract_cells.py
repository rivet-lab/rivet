"""The engine cells of a scenario matrix, generated from its rows (ADR-0042 D8, ADR-0043 H9): one `#[test]` per engine a row grades.

A row that grades two or more engines names its body, `body: <fn>`, a plain `fn <fn>(kind: SourceType)` under tests/. Each
engine of `SourceType` (the product's `key_name` table) whose cell is `test: <fn>_<engine>` gets one generated cell in the
body's file, between the region markers, that calls the body with the engine as a value. A cell of an engine behind a cargo
feature of the same name carries that feature's `cfg`. `na`, `gap` and an absent cell (a capability the row `needs:` refuses)
get none. A row `HAND_ROWS` lists keeps its hand cells: debt the `harness-hand-cells` ceiling counts.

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
from dev.pytools.registry import stand_entries  # noqa: E402

MATRICES = ("docs/operator-contract-matrix.yaml", "docs/sabotage-matrix.yaml")
BEGIN = "// @generated begin: python3 -m dev.pytools.contract_cells --write"
END = "// @generated end"
REASON = "live: requires docker compose stand"
SERVICE_REASON = ("docs/sabotage-matrix.yaml",)
HAND_ROWS = {
    "docs/sabotage-matrix.yaml": frozenset(
        {
            "beside_run_full",
            "beside_run_range_checkpoint",
            "beside_run_same_instant",
            "corrupt_staged_part_snowflake_full_load",
            "edit_format_incremental",
            "refusal_dest_already_complete",
            "refusal_dest_committed_part_gone",
            "refusal_dest_prefix_foreign_export",
            "refusal_plan_cursor_nullable",
            "refusal_plan_cursor_type_unsupported",
            "refusal_source_cdc_checkpoint_invalid",
            "refusal_source_cdc_checkpoint_shared",
            "refusal_source_cdc_foreign_checkpoint",
            "refusal_source_cdc_log_gap",
            "refusal_source_cdc_truncated",
            "refusal_source_cdc_undecodable",
            "refusal_source_value_unrepresentable",
            "refusal_state_cdc_table_rejoined",
            "refusal_state_cursor_destination_mismatch",
            "refusal_state_cursor_source_respelled",
            "reset_chunks_other_source_beside_live_run",
            "reset_chunks_unresolved_source_beside_live_run",
        }
    ),
}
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
        sig = f"fn {self.name}()"
        head = f"{sig} {{" if len(sig) + 2 <= MAX_WIDTH else f"{sig}\n{{" if len(sig) <= MAX_WIDTH else f"{sig}\n {{"
        return f'{gate}#[test]\n#[ignore = "{self.reason}"]\n{head}\n{call}\n}}\n'


def engines(root: Path) -> list[tuple[str, str]]:
    """`(variant, key)` of every `SourceType`, read from the product's `key_name` table."""
    text = (root / ENGINE_TABLE).read_text()
    start = text.find("fn key_name")
    return KEY_ARM.findall(text[start : text.find("\n    }\n", start)])


def features(root: Path) -> set[str]:
    """The cargo features of the root package."""
    return set(tomllib.loads((root / "Cargo.toml").read_text()).get("features", {}))


def reasons(rel: str) -> dict[str, str]:
    """The ignore reason of each engine key in `rel`: its stand service in a `SERVICE_REASON` matrix, else none."""
    if rel not in SERVICE_REASON:
        return {}
    batch = {n: e for n, e in stand_entries().items() if e["source"] and e["role"] == "batch" and not e["profile"]}
    return {e["subject"]["engine"]: f"live: requires docker compose {n}" for n, e in batch.items()}


def hand_row(rel: str, row: dict) -> bool:
    """Whether `HAND_ROWS` lists the row; a listed row that names a body or grades fewer than two engines is refused."""
    if row["id"] not in HAND_ROWS.get(rel, ()):
        return False
    tests = [c for c in row.values() if isinstance(c, dict) and "test" in c]
    if "body" in row or len(tests) < 2:
        raise MatrixError(f"{rel} row {row['id']}: HAND_ROWS lists it, but it is no hand row; delete it from HAND_ROWS")
    return True


def body_files(root: Path, body: str) -> list[Path]:
    """The files under tests/ that define `fn <body>(kind: SourceType)`."""
    head = re.compile(rf"^(?:pub(?:\(crate\))? )?fn {body}\(\s*kind: SourceType,?\s*\)", re.M)
    return sorted(p for p in (root / "tests").rglob("*.rs") if head.search(p.read_text()))


def row_cells(root: Path, rel: str, row: dict, keyed: list[tuple[str, str]], gated: set[str]) -> list[Cell]:
    """The cells of one row: every engine whose cell is a `test:` named after the row's body."""
    tests = {k: c["test"] for k, c in row.items() if isinstance(c, dict) and "test" in c}
    body = row.get("body")
    if body is None:
        if len(tests) >= 2:
            raise MatrixError(f"{rel} row {row['id']}: grades {len(tests)} engines by hand cells; name its `body:`")
        return []
    unknown = set(tests) - {k for _, k in keyed}
    if unknown:
        raise MatrixError(f"{rel} row {row['id']}: cells of no SourceType: {sorted(unknown)}")
    cells, default = [], reasons(rel)
    for variant, key in keyed:
        if key not in row and not row.get("needs"):
            raise MatrixError(f"{rel} row {row['id']}: no cell for engine {key}; give it a test, na or gap")
        if key not in tests:
            continue
        cell = Cell(body, key, variant, row[key].get("ignore", default.get(key, REASON)), key if key in gated else None)
        if tests[key] != cell.name:
            raise MatrixError(f"{rel} row {row['id']}: the {key} cell is `{tests[key]}`, the body's cell is `{cell.name}`")
        cells.append(cell)
    return cells


def generated(root: Path = ROOT) -> dict[Path, str]:
    """Each body file and the region the matrices generate into it."""
    keyed, gated = engines(root), features(root)
    out: dict[Path, list[str]] = {}
    for rel in MATRICES:
        rows = yaml.safe_load((root / rel).read_text())["scenarios"]
        missing = HAND_ROWS.get(rel, frozenset()) - {row["id"] for row in rows}
        if missing:
            raise MatrixError(f"{rel}: HAND_ROWS lists rows the matrix has not: {sorted(missing)}")
        for row in rows:
            if hand_row(rel, row):
                continue
            cells = row_cells(root, rel, row, keyed, gated)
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
    """The `#[test]` fns outside a generated region that a row grading two or more engines names, `HAND_ROWS` aside."""
    names = set()
    for rel in MATRICES:
        for row in yaml.safe_load((root / rel).read_text())["scenarios"]:
            tests = {c["test"] for c in row.values() if isinstance(c, dict) and "test" in c}
            if len(tests) >= 2 and not hand_row(rel, row):
                names |= tests
    found = []
    for path in sorted((root / "tests").rglob("*.rs")):
        text = path.read_text()
        outside = with_region(text, None) if BEGIN in text else text
        found += [f"{path.relative_to(root)}::{n}" for n in TEST_FN.findall(outside) if n in names]
    return found


def counts(root: Path = ROOT) -> dict[str, int]:
    """The generated cells, the rows that generate them and the hand cells left."""
    want = generated(root)
    cells = sum(len(TEST_FN.findall(text)) for text in want.values())
    rows = 0
    for rel in MATRICES:
        rows += sum(1 for row in yaml.safe_load((root / rel).read_text())["scenarios"] if row.get("body"))
    return {"generated_cells": cells, "body_rows": rows, "hand_cells": len(hand(root))}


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
    for rel in MATRICES[1:]:
        (root / rel).write_text("scenarios: []\n")


def fixtures() -> None:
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
        assert counts(root) == {"generated_cells": 2, "body_rows": 1, "hand_cells": 0}, counts(root)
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
    wide = Cell("b" * 80, "postgres", "Postgres", REASON, None).render()
    assert wide.endswith(f"    {'b' * 80}(\n        SourceType::Postgres,\n    )\n}}\n"), wide


def hand_rows() -> None:
    """A `HAND_ROWS` row keeps its hand cells; a listed row that is gone or names a body is refused."""
    global HAND_ROWS
    HAND_ROWS = {MATRICES[0]: frozenset({"r"})}
    hand_rs = FIXTURE_RS + '\n#[test]\n#[ignore = "x"]\nfn holds_oracle() {\n    holds(k)\n}\n'
    for case, text, ok in [
        ("a listed hand row", "scenarios:\n  - id: r\n    postgres: { test: holds_postgres }\n    oracle: { test: holds_oracle }\n", True),
        ("a listed row with a body", "scenarios:\n  - id: r\n    body: holds\n    postgres: { test: holds_postgres }\n    oracle: { test: holds_oracle }\n", False),
        ("a listed row that is gone", "scenarios: []\n", False),
    ]:
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp), text)
            (Path(tmp) / "tests/live/a.rs").write_text(hand_rs)
            try:
                assert generated(Path(tmp)) == {} and hand(Path(tmp)) == [], case
            except MatrixError:
                assert not ok, f"{case}: refused"
                continue
            assert ok, f"{case}: generated without a refusal"


def service_reasons() -> None:
    """A cell of a `SERVICE_REASON` matrix names its engine's stand service; a cell's `ignore:` overrides it."""
    for rel in SERVICE_REASON:
        good = "scenarios:\n  - id: r\n    body: holds\n    postgres: { test: holds_postgres }\n    oracle: { test: holds_oracle, ignore: own }\n"
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp), "scenarios: []\n")
            (Path(tmp) / rel).write_text(good)
            text = "".join(generated(Path(tmp)).values())
            assert '#[ignore = "live: requires docker compose postgres"]\nfn holds_postgres()' in text, text
            assert '#[ignore = "own"]\nfn holds_oracle()' in text, text


def self_test() -> None:
    """The fixtures, the hand rows and the service reasons, with `HAND_ROWS` swapped for fixture rows."""
    global HAND_ROWS
    kept, HAND_ROWS = HAND_ROWS, {}
    try:
        fixtures()
        service_reasons()
        hand_rows()
    finally:
        HAND_ROWS = kept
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
