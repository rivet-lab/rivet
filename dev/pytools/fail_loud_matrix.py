"""docs/fail-loud-matrix.yaml and its cells, generated from the error registry (ADR-0042 D8 amendment 2026-12-21).

A row is one code of `codes::ALL` whose `ErrorKind` is Refusal, Integrity or Internal; a column is one `SourceType`. Every
present cell is one generated `#[test]` in tests/offline/fail_loud_cells.rs that calls the one body `fail_loud(code, engine)`.
A cell is absent only where the capability seam's answer for the engine is a refusal that carries the row's code; a row left with
no cell is a code no engine can reach, a finding the generator refuses to write over.

The rows and axes come from the compiled product on stdin (tests/offline/fail_loud_matrix_guard.rs builds them from `codes::ALL`,
`SourceType::ALL` and `capability_cells()`); the engines' Rust variant names come from the product's own `key_name` table.

    <rows JSON> | python3 -m dev.pytools.fail_loud_matrix            # the matrix and the cells equal the output; the counts as JSON
    <rows JSON> | python3 -m dev.pytools.fail_loud_matrix --write    # rewrite both
    python3 -m dev.pytools.fail_loud_matrix --self-test
    RIVET_FAIL_LOUD_MATRIX_WRITE=1 cargo test --test offline_suite fail_loud_matrix   # the guard pipes the rows and writes
"""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools import generated_regions  # noqa: E402
from dev.pytools.contract_cells import engines  # noqa: E402
from dev.pytools.cycle_matrix import AxisError, call, first_difference, named  # noqa: E402

MATRIX = "docs/fail-loud-matrix.yaml"
CELLS = generated_regions.FAIL_LOUD_FILE
BEGIN = generated_regions.FAIL_LOUD
BODY = "fail_loud"
PREFIX = "RIVET_"

HEADER = """\
# Fail-loud matrix: every code of the registry that stops rivet on purpose, one row per code.
# GENERATED, do not edit: `RIVET_FAIL_LOUD_MATRIX_WRITE=1 cargo test --test offline_suite fail_loud_matrix`
# (dev/pytools/fail_loud_matrix.py over `codes::ALL`, `SourceType::ALL` and `capability_cells()`).
#
# Row = one code of `codes::ALL` whose `ErrorKind` is Refusal, Integrity or Internal
# (crates/rivet-core/src/error.rs); column = one `SourceType`. Every cell calls the one body
# `fail_loud` in tests/offline/fail_loud_cells.rs: a stop carrying the code, wrapped by the
# engine's export context, still reads back as that code and exits by the class its kind names
# (refusal 5, data integrity 3, internal 6), never 0. A cell is absent only where the capability
# seam refuses the engine with the row's own code. A code no engine reaches is not a row.

"""


def row_id(code: str) -> str:
    """The row id of a code: its id without the `RIVET_` prefix, lowercase."""
    if not code.startswith(PREFIX):
        raise AxisError(f"code `{code}` does not start with `{PREFIX}`")
    return code[len(PREFIX) :].lower()


def rows(root: Path, spec: dict) -> list[dict]:
    """Every row: its id, its code, and its cells as `(key, variant, test)` for each engine the seam does not refuse with the code."""
    codes = [r["code"] for r in spec["rows"]]
    if len(set(codes)) != len(codes):
        raise AxisError(f"a code is a row twice: {sorted(c for c in codes if codes.count(c) > 1)}")
    keyed = {key: variant for variant, key in engines(root)}
    kinds = named(spec["engines"], keyed, "engines")
    refused = {(r["engine"], r["code"]) for r in spec["refused"]}
    out = []
    for code in codes:
        rid = row_id(code)
        cells = [(key, variant, f"{rid}_is_loud_on_{key}") for key, variant in kinds if (key, code) not in refused]
        if not cells:
            raise AxisError(f"finding: no engine can reach `{code}`: every engine's capability answer refuses it")
        out.append({"id": rid, "code": code, "cells": cells})
    return out


def matrix_text(spec: dict, made: list[dict]) -> str:
    """The matrix file the rows make."""
    width = max(len(k) for k in spec["engines"])
    out = [HEADER, "axis: SourceType\n", f"engines: [{', '.join(spec['engines'])}]\n", "\nscenarios:\n"]
    for row in made:
        out.append(f"  - id: {row['id']}\n    code: {row['code']}\n")
        out.extend(f"    {(key + ':').ljust(width + 1)} {{ test: {test} }}\n" for key, _, test in row["cells"])
        out.append("\n")
    return "".join(out).rstrip("\n") + "\n"


def region_text(made: list[dict]) -> str:
    """The generated cells, one `#[test]` per present cell, as rustfmt writes them."""
    return "\n".join(
        f"#[test]\nfn {test}() {{\n{call(BODY, [json.dumps(row['code']), f'SourceType::{variant}'])}\n}}\n" for row in made for _, variant, test in row["cells"]
    )


def wanted(root: Path, spec: dict) -> dict[str, str]:
    """The matrix text and the cell file's text the rows make."""
    made = rows(root, spec)
    cells = (root / CELLS).read_text()
    if len(generated_regions.of(cells, BEGIN)) > 1:
        raise AxisError(f"{CELLS}: a second `{BEGIN}` region")
    try:
        text = generated_regions.with_regions(cells, BEGIN, region_text(made))
    except ValueError as e:
        raise AxisError(str(e)) from e
    return {MATRIX: matrix_text(spec, made), CELLS: text}


def owned(root: Path) -> dict[str, set[Path]]:
    """The files each generator writes its regions into."""
    return {
        BEGIN: {root / CELLS},
        generated_regions.CYCLE: {root / generated_regions.CYCLE_FILE},
        generated_regions.RULE: {root / generated_regions.RULE_FILE},
        generated_regions.CONTRACT: set(generated_regions.rust_files(root)),
    }


def stale(root: Path, spec: dict) -> list[str]:
    """The first difference of each file whose committed text is not the generator's output, and every region no generator owns."""
    differ = [first_difference(rel, (root / rel).read_text(), text) for rel, text in wanted(root, spec).items() if (root / rel).read_text() != text]
    return differ + [m for m in generated_regions.foreign(root, owned(root)) if BEGIN in m]


def write(root: Path, spec: dict) -> None:
    """Rewrite the matrix and the cells to the generator's output."""
    for rel, text in wanted(root, spec).items():
        if (root / rel).read_text() != text:
            (root / rel).write_text(text)


def counts(root: Path, spec: dict) -> dict[str, int]:
    """The rows, the cells and the engine columns."""
    made = rows(root, spec)
    return {"rows": len(made), "cells": sum(len(r["cells"]) for r in made), "columns": len(spec["engines"])}


FIXTURE = {
    "rows": [{"code": "RIVET_SOURCE_CDC_LOG_GAP"}, {"code": "RIVET_STATE_SCHEMA_NEWER"}],
    "engines": ["postgres", "oracle"],
    "refused": [{"engine": "oracle", "code": "RIVET_STATE_SCHEMA_NEWER"}],
}
FIXTURE_RS = "use crate::common::*;\n\n/// A body.\nfn fail_loud(id: &str, engine: SourceType) {}\n"


def fixture(root: Path) -> None:
    """A tree at `root` with two engines, a cell file without a region and an empty matrix."""
    (root / "crates/rivet-core/src").mkdir(parents=True)
    (root / "crates/rivet-core/src/engine.rs").write_text(
        'fn key_name(self) -> &str {\n        match self {\n            SourceType::Postgres => "postgres",\n'
        '            SourceType::Oracle => "oracle",\n        }\n    }\n'
    )
    (root / CELLS).parent.mkdir(parents=True)
    (root / CELLS).write_text(FIXTURE_RS)
    (root / "docs").mkdir()
    (root / MATRIX).write_text("scenarios: []\n")


def self_test() -> None:
    """The generator over a fixture: what it writes, each stale file it names, and each input it refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root)
        assert [s.split(":")[0] for s in stale(root, FIXTURE)] == [MATRIX, CELLS], stale(root, FIXTURE)
        write(root, FIXTURE)
        assert stale(root, FIXTURE) == [], stale(root, FIXTURE)
        assert counts(root, FIXTURE) == {"rows": 2, "cells": 3, "columns": 2}, counts(root, FIXTURE)
        matrix = (root / MATRIX).read_text()
        assert "  - id: source_cdc_log_gap\n    code: RIVET_SOURCE_CDC_LOG_GAP\n    postgres: { test: source_cdc_log_gap_is_loud_on_postgres }\n" in matrix, matrix
        assert "    oracle:   { test: source_cdc_log_gap_is_loud_on_oracle }\n" in matrix, matrix
        assert "state_schema_newer_is_loud_on_oracle" not in matrix, "a cell the seam refuses is absent"
        text = (root / CELLS).read_text()
        assert text.startswith(FIXTURE_RS), text
        assert '#[test]\nfn source_cdc_log_gap_is_loud_on_oracle() {\n    fail_loud("RIVET_SOURCE_CDC_LOG_GAP", SourceType::Oracle)\n}\n' in text, text
        (root / CELLS).write_text(text.replace('#[test]\nfn state_schema_newer_is_loud_on_postgres() {\n    fail_loud("RIVET_STATE_SCHEMA_NEWER", SourceType::Postgres)\n}\n', ""))
        gone = stale(root, FIXTURE)
        assert len(gone) == 1 and gone[0].startswith(f"{CELLS}:"), "a deleted cell leaves the cell file stale"
        write(root, FIXTURE)
        (root / MATRIX).write_text(matrix.replace("RIVET_SOURCE_CDC_LOG_GAP", "RIVET_SOURCE_CDC_TRUNCATED"))
        assert stale(root, FIXTURE)[0].startswith(f"{MATRIX}:"), "a hand edit of the matrix is stale"
        write(root, FIXTURE)
        grown = dict(FIXTURE, rows=[*FIXTURE["rows"], {"code": "RIVET_LOAD_COUNT_MISMATCH"}])
        assert [s.split(":")[0] for s in stale(root, grown)] == [MATRIX, CELLS], "a code added to the registry makes both files stale"
        extra = root / "tests/other.rs"
        extra.write_text(f"{BEGIN}\nfn hand() {{}}\n{generated_regions.CLOSE}\n")
        assert any(s.startswith("tests/other.rs") for s in stale(root, FIXTURE)), "a fail-loud region in another file is stale"
        extra.unlink()
    refused = {
        "a code twice": dict(FIXTURE, rows=[FIXTURE["rows"][0], FIXTURE["rows"][0]]),
        "an engine that is not a SourceType": dict(FIXTURE, engines=["postgres", "db2"]),
        "a code outside the RIVET_ namespace": dict(FIXTURE, rows=[{"code": "SOURCE_CDC_LOG_GAP"}]),
        "a code every engine refuses": dict(FIXTURE, refused=[{"engine": e, "code": "RIVET_SOURCE_CDC_LOG_GAP"} for e in FIXTURE["engines"]]),
    }
    for case, spec in refused.items():
        with tempfile.TemporaryDirectory() as tmp:
            fixture(Path(tmp))
            try:
                rows(Path(tmp), spec)
            except AxisError:
                continue
            raise AssertionError(f"{case}: generated without a refusal")
    print("fail_loud_matrix self-test: ok")


def main(argv: list[str]) -> int:
    """Check or write from the rows on stdin, or self-test."""
    try:
        if argv == ["--self-test"]:
            self_test()
            return 0
        if argv not in ([], ["--write"]):
            print(__doc__, file=sys.stderr)
            return 2
        spec = json.load(sys.stdin)
        if argv == ["--write"]:
            write(ROOT, spec)
        bad = stale(ROOT, spec)
        if bad:
            print("\n".join(bad), file=sys.stderr)
            print("the committed files are not the generator's output: RIVET_FAIL_LOUD_MATRIX_WRITE=1 cargo test --test offline_suite fail_loud_matrix", file=sys.stderr)
            return 1
        print(json.dumps(counts(ROOT, spec), sort_keys=True))
    except AxisError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
