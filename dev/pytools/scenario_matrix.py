"""Scenario matrices and their wrapper cells generated from the registry in tests/scenarios/src/attr.rs (design rule 18)."""

from __future__ import annotations

import json
import re
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools import generated_regions  # noqa: E402
from dev.pytools.cycle_matrix import AxisError, first_difference  # noqa: E402

BEGIN = generated_regions.SCENARIO
CELLS = generated_regions.SCENARIO_FILE
CELLS_HEAD = "//! The generated wrapper cells of the scenario matrices: one test per cell whose body is a fn of tests/scenarios.\n"
MAX_WIDTH = 100
SUITE = "tests/offline_suite.rs"
MOD_LINE = '#[path = "offline/scenario_cells.rs"]\nmod scenario_cells;\n'


def matrix_text(matrix: dict) -> str:
    """The matrix file one registry entry makes."""
    name = matrix["slug"]
    ids = [r["id"] for r in matrix["rows"]]
    if len(set(ids)) != len(ids):
        raise AxisError(f"{name}: a row id is named twice: {sorted(i for i in ids if ids.count(i) > 1)}")
    out = [matrix["header"], f"axis: {matrix['axis']}\n", f"engines: [{', '.join(matrix['columns'])}]\n", "\nscenarios:\n"]
    for row in matrix["rows"]:
        out.append(f"  - id: {row['id']}\n    what: {json.dumps(row['what'], ensure_ascii=False)}\n")
        if row.get("codes"):
            out.append(f"    code: [{', '.join(row['codes'])}]\n")
        if row.get("needs"):
            out.append(f"    needs: [{', '.join(row['needs'])}]\n")
        if row["axis"] == "once":
            (cell,) = row["cells"]
            out.append(f"    varies: none\n    cell: {{ test: {cell['test']} }}\n")
        else:
            columns = [c["column"] for c in row["cells"]]
            whole = [c for c in matrix["columns"] if c in columns or not row.get("needs")]
            if columns != whole:
                raise AxisError(f"{name}/{row['id']}: cells {columns} are not the columns {matrix['columns']}")
            out.extend(f"    {c['column']}: {{ test: {c['test']} }}\n" for c in row["cells"])
        out.append("\n")
    return "".join(out).rstrip("\n") + "\n"


def region_text(matrices: list[dict]) -> str | None:
    """The wrapper tests of every cell whose body is a fn of tests/scenarios, as rustfmt writes them; None when no row has one."""
    tests, uses = [], set()
    for matrix in matrices:
        for row in matrix["rows"]:
            for c in row["cells"]:
                w = c["wrapper"]
                if w is None:
                    continue
                column = "None"
                if w["column"] is not None:
                    column = f"Some(Column::{w['variant']}({w['enum']}::{w['column']}))"
                    uses.add(f"use rivet::config::{w['enum']};")
                call = f"    Scenario::{w['scenario']}.run_cell({column});"
                if len(call) > MAX_WIDTH:
                    raise AxisError(f"{row['id']}: the wrapper line is wider than {MAX_WIDTH} columns")
                tests.append(f"#[test]\nfn {c['test']}() {{\n{call}\n}}\n")
    if not tests:
        return None
    head = "\n".join(sorted(uses | {"use rivet_scenarios::attr::{Column, Scenario};"})) + "\n"
    return head + "\n" + "\n".join(tests)


def cells_text(current: str, matrices: list[dict]) -> str | None:
    """The wrapper file with its region replaced by the generator's output; None when no row has a wrapper and the file must not exist."""
    body = region_text(matrices)
    if body is None:
        return None
    try:
        return generated_regions.with_regions(current, BEGIN, body)
    except ValueError as e:
        raise AxisError(str(e)) from e


def wanted(root: Path, registry: dict) -> dict[str, str | None]:
    """Every file the registry makes: each matrix file and the wrapper file; None marks a file that must be absent."""
    matrices = registry["matrices"]
    cells = root / CELLS
    out = {f"docs/{m['slug']}-matrix.yaml": matrix_text(m) for m in matrices}
    out[CELLS] = cells_text(cells.read_text() if cells.exists() else CELLS_HEAD, matrices)
    return out


def difference(rel: str, have: str, want: str) -> str:
    """The first differing line of a file, with the row or fn it falls in."""
    message = first_difference(rel, have, want)
    line = int(message.split(":")[1])
    lines = want.splitlines()
    if "committed nothing" in message:
        while line < len(lines) and not lines[line - 1].strip():
            line += 1
        message = f"{rel}:{line}: committed nothing, generated `{lines[line - 1]}`"
    named = [m.group(1) for text in lines[:line] if (m := re.match(r"\s*(?:- id: |fn )(\w+)", text))]
    return f"{message} (row `{named[-1]}`)" if named else message


def stale(root: Path, registry: dict) -> list[str]:
    """The first difference of each file that is not the generator's output, and every region no generator owns."""
    out = []
    want_all = wanted(root, registry)
    for rel, want in want_all.items():
        path = root / rel
        if want is None:
            if path.exists():
                out.append(f"{rel}: no row has a wrapper, delete this file")
            continue
        have = path.read_text() if path.exists() else ""
        if have != want:
            out.append(difference(rel, have, want))
    suite = root / SUITE
    declared = suite.exists() and MOD_LINE in suite.read_text()
    if (want_all[CELLS] is not None) != declared:
        out.append(f"{SUITE}: the `mod scenario_cells;` declaration must exist exactly when a row has a wrapper")
    return out + [m for m in generated_regions.foreign(root, {BEGIN: {root / CELLS}}) if BEGIN in m]


def write(root: Path, registry: dict) -> None:
    """Rewrite every file to the generator's output."""
    for rel, text in wanted(root, registry).items():
        if text is None:
            (root / rel).unlink(missing_ok=True)
        else:
            (root / rel).write_text(text)


def cell(column: str | None, test: str, scenario: str | None) -> dict:
    """A fixture cell; a scenario name makes it a wrapped one."""
    wrapper = None if scenario is None else {"scenario": scenario, "variant": "Destination", "enum": "DestinationType", "column": column and column.capitalize()}
    return {"column": column, "test": test, "wrapper": wrapper}


FIXTURE = {
    "matrices": [
        {
            "slug": "destination",
            "header": "# header\n\n",
            "axis": "DestinationType",
            "columns": ["local", "s3"],
            "rows": [
                {"id": "a_once", "what": "one body", "axis": "once", "cells": [cell(None, "a_once", "AOnce")]},
                {"id": "a_external", "what": "a body elsewhere", "axis": "once", "cells": [cell(None, "t_external", None)]},
                {"id": "a_coded_external", "what": "a body elsewhere that raises codes", "axis": "once", "codes": ["RIVET_A", "RIVET_B"], "cells": [cell(None, "t_one", None)]},
                {"id": "a_per_column", "what": "one body, a cell per column", "axis": "columns", "cells": [cell("local", "a_per_column_on_local", "APerColumn"), cell("s3", "a_per_column_on_s3", "APerColumn")]},
                {"id": "a_needing", "what": "bodies elsewhere, a column refused", "axis": "columns", "needs": ["range_split"], "cells": [cell("local", "t_each_local", None)]},
            ],
        }
    ]
}


def self_test() -> None:
    """The generator over a fixture: what it writes, the stale file it names and each registry it refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "docs").mkdir()
        (root / "tests/offline").mkdir(parents=True)
        (root / SUITE).write_text("// suite\n")
        assert "destination-matrix.yaml:" in stale(root, FIXTURE)[0], "a missing matrix is stale"
        write(root, FIXTURE)
        assert any("mod scenario_cells" in m for m in stale(root, FIXTURE)), "a wrapper file whose mod line is missing is stale"
        (root / SUITE).write_text(f"// suite\n{MOD_LINE}")
        assert stale(root, FIXTURE) == [], stale(root, FIXTURE)
        text = (root / "docs/destination-matrix.yaml").read_text()
        assert "    varies: none\n    cell: { test: a_once }\n" in text and "    cell: { test: t_external }\n" in text, text
        assert "    code: [RIVET_A, RIVET_B]\n    varies: none\n    cell: { test: t_one }\n" in text, text
        assert "    local: { test: a_per_column_on_local }\n    s3: { test: a_per_column_on_s3 }\n" in text and "na:" not in text, text
        rust = (root / CELLS).read_text()
        assert "Scenario::APerColumn.run_cell(Some(Column::Destination(DestinationType::S3)));" in rust and "Scenario::AOnce.run_cell(None);" in rust, rust
        assert "    needs: [range_split]\n    local: { test: t_each_local }\n" in text and "t_each_s3" not in text, text
        assert "t_external" not in rust and "t_each" not in rust, "a body elsewhere has no wrapper"
        (root / "docs/destination-matrix.yaml").write_text(text.replace("a_per_column_on_s3", "other"))
        assert "(row `a_per_column`)" in stale(root, FIXTURE)[0], stale(root, FIXTURE)
        (root / "docs/destination-matrix.yaml").write_text(text)
        (root / CELLS).write_text(rust.replace("run_cell(None)", "run_cell(Some(Column::Destination(DestinationType::S3)))"))
        assert "(row `a_once`)" in stale(root, FIXTURE)[0], stale(root, FIXTURE)
        (root / CELLS).write_text(rust)
        rows = FIXTURE["matrices"][0]["rows"]
        grown = {"matrices": [dict(FIXTURE["matrices"][0], rows=rows + [dict(rows[0], id="a_new_row")])]}
        assert "(row `a_new_row`)" in stale(root, grown)[0], stale(root, grown)
        none = {"matrices": [dict(FIXTURE["matrices"][0], rows=[rows[1]])]}
        write(root, none)
        assert not (root / CELLS).exists(), "no wrapper, no file"
        assert any("mod scenario_cells" in m for m in stale(root, none)), "a mod line with no file is stale"
        (root / SUITE).write_text("// suite\n")
        assert stale(root, none) == [], stale(root, none)
        (root / CELLS).write_text(CELLS_HEAD)
        assert any(CELLS in m and "delete" in m for m in stale(root, none)), "an empty wrapper file is stale"
    entry = FIXTURE["matrices"][0]
    short = {"matrices": [dict(entry, rows=[dict(entry["rows"][3], cells=entry["rows"][3]["cells"][:1])])]}
    twice = {"matrices": [dict(entry, rows=[entry["rows"][0], entry["rows"][0]])]}
    needing = entry["rows"][4]
    unknown = {"matrices": [dict(entry, rows=[dict(needing, cells=[cell("gcs", "t_each_gcs", None)])])]}
    disordered = {"matrices": [dict(entry, rows=[dict(needing, cells=[cell("s3", "t_each_s3", None), cell("local", "t_each_local", None)])])]}
    cases = {"a row with a missing column": short, "a row named twice": twice, "a column the matrix does not have": unknown, "columns out of order": disordered}
    for case, registry in cases.items():
        try:
            matrix_text(registry["matrices"][0])
        except AxisError:
            continue
        raise AssertionError(f"{case}: generated without a refusal")
    print("scenario_matrix self-test: ok")


def main(argv: list[str]) -> int:
    """Check or write from the registry on stdin, or self-test."""
    try:
        if argv == ["--self-test"]:
            self_test()
            return 0
        if argv not in ([], ["--write"]):
            print(__doc__, file=sys.stderr)
            return 2
        registry = json.load(sys.stdin)
        if argv == ["--write"]:
            write(ROOT, registry)
        bad = stale(ROOT, registry)
        if bad:
            print("\n".join(bad), file=sys.stderr)
            print("the committed files are not the generator's output: RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix", file=sys.stderr)
            return 1
        rows = [r for m in registry["matrices"] for r in m["rows"]]
        print(json.dumps({"rows": len(rows), "cells": sum(len(r["cells"]) for r in rows)}, sort_keys=True))
    except AxisError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
