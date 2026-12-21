"""A scenario matrix generated from the scenario attribute registry in tests/scenarios (design rule 18, ADR-0042 D8 amendment of 2026-12-21).

A row is one `Scenario` of `tests/scenarios/src/attr.rs`: its id, prose, axis and the test fn that grades each cell. A column is a
value of the product enum the matrix is keyed on (`DestinationType::ALL`); a row that runs once carries one `cell:`. No cell is
written by hand and no `na:` is written at all: a column with no body is refused by the registry before it reaches this file.

The registry comes from the compiled harness on stdin (tests/offline/scenario_matrix_guard.rs builds it from `Scenario::ALL`).

    <registry JSON> | python3 -m dev.pytools.scenario_matrix           # the matrix equals the output; the counts as JSON
    <registry JSON> | python3 -m dev.pytools.scenario_matrix --write   # rewrite it
    python3 -m dev.pytools.scenario_matrix --self-test
    RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix   # the guard pipes the registry and writes
"""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dev.pytools.cycle_matrix import AxisError, first_difference  # noqa: E402

HEADERS = {
    "destination": """\
# Destination-backend correctness matrix: one row per scenario body that grades the destination dimension.
# GENERATED, do not edit: `RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix`
# (dev/pytools/scenario_matrix.py over `Scenario::ALL` of tests/scenarios/src/attr.rs).
#
# Row = one scenario body, declared once by the scenario attribute. Columns = `DestinationType::ALL`.
# A row whose property has no destination axis says so in its attribute and carries one `cell:`.
# A cell is a test fn; a column with no body and no product answer refusing it cannot be generated.

""",
}


def text_of(registry: dict) -> str:
    """The matrix file the registry's rows make."""
    name = registry["matrix"]
    if name not in HEADERS:
        raise AxisError(f"no scenario matrix named {name!r}; known: {sorted(HEADERS)}")
    ids = [r["id"] for r in registry["rows"]]
    if len(set(ids)) != len(ids):
        raise AxisError(f"{name}: a row id is named twice: {sorted(i for i in ids if ids.count(i) > 1)}")
    out = [HEADERS[name], f"axis: {registry['axis']}\n", f"engines: [{', '.join(registry['columns'])}]\n", "\nscenarios:\n"]
    for row in registry["rows"]:
        out.append(f"  - id: {row['id']}\n    what: {json.dumps(row['what'], ensure_ascii=False)}\n")
        if row["axis"] == "once":
            (cell,) = row["cells"]
            out.append(f"    varies: none\n    cell: {{ test: {cell['test']} }}\n")
        else:
            columns = [c["column"] for c in row["cells"]]
            if columns != registry["columns"]:
                raise AxisError(f"{name}/{row['id']}: cells {columns} are not the columns {registry['columns']}")
            out.extend(f"    {c['column']}: {{ test: {c['test']} }}\n" for c in row["cells"])
        out.append("\n")
    return "".join(out).rstrip("\n") + "\n"


def stale(root: Path, registry: dict) -> list[str]:
    """The first difference between the committed matrix and the generator's output, if any."""
    rel = f"docs/{registry['matrix']}-matrix.yaml"
    path = root / rel
    want = text_of(registry)
    have = path.read_text() if path.exists() else ""
    return [first_difference(rel, have, want)] if have != want else []


def write(root: Path, registry: dict) -> None:
    """Rewrite the matrix to the generator's output."""
    (root / f"docs/{registry['matrix']}-matrix.yaml").write_text(text_of(registry))


FIXTURE = {
    "matrix": "destination",
    "axis": "DestinationType",
    "columns": ["local", "s3"],
    "rows": [
        {"id": "a_once", "what": "one body", "axis": "once", "cells": [{"column": None, "test": "t_once"}]},
        {"id": "a_per_column", "what": "a body per column", "axis": "columns", "cells": [{"column": "local", "test": "t_local"}, {"column": "s3", "test": "t_s3"}]},
    ],
}


def self_test() -> None:
    """The generator over a fixture: what it writes, the stale file it names and each registry it refuses."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "docs").mkdir()
        assert stale(root, FIXTURE)[0].startswith("docs/destination-matrix.yaml:"), "a missing matrix is stale"
        write(root, FIXTURE)
        assert stale(root, FIXTURE) == [], stale(root, FIXTURE)
        text = (root / "docs/destination-matrix.yaml").read_text()
        assert "  - id: a_once\n" in text and "    varies: none\n    cell: { test: t_once }\n" in text, text
        assert "    local: { test: t_local }\n    s3: { test: t_s3 }\n" in text, text
        assert "na:" not in text, text
        (root / "docs/destination-matrix.yaml").write_text(text.replace("t_s3", "t_other"))
        assert stale(root, FIXTURE), "a hand edit of a cell is stale"
    short = dict(FIXTURE, rows=[dict(FIXTURE["rows"][1], cells=[FIXTURE["rows"][1]["cells"][0]])])
    twice = dict(FIXTURE, rows=[FIXTURE["rows"][0], FIXTURE["rows"][0]])
    for case, registry in {"a row with a missing column": short, "a row named twice": twice, "a matrix with no header": dict(FIXTURE, matrix="other")}.items():
        try:
            text_of(registry)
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
            print("the committed matrix is not the generator's output: RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix", file=sys.stderr)
            return 1
        print(json.dumps({"rows": len(registry["rows"]), "cells": sum(len(r["cells"]) for r in registry["rows"])}, sort_keys=True))
    except AxisError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
