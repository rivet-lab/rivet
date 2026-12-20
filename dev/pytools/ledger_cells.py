"""The cells of a coverage ledger row (docs/*-matrix.yaml): one per column of the ledger's axis, or the one cell of a row that varies over nothing."""

from __future__ import annotations

import sys
from pathlib import Path

NO_AXIS = "none"
ROW_AXES = ("engine", "runner", "target", NO_AXIS)
AXIS_OF_ENUM = {"SourceType": "engine", "ExportTarget": "target", "DestinationType": "target", "LoadTargetKind": "target"}
RUNNER_LEDGERS = ("docs/runner-coverage-matrix.yaml", "docs/durability-ordering-matrix.yaml")
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


class AxisError(ValueError):
    """A row whose `varies` is unknown, names another ledger's axis, or disagrees with the cells it carries."""


def ledger_axis(path: str, doc: dict) -> str | None:
    """The axis a row of the ledger at `path` varies over when it states none; None for a ledger whose columns are no row axis."""
    if path in RUNNER_LEDGERS:
        return "runner"
    return AXIS_OF_ENUM.get(doc.get("axis") or "")


def varies_over_nothing(row: dict) -> bool:
    """Whether the row declares `varies: none`."""
    return row.get("varies") == NO_AXIS


def row_cells(columns: list[str], row: dict, axis: str | None, rel: str = "a ledger", root: Path = ROOT) -> list[tuple[str, dict]]:
    """Every `(column, cell)` the row grades: `(NO_AXIS, cell)` for a row that varies over nothing, else one per column of a ledger whose axis is `axis`, a cited column resolved by `contract_cells.cited_cells` to the cited row's cell with its `cites`."""
    rid, varies = row.get("id"), row.get("varies")
    if varies is not None and varies not in ROW_AXES:
        raise AxisError(f"row {rid}: `varies: {varies}` is not one of {', '.join(ROW_AXES)}")
    if varies == NO_AXIS:
        kept = [c for c in columns if c in row]
        if kept:
            raise AxisError(f"row {rid}: declares `varies: none` and also carries the column cells {kept}")
        if not isinstance(row.get("cell"), dict):
            raise AxisError(f"row {rid}: declares `varies: none` and carries no `cell:`")
        return [(NO_AXIS, row["cell"])]
    if varies is not None and varies != axis:
        raise AxisError(f"row {rid}: declares `varies: {varies}`, but the ledger's columns are {axis}")
    if "cell" in row:
        raise AxisError(f"row {rid}: carries a `cell:` but varies over its columns")
    from dev.pytools.contract_cells import cited_cells

    cited = cited_cells(root, rel, row, columns)
    own = {c: row[c] for c in columns if isinstance(row.get(c), dict)}
    cells = own | {c: {**x.cell, "cites": f"{x.rel}#{x.row}"} for c, x in cited.items()}
    return [(c, cells[c]) for c in columns if c in cells]


def ledger_rows(root: Path = ROOT) -> list[tuple[str, dict, list[tuple[str, dict]]]]:
    """`(ledger, row, cells)` of every row of every coverage ledger under `root`."""
    import yaml

    out = []
    for path in sorted((root / "docs").glob("*-matrix.yaml")):
        rel = path.relative_to(root).as_posix()
        doc = yaml.safe_load(path.read_text()) or {}
        axis = ledger_axis(rel, doc)
        for row in doc.get("scenarios") or []:
            try:
                out.append((rel, row, row_cells(doc.get("engines") or [], row, axis, rel, root)))
            except AxisError as e:
                raise AxisError(f"{rel} {e}") from None
    return out


def refused(columns: list[str], row: dict, axis: str | None) -> bool:
    """Whether `row_cells` refuses the row."""
    try:
        row_cells(columns, row, axis)
    except AxisError:
        return True
    return False


def self_test() -> None:
    """A wrong, unknown or missing axis is refused, and every row of the committed ledgers resolves."""
    cols = ["postgres", "mysql"]
    none = {"id": "n", "varies": "none", "cell": {"test": "t"}}
    columns = {"id": "c", "postgres": {"test": "t"}, "mysql": {"na": "no such type"}}
    assert row_cells(cols, none, "engine") == [("none", {"test": "t"})]
    assert row_cells(cols, columns, "engine") == [("postgres", {"test": "t"}), ("mysql", {"na": "no such type"})]
    assert row_cells(cols, {**columns, "varies": "engine"}, "engine") == row_cells(cols, columns, "engine")
    assert refused(cols, {**none, "varies": "runner"}, "engine"), "a `varies: none` row set to another ledger's axis is refused"
    assert refused(cols, {**none, "varies": "engine"}, "engine"), "a `varies: none` row set to its ledger's axis keeps a lone cell and is refused"
    assert refused(cols, {k: v for k, v in none.items() if k != "varies"}, "engine"), "a lone cell with its `varies` line deleted is refused"
    assert refused(cols, {**none, "varies": "engines"}, "engine"), "an unknown axis is refused"
    assert refused(cols, {**columns, "varies": "runner"}, "engine"), "a column row naming another ledger's axis is refused"
    assert refused(cols, {**columns, "varies": "none", "cell": {"test": "t"}}, "engine"), "a `varies: none` row that keeps column cells is refused"
    assert refused(cols, {"id": "e", "varies": "none"}, "engine"), "a `varies: none` row with no cell is refused"
    cited = {"id": "s", "cites": "docs/sabotage-matrix.yaml#refusal_source_cdc_undecodable", "oracle": {"test": "t"}}
    got = dict(row_cells(["mysql", "oracle"], cited, "engine"))
    assert got["oracle"] == {"test": "t"} and got["mysql"]["cites"] == cited["cites"] and "test" in got["mysql"], got
    assert ledger_axis("docs/runner-coverage-matrix.yaml", {}) == "runner"
    assert ledger_axis("docs/sabotage-matrix.yaml", {"axis": "SourceType"}) == "engine"
    assert ledger_axis("docs/load-mode-matrix.yaml", {"axis": "LoadMode"}) is None
    rows = ledger_rows()
    nothing = sum(1 for _, row, _ in rows if varies_over_nothing(row))
    assert nothing >= 80, f"only {nothing} committed rows declare `varies: none`: the reader or the field moved"


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        print("ledger_cells self-test: ok")
    else:
        print(__doc__.strip(), file=sys.stderr)
        sys.exit(2)
