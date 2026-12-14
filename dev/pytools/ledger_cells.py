"""The cells of a coverage ledger row (docs/*-matrix.yaml): one per column of the ledger's axis, or the one cell of a row that varies over nothing."""

from __future__ import annotations

NO_AXIS = "none"


def varies_over_nothing(row: dict) -> bool:
    """Whether the row declares `varies: none`."""
    return row.get("varies") == NO_AXIS


def row_cells(columns: list[str], row: dict) -> list[tuple[str, dict]]:
    """Every `(column, cell)` the row grades: `(NO_AXIS, cell)` for a row that varies over nothing, else one per column."""
    if varies_over_nothing(row):
        return [(NO_AXIS, row["cell"])]
    return [(c, row[c]) for c in columns if isinstance(row.get(c), dict)]
