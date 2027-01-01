"""What every dev tool knows of a warehouse beyond its name: its other spellings and the stand service that reads it."""

from __future__ import annotations

import functools
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.per_engine import PerEngine  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
TARGETS = "crates/rivet-config/src/config/load_target.rs"
ARM = re.compile(r'LoadTargetKind::\w+ => "(\w+)"')


@functools.cache
def warehouse_keys(root: Path = ROOT) -> tuple[str, ...]:
    """The name of every `LoadTargetKind`, in the product's order; none is an error."""
    names = tuple(dict.fromkeys(ARM.findall((root / TARGETS).read_text())))
    if not names:
        raise ValueError(f"{TARGETS} names no warehouse")
    return names


class PerWarehouse(PerEngine):
    """The base of a family with one class per warehouse."""

    @classmethod
    def keys(cls) -> tuple[str, ...]:
        """The names a warehouse family answers for: the product's load targets."""
        return warehouse_keys()


class Warehouse(PerWarehouse):
    """One warehouse; by default it has one spelling, is read through its own service and holds a date before year 1.

    `json_type` is the type its column takes when `columns:` declares a text column `json`, where the type ledger
    records one.
    """

    words: tuple[str, ...] = ()
    json_type: str | None = None
    holds_bc = True

    @property
    def read_by(self) -> str:
        """The stand service that reads what a load left."""
        return self.engine


class BigQuery(Warehouse):
    """BigQuery."""

    engine = "bigquery"
    words = ("bq",)
    json_type = "JSON"
    holds_bc = False


class Snowflake(Warehouse):
    """Snowflake."""

    engine = "snowflake"
    words = ("sf",)


class ClickHouse(Warehouse):
    """ClickHouse."""

    engine = "clickhouse"
    words = ("ch",)


class Iceberg(Warehouse):
    """Iceberg: files at the destination and no service of its own."""

    engine = "iceberg"
    read_by = "duckdb"
