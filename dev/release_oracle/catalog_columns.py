"""What a server's catalog can say of a table, a key and a NOT NULL, held against what rivet's answers were written for.

An answer about a key or a NOT NULL is a reading of catalog columns (ADR-0047). A server release that adds a column or a
coded value can change what the old ones mean: PostgreSQL 18 holds NOT NULL as constraint rows and a key WITHOUT OVERLAPS
as a primary key. `cdc_versions` asks each release it starts; a column or a value that dev/release-oracle/catalog-known.yaml
does not name is a FAIL row that names it. MongoDB has no such catalog.

    python3 -m dev.release_oracle.catalog_columns --self-test
"""

from __future__ import annotations

import re
import sys
from collections.abc import Callable, Mapping

from . import property_no_silent_null as nsn, property_no_silent_null_cdc as grid
from .core import ROOT, Ledger, Proc, read_yaml

__all__ = ["verify_catalog_columns"]

SCENARIO = "catalog_columns"
KNOWN = ROOT / "dev/release-oracle/catalog-known.yaml"
TOLD = re.compile(r"@@([^@]+)@@")
#: One table that holds each ordinary constraint, so the release shows how it writes them down.
PROBE = ("CREATE TABLE catalog_probe (id INT NOT NULL PRIMARY KEY, u INT NOT NULL UNIQUE, up INT, n INT CHECK (n > 0), "
         "FOREIGN KEY (up) REFERENCES catalog_probe (id))")
Ask = Callable[[str, str, str], Proc]


def told(ask: Ask, engine: str, url: str, statement: str) -> set[str]:
    """Every name one statement prints between its marks; a refused or an empty answer raises."""
    p = ask(engine, url, statement)
    names = {name.strip() for name in TOLD.findall(p.out)}
    if not p.ok or not names:
        raise RuntimeError(f"the catalog did not answer `{statement[:120]}`: {p.out.strip()[-300:]}")
    return names


def read(engine: str, row: Mapping, ask: Ask = nsn.sql) -> set[str]:
    """`relation.column` for every catalog column of the release and `relation.column=value` for every coded value it uses."""
    url = grid.DML_STAND.get(engine, grid.CDC_STAND[engine])
    ask(engine, url, "DROP TABLE catalog_probe;")
    made = ask(engine, url, f"{PROBE};")
    if not made.ok:
        raise RuntimeError(f"the probe table was refused: {made.out.strip()[-300:]}")
    try:
        return set().union(*(told(ask, engine, url, f"{statement.strip()};") for statement in row["ask"]))
    finally:
        ask(engine, url, "DROP TABLE catalog_probe;")


def known(row: Mapping) -> set[str]:
    """The same names as the file lists them."""
    columns = {f"{relation}.{column}" for relation, listed in row["columns"].items() for column in listed.split()}
    return columns | {f"{column}={value}" for column, values in row["values"].items() for value in values}


def verify_catalog_columns(led: Ledger, engine: str, version: str) -> None:
    """Fail on each catalog column or coded value of the running release that the file does not name."""
    row = read_yaml(KNOWN).get(engine)
    if row is None:
        led.not_applicable(engine, version, SCENARIO, "-", "the server keeps no catalog of keys and NOT NULL")
        return
    what = f"catalog columns[{engine} {version}]"
    try:
        seen = read(engine, row)
    except RuntimeError as e:
        led.failed(engine, version, SCENARIO, "-", f"{what}: {e}", "no answer")
        return
    new = sorted(seen - known(row))
    if new:
        led.failed(engine, version, SCENARIO, "-", f"{what}: new in this release: {', '.join(new)}. Read what each one says of a table, a key or a "
                   f"NOT NULL, correct the answer in the engine's crate if it changes one, then name it in {KNOWN.relative_to(ROOT)}", "new in the catalog")
        return
    led.passed(engine, version, SCENARIO, "-", f"{what}: {len(seen)} columns and coded values, all known")


def self_test() -> None:
    """A known catalog passes, a new column and a new value are each named, a silent server and a refused probe raise."""
    row = {"ask": ["columns", "values"], "columns": {"t": "a b"}, "values": {"t.a": ["x", " "]}}

    def server(columns: str, values: str, probe: int = 0) -> Ask:
        """A server that prints `columns` and `values` and whose CREATE exits `probe`."""
        return lambda _e, _u, s: Proc([], probe if s.startswith("CREATE") else 0, {"columns;": columns, "values;": values}.get(s, ""), "")

    assert read("postgres", row, server("@@t.a@@\n@@t.b@@", "@@t.a=x@@")) <= known(row)
    assert read("postgres", row, server("@@t.a@@ @@t.c@@", "@@t.a=n@@")) - known(row) == {"t.c", "t.a=n"}
    for silent in (server("", "@@t.a=x@@"), server("@@t.a@@", "@@t.a=x@@", probe=1)):
        try:
            read("postgres", row, silent)
        except RuntimeError:
            continue
        raise AssertionError("a catalog that did not answer was read")
    real = read_yaml(KNOWN)
    assert set(real) == set(grid.CDC_STAND) - {"mongo"}, f"every SQL engine has its row: {sorted(real)}"
    for engine, listed in real.items():
        assert all(column in known(listed) for column in listed["values"]), f"{engine}: a coded column the file does not list"
    print(f"catalog columns self-test: OK ({', '.join(f'{e} {len(known(r))}' for e, r in real.items())})")


if __name__ == "__main__":
    if sys.argv[1:] != ["--self-test"]:
        raise SystemExit(__doc__)
    self_test()
