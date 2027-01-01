"""What DuckDB reads from two sets of Parquet parts: the comparison that ignores only where pages and row groups are cut."""

from __future__ import annotations

from pathlib import Path


def shape(con, parts: list[str]) -> tuple[list[tuple], list[tuple]]:
    """The parts' schema as DuckDB reads it: the columns in order, and every Parquet field's physical and logical type."""
    cols = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [parts]).fetchall()
    fields = con.execute("SELECT DISTINCT name, type, type_length, repetition_type, converted_type, logical_type "
                         "FROM parquet_schema(?) ORDER BY ALL", [parts]).fetchall()
    return [c[:2] for c in cols], fields


def storage(con, parts: list[str]) -> list[tuple]:
    """How each column is stored: compression, encodings, bloom filter, and which statistics its row groups carry."""
    return con.execute("""
        SELECT path_in_schema, list_sort(list(DISTINCT compression)), list_sort(list(DISTINCT encodings)),
               bool_or(bloom_filter_offset IS NOT NULL), bool_or(stats_min_value IS NOT NULL),
               bool_or(stats_max_value IS NOT NULL), bool_and(stats_null_count IS NOT NULL)
        FROM parquet_metadata(?) GROUP BY 1 ORDER BY 1""", [parts]).fetchall()


def only_rows(con, prev: list[str], cur: list[str], select: str = "*", ordered: bool = False) -> tuple[int, int]:
    """How many rows only `prev` holds and only `cur` holds, duplicates counted, of the columns `select` reads; `ordered` adds a row's place in its file."""
    rest = f"SELECT {select} FROM read_parquet(?{', file_row_number = true' if ordered else ''})"
    count = lambda a, b: con.execute(f"SELECT count(*) FROM ({rest} EXCEPT ALL {rest})", [a, b]).fetchone()[0]  # noqa: E731
    return count(prev, cur), count(cur, prev)


def content_differs(prev: list[str], cur: list[str], select: str = "*", placed: bool = True) -> str | None:
    """Why two runs' parts differ to a reader in schema, footer metadata, storage, rows (as `select` reads them) or, when `placed`, their order; None when they do not."""
    import duckdb

    if not prev or not cur:
        return f"{len(prev)} parts against {len(cur)}"
    with duckdb.connect() as con:
        was, now = shape(con, prev), shape(con, cur)
        if was != now:
            return f"schema {sorted(set(map(str, was[0] + was[1])) ^ set(map(str, now[0] + now[1])))[:4]}"
        meta = [con.execute("SELECT DISTINCT key, value FROM parquet_kv_metadata(?) ORDER BY ALL", [p]).fetchall() for p in (prev, cur)]
        if meta[0] != meta[1]:
            return f"footer metadata {sorted({k.decode() for k, _ in set(meta[0]) ^ set(meta[1])})}"
        kept = storage(con, prev), storage(con, cur)
        if kept[0] != kept[1]:
            return f"column storage {sorted(set(map(str, kept[0])) ^ set(map(str, kept[1])))[:4]}"
        only = only_rows(con, prev, cur, select)
        if any(only):
            return f"{only[0]} rows only in the previous release's parts, {only[1]} only in this one's"
        moved = only_rows(con, prev, cur, select, ordered=True)[0] if placed else 0
    return f"{moved} rows stand at another place in their file" if moved else None


def parts_under(root: Path) -> list[str]:
    """Every Parquet file under `root`."""
    return sorted(map(str, root.rglob("*.parquet")))


def self_test() -> None:
    """Equal rows in other bytes are equal; another value, type, duplicate count, column or row order, storage or footer entry is not."""
    import tempfile

    import duckdb
    import pyarrow.parquet

    base = "SELECT i::BIGINT AS id, 'v' || i AS v, i % 9 AS r FROM range(5000) t(i)"
    cases = {
        "other page and row group cuts": (base, "ROW_GROUP_SIZE 2048, KV_METADATA {k: 'a'}", False),
        "another compression": (base, "COMPRESSION zstd, KV_METADATA {k: 'a'}", True),
        "another encoding": (base, "PARQUET_VERSION v2, KV_METADATA {k: 'a'}", True),
        "no bloom filter": (base, "WRITE_BLOOM_FILTER false, KV_METADATA {k: 'a'}", True),
        "another row order": (f"{base} ORDER BY i DESC", "KV_METADATA {k: 'a'}", True),
        "a changed value": (base.replace("'v' || i", "CASE i WHEN 7 THEN 'x' ELSE 'v' || i END"), "KV_METADATA {k: 'a'}", True),
        "a value turned NULL": (base.replace("'v' || i", "CASE i WHEN 7 THEN NULL ELSE 'v' || i END"), "KV_METADATA {k: 'a'}", True),
        "another type": (base.replace("BIGINT", "INTEGER"), "KV_METADATA {k: 'a'}", True),
        "a row written twice": (f"{base} UNION ALL SELECT 7, 'v7', 7", "KV_METADATA {k: 'a'}", True),
        "another column order": ("SELECT 'v' || i AS v, i::BIGINT AS id, i % 9 AS r FROM range(5000) t(i)", "KV_METADATA {k: 'a'}", True),
        "another footer entry": (base, "KV_METADATA {k: 'b'}", True),
    }
    wrong = []
    with tempfile.TemporaryDirectory() as td:
        was = Path(td) / "was.parquet"
        duckdb.sql(f"COPY ({base}) TO '{was}' (FORMAT parquet, KV_METADATA {{k: 'a'}})")
        for n, (name, (query, options, differs)) in enumerate(cases.items()):
            now = Path(td) / f"now{n}.parquet"
            duckdb.sql(f"COPY ({query}) TO '{now}' (FORMAT parquet, {options})")
            if (content_differs([str(was)], [str(now)]) is not None) != differs or was.read_bytes() == now.read_bytes():
                wrong.append(name)
        kept = [str(Path(td) / f"statistics-{on}.parquet") for on in (True, False)]
        for path, on in zip(kept, (True, False)):
            pyarrow.parquet.write_table(pyarrow.table({"id": range(5000)}), path, write_statistics=on)
        if "column storage" not in (content_differs(kept[:1], kept[1:]) or ""):
            wrong.append("no statistics")
        moved = Path(td) / "moved.parquet"
        duckdb.sql(f"COPY ({base} ORDER BY i DESC) TO '{moved}' (FORMAT parquet, KV_METADATA {{k: 'a'}})")
        changed = Path(td) / "changed.parquet"
        duckdb.sql(f"COPY ({base.replace("'v' || i", "CASE i WHEN 7 THEN 'x' ELSE 'v' || i END")}) TO '{changed}' (FORMAT parquet, KV_METADATA {{k: 'a'}})")
        but_v = "COLUMNS(c -> c <> 'v')"
        if content_differs([str(was)], [str(moved)], placed=False) or not content_differs([str(was)], [str(changed)], placed=False):
            wrong.append("rows without their place")
        if content_differs([str(was)], [str(changed)], but_v) or not content_differs([str(was)], [str(moved)], but_v):
            wrong.append("rows without one column")
        if content_differs([str(was)], []) is None:
            wrong.append("no part on one side")
    assert not wrong, f"graded wrong: {wrong}"
    print(f"parquet_content self-test ok: {len(cases) + 4} cases")


if __name__ == "__main__":
    self_test()
