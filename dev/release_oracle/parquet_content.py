"""What DuckDB reads from two sets of Parquet parts: the comparison that ignores where pages and row groups are cut."""

from __future__ import annotations

from pathlib import Path


def shape(con, parts: list[str]) -> tuple[list[tuple], list[tuple]]:
    """The parts' schema as DuckDB reads it: the columns in order, and every Parquet field's physical and logical type."""
    cols = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [parts]).fetchall()
    fields = con.execute("SELECT DISTINCT name, type, type_length, repetition_type, converted_type, logical_type "
                         "FROM parquet_schema(?) ORDER BY ALL", [parts]).fetchall()
    return [c[:2] for c in cols], fields


def only_rows(con, prev: list[str], cur: list[str], exclude: str = "") -> tuple[int, int]:
    """How many rows only `prev` holds and how many only `cur` holds, duplicates counted, `exclude` left out."""
    rest = f"SELECT *{f' EXCLUDE ({exclude})' if exclude else ''} FROM read_parquet(?)"
    count = lambda a, b: con.execute(f"SELECT count(*) FROM ({rest} EXCEPT ALL {rest})", [a, b]).fetchone()[0]  # noqa: E731
    return count(prev, cur), count(cur, prev)


def content_differs(prev: list[str], cur: list[str]) -> str | None:
    """Why two runs' parts differ to a reader in schema, footer metadata or rows; None when they do not."""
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
        only = only_rows(con, prev, cur)
    return f"{only[0]} rows only in the previous release's parts, {only[1]} only in this one's" if any(only) else None


def parts_under(root: Path) -> list[str]:
    """Every Parquet file under `root`."""
    return sorted(map(str, root.rglob("*.parquet")))


def self_test() -> None:
    """Equal rows in other bytes are equal; another value, type, duplicate count, column order or footer entry is not."""
    import tempfile

    import duckdb

    base = "SELECT i::BIGINT AS id, 'v' || i AS v FROM range(5000) t(i)"
    cases = {
        "other page and row group cuts": (base, "ROW_GROUP_SIZE 2048, COMPRESSION zstd, KV_METADATA {k: 'a'}", False),
        "a changed value": (base.replace("'v' || i", "CASE i WHEN 7 THEN 'x' ELSE 'v' || i END"), "KV_METADATA {k: 'a'}", True),
        "a value turned NULL": (base.replace("'v' || i", "CASE i WHEN 7 THEN NULL ELSE 'v' || i END"), "KV_METADATA {k: 'a'}", True),
        "another type": (base.replace("BIGINT", "INTEGER"), "KV_METADATA {k: 'a'}", True),
        "a row written twice": (f"{base} UNION ALL SELECT 7, 'v7'", "KV_METADATA {k: 'a'}", True),
        "another column order": ("SELECT 'v' || i AS v, i::BIGINT AS id FROM range(5000) t(i)", "KV_METADATA {k: 'a'}", True),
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
        if content_differs([str(was)], []) is None:
            wrong.append("no part on one side")
    assert not wrong, f"graded wrong: {wrong}"
    print(f"parquet_content self-test ok: {len(cases) + 1} cases")


if __name__ == "__main__":
    self_test()
