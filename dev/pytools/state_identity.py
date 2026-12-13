"""The persisted identity of a SQLite state, as canonical text: its schema, the key-carrying rows a real cycle wrote, which cells hold a key, and what the binary reads back.

    python3 -m dev.pytools.state_identity bless --source-url URL [--bin target/debug/rivet]   URL: cycle.yaml's source url with credentials, PostgreSQL 16, wal_level=logical
    python3 -m dev.pytools.state_identity schema DB
    python3 -m dev.pytools.state_identity load DB DIR
    python3 -m dev.pytools.state_identity reads BIN CONFIG
    python3 -m dev.pytools.state_identity --self-test
"""

from __future__ import annotations

import argparse
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import urllib.parse
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/fixtures/state_identity"
CYCLE = FIXTURES / "cycle.yaml"
SCHEMA = FIXTURES / "schema.txt"
ROWS = FIXTURES / "rows.sql"
KEYS = FIXTURES / "keys.txt"
READS = FIXTURES / "reads.txt"
STATE_DB = ".rivet_state.db"
DIR = "@DIR@"
CDC_SLOTS = ("rivet_state_identity", "rivet_state_identity_snap")
TELEMETRY = frozenset({"export_metrics", "export_harm", "run_journal", "run_aggregate", "strategy_snapshot", "sqlite_sequence", "schema_version"})
READ_COMMANDS = (("show",), ("progression",), ("runs",), ("files",), ("loads",), ("chunks", "--export", "e_chunk"))
RUN_ID = re.compile(r"^(?P<export>.+)_(?P<stamp>\d{8}T\d{6}\.\d{3})_(?P<pid>\d+)$")
WALL_CLOCK = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?\+00:00$")
FILE_STAMP = re.compile(r"(?<=_)\d{8}(?P<sep>[_T])\d{6}(?P<run>_\d{3}_\d+)?(?=_)")
SOURCE_SQL = """
DROP TABLE IF EXISTS orders;
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name IN ({slots});
CREATE TABLE orders (id bigint PRIMARY KEY, note text NOT NULL, created_on date NOT NULL, updated_at timestamp NOT NULL);
INSERT INTO orders SELECT g, 'n' || g, DATE '2026-01-01' + (g % 3), TIMESTAMP '2026-01-01 00:00:00' + g * INTERVAL '1 minute' FROM generate_series(1, 30) g;
"""
CHANGE_SQL = """
INSERT INTO orders SELECT g, 'n' || g, DATE '2026-01-01' + (g % 3), TIMESTAMP '2026-01-01 00:00:00' + g * INTERVAL '1 minute' FROM generate_series(31, 35) g;
UPDATE orders SET note = 'u', updated_at = updated_at + INTERVAL '1 day' WHERE id = 2;
DELETE FROM orders WHERE id = 3;
"""


def flat(sql: str | None) -> str:
    """`sql` on one line, its whitespace collapsed."""
    return " ".join((sql or "-").split())


def schema(db: Path) -> str:
    """Every table but the counters, sorted: its columns, its SQL (constraints, collations, keys), its indexes with their SQL, then the schema version."""
    out = []
    with closing(sqlite3.connect(db)) as conn:
        tables = conn.execute("SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name != 'sqlite_sequence' ORDER BY name").fetchall()
        for table, sql in tables:
            out.append(f"table {table}")
            for _, name, kind, notnull, default, pk in conn.execute(f'PRAGMA table_info("{table}")'):
                out.append(f"  column {name} {kind or '-'} notnull={notnull} default={default} pk={pk}")
            out.append(f"  sql {flat(sql)}")
            for _, index, unique, origin, partial in sorted(conn.execute(f'PRAGMA index_list("{table}")'), key=lambda r: r[1]):
                cols = ",".join(r[2] or "<expr>" for r in conn.execute(f'PRAGMA index_info("{index}")'))
                label = index if not index.startswith("sqlite_autoindex_") else f"<auto {origin}>"
                (index_sql,) = conn.execute("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?", (index,)).fetchone()
                out.append(f"  index {label} unique={unique} partial={partial} on ({cols}) sql {flat(index_sql)}")
        for kind, name, sql in conn.execute("SELECT type, name, sql FROM sqlite_master WHERE type IN ('view', 'trigger') ORDER BY name"):
            out.append(f"{kind} {name}: {flat(sql)}")
        out.append(f"schema_version {conn.execute('SELECT MAX(version) FROM schema_version').fetchone()[0]}")
    return "\n".join(out) + "\n"


def literal(value: object) -> str:
    """`value` as a SQLite literal."""
    if value is None:
        return "NULL"
    if isinstance(value, bytes):
        return f"X'{value.hex()}'"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def identity_tables(conn: sqlite3.Connection) -> list[str]:
    """The tables whose rows carry the state's identity, in creation order."""
    return [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY rowid") if r[0] not in TELEMETRY]


class Normalizer:
    """Run ids, wall-clock stamps and file-name stamps replaced by synthetic ones in their own shape and order, the cycle directory by `@DIR@`."""

    def __init__(self, conn: sqlite3.Connection, tables: list[str], cycle_dir: str) -> None:
        self.cycle_dir = cycle_dir
        runs: set[str] = set()
        stamps: set[str] = set()
        for table in tables:
            for row in conn.execute(f'SELECT * FROM "{table}"'):
                for cell in row:
                    if isinstance(cell, str) and RUN_ID.match(cell):
                        runs.add(cell)
                    elif isinstance(cell, str) and WALL_CLOCK.match(cell):
                        stamps.add(cell)
        self.runs = {}
        self.run_stamps = {}
        for k, run in enumerate(sorted(runs, key=lambda r: (RUN_ID.match(r)["stamp"], r))):
            hms = f"{k // 3600:02d}{k // 60 % 60:02d}{k % 60:02d}"
            self.runs[run] = f"{RUN_ID.match(run)['export']}_20000101T{hms}.000_{k + 1}"
            self.run_stamps[run] = (f"20000101_{hms}", f"_000_{k + 1}")
        self.by_length = sorted(self.runs, key=len, reverse=True)
        self.stamps = {s: f"2000-01-02T{k // 3600:02d}:{k // 60 % 60:02d}:{k % 60:02d}.{k:09d}+00:00" for k, s in enumerate(sorted(stamps))}
        self.loose: dict[str, str] = {}

    def file_stamp(self, match: re.Match[str], run: str | None) -> str:
        """A file name's `YYYYMMDD_HHMMSS` or `YYYYMMDDTHHMMSS` (with `_mmm_pid` when the run is spelled) as the stamp of the run its row names, else as a stamp numbered by first appearance."""
        if run is not None:
            stamp, suffix = self.run_stamps[run]
        else:
            stamp = self.loose.setdefault(match[0], f"19990101_{len(self.loose):06d}")
            suffix = ""
        return stamp.replace("_", match["sep"]) + (suffix if match["run"] else "")

    def row(self, row: tuple[object, ...]) -> tuple[object, ...]:
        """`row` with every cell made synthetic, a file-name stamp read as the stamp of the run the row names."""
        run = next((c for c in row if isinstance(c, str) and c in self.runs), None)
        return tuple(self.cell(c, run) for c in row)

    def cell(self, value: object, run: str | None) -> object:
        """`value` with its run ids, stamps, file-name stamps, file hash and directory made synthetic."""
        if not isinstance(value, str):
            return value
        if value in self.stamps:
            return self.stamps[value]
        for real in self.by_length:
            value = value.replace(real, self.runs[real])
        value = FILE_STAMP.sub(lambda m: self.file_stamp(m, run), value)
        value = re.sub(r"_[0-9a-f]{16}\.parquet$", "_0000000000000000.parquet", value)
        return value.replace(self.cycle_dir, DIR)


def rows(db: Path, cycle_dir: str) -> str:
    """INSERT statements for every identity table's rows, made synthetic, tables in creation order and rows sorted."""
    out = []
    with closing(sqlite3.connect(db)) as conn:
        tables = identity_tables(conn)
        norm = Normalizer(conn, tables, cycle_dir)
        for table in tables:
            cols = [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]
            made = [norm.row(row) for row in conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')]
            for row in sorted(made, key=lambda r: [(c is None, str(c)) for c in r]):
                out.append(f'INSERT INTO "{table}" ({", ".join(cols)}) VALUES ({", ".join(literal(c) for c in row)});')
    return "\n".join(out) + "\n"


def keys(db: Path) -> str:
    """Each cell that holds a key, as `kind table.column export`: `source` is a `run_status.source` value, `uri` a `run_status.prefix` value, `store` a plain `export_state.destination` value."""
    with closing(sqlite3.connect(db)) as conn:
        seeds = {
            "source": {r[0] for r in conn.execute("SELECT DISTINCT source FROM run_status WHERE source IS NOT NULL")},
            "uri": {r[0] for r in conn.execute("SELECT DISTINCT prefix FROM run_status WHERE prefix IS NOT NULL")},
            "store": {r[0] for r in conn.execute("SELECT DISTINCT destination FROM export_state WHERE destination NOT LIKE '{%'")},
        }
        found = set()
        for table in identity_tables(conn):
            cols = [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]
            if "export_name" not in cols:
                continue
            at = cols.index("export_name")
            for row in conn.execute(f'SELECT * FROM "{table}"'):
                for col, cell in zip(cols, row):
                    for kind, values in seeds.items():
                        if col != "export_name" and cell in values:
                            found.add(f"{kind} {table}.{col} {'*' if kind == 'source' else row[at]}")
    return "".join(f"{line}\n" for line in sorted(found))


def load(db: Path, cycle_dir: str) -> None:
    """Insert the committed identity rows into the state at `db`, `@DIR@` read as `cycle_dir`."""
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript("BEGIN;\n" + ROWS.read_text().replace(DIR, cycle_dir) + "COMMIT;\n")


def reads(binary: str, config: Path) -> str:
    """What `rivet state` prints for each read command over the state beside `config`, its directory as `@DIR@`."""
    out = []
    for command in READ_COMMANDS:
        done = subprocess.run([binary, "state", *command, "-c", config.name], cwd=config.parent, capture_output=True, text=True)
        out.append(f"$ rivet state {' '.join(command)} (exit {done.returncode})")
        out.append((done.stdout + done.stderr).replace(str(config.parent), DIR).rstrip())
    return "\n".join(out) + "\n"


def bless(source_url: str, binary: str) -> int:
    """Run the cycle twice against `source_url` in a fresh directory and rewrite the four goldens from what it left."""
    written = re.search(r"url: (\S+)", CYCLE.read_text())[1]
    want = urllib.parse.urlsplit(written)
    have = urllib.parse.urlsplit(source_url)
    if (have.hostname, have.port, have.path) != (want.hostname, want.port, want.path):
        sys.exit(f"--source-url must name {want.hostname}:{want.port}{want.path}, the source cycle.yaml keys its state by")
    psql = ["psql", "-X", "-q", "-o", "/dev/null", "-v", "ON_ERROR_STOP=1", source_url]
    slots = ", ".join(f"'{s}'" for s in CDC_SLOTS)
    with tempfile.TemporaryDirectory() as tmp:
        cycle_dir = Path(tmp).resolve()
        config = cycle_dir / "rivet.yaml"
        config.write_text(CYCLE.read_text().replace(f"url: {written}", f"url: {source_url}"))
        subprocess.run([*psql, "-c", SOURCE_SQL.format(slots=slots)], check=True)
        for change in (None, CHANGE_SQL):
            if change:
                subprocess.run([*psql, "-c", change], check=True)
            subprocess.run([binary, "run", "-c", config.name], cwd=cycle_dir, check=True, capture_output=True)
        subprocess.run([*psql, "-c", f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name IN ({slots});"], check=True)
        db = cycle_dir / STATE_DB
        SCHEMA.write_text(schema(db))
        ROWS.write_text(rows(db, str(cycle_dir)))
        KEYS.write_text(keys(db).replace(str(cycle_dir), DIR))
    with tempfile.TemporaryDirectory() as tmp:
        cycle_dir = Path(tmp).resolve()
        shutil.copy(CYCLE, cycle_dir / "rivet.yaml")
        subprocess.run([binary, "state", "show", "-c", "rivet.yaml"], cwd=cycle_dir, check=True, capture_output=True)
        load(cycle_dir / STATE_DB, str(cycle_dir))
        READS.write_text(reads(binary, cycle_dir / "rivet.yaml"))
    print(f"wrote {', '.join(str(p.relative_to(ROOT)) for p in (SCHEMA, ROWS, KEYS, READS))}")
    return 0


def self_test() -> int:
    """`schema` pins columns, index SQL and the version; `rows` makes run ids, stamps (also a file stamped a second after its run), hashes and the directory synthetic; `keys` finds each key cell."""
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "s.db"
        with closing(sqlite3.connect(db)) as conn:
            conn.executescript(
                "CREATE TABLE schema_version (version INTEGER);"
                "INSERT INTO schema_version VALUES (3);"
                "CREATE TABLE t (k TEXT PRIMARY KEY, at TEXT, run TEXT, f TEXT, n INTEGER CHECK (n > 0));"
                "CREATE INDEX t_by_run ON t(COALESCE(run, '')) WHERE n > 1;"
                "CREATE TABLE export_metrics (x TEXT);"
                "INSERT INTO export_metrics VALUES ('dropped');"
                "INSERT INTO t VALUES ('b', '2026-12-13T08:46:32.5+00:00', 'e_20261213T084632.794_597', 'file:///w/out/e_20261213_084632_794_597_7b94f557aaee33ee.parquet', 2);"
                "INSERT INTO t VALUES ('a''x', '2026-12-13T08:46:31.5+00:00', 'e_20261213T084631.518_562', 'e_20261213_084632_chunk0_59558179bec84d7c.parquet', 1);"
                "INSERT INTO t VALUES ('c', NULL, 'e_20261213T084632.794_597', 'e_20261213T084633_794_597_pk_w1_0.parquet', 3);"
                "CREATE TABLE run_status (export_name TEXT, source TEXT, prefix TEXT);"
                "INSERT INTO run_status VALUES ('e', 'pg://h/db', 'file:///w/out/e');"
                "CREATE TABLE export_state (export_name TEXT, prefix TEXT, destination TEXT);"
                "INSERT INTO export_state VALUES ('e', 'pg://h/db', '//w/out/e');"
                "INSERT INTO export_state VALUES ('f', 'pg://h/db', '{\"destination\":\"file:///w/out/f\"}');"
            )
        got = schema(db)
        assert "table t\n  column k TEXT notnull=0 default=None pk=1\n" in got, got
        assert "  sql CREATE TABLE t (k TEXT PRIMARY KEY, at TEXT, run TEXT, f TEXT, n INTEGER CHECK (n > 0))\n" in got, got
        assert "  index t_by_run unique=0 partial=1 on (<expr>) sql CREATE INDEX t_by_run ON t(COALESCE(run, '')) WHERE n > 1\n" in got, got
        assert "  index <auto pk> unique=1 partial=0 on (k) sql -\n" in got, got
        assert got.endswith("schema_version 3\n"), got
        got = rows(db, "/w").splitlines()
        assert not any("export_metrics" in line or "schema_version" in line for line in got), got
        assert got[:3] == [
            "INSERT INTO \"t\" (k, at, run, f, n) VALUES ('a''x', '2000-01-02T00:00:00.000000000+00:00', 'e_20000101T000000.000_1', "
            "'e_20000101_000000_chunk0_0000000000000000.parquet', 1);",
            "INSERT INTO \"t\" (k, at, run, f, n) VALUES ('b', '2000-01-02T00:00:01.000000001+00:00', 'e_20000101T000001.000_2', "
            f"'file://{DIR}/out/e_20000101_000001_000_2_0000000000000000.parquet', 2);",
            "INSERT INTO \"t\" (k, at, run, f, n) VALUES ('c', NULL, 'e_20000101T000001.000_2', 'e_20000101T000001_000_2_pk_w1_0.parquet', 3);",
        ], got
        assert keys(db).splitlines() == [
            "source export_state.prefix *",
            "source run_status.source *",
            "store export_state.destination e",
            "uri run_status.prefix e",
        ], keys(db)
    print("state_identity self-test ok")
    return 0


def main(argv: list[str]) -> int:
    """Dispatch one subcommand."""
    if argv == ["--self-test"]:
        return self_test()
    parser = argparse.ArgumentParser(prog="state_identity", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("bless")
    b.add_argument("--source-url", required=True)
    b.add_argument("--bin", default=str(ROOT / "target/debug/rivet"))
    sub.add_parser("schema").add_argument("db", type=Path)
    ld = sub.add_parser("load")
    ld.add_argument("db", type=Path)
    ld.add_argument("dir")
    rd = sub.add_parser("reads")
    rd.add_argument("bin")
    rd.add_argument("config", type=Path)
    args = parser.parse_args(argv)
    if args.command == "bless":
        return bless(args.source_url, args.bin)
    if args.command == "schema":
        sys.stdout.write(schema(args.db))
    elif args.command == "load":
        load(args.db, args.dir)
    else:
        sys.stdout.write(reads(args.bin, args.config))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
