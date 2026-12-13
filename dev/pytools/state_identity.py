"""The persisted identity of a SQLite state, as canonical text: its schema, the key-carrying rows a real cycle wrote, and what the binary reads back.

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
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests/fixtures/state_identity"
CYCLE = FIXTURES / "cycle.yaml"
SCHEMA = FIXTURES / "schema.txt"
ROWS = FIXTURES / "rows.sql"
READS = FIXTURES / "reads.txt"
STATE_DB = ".rivet_state.db"
DIR = "@DIR@"
CDC_SLOT = "rivet_state_identity"
TELEMETRY = frozenset({"export_metrics", "export_harm", "run_journal", "run_aggregate", "strategy_snapshot", "sqlite_sequence", "schema_version"})
READ_COMMANDS = (("show",), ("progression",), ("runs",), ("files",), ("loads",), ("chunks", "--export", "e_chunk"))
RUN_ID = re.compile(r"^(?P<export>.+)_(?P<stamp>\d{8}T\d{6}\.\d{3})_(?P<pid>\d+)$")
WALL_CLOCK = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?\+00:00$")
SOURCE_SQL = """
DROP TABLE IF EXISTS orders;
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{slot}';
CREATE TABLE orders (id bigint PRIMARY KEY, note text NOT NULL, created_on date NOT NULL, updated_at timestamp NOT NULL);
INSERT INTO orders SELECT g, 'n' || g, DATE '2026-01-01' + (g % 3), TIMESTAMP '2026-01-01 00:00:00' + g * INTERVAL '1 minute' FROM generate_series(1, 30) g;
"""
CHANGE_SQL = """
INSERT INTO orders SELECT g, 'n' || g, DATE '2026-01-01' + (g % 3), TIMESTAMP '2026-01-01 00:00:00' + g * INTERVAL '1 minute' FROM generate_series(31, 35) g;
UPDATE orders SET note = 'u', updated_at = updated_at + INTERVAL '1 day' WHERE id = 2;
DELETE FROM orders WHERE id = 3;
"""


def schema(db: Path) -> str:
    """Every table but the counters, sorted: its columns, its indexes, then the schema version."""
    conn = sqlite3.connect(db)
    out = []
    names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name != 'sqlite_sequence' ORDER BY name")]
    for table in names:
        out.append(f"table {table}")
        for _, name, kind, notnull, default, pk in conn.execute(f'PRAGMA table_info("{table}")'):
            out.append(f"  column {name} {kind or '-'} notnull={notnull} default={default} pk={pk}")
        for _, index, unique, origin, partial in sorted(conn.execute(f'PRAGMA index_list("{table}")'), key=lambda r: r[1]):
            cols = ",".join(r[2] or "<expr>" for r in conn.execute(f'PRAGMA index_info("{index}")'))
            label = index if not index.startswith("sqlite_autoindex_") else f"<auto {origin}>"
            out.append(f"  index {label} unique={unique} partial={partial} on ({cols})")
    for kind, name, sql in conn.execute("SELECT type, name, sql FROM sqlite_master WHERE type IN ('view', 'trigger') ORDER BY name"):
        out.append(f"{kind} {name}: {' '.join(sql.split())}")
    out.append(f"schema_version {conn.execute('SELECT MAX(version) FROM schema_version').fetchone()[0]}")
    conn.close()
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


class Normalizer:
    """Run ids and wall-clock stamps replaced by synthetic ones in their own shape and order, the cycle directory by `@DIR@`."""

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
        by_time = sorted(runs, key=lambda r: (RUN_ID.match(r)["stamp"], r))
        self.runs = {}
        self.pieces = {}
        for k, run in enumerate(by_time):
            m = RUN_ID.match(run)
            stamp = f"20000101T{k // 3600:02d}{k // 60 % 60:02d}{k % 60:02d}.000"
            self.runs[run] = f"{m['export']}_{stamp}_{k + 1}"
            day, clock = m["stamp"].split("T")
            hms, ms = clock.split(".")
            self.pieces[f"_{day}_{hms}_{ms}_{m['pid']}_"] = f"_20000101_{stamp[9:15]}_000_{k + 1}_"
            self.pieces[f"{m['export']}_{day}_{hms}_chunk"] = f"{m['export']}_20000101_{stamp[9:15]}_chunk"
            self.pieces[f"{run}-"] = f"{self.runs[run]}-"
        self.stamps = {s: f"2000-01-02T{k // 3600:02d}:{k // 60 % 60:02d}:{k % 60:02d}.{k:09d}+00:00" for k, s in enumerate(sorted(stamps))}

    def cell(self, value: object) -> object:
        """`value` with its run id, stamp, file name pieces and directory made synthetic."""
        if not isinstance(value, str):
            return value
        if value in self.runs:
            return self.runs[value]
        if value in self.stamps:
            return self.stamps[value]
        for real, synthetic in self.pieces.items():
            value = value.replace(real, synthetic)
        value = re.sub(r"_[0-9a-f]{16}\.parquet$", "_0000000000000000.parquet", value)
        return value.replace(self.cycle_dir, DIR)


def rows(db: Path, cycle_dir: str) -> str:
    """INSERT statements for every identity table's rows, made synthetic, tables in creation order and rows sorted."""
    conn = sqlite3.connect(db)
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY rowid") if r[0] not in TELEMETRY]
    norm = Normalizer(conn, tables, cycle_dir)
    out = []
    for table in tables:
        cols = [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]
        made = [tuple(norm.cell(c) for c in row) for row in conn.execute(f'SELECT * FROM "{table}"')]
        for row in sorted(made, key=lambda r: [(c is None, str(c)) for c in r]):
            out.append(f'INSERT INTO "{table}" ({", ".join(cols)}) VALUES ({", ".join(literal(c) for c in row)});')
    conn.close()
    return "\n".join(out) + "\n"


def load(db: Path, cycle_dir: str) -> None:
    """Insert the committed identity rows into the state at `db`, `@DIR@` read as `cycle_dir`."""
    conn = sqlite3.connect(db)
    conn.executescript("BEGIN;\n" + ROWS.read_text().replace(DIR, cycle_dir) + "COMMIT;\n")
    conn.close()


def reads(binary: str, config: Path) -> str:
    """What `rivet state` prints for each read command over the state beside `config`, its directory as `@DIR@`."""
    out = []
    for command in READ_COMMANDS:
        done = subprocess.run([binary, "state", *command, "-c", config.name], cwd=config.parent, capture_output=True, text=True)
        out.append(f"$ rivet state {' '.join(command)} (exit {done.returncode})")
        out.append((done.stdout + done.stderr).replace(str(config.parent), DIR).rstrip())
    return "\n".join(out) + "\n"


def bless(source_url: str, binary: str) -> int:
    """Run the cycle twice against `source_url` in a fresh directory and rewrite the three goldens from what it left."""
    written = re.search(r"url: (\S+)", CYCLE.read_text())[1]
    want = urllib.parse.urlsplit(written)
    have = urllib.parse.urlsplit(source_url)
    if (have.hostname, have.port, have.path) != (want.hostname, want.port, want.path):
        sys.exit(f"--source-url must name {want.hostname}:{want.port}{want.path}, the source cycle.yaml keys its state by")
    psql = ["psql", "-X", "-q", "-o", "/dev/null", "-v", "ON_ERROR_STOP=1", source_url]
    with tempfile.TemporaryDirectory() as tmp:
        cycle_dir = Path(tmp).resolve()
        config = cycle_dir / "rivet.yaml"
        config.write_text(CYCLE.read_text().replace(f"url: {written}", f"url: {source_url}"))
        subprocess.run([*psql, "-c", SOURCE_SQL.format(slot=CDC_SLOT)], check=True)
        for change in (None, CHANGE_SQL):
            if change:
                subprocess.run([*psql, "-c", change], check=True)
            subprocess.run([binary, "run", "-c", config.name], cwd=cycle_dir, check=True, capture_output=True)
        subprocess.run([*psql, "-c", f"SELECT pg_drop_replication_slot('{CDC_SLOT}');"], check=True)
        db = cycle_dir / STATE_DB
        SCHEMA.write_text(schema(db))
        ROWS.write_text(rows(db, str(cycle_dir)))
    with tempfile.TemporaryDirectory() as tmp:
        cycle_dir = Path(tmp).resolve()
        shutil.copy(CYCLE, cycle_dir / "rivet.yaml")
        subprocess.run([binary, "state", "show", "-c", "rivet.yaml"], cwd=cycle_dir, check=True, capture_output=True)
        load(cycle_dir / STATE_DB, str(cycle_dir))
        READS.write_text(reads(binary, cycle_dir / "rivet.yaml"))
    print(f"wrote {SCHEMA.relative_to(ROOT)}, {ROWS.relative_to(ROOT)}, {READS.relative_to(ROOT)}")
    return 0


def self_test() -> int:
    """`schema` lists tables, columns and the version; `rows` makes run ids, stamps, hashes and the directory synthetic and keeps the rest."""
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "s.db"
        conn = sqlite3.connect(db)
        conn.executescript(
            "CREATE TABLE schema_version (version INTEGER);"
            "INSERT INTO schema_version VALUES (3);"
            "CREATE TABLE t (k TEXT PRIMARY KEY, at TEXT, run TEXT, f TEXT, n INTEGER);"
            "CREATE TABLE export_metrics (x TEXT);"
            "INSERT INTO export_metrics VALUES ('dropped');"
            "INSERT INTO t VALUES ('b', '2026-12-13T08:46:32.5+00:00', 'e_20261213T084632.794_597', 'file:///w/out/e_20261213_084632_794_597_7b94f557aaee33ee.parquet', 2);"
            "INSERT INTO t VALUES ('a''x', '2026-12-13T08:46:31.5+00:00', 'e_20261213T084631.518_562', NULL, 1);"
        )
        conn.close()
        got = schema(db)
        assert "table t\n  column k TEXT notnull=0 default=None pk=1\n" in got, got
        assert "  index <auto pk> unique=1 partial=0 on (k)\n" in got, got
        assert got.endswith("schema_version 3\n"), got
        got = rows(db, "/w")
        assert "export_metrics" not in got and "schema_version" not in got, got
        assert got.splitlines() == [
            "INSERT INTO \"t\" (k, at, run, f, n) VALUES ('a''x', '2000-01-02T00:00:00.000000000+00:00', 'e_20000101T000000.000_1', NULL, 1);",
            "INSERT INTO \"t\" (k, at, run, f, n) VALUES ('b', '2000-01-02T00:00:01.000000001+00:00', 'e_20000101T000001.000_2', "
            f"'file://{DIR}/out/e_20000101_000001_000_2_0000000000000000.parquet', 2);",
        ], got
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
