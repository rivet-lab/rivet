"""Apply a native fixture seed (seeds/fixture/<engine>.sql) and verify row counts and a content hash."""

from __future__ import annotations

import abc
import argparse
import sys
from pathlib import Path
from typing import Callable
from urllib.parse import unquote, urlsplit

try:
    from . import registry, shell
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import registry  # type: ignore[no-redef]
    import shell  # type: ignore[no-redef]

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.per_engine import SomeEngines  # noqa: E402

ROOT = shell.ROOT
Fail = shell.Fail


def engine_of_scheme(scheme: str) -> str | None:
    """The engine with a fixture seed a URL scheme names; None for any other."""
    return next((f.engine for f in Fixture.every().values() if scheme in f.schemes), None)


KNOBS = ("users", "orders_per_user", "events_per_user", "page_views", "content_items",
         "coalesce_rows", "sparse_rows", "sparse_gap")
TIERS = {
    "standard": dict(users=1000, orders_per_user=5, events_per_user=5, page_views=5000,
                     content_items=60000, coalesce_rows=2000, sparse_rows=0, sparse_gap=2000000),
    "release": dict(users=1000, orders_per_user=5, events_per_user=5, page_views=5000,
                    content_items=1000000, coalesce_rows=2000, sparse_rows=0, sparse_gap=2000000),
}


def fixture_tables(engine: str) -> tuple[str, ...]:
    """The fixture tables the seed file of `engine` fills."""
    return tuple(registry.dialect(engine)["fixtures"])


def expected_counts(engine: str, k: dict[str, int]) -> dict[str, int]:
    """Row count each fixture table must hold after the seed, from the knobs alone."""
    all_counts = {
        "users": k["users"],
        "orders": k["users"] * k["orders_per_user"],
        "events": k["users"] * k["events_per_user"],
        "page_views": k["page_views"],
        "content_items": k["content_items"],
        "orders_sparse": k["sparse_rows"],
        "orders_coalesce": k["coalesce_rows"],
    }
    return {t: all_counts[t] for t in fixture_tables(engine)}


def header(engine: str, k: dict[str, int]) -> str:
    """The parameter lines in the engine's own dialect that precede the seed file."""
    fmt = registry.dialect(engine)["set_knob"]
    return "".join(fmt.format(n, k[n]) for n in KNOBS)


def container_of(port: int) -> str:
    """The one running container publishing `port`."""
    out = shell.docker("ps", "--filter", f"publish={port}", "--format", "{{.Names}}", timeout=30).stdout.split()
    if len(out) != 1:
        raise Fail(f"port {port} is published by {len(out)} containers ({out}); pass --container")
    return out[0]


Ask = Callable[[str], list[str]]


class Fixture(SomeEngines):
    """An engine with a native fixture seed: its URL schemes, its client, what its client prints on an error it exits 0 on, and how its tables are read back."""

    title: str
    schemes: tuple[str, ...]
    error_mark = ""

    @abc.abstractmethod
    def client(self, container: str, user: str, password: str, db: str) -> tuple[list[str], list[str]]:
        """`(env flags, argv)` of the SQL client reading statements from stdin inside `container`."""

    @abc.abstractmethod
    def measure(self, tables: tuple[str, ...], ask: Ask) -> dict[str, tuple[int, str]]:
        """`{table: (rows, content hash)}`; `ask` runs a text and returns its output lines."""


class PgFixture(Fixture):
    """PostgreSQL."""

    engine, title, schemes = "postgres", "PostgreSQL", ("postgresql", "postgres")

    def client(self, container: str, user: str, password: str, db: str) -> tuple[list[str], list[str]]:
        """`psql`, stopping at the first error."""
        return ["-e", f"PGPASSWORD={password}"], ["psql", "-X", "-q", "-U", user, "-d", db, "-v", "ON_ERROR_STOP=1"]

    def measure(self, tables: tuple[str, ...], ask: Ask) -> dict[str, tuple[int, str]]:
        """An md5 over the rows in id order."""
        q = " UNION ALL ".join(
            f"SELECT '{t}', count(*), coalesce(md5(string_agg(md5(x::text), '' ORDER BY id)), '') FROM {t} x"
            for t in tables)
        return {t: (int(n), h) for t, n, h in (line.split("|") for line in ask(q + ";\n"))}


class MyFixture(Fixture):
    """MySQL."""

    engine, title, schemes = "mysql", "MySQL", ("mysql",)

    def client(self, container: str, user: str, password: str, db: str) -> tuple[list[str], list[str]]:
        """The `mysql` client."""
        return ["-e", f"MYSQL_PWD={password}"], ["mysql", "--default-character-set=utf8mb4", "-u", user, db]

    def measure(self, tables: tuple[str, ...], ask: Ask) -> dict[str, tuple[int, str]]:
        """A count per table, then the server's own `CHECKSUM TABLE`."""
        counts = " UNION ALL ".join(f"SELECT '{t}', COUNT(*) FROM {t}" for t in tables)
        rows = {t: int(n) for t, n in (line.split("\t") for line in ask(counts + ";\n"))}
        sums = {t.rsplit(".", 1)[-1]: h for t, h in (line.split("\t") for line in ask(f"CHECKSUM TABLE {', '.join(tables)};\n"))}
        return {t: (n, sums.get(t, "")) for t, n in rows.items()}


class MsFixture(Fixture):
    """SQL Server, whose client can exit 0 on an error it printed."""

    engine, title, schemes, error_mark = "mssql", "SQL Server", ("sqlserver",), "Msg "

    def client(self, container: str, user: str, password: str, db: str) -> tuple[list[str], list[str]]:
        """`sqlcmd`, where this image keeps it."""
        for path, extra in (("/opt/mssql-tools18/bin/sqlcmd", ["-C"]), ("/opt/mssql-tools/bin/sqlcmd", [])):
            if shell.docker_exec(container, "test", "-x", path, timeout=30).ok:
                return ["-e", f"SQLCMDPASSWORD={password}"], [path, *extra, "-S", "localhost", "-U", user, "-d", db, "-b", "-w", "4000"]
        raise Fail(f"{container}: no sqlcmd at tools18 or tools")

    def measure(self, tables: tuple[str, ...], ask: Ask) -> dict[str, tuple[int, str]]:
        """A count and a `CHECKSUM_AGG` per table."""
        q = "SET NOCOUNT ON;\n" + " UNION ALL ".join(
            f"SELECT '{t}', COUNT_BIG(*), CHECKSUM_AGG(BINARY_CHECKSUM(*)) FROM {t}" for t in tables) + ";\n"
        cells = [line.strip().split("|") for line in ask(q)]
        return {c[0]: (int(c[1]), c[2]) for c in cells if len(c) == 3}


def sql(engine: str, container: str, creds: tuple[str, str, str], text: str, *, raw: bool = False) -> str:
    """Run `text` through the engine's client in `container`; `Fail` on any error, stdout otherwise."""
    fixture = Fixture.of(engine)
    flags, argv = fixture.client(container, *creds)
    if raw:
        argv += registry.dialect(engine)["raw_client"]
    p = shell.run(["docker", "exec", "-i", *flags, container, *argv], stdin=text, timeout=3600)
    if not p.ok or (fixture.error_mark and fixture.error_mark in p.stdout):
        raise Fail(f"{engine} client failed: {(p.stderr + p.stdout).strip()[-600:]}")
    return p.stdout


def measure(engine: str, container: str, creds: tuple[str, str, str]) -> dict[str, tuple[int, str]]:
    """`{table: (rows, content hash)}` read back from the server."""
    tables = fixture_tables(engine)
    out = Fixture.of(engine).measure(tables, lambda text: sql(engine, container, creds, text, raw=True).splitlines())
    missing = set(tables) - set(out)
    if missing:
        raise Fail(f"{engine}: no measurement for {sorted(missing)}")
    return out


def seed(engine: str, container: str, creds: tuple[str, str, str], k: dict[str, int]) -> dict[str, tuple[int, str]]:
    """Apply the seed once and return what the server reads back; `Fail` if a row count is off."""
    body = (ROOT / "seeds" / "fixture" / f"{engine}.sql").read_text(encoding="utf-8")
    sql(engine, container, creds, header(engine, k) + body)
    got = measure(engine, container, creds)
    want = expected_counts(engine, k)
    bad = {t: (got[t][0], n) for t, n in want.items() if got[t][0] != n}
    if bad:
        raise Fail(f"row counts differ from the knobs (got, want): {bad}")
    return got


def parse(argv: list[str]) -> argparse.Namespace:
    """The command line."""
    p = argparse.ArgumentParser(prog="seed_fixture", description=__doc__)
    where = p.add_mutually_exclusive_group(required=True)
    where.add_argument("--source", help="stand service name (postgres, postgres-cdc, mysql, mssql, ...)")
    where.add_argument("--url", help="postgresql://, mysql:// or sqlserver:// URL of the database to overwrite")
    p.add_argument("--container", help="container running the database (default: the registry's, else the one publishing the URL's port)")
    p.add_argument("--db", help="database name (default: the URL's)")
    p.add_argument("--tier", choices=sorted(TIERS), default="standard")
    for n in KNOBS:
        p.add_argument("--" + n.replace("_", "-"), type=int, dest=n)
    p.add_argument("--repeat", type=int, default=1, help="apply this many times; the read-back must be identical every time")
    p.add_argument("--yes", action="store_true", help="confirm that the fixture tables are truncated (SQL Server: dropped and recreated)")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Seed one database from a tier plus overrides, verify it, and print `table rows hash`."""
    a = parse(sys.argv[1:] if argv is None else argv)
    url = a.url or registry.stand_source(a.source)["url"]
    u = urlsplit(url)
    engine = engine_of_scheme(u.scheme)
    if engine is None:
        raise Fail(f"unsupported URL scheme: {u.scheme}", code=2)
    db = a.db or u.path.lstrip("/")
    creds = (unquote(u.username or ""), unquote(u.password or ""), db)
    container = a.container or (registry.stand_source(a.source)["container"] if a.source else container_of(u.port or 0))
    k = {n: (getattr(a, n) if getattr(a, n) is not None else TIERS[a.tier][n]) for n in KNOBS}
    if "orders_sparse" not in fixture_tables(engine) and (a.sparse_rows or a.coalesce_rows):
        raise Fail(f"{Fixture.of(engine).title} has no orders_sparse / orders_coalesce fixture tables", code=2)
    if not a.yes:
        raise Fail(f"refusing to overwrite the fixture tables {fixture_tables(engine)} in {container}/{db}: pass --yes")
    runs = [seed(engine, container, creds, k) for _ in range(a.repeat)]
    for t, (n, h) in runs[0].items():
        print(f"{t} {n} {h}")
    if any(r != runs[0] for r in runs[1:]):
        raise Fail("two applications of the same seed read back different rows or hashes")
    print(f"seed_fixture: {engine} {container}/{db} OK x{a.repeat}")
    return 0


if __name__ == "__main__":
    shell.main(main)
