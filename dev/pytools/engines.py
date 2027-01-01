"""What every dev tool knows of a source engine beyond its key name: its other spellings, its short name and its config's TLS block."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.per_engine import PerEngine  # noqa: E402


class Engine(PerEngine):
    """One engine; the defaults are those of an engine with one spelling and a source read without TLS settings.

    `backslash` says that a backslash escapes inside a string literal and `lists_with_database` that the server
    lists a table behind its database. `documents` says that it holds documents rather than SQL tables, `row_key`
    is the key column of a seeded table and `schemes` are those of its URLs.
    `capture_user` is the account of its own a stream reads with, where the tables' owner cannot,
    `holds_slot` says that a stream leaves a replication slot on the server and `blank_is_null` that an empty
    string is NULL. `heavy` says that its server takes gigabytes to start.
    """

    words: tuple[str, ...] = ()
    tls: dict[str, bool] | None = None
    backslash = False
    lists_with_database = False
    documents = False
    row_key = "id"
    capture_user: str | None = None
    holds_slot = False
    blank_is_null = False
    heavy = False
    schemes: tuple[str, ...]

    def stored(self, name: str) -> str:
        """An unquoted `name` as the catalog holds it."""
        return name

    def serves(self, url: str) -> bool:
        """Whether `url` is one of this engine's."""
        return url.partition("://")[0] in self.schemes

    @property
    def tls_yaml(self) -> str:
        """The `tls` line of a config's source block on a line of its own; empty without TLS settings."""
        return "".join(f"\n  tls: {{ {key}: {str(value).lower()} }}" for key, value in (self.tls or {}).items())

    @property
    def spoken(self) -> str:
        """The name a test's name has for it."""
        return self.engine

    @property
    def short(self) -> str:
        """The name the CDC tools take on their command line."""
        return self.engine


class Postgres(Engine):
    """PostgreSQL."""

    engine = "postgres"
    words = ("postgresql", "pg")
    schemes = ("postgresql", "postgres")
    short = "pg"
    holds_slot = True


class MySql(Engine):
    """MySQL."""

    engine = "mysql"
    schemes = ("mysql",)
    backslash = True
    lists_with_database = True


class SqlServer(Engine):
    """SQL Server; the stand's certificate is its own."""

    engine = "mssql"
    words = schemes = ("sqlserver",)
    spoken = "sql_server"
    tls = {"accept_invalid_certs": True}
    heavy = True


class Oracle(Engine):
    """Oracle."""

    engine = "oracle"
    schemes = ("oracle",)
    capture_user = "C##RIVETCDC"
    blank_is_null = True
    heavy = True

    def stored(self, name: str) -> str:
        """Upper case."""
        return name.upper()


class Mongo(Engine):
    """MongoDB."""

    engine = "mongo"
    words = ("mongodb",)
    schemes = ("mongodb", "mongodb+srv")
    documents = True
    row_key = "_id"


def on_a_server(state: str) -> bool:
    """Whether a state setting is the URL of a state database on a server, which is PostgreSQL, and not a SQLite file."""
    return Engine.of("postgres").serves(state)


def spellings() -> dict[str, str]:
    """Every other spelling of an engine, to its key name."""
    return {word: key for key, e in Engine.every().items() for word in e.words}


def named(word: str) -> str:
    """The engine a command line calls by its key name or its short name; an unknown word comes back as it is."""
    return next((key for key, e in Engine.every().items() if word == e.short), word)
