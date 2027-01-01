"""What every dev tool knows of a source engine beyond its key name: its other spellings, its short name and its config's TLS block."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.per_engine import PerEngine  # noqa: E402


class Engine(PerEngine):
    """One engine; the defaults are those of an engine with one spelling and a source read without TLS settings.

    `backslash` says that a backslash escapes inside a string literal and `lists_with_database` that the server
    lists a table behind its database.
    """

    words: tuple[str, ...] = ()
    tls: dict[str, bool] | None = None
    backslash = False
    lists_with_database = False

    @property
    def short(self) -> str:
        """The name the CDC tools take on their command line."""
        return self.engine


class Postgres(Engine):
    """PostgreSQL."""

    engine = "postgres"
    words = ("postgresql", "pg")
    short = "pg"


class MySql(Engine):
    """MySQL."""

    engine = "mysql"
    backslash = True
    lists_with_database = True


class SqlServer(Engine):
    """SQL Server; the stand's certificate is its own."""

    engine = "mssql"
    words = ("sqlserver",)
    tls = {"accept_invalid_certs": True}


class Oracle(Engine):
    """Oracle."""

    engine = "oracle"


class Mongo(Engine):
    """MongoDB."""

    engine = "mongo"
    words = ("mongodb",)


def spellings() -> dict[str, str]:
    """Every other spelling of an engine, to its key name."""
    return {word: key for key, e in Engine.every().items() for word in e.words}


def named(word: str) -> str:
    """The engine a command line calls by its key name or its short name; an unknown word comes back as it is."""
    return next((key for key, e in Engine.every().items() if word == e.short), word)
