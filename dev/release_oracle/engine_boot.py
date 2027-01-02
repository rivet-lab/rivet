"""How the gate starts and seeds one engine version in a container of its own: one class per engine.

Each container has a memory limit, because an engine without one sizes itself from the whole Docker VM. The limits are
multiples of what the engines take under the gate's 150k-row fixture: PostgreSQL 176 MiB, MySQL 644 MiB, SQL Server
1.67 GiB (2 GB is its documented minimum to start), MongoDB 977 MiB (MongoDB 6 was OOM-killed under 1g).
"""

from __future__ import annotations

import abc
import shutil
import tempfile
from pathlib import Path
from typing import ClassVar

from ..pytools.per_engine import PerEngine
from ..pytools.shell import find_keg_tools, loopback_publish, mysql_client
from . import stand_memory
from .core import ROOT, Proc, docker, docker_exec, run, sqlcmd


class Boot(PerEngine):
    """One engine's container: its limits and accounts, how long its first start may take, and how its seed is fed.

    `ready_seconds` is over 300 where emulated amd64 beside five other servers took longer on 2026-12-27.
    """

    port: ClassVar[int]
    memory: ClassVar[str]
    accounts: ClassVar[tuple[str, ...]] = ()
    extra: ClassVar[tuple[str, ...]] = ()
    command: ClassVar[tuple[str, ...]] = ()
    ready_seconds: ClassVar[float] = 300.0
    checked_text: ClassVar[bool] = True

    def options(self, host_port: int) -> list[str]:
        """The `docker run` flags of its container, published on `host_port`."""
        return ["--memory", self.memory, *(x for a in self.accounts for x in ("-e", a)), *self.extra, *loopback_publish(host_port, self.port)]

    def prepare(self, name: str) -> None:
        """Run in the started container what its image does not run by itself."""

    @abc.abstractmethod
    def feed(self, name: str, body: str) -> Proc:
        """Run the seed `body` through the engine's own client inside the container."""

    def host_lacks(self) -> str:
        """What the cells of the engine need on this host and do not find, as the refusal to print; "" when nothing."""
        return ""


class PostgresBoot(Boot):
    """PostgreSQL."""

    engine = "postgres"
    port = 5432
    memory = "512m"
    accounts = ("POSTGRES_USER=rivet", "POSTGRES_PASSWORD=rivet", "POSTGRES_DB=rivet")

    def feed(self, name: str, body: str) -> Proc:
        """psql, stopped at the first error."""
        return docker_exec(name, "psql", "-U", "rivet", "-d", "rivet", "-q", "-v", "ON_ERROR_STOP=1", stdin=body, timeout=900)

    def host_lacks(self) -> str:
        """psql, which its cells shell to."""
        return ("the postgres cells shell to `psql` and none is on PATH or in a Homebrew keg (libpq) — install libpq "
                "and add its bin to PATH.") if "psql" in find_keg_tools() else ""


class MysqlBoot(Boot):
    """MySQL."""

    engine = "mysql"
    port = 3306
    memory = "2g"
    accounts = ("MYSQL_ROOT_PASSWORD=rivet", "MYSQL_DATABASE=rivet", "MYSQL_USER=rivet", "MYSQL_PASSWORD=rivet")

    def feed(self, name: str, body: str) -> Proc:
        """The mysql client."""
        return docker_exec(name, *mysql_client("rivet"), stdin=body, timeout=900)


class MssqlBoot(Boot):
    """SQL Server, whose image runs no init script."""

    engine = "mssql"
    port = 1433
    memory = stand_memory.MSSQL_MEM_LIMIT
    accounts = (f"MSSQL_MEMORY_LIMIT_MB={stand_memory.MSSQL_LIMIT_MB}", "ACCEPT_EULA=Y", "MSSQL_SA_PASSWORD=Rivet_Passw0rd!")
    ready_seconds = 600.0

    def prepare(self, name: str) -> None:
        """The stand's init script."""
        docker("cp", str(ROOT / "dev/mssql/stand-init.sql"), f"{name}:/tmp/stand-init.sql")
        docker_exec(name, *sqlcmd(name), "-S", "localhost", "-U", "sa", "-P", "Rivet_Passw0rd!", "-b", "-i", "/tmp/stand-init.sql")

    def feed(self, name: str, body: str) -> Proc:
        """sqlcmd on a file, copied in."""
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "s.sql").write_text(body, encoding="utf-8")
            docker("cp", str(Path(tmp) / "s.sql"), f"{name}:/tmp/s.sql")
        return docker_exec(name, *sqlcmd(name), "-S", "localhost", "-U", "sa", "-w", "2000",
                           "-P", "Rivet_Passw0rd!", "-d", "rivet", "-i", "/tmp/s.sql", timeout=900)


class OracleBoot(Boot):
    """Oracle, with the grants script of the compose service."""

    engine = "oracle"
    port = 1521
    memory = "3g"
    accounts = ("ORACLE_PASSWORD=rivet", "APP_USER=rivet", "APP_USER_PASSWORD=rivet")
    extra = ("-v", f"{ROOT / 'dev' / 'oracle' / 'init'}:/container-entrypoint-initdb.d:ro")
    ready_seconds = 900.0

    def feed(self, name: str, body: str) -> Proc:
        """sqlplus as the app user."""
        return docker_exec(name, "sqlplus", "-s", "-L", "rivet/rivet@localhost/FREEPDB1", stdin=body, timeout=900)


class MongoBoot(Boot):
    """MongoDB, whose cache is half of the memory it sees unless it is told."""

    engine = "mongo"
    port = 27017
    memory = "2g"
    command = ("--wiredTigerCacheSizeGB", "0.5")
    checked_text = False

    def feed(self, name: str, body: str) -> Proc:
        """mongosh, or the legacy shell an old image has."""
        return docker_exec(name, "sh", "-c", 'cli=$(command -v mongosh || command -v mongo) && exec "$cli" --quiet', stdin=body, timeout=1800)

    def host_lacks(self) -> str:
        """pymongo, as the python3 on PATH sees it."""
        if run(["python3", "-c", "import pymongo"]).ok:
            return ""
        return (f"the mongo cells need pymongo but `{shutil.which('python3') or 'python3'}` can't import it — `pip install pymongo`, "
                "or fix PATH (a login shell may shadow a pyenv shim with /usr/local/bin/python3).")
