"""Scratch logins whose password is a canary, one per source engine, for the success paths of no_secret_in_output.

The statements of each engine stand in the stand registry (`canary_login`): the login with the rights its path needs, a table of its own, one row that carries a marker, and the removal of all of it. The batch login lives on the engine's stand
server, the stream login on its CDC server.
"""

from __future__ import annotations

import contextlib
import dataclasses
import re
import secrets
from collections.abc import Callable, Iterator
from urllib.parse import urlsplit

from ..pytools import registry
from . import cdc, engines
from .core import ROOT, Proc

LOGMINER_SETUP = ROOT / "dev/oracle/init/02-logminer.sh"
LOGMINER_USER = "c##rivetcdc"


def oracle_root(url: str, stmts: list[str]) -> Proc:
    """Statements as SYSDBA in the root container, where a common user and its LogMiner grants are made."""
    import oracledb

    u = urlsplit(url)
    try:
        with oracledb.connect(user="sys", password="rivet", dsn=f"{u.hostname}:{u.port}/FREE", mode=oracledb.AUTH_MODE_SYSDBA) as con:
            for s in stmts:
                con.cursor().execute(s)
        return Proc(("oracledb",), 0, "", "")
    except oracledb.DatabaseError as e:
        return Proc(("oracledb",), 1, "", str(e))


def logminer_grants(user: str) -> list[str]:
    """The grants the stand gives its own capture user, read from its setup script, for `user`."""
    return [g.replace(f"TO {LOGMINER_USER}", f"TO {user}") for g in re.findall(rf"^(GRANT .* TO {LOGMINER_USER} CONTAINER = ALL);$", LOGMINER_SETUP.read_text(), re.M)]


@dataclasses.dataclass(frozen=True)
class Login:
    """What a canary login of one engine needs beside its statements in the stand registry; `t` is its table, `s` its slot."""

    cdc_keys: Callable[[str, str, int], dict]
    capture: Callable[[str], list[str]] = lambda t: []
    grants: Callable[[str], list[str]] = lambda u: []
    spelled: Callable[[str], str] = str
    admin: str = ""
    user: Callable[[str], str] = str
    table: Callable[[str], str] = str
    query: str = ""
    run: Callable[[str, list[str]], Proc] | None = None
    drop_slot: Callable[[str], str] | None = None


class Logins:
    """Each `SourceEngine` member's login, one attribute per member by its key name."""

    postgres = Login(
        lambda t, s, sid: {"slot": s},
        drop_slot=lambda s: f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{s}'",
    )
    mysql = Login(lambda t, s, sid: {"checkpoint": "cdc.ckpt", "server_id": sid}, admin="root:rivet")
    mssql = Login(
        lambda t, s, sid: {"checkpoint": "cdc.ckpt", "capture_instance": f"dbo_{t}"},
        capture=lambda t: [cdc.MSSQL_ENABLE_DB,
                           f"EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='{t}', @role_name=NULL, @capture_instance='dbo_{t}'"],
        spelled=lambda p: p.encode("utf-16-le").hex(),
    )
    oracle = Login(
        lambda t, s, sid: {"checkpoint": "cdc.ckpt"},
        capture=lambda t: [f"ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"],
        grants=logminer_grants,
        user=lambda u: f"c##{u}",
        table=lambda t: f"RIVET.{t.upper()}",
        run=oracle_root,
    )
    mongo = Login(lambda t, s, sid: {"checkpoint": "cdc.ckpt"}, query="&directConnection=true")


@dataclasses.dataclass
class Live:
    """One canary login on a running server, and what a run needs to read that server as it."""

    engine: str
    url: str
    user: str
    secret: str
    name: str
    login: Login
    fed: int = 0
    slots: list[str] = dataclasses.field(default_factory=list)

    @property
    def port(self) -> int:
        """The server's published port."""
        return urlsplit(self.url).port or 0

    @property
    def database(self) -> str:
        """The database or service the login connects to."""
        return urlsplit(self.url).path.lstrip("/")

    @property
    def table(self) -> str:
        """The table as an export names it."""
        return self.login.table(self.name)

    @property
    def key(self) -> str:
        """The table's key column as the catalog spells it."""
        return "ID" if self.table.isupper() else "id"

    def cdc(self) -> dict:
        """The `cdc:` block of one new stream: it starts with the table and stops at the current position."""
        slot = f"{self.name}_{len(self.slots)}"
        self.slots.append(slot)
        return {"initial": "snapshot", "until_current": True, **self.login.cdc_keys(self.name, slot, 50000 + secrets.randbelow(10000))}

    def stated(self, what: str, **more: object) -> list[str]:
        """The registry's statements for one step, filled in for this login."""
        found = registry.dialect(self.engine)["canary_login"][what]
        names = {"u": self.user, "t": self.name, "p": self.login.spelled(self.secret), **more}
        return [s.format(**names) for s in ([found] if isinstance(found, str) else found)]

    def sql(self, stmt: str) -> None:
        """One statement as the stand's own user; a refusal raises without the statement, which may hold the secret."""
        p = engines.sql(self.engine, self.url, stmt + ";")
        if not p.ok:
            raise RuntimeError(f"{self.engine} refused `{' '.join(stmt.split()[:3])}`: {p.out.strip()[-300:].replace(self.secret, '***')}")

    def feed(self, marker: str) -> None:
        """Insert one row that carries `marker`; on SQL Server wait until the capture job holds it."""
        self.fed += 1
        self.sql(self.stated("row", k=self.fed, m=marker)[0])
        if "capture_instance" in self.login.cdc_keys(self.name, "", 0) and not cdc._wait_mssql_captured(self.url, f"dbo_{self.name}", "insert", self.fed):
            raise RuntimeError("the capture job did not harvest the marker row")


def _admin_url(engine: str, service: str, login: Login) -> str:
    """The stand user that may create logins on `service`, at its `rivet` database."""
    url = registry.url_of(registry.stand_entries()[service]) if login.run else registry.database_url(service)
    u = urlsplit(url)
    return u._replace(netloc=f"{login.admin}@{u.hostname}:{u.port}").geturl() if login.admin else url


@contextlib.contextmanager
def canary_login(engine: str, service: str, password: Callable[[str], str], stream: bool) -> Iterator[Live]:
    """A login on `service` with the password `password(user)`, its table, and that table under capture when `stream`; all of it is removed on exit."""
    login: Login = getattr(Logins, engine)
    name = "ss_" + secrets.token_hex(5)
    user = login.user(name)
    live = Live(engine, _admin_url(engine, service, login), user, password(user), name, login)

    def root(stmts: list[str]) -> None:
        """The statements about the login itself, where the engine keeps its logins."""
        if login.run is None:
            for s in stmts:
                live.sql(s)
        elif not (p := login.run(live.url, stmts)).ok:
            raise RuntimeError(f"{engine} refused the login: {p.out.strip()[-300:].replace(live.secret, '***')}")

    try:
        root([*live.stated("create"), *login.grants(user)])
        for s in [*live.stated("table"), *(login.capture(name) if stream else [])]:
            live.sql(s)
        yield live
    finally:
        for slot in live.slots if login.drop_slot else []:
            with contextlib.suppress(Exception):
                live.sql(login.drop_slot(slot))
        if "capture_instance" in login.cdc_keys(name, "", 0):
            cdc._lc_drop(engine, live.url, name)
        for s in live.stated("drop_table"):
            with contextlib.suppress(Exception):
                live.sql(s)
        for s in live.stated("drop"):
            with contextlib.suppress(Exception):
                root([s])
