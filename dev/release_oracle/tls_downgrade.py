"""`tls: {mode: verify-full}` against the loopback stand must REFUSE, never export in plaintext.

PG and Mongo serve plaintext; MySQL 8 and SQL Server present self-signed certs verify-full must reject.

The loopback host exempts a config from the TLS-REQUIRED policy gate
(`require_tls_or_loopback`), so on the stand the only thing between an enforced
mode and a plaintext export is each driver honouring `is_enforced()` on its own
connect path. Those paths are separate per engine and per leg (batch source, the
MySQL preflight pool behind `check`, each CDC reader), so each is its own case.
"""

from __future__ import annotations

import os
import re
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.engines import Engine
from dev.pytools.per_engine import PerEngine

try:
    from .core import Ledger, SkipCause, rivet
    from .scenarios import NO_TIMEOUT, _failed, _passed, _skipped, work_dir
    from .cdc import _psql
    from .readiness import reach_tcp
    from ..pytools import registry
    from ..pytools.engine_keys import source_keys
except ImportError:  # pragma: no cover - depends on how the driver is invoked
    from core import Ledger, SkipCause, rivet  # type: ignore
    from scenarios import NO_TIMEOUT, _failed, _passed, _skipped, work_dir  # type: ignore
    from cdc import _psql  # type: ignore
    import registry  # type: ignore

__all__ = ["verify_tls_downgrade_refused"]

#: What a TLS refusal or failed handshake says, across the drivers.
TLS_SHAPED = re.compile(r"tls|ssl|certificat|handshake|encrypt", re.IGNORECASE)

# (label, stand source, rivet subcommand, cdc?)
CASES = [
    *((f"{e} batch run", e, "run", False) for e in source_keys()),
    ("mysql check (pool)", "mysql", "check", False),
    *((f"{e} cdc run", registry.cdc_services().get(e, e), "run", True) for e in source_keys()),
]


class Refused(PerEngine):
    """What one engine's config needs for the handshake to be what fails."""

    stream = ""

    def url(self, url: str) -> str:
        """The stand's URL."""
        return url


class PostgresRefused(Refused):
    """Nothing."""

    engine = "postgres"


class MysqlRefused(Refused):
    """A replica id of its own."""

    engine = "mysql"
    stream = f", server_id: {7000 + os.getpid() % 1000}"


class MssqlRefused(Refused):
    """The seeded capture instance."""

    engine = "mssql"
    stream = ", capture_instance: dbo_users"


class OracleRefused(Refused):
    """Nothing."""

    engine = "oracle"


class MongoRefused(Refused):
    """The refused handshake surfaces as a server-selection timeout, retried 3x: 3 s, not the driver's 30 s."""

    engine = "mongo"

    def url(self, url: str) -> str:
        """One server, a short timeout."""
        return urlsplit(url)._replace(path="/rivet", query="directConnection=true&serverSelectionTimeoutMS=3000").geturl()


def _drop_slot(url: str, slot: str) -> None:
    """Remove the PostgreSQL slot the refused run must never have created."""
    _psql(url, sql=f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='{slot}';")


def _config(src: str, url: str, name: str, out: Path, cdc: bool) -> str:
    """One export under `tls: {mode: verify-full}` — the only non-default line is the enforced mode."""
    engine = registry.engine_of(src)
    refused = Refused.of(engine)
    url = refused.url(url)
    mode = "    mode: full\n"
    if cdc:
        anchor = f"slot: {name}" if Engine.of(engine).holds_slot else f'checkpoint: "{out.parent}/{name}.ckpt"'
        mode = f"    mode: cdc\n    cdc: {{ {anchor}{refused.stream}, until_current: true }}\n"
    return (
        f"source:\n  type: {engine}\n  url: \"{url}\"\n  tls: {{ mode: verify-full }}\n"
        f"exports:\n  - name: {name}\n    table: {registry.qualified(engine, 'users')}\n{mode}"
        f"    format: parquet\n    destination: {{ type: local, path: {out} }}\n"
    )


def verify_tls_downgrade_refused(led: Ledger) -> None:
    """Each engine leg under enforced `verify-full` over plaintext loopback: exit != 0, zero parts, a TLS-shaped error."""
    led.phase("TLS downgrade refused (verify-full over the loopback stand)")
    work = work_dir() / f"tls_downgrade_{os.getpid()}"
    work.mkdir(parents=True, exist_ok=True)
    for label, src, cmd, cdc in CASES:
        scen = "tls_downgrade_refused"
        url = registry.stand_source(src)["url"]
        name = registry.mint("tls")
        out = work / name
        try:
            if not reach_tcp("127.0.0.1", urlsplit(url).port):
                _skipped(led, "infra", src, scen, "-", f"tls-downgrade[{label}]: {src} does not answer", "down", cause=SkipCause.ENV)
                continue
            cfg = work / f"{name}.yaml"
            cfg.write_text(_config(src, url, name, out, cdc))
            t0 = time.perf_counter()
            p = rivet(cmd, "-c", str(cfg), timeout=NO_TIMEOUT)
            dt = time.perf_counter() - t0
            parts = list(out.rglob("*.parquet")) if out.exists() else []
            tail = p.stderr.strip().splitlines()[-1:] or [""]
            if p.ok or parts:
                _failed(led, "infra", src, scen, "-",
                        f"tls-downgrade[{label}]: DEFECT — verify-full over plaintext "
                        f"exited {p.returncode} with {len(parts)} part(s): {tail[0][:200]}", "plaintext")
            elif not TLS_SHAPED.search(p.stderr[max(p.stderr.rfind("Error:"), 0):]):
                _failed(led, "infra", src, scen, "-",
                        f"tls-downgrade[{label}]: refused, but not for a TLS reason "
                        f"(exit {p.returncode}): {tail[0][:200]}", "wrong reason")
            else:
                _passed(led, "infra", src, scen, "-",
                        f"tls-downgrade[{label}]: refused in {dt:.0f}s (exit {p.returncode}, 0 parts): {tail[0][:160]}")
        finally:
            if Engine.of(registry.engine_of(src)).holds_slot:
                _drop_slot(url, name)
