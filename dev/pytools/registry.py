"""Every name the tests and the gate use on the stand: the stand view (dev/stand/stand.json) and the cloud names in registry.yaml.

    python3 -m dev.pytools.registry --self-test
"""

from __future__ import annotations

import datetime
import functools
import itertools
import json
import os
import re
import socket
import sys
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlsplit

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.engines import Engine, named  # noqa: E402

PATH = Path(__file__).resolve().parents[1] / "stand" / "registry.yaml"


@functools.lru_cache(maxsize=1)
def load() -> dict:
    """The parsed registry."""
    return yaml.safe_load(PATH.read_text())


ROOT = PATH.parents[2]
ROOT_COMPOSE = "docker-compose.yaml"


@functools.lru_cache(maxsize=1)
def stand_entries() -> dict[str, dict]:
    """The stand view generated from the compose files (dev/stand/stand.json): service -> entry."""
    return json.loads((PATH.parent / "stand.json").read_text())["entries"]


@functools.lru_cache(maxsize=None)
def _compose_services(file: str) -> dict[str, dict]:
    """The services of one compose file, anchors and merge keys resolved."""
    return yaml.safe_load((ROOT / file).read_text(encoding="utf-8"))["services"]


def compose_environment(service: str, entry: dict) -> dict[str, str]:
    """The environment the entry's compose service gives its container, `${...}` left as written."""
    env = _compose_services(entry["file"]).get(service, {}).get("environment") or {}
    pairs = env.items() if isinstance(env, dict) else (e.partition("=")[::2] for e in env)
    return {str(k): "" if v is None else str(v) for k, v in pairs}


def _mount(volume: str | dict) -> tuple[str, str]:
    """(source, target) of one compose volume in its short or long form."""
    if isinstance(volume, dict):
        return str(volume.get("source", "")), str(volume.get("target", ""))
    source, _, rest = volume.partition(":")
    return source, rest.split(":")[0]


def init_hooks(service: str, entry: dict) -> list[Path]:
    """The files the service mounts into its image's init hook (`*-entrypoint-initdb.d`) that are not its seed files, in mount order: what its first boot runs besides the seed."""
    base = (ROOT / entry["file"]).parent
    seeds = {os.path.normpath(ROOT / f) for f in (entry.get("seed") or {}).get("files", [])}
    mounts = (_mount(v) for v in _compose_services(entry["file"]).get(service, {}).get("volumes", []))
    return [Path(os.path.normpath(base / src)) for src, target in mounts if "-entrypoint-initdb.d" in target and os.path.normpath(base / src) not in seeds and (base / src).is_file()]


PORT_ROWS = ROOT / "tests/fixtures/stand_port_resolution.json"
_DOTENV_NAME = re.compile(r"[A-Za-z0-9_]+")
_PORT = re.compile(r"\+?[0-9]+")


def parse_dotenv(text: str, file: str = ".env") -> dict[str, str]:
    """The `NAME=value` lines of a compose `.env`, read as tests/common/stand.rs `parse_dotenv` reads them; a bad name is refused."""
    out: dict[str, str] = {}
    for n, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        line = line.removeprefix("export ").strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = (part.strip() for part in line.split("=", 1))
        if not _DOTENV_NAME.fullmatch(name):
            raise ValueError(f"{file}: line {n} is not `NAME=value`")
        out[name] = _dotenv_value(value)
    return out


def _dotenv_value(value: str) -> str:
    """One `.env` value: the inside of a matching quote pair, else the text before ` #`."""
    for quote in ('"', "'"):
        if len(value) >= 2 and value.startswith(quote) and value.endswith(quote):
            return value[1:-1]
    return value.split(" #", 1)[0].strip()


def _dotenv(file: str) -> dict[str, str]:
    """The parsed `.env` beside a compose file, empty when there is none."""
    path = (ROOT / file).parent / ".env"
    return parse_dotenv(path.read_text(), str(path)) if path.is_file() else {}


def _port(text: str, name: str) -> int:
    """A host port the way Rust's `u16` parse reads it; anything else is refused."""
    if not _PORT.fullmatch(text) or int(text) > 65535:
        raise ValueError(f"`{name}` = {text!r} is not a port")
    return int(text)


def port_of(entry: dict, env: dict | None = None, dotenv: dict | None = None) -> int | None:
    """The entry's host port: a set `port_env`, else the compose variable from the process, then `.env`, then the default."""
    env = os.environ if env is None else env
    if entry["host_port"] is None:
        return None
    over, var = entry["port_env"], entry["host_port_var"]
    if over and env.get(over):
        return _port(env[over], over)
    if not var:
        return entry["host_port"]
    value = env[var] if var in env else (_dotenv(entry["file"]) if dotenv is None else dotenv).get(var, "")
    return _port(value, var) if value else entry["host_port"]


def url_of(entry: dict, env: dict | None = None, dotenv: dict | None = None) -> str:
    """The entry's URL at the host port `port_of` resolves."""
    url, default, port = entry["url"], entry["host_port"], port_of(entry, env, dotenv)
    if default is None or port == default:
        return url
    return url.replace(f"127.0.0.1:{default}", f"127.0.0.1:{port}", 1)


def live_services(file: str = "docker-compose.yaml") -> dict[str, str]:
    """service -> compose profile for every service of `file` a live test names (`live:` in its `x-stand` entry)."""
    return {n: e["profile"] for n, e in stand_entries().items() if e["live"] and e["file"] == file}


def sources() -> list[str]:
    """The stand services the harness creates test objects on: the entries marked `source: true`."""
    return [n for n, e in stand_entries().items() if e["source"]]


def dialect(engine: str) -> dict:
    """How `engine`'s own client and SQL spell what the stand's tools write; an engine without a row is an error."""
    return load()["dialects"][engine]


def spelled(key: str) -> dict:
    """engine -> what its `dialects` row holds under `key`, for every engine whose row has it."""
    return {e: d[key] for e, d in load()["dialects"].items() if key in d}


def qualified(engine: str, table: str) -> str:
    """`table` as the tools name it on `engine`: under the default schema where the stand keeps one, bare elsewhere."""
    schema = dialect(engine)["default_schema"]
    return table if not schema or schema == "@user@" else f"{schema}.{table}"


def cdc_services() -> dict[str, str]:
    """engine -> the stand service whose changes the CDC tools read."""
    return {e: d["cdc_service"] for e, d in load()["dialects"].items() if "cdc_service" in d}


def short(engine: str) -> str:
    """The name the CDC tools take on their command line for `engine`."""
    return Engine.of(engine).short


def engine_named(name: str) -> str:
    """The engine a CDC tool's command line calls `name`."""
    return named(name)


def database_url(service: str) -> str:
    """The service's URL at its `rivet` database."""
    return urlsplit(url_of(stand_entries()[service]))._replace(path="/rivet").geturl()


def engine_of(service: str) -> str:
    """The engine a stand service runs, from its `subject.engine` in the stand view."""
    return stand_entries()[service]["subject"]["engine"]


def stand_source(service: str) -> dict:
    """`{container, url}` of one stand service; the running container that publishes its port stands in when compose renumbered it."""
    e = stand_entries()[service]
    url = url_of(e)
    return {"container": _running_container(e["container"], url), "url": url}


def _running_container(declared: str, url: str) -> str:
    """`declared` if it runs, else the running container that publishes `url`'s port."""
    import subprocess
    from urllib.parse import urlparse

    def ps(*filters: str) -> list[str]:
        try:
            out = subprocess.run(["docker", "ps", "--format", "{{.Names}}", *filters],
                                 capture_output=True, text=True, timeout=20).stdout
        except (OSError, subprocess.SubprocessError):
            return []
        return [n for n in out.split() if n]

    if declared in ps("--filter", f"name=^{declared}$"):
        return declared
    port = urlparse(url).port
    found = ps("--filter", f"publish={port}") if port else []
    return found[0] if len(found) == 1 else declared


def gate_profiles() -> dict[str, dict]:
    """Gate label -> {services, url, profile, stacks} (+ half, seed_sql, and project/file off the root compose file)."""
    rows: dict[str, dict] = {}
    for service, e in stand_entries().items():
        if not e["gate"]:
            continue
        row = {"services": [service], "url": url_of(e), "profile": e["profile"], "stacks": e["stacks"]}
        if e["half"]:
            row["half"] = e["half"]
        if e["seed_sql"]:
            row["seed_sql"] = e["seed_sql"]
        if e["file"] != ROOT_COMPOSE:
            row.update(project=e["project"], file=e["file"])
        if e["gate"] in rows:
            raise ValueError(f"gate label `{e['gate']}` is carried by {rows[e['gate']]['services'][0]} and {service}")
        rows[e["gate"]] = row
    return rows


def warehouse() -> tuple[str, str, str]:
    """(BigQuery project, GCS bucket, BigQuery location) of the stand's warehouse."""
    r = load()
    return r["bigquery"]["project"], r["gcs"]["bucket"], r["bigquery"]["location"]


def snowflake() -> dict[str, str]:
    """The stand's Snowflake target: connection, warehouse, database, schema, storage_integration."""
    return dict(load()["snowflake"])


def bq_tmp(name: str) -> str:
    """A disposable BigQuery dataset name — the only kind the sweep may drop."""
    return load()["bigquery"]["tmp_prefix"] + name


class Owner(NamedTuple):
    """The process that minted a test object name, and the machine tag when the name carries one."""

    pid: int
    host: str | None


_MINTED = itertools.count()


def mint(prefix: str) -> str:
    """A test object name in the one object-name grammar, owned by this process: `<prefix>_<pid>r<n>`, as `unique_name` mints."""
    return f"{prefix}_{os.getpid()}r{next(_MINTED)}"


def owner(name: str) -> Owner | None:
    """The owner the object-name grammar reads from `name`, or None for a name the grammar did not mint."""
    return _owner_of(re.search(load()["object_name"], name))


def _owner_of(m: re.Match[str] | None) -> Owner | None:
    """The owner a grammar match names: its pid and its machine tag in lower case."""
    return Owner(int(m["pid"]), m["host"] and m["host"].lower()) if m else None


def host_tag_of(host: bytes) -> str:
    """The 8-hex FNV-1a tag of a hostname, the value tests/common's `host_tag_of` computes."""
    h = 0x811C9DC5
    for b in host:
        h = ((h ^ b) * 0x01000193) & 0xFFFFFFFF
    return f"{h:08x}"


def _gone(pid: int) -> bool:
    """Whether no process with this id runs on this machine."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except (PermissionError, OverflowError, ValueError):
        return False
    return False


def judged_here(o: Owner) -> bool:
    """Whether this machine can judge the owner's pid: the name carries no machine tag or this machine's."""
    return o.host in (None, host_tag_of(socket.gethostname().encode()))


def orphaned(name: str) -> bool:
    """Is `name` a grammar-minted test object whose owner, judgeable on this machine, is gone?"""
    o = owner(name)
    return o is not None and judged_here(o) and _gone(o.pid)


def orphaned_here(name: str) -> bool:
    """Is `name` a test object minted with THIS machine's tag whose creating process is gone?"""
    o = owner(name)
    return o is not None and o.host == host_tag_of(socket.gethostname().encode()) and _gone(o.pid)


def legacy(name: str) -> Owner | None:
    """The owner main's old grammar `<prefix>[_h<tag>]_<pid>_<n>` reads from `name`, or None."""
    return _owner_of(re.search(load()["legacy_object_names"]["grammar"], name))


def legacy_orphaned(name: str) -> bool:
    """Is `name` a main-era leftover a sweep drops at once: an ownerless main-era slot, or an old-grammar owner judged here and gone?"""
    o = legacy(name)
    return name in load()["legacy_object_names"]["ownerless"] or (o is not None and judged_here(o) and _gone(o.pid))


def legacy_orphaned_here(name: str) -> bool:
    """Is `name` a main-era `<prefix>_h<tag>_<pid>_<n>` object minted with THIS machine's tag whose creating process is gone?"""
    o = legacy(name)
    return o is not None and o.host == host_tag_of(socket.gethostname().encode()) and _gone(o.pid)


def legacy_gate(name: str) -> bool | None:
    """Main's gate rule for a slot: None off its prefixes, True when its trailing pid is gone, else False (dropped by age)."""
    t = load()["legacy_object_names"]
    if not re.match(t["gate_slot"], name):
        return None
    m = re.search(t["gate_pid"], name)
    return m is not None and _gone(int(m["pid"]))


def legacy_until() -> datetime.date:
    """The date after which the transition arm for main-era names is removed."""
    return datetime.date.fromisoformat(load()["legacy_object_names"]["until"])


def _port_rows_self_test() -> None:
    """The shared rows of tests/fixtures/stand_port_resolution.json, the ones tests/offline/stand_registry_guard.rs grades Rust by."""
    rows = json.loads(PORT_ROWS.read_text())["rows"]
    assert len(rows) >= 10, "the port rows file lost its rows"
    for row in rows:
        try:
            got = port_of(stand_entries()[row["service"]], row["env"], parse_dotenv(row["dotenv"]))
        except ValueError:
            got = None
        assert got == row["port"], f"{row['service']}: {row['why']}: want {row['port']}, got {got}"


def _legacy_self_test(dead: int, here: str) -> None:
    """The transition arm drops each main-era leftover and no foreign name, and is gone by its date."""
    assert datetime.date.today() <= legacy_until(), f"remove the main-era transition arm: its date {legacy_until()} has passed"
    for old in (f"rivet_x_slot_{dead}_0", f"rivet_matrix_soak_{dead}_0", f"chmcdc_{dead}_2", f"SAB_STATEFUL_{dead}_0",
                f"hints_xe_h{here}_{dead}_2", f"x_h{here}_{dead}_1".upper(), "rivet_matrix_soak"):
        assert legacy_orphaned(old), f"`{old}` is a main-era leftover the transition arm drops"
    for kept in (f"rivet_x_{os.getpid()}_0", f"hints_xe_h{host_tag_of(b'another-host')}_{dead}_2", "rivet_state_identity",
                 "app_slot", "perf_pg", f"perf_pg_{dead}", f"perf_pg_{dead}r1", "users"):
        assert not legacy_orphaned(kept), f"`{kept}` is not dropped at once by the transition arm"
    assert legacy_orphaned_here(f"hints_xe_h{here}_{dead}_2") and not legacy_orphaned_here(f"hints_xe_{dead}_2"), \
        "a main-era server object is judged here only under this machine's tag"
    assert not legacy_orphaned_here(f"hints_xe_h{here}_{os.getpid()}_2"), "this machine's live main-era owner is spared"
    assert legacy(f"rivet_x_slot_{dead}_0") == Owner(dead, None) and legacy("rivet_matrix_soak") is None
    assert legacy("app_slot") is None and legacy(f"perf_pg_{dead}r1") is None, "a foreign or a grammar name is not main-era"
    assert not orphaned("app_2024_1") and not orphaned(f"chmcdc_{dead}_2"), "the one grammar reads no main-era name"


def _self_test() -> None:
    """Grade the readers against the committed stand view and the shared port rows."""
    _port_rows_self_test()
    assert engine_of("postgres-cdc") == "postgres" and engine_of("mongos") == "mongo"
    from unittest import mock

    relabelled = {**stand_entries(), "pgbouncer": {**stand_entries()["pgbouncer"], "gate": "proxysql"}}
    with mock.patch(f"{__name__}.stand_entries", lambda: relabelled):
        try:
            gate_profiles()
        except ValueError:
            pass
        else:
            raise AssertionError("two entries with one gate label were folded into one row")
    assert stand_source("postgres")["container"] == "rivet-postgres-1"
    default = stand_entries()["pgbouncer"]["host_port"]
    moved = default + 7
    os.environ["RIVET_PGBOUNCER_PORT"] = str(moved)
    try:
        assert gate_profiles()["pgbouncer"]["url"].endswith(f"127.0.0.1:{moved}/rivet"), "a compose port override is followed"
    finally:
        del os.environ["RIVET_PGBOUNCER_PORT"]
    assert gate_profiles()["pgbouncer"]["url"].endswith(f"127.0.0.1:{default}/rivet"), "the compose default is the view's URL"
    assert "postgres" in sources() and "postgres-cdc" in sources() and "pgbouncer" not in sources()
    assert bq_tmp("gate").startswith("rivet_tmp_")
    assert all(warehouse()), "the registry names a project, a bucket and a location"
    assert set(snowflake()) == {"connection", "warehouse", "database", "schema", "storage_integration"}
    assert owner(mint("perf_pg")) == Owner(os.getpid(), None), "a minted name is recognised as this process's"
    assert owner(mint("perf_pg").upper()) == Owner(os.getpid(), None), "a minted name an engine folded to upper case keeps its owner"
    assert owner("perf_pg") is None and owner("rivet_matrix_soak") is None, "a name the grammar did not mint has no owner"
    dead = 2**22 + 12345
    for foreign in (f"perf_pg_{dead}", f"perf_pg_{dead}r", f"perf_pg_{dead}_0", "app_2024_1", f"{mint('perf_pg')}_other"):
        assert owner(foreign) is None and not orphaned(foreign), f"`{foreign}` has no counter, an unmarked one or a suffix: not minted"
    assert not orphaned("users"), "a persistent fixture is never an orphan"
    assert not orphaned(f"t_{os.getpid()}r3"), "a live process's object is spared"
    assert orphaned(f"t_{dead}r1"), "a dead pid's object is swept"
    assert host_tag_of(b"rivet-host") == "a715c858", "the host tag is the FNV-1a tests/common computes"
    here = host_tag_of(socket.gethostname().encode())
    assert judged_here(Owner(dead, here)) and judged_here(Owner(dead, None)), "this machine judges its own tag and an untagged name"
    assert orphaned(f"hints_xe_h{here}_{dead}r1"), "a dead pid under this machine's own tag is swept"
    assert orphaned_here(f"hints_xe_h{here}_{dead}r1"), "this machine's dead pid is swept"
    assert not orphaned_here(f"hints_xe_h{here}_{os.getpid()}r1"), "this machine's live pid is spared"
    assert not orphaned_here(f"hints_xe_h{host_tag_of(b'another-host')}_{dead}r1"), "another machine's pid is not judged here"
    assert not orphaned_here(f"hints_xe_{dead}r1"), "an untagged name has no machine to judge it"
    assert not orphaned(f"hints_xe_h{host_tag_of(b'another-host')}_{dead}r1"), "another machine's object is never judged by pid here"
    assert orphaned(f"x_h{here}_{dead}r1".upper()), "this machine's tag an engine folded to upper case is still this machine's"
    _legacy_self_test(dead, here)
    print("registry self-test ok")


if __name__ == "__main__":
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    if sys.argv[1:] not in ([], ["--self-test"]):
        sys.exit("usage: registry.py [--self-test]")
    _self_test()
