"""The stands the release gate needs up (dev/stand/registry.yaml `gate_profiles`): started here, or the gate refuses to start.

A live cell whose stand is down panics `live test requires ... reachable on`; on the previous release that read as a fix
cell proven red. The gate brings every gate profile up before any cell and names the one that did not come up. A container
with a stale bind mount (a deleted worktree, an outdated config file) is recreated from this checkout or named.

    python3 -m dev.release_oracle.stand_profiles --self-test
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
import time
from collections.abc import Callable, Collection
from pathlib import Path
from urllib.parse import urlparse

from ..pytools import registry
from ..pytools.shell import tcp_open
from . import stand_health
from .core import DEVBOX, HALVES, HOSTED, ROOT, Proc, run

__all__ = ["bring_up", "preflight", "profiles_for", "refusal", "unusable"]

UP_WAIT_SECS = 240
UP_ATTEMPTS = 2
LOG_TAIL = 60
RETRIES = 5
RETRY_SECS = 3.0
STORES = ("s3", "gcs", "azure")
AG_ROLES = {"mssql-ag-primary": "PRIMARY HEALTHY", "mssql-ag-secondary": "SECONDARY HEALTHY"}
AG_QUERY = ("SET NOCOUNT ON; SELECT r.replica_server_name, s.role_desc + ' ' + s.synchronization_health_desc "
            "FROM sys.dm_hadr_availability_replica_states s JOIN sys.availability_replicas r ON r.replica_id = s.replica_id")
AG_START = "dev/mssql-ag/setup.sh"
SA_PASSWORD = "Rivet_Passw0rd!"
ENV_HINT = re.compile(r"--profile (\w+) up -d(?: --wait)? ([\w-]+)")


def is_up(url: str) -> bool:
    """Does the URL's host port accept a connection within the readiness deadline (`stand_health.ready`)?"""
    u = urlparse(url)
    return stand_health.reach_tcp(u.hostname or "127.0.0.1", u.port or 0)


def profile_flag(name: str, spec: dict) -> list[str]:
    """The `docker compose` flags of a gate profile: `-p`/`-f` for another compose file, `--profile` unless the service is in the default set."""
    elsewhere = ["-p", spec["project"], "-f", spec["file"]] if spec.get("file") else []
    profile = spec.get("profile", name)
    return elsewhere + (["--profile", profile] if profile else [])


def missing_sources(mounts_json: str) -> list[str]:
    """The bind-mount sources in a `docker inspect` `.Mounts` document that do not exist on this host."""
    return [m["Source"] for m in (json.loads(mounts_json or "null") or []) if m.get("Type") == "bind" and not os.path.exists(m["Source"])]


def drifted_files(mounts_json: str, checkout: str, read: Callable[[str], str | None], project_dir: Path = ROOT) -> list[str]:
    """The config files a container started from `checkout` reads in another text than this checkout holds."""
    out = []
    for m in json.loads(mounts_json or "null") or []:
        if m.get("Type") != "bind" or not checkout or not m["Source"].startswith(checkout + "/"):
            continue
        rel = m["Source"][len(checkout) + 1:]
        if (project_dir / rel).is_file() and read(m["Destination"]) != (project_dir / rel).read_text():
            out.append(f"{rel} read in the container differs from this checkout")
    return out


def container_file(cid: str, path: str) -> str | None:
    """The text a running container reads at `path`, None when it cannot be read."""
    p = run(["docker", "exec", cid, "cat", path], timeout=60)
    return p.stdout if p.ok else None


def stale_mounts(name: str, spec: dict) -> list[str]:
    """`service: why` for every bind mount of the profile's containers whose source is gone or whose file text is not this checkout's."""
    stale: list[str] = []
    for svc in spec["services"]:
        ids = run(["docker", "compose", *profile_flag(name, spec), "ps", "-aq", svc], cwd=ROOT, timeout=60).out.split()
        for cid in ids:
            mounts = run(["docker", "inspect", "--format", "{{json .Mounts}}", cid], timeout=60).out
            checkout = run(["docker", "inspect", "--format", '{{index .Config.Labels "com.docker.compose.project.working_dir"}}', cid], timeout=60).out.strip()
            stale += [f"{svc}: source gone: {src}" for src in missing_sources(mounts)]
            project_dir = (ROOT / spec.get("file", "docker-compose.yaml")).parent
            stale += [f"{svc}: {why}" for why in drifted_files(mounts, checkout, lambda path: container_file(cid, path), project_dir)]
    return stale


WORK = "work-mount"
WORK_DEST = "/work"


def binds_work(volume: object) -> bool:
    """Is this compose volume entry, short or long syntax, a host-directory bind mount at `/work`?"""
    if isinstance(volume, dict):
        return volume.get("type") == "bind" and str(volume.get("target", "")).rstrip("/") == WORK_DEST
    src, _, rest = str(volume).partition(":")
    return src.startswith((".", "/", "~", "$")) and rest.split(":")[0].rstrip("/") == WORK_DEST


def work_services() -> dict[str, str]:
    """service -> container name of every service of the stand's compose file that bind-mounts a host directory at `/work`."""
    import yaml

    services = yaml.safe_load((ROOT / "docker-compose.yaml").read_text())["services"]
    return {svc: spec.get("container_name", svc) for svc, spec in services.items() if any(binds_work(v) for v in spec.get("volumes") or [])}


class Unreadable(str):
    """The error text of an inspect that failed for a reason other than the container being absent."""


ABSENT = re.compile(r"no such (container|object)", re.I)


def work_source(container: str) -> str | None:
    """The host directory a container mounts at `/work`, "" when it mounts nothing there, None when there is no such container, an `Unreadable` when docker cannot say."""
    p = run(["docker", "container", "inspect", "-f",
             f'{{{{range .Mounts}}}}{{{{if eq .Destination "{WORK_DEST}"}}}}{{{{.Source}}}}{{{{end}}}}{{{{end}}}}', container], timeout=60)
    if p.ok:
        return p.out.strip()
    text = (p.stderr or p.stdout).strip()
    return None if ABSENT.search(text) else Unreadable(text or f"docker exited {p.returncode}")


def work_split(sources: dict[str, str | None]) -> str:
    """"" when every present `/work` container mounts one directory, else the sentence naming who mounts what, or who cannot be read."""
    unread = {c: d for c, d in sources.items() if isinstance(d, Unreadable)}
    if unread:
        return "; ".join(f"cannot learn where {c} mounts {WORK_DEST}: {d}" for c, d in sorted(unread.items()))
    seen = {c: d for c, d in sources.items() if d is not None}
    dirs = {d for d in seen.values() if d}
    if len(dirs) < 2 and all(seen.values()):
        return ""
    head = "the stand was started from two checkouts: " if len(dirs) > 1 else "a /work container is not mounted from the checkout: "
    return head + ", ".join(f"{c} mounts {d} at {WORK_DEST}" if d else f"{c} exists but mounts nothing at {WORK_DEST}" for c, d in sorted(seen.items()))


def work_problem() -> str:
    """The split of the live `/work` mounts across the stand's containers, "" when there is none."""
    return work_split({c: work_source(c) for c in work_services().values()})


def seed_args(spec: dict) -> list[str]:
    """The `compose exec` arguments that run the profile's idempotent `seed_sql` on its first service."""
    return ["exec", "-T", spec["services"][0], "/opt/mssql-tools18/bin/sqlcmd", "-S", "localhost", "-U", "sa", "-P", SA_PASSWORD,
            "-C", "-b", "-Q", spec["seed_sql"]]


def compose_text(args: list[str], p: Proc) -> str:
    """The transcript of a failed `docker compose` call: its command, exit status and the last lines of its output."""
    tail = "\n".join(p.out.strip().splitlines()[-LOG_TAIL:]) or "(no output)"
    return f"docker compose {' '.join(args)} exited {p.returncode}:\n{tail}"


def compose_logged(args: list[str]) -> bool:
    """Run `docker compose ARGS`; a call that fails prints its transcript, not only False."""
    p = run(["docker", "compose", *args], cwd=ROOT, timeout=UP_WAIT_SECS + 120)
    if not p.ok:
        print(compose_text(args, p), flush=True)
    return p.ok


def diagnose(name: str, spec: dict) -> str:
    """What a profile's containers are and say: `compose ps -a` and the log tail of each service."""
    flags = profile_flag(name, spec)
    parts = [f"profile {name}: containers", run(["docker", "compose", *flags, "ps", "-a"], cwd=ROOT, timeout=60).out.strip()]
    for svc in spec["services"]:
        logs = run(["docker", "compose", *flags, "logs", "--no-color", "--tail", str(LOG_TAIL), svc], cwd=ROOT, timeout=60)
        parts += [f"profile {name}: last {LOG_TAIL} log lines of {svc}", logs.out.strip()]
    return "\n".join(parts)


def bring_up(profiles: dict[str, dict] | None = None, up: Callable[[str], bool] = is_up,
             compose: Callable[[list[str]], bool] = compose_logged,
             mounts: Callable[[str, dict], list[str]] = stale_mounts,
             explain: Callable[[str, dict], str] = diagnose,
             split: Callable[[], str] | None = None,
             work: Callable[[], dict[str, str]] | None = None) -> dict[str, str]:
    """Start each profile whose stand is down or has a stale bind mount, recreating it (with every other `/work` container, so none stays on another checkout) once if it is still down; profile -> why it is still unusable, with its containers and logs printed."""
    profiles = registry.gate_profiles() if profiles is None else profiles
    split, work = split or work_problem, work or work_services
    mates = list(work())
    for name, spec in profiles.items():
        flags = profile_flag(name, spec)
        together = bool(set(spec["services"]) & set(mates))
        recreate = bool(mounts(name, spec)) or (together and bool(split()))
        services = [*spec["services"], *(m for m in mates if m not in spec["services"] and together)]
        for attempt in range(1, UP_ATTEMPTS + 1):
            if attempt == 1 and not recreate and up(spec["url"]):
                break
            if attempt > 1:
                print(f"profile {name}: attempt {attempt - 1} of {UP_ATTEMPTS} left it down; recreating its containers", flush=True)
            compose([*flags, "up", "-d", "--wait", "--wait-timeout", str(UP_WAIT_SECS),
                     *(["--force-recreate", "--no-deps"] if recreate or attempt > 1 else []), *services])
            if up(spec["url"]):
                break
    still: dict[str, str] = {}
    for name, spec in profiles.items():
        stale = mounts(name, spec)
        if stale:
            still[name] = "stale bind mount: " + ", ".join(stale)
        elif not up(spec["url"]):
            still[name] = "did not come up"
            print(explain(name, spec), flush=True)
        elif spec.get("seed_sql") and not compose(seed_args(spec)):
            still[name] = "its seed statement failed"
    if mates and (why := split()):
        still[WORK] = why
    return still


def replica_ports() -> list[int]:
    """Every host port a replica topology row needs (derived from the rows, never listed twice)."""
    from . import scenarios

    return sorted({port for _, ports, _, _ in scenarios.REPLICA_CELLS for port in ports})


def ag_roles() -> dict[str, str]:
    """`replica -> "ROLE HEALTH"` as the availability-group primary reports it ({} when it cannot be asked)."""
    p = run(["docker", "exec", "rivet-mssql-ag-primary-1", "/opt/mssql-tools18/bin/sqlcmd", "-S", "localhost", "-U", "sa",
             "-P", SA_PASSWORD, "-C", "-h", "-1", "-W", "-s", "|", "-Q", AG_QUERY], timeout=60)
    rows = [line.split("|") for line in p.out.splitlines() if "|" in line] if p.ok else []
    return {name.strip(): state.strip() for name, state in rows}


def replica_problem(port_open: Callable[[int], bool], roles: Callable[[], dict[str, str]]) -> str:
    """Why a replica topology row could not run now ("" = every port answers and the availability group is PRIMARY and SECONDARY, both HEALTHY)."""
    from . import scenarios

    open_ports = {port: port_open(port) for port in replica_ports()}
    why = [f"{label}: port(s) " + ", ".join(f":{p}" for p in ports if not open_ports[p]) + f" closed ({hint})"
           for label, ports, _, hint in scenarios.REPLICA_CELLS if not all(open_ports[p] for p in ports)]
    if all(open_ports[p] for p in next(ports for label, ports, _, _ in scenarios.REPLICA_CELLS if label == "mssql-secondary")):
        seen = roles()
        if not seen:
            why.append(f"availability group: the primary gave no reply to the role query ({AG_START})")
        why += [f"{name}: {seen.get(name, 'absent')}, wanted {want} ({AG_START})" for name, want in AG_ROLES.items() if seen and seen.get(name) != want]
    return "; ".join(why)


def stores_problem(store: Callable[[str], bool]) -> str:
    """Why the object-store fakes cannot serve a cell now ("" = minio, fake-gcs and azurite answer their health probes)."""
    down = [name for name in STORES if not store(name)]
    return f"{', '.join(down)} not answering (docker compose up -d minio fake-gcs azurite)" if down else ""


def settled(check: Callable[[], str], sleep: Callable[[float], None] = time.sleep) -> str:
    """The last answer of `check` after at most RETRIES tries, stopping at the first "" (a stand that is still settling is not down)."""
    why = check()
    for _ in range(RETRIES - 1):
        if not why:
            break
        sleep(RETRY_SECS)
        why = check()
    return why


def port_up(port: int) -> bool:
    """Does 127.0.0.1:port accept a connection within two seconds (one probe; `settled` retries)?"""
    return tcp_open("127.0.0.1", port, timeout=2.0)


def unusable(replica: bool, port_open: Callable[[int], bool] = port_up, roles: Callable[[], dict[str, str]] = ag_roles,
             store: Callable[[str], bool] | None = None, sleep: Callable[[float], None] = time.sleep) -> dict[str, str]:
    """The checks the stand must pass before any cell (`replica` only when replica rows run): name -> why, empty when usable."""
    from . import scenarios

    store = store or scenarios.store_up
    found = {"replica": settled(lambda: replica_problem(port_open, roles), sleep) if replica else "",
             "stores": settled(lambda: stores_problem(store), sleep)}
    return {name: why for name, why in found.items() if why}


def refusal(down: dict[str, str], profiles: dict[str, dict] | None = None) -> str:
    """Why the gate must not start ("" = every profile is usable), naming each broken profile, why, and its command."""
    profiles = registry.gate_profiles() if profiles is None else profiles
    if not down:
        return ""
    cmds = "; ".join(
        f"`docker compose {' '.join(profile_flag(n, profiles[n]))} up -d --wait --force-recreate --no-deps {' '.join(profiles[n]['services'])}` ({profiles[n]['url']})"
        for n in down if n in profiles
    )
    if WORK in down:
        cmds += ("; " if cmds else "") + f"`docker compose up -d --wait --force-recreate --no-deps {' '.join(work_services())}` (every container that mounts {WORK_DEST} together)"
    why = "; ".join(f"{n}: {w}" for n, w in down.items())
    return f"STAND-PROFILE-DOWN: {why}; the live cells that need it would fail unread." + (f" Start: {cmds}" if cmds else "")


def check_self_test() -> None:
    """The replica, availability-group and object-store checks name what is down, retry a bounded number of times, and stay silent when everything answers."""
    roles = {"mssql-ag-primary": "PRIMARY HEALTHY", "mssql-ag-secondary": "SECONDARY HEALTHY"}
    naps: list[float] = []
    every = dict(port_open=lambda port: True, roles=lambda: roles, store=lambda name: True, sleep=naps.append)
    assert unusable(True, **every) == {} and naps == []
    gate = unusable(True, **{**every, "port_open": lambda port: port != 1441})
    assert set(gate) == {"replica"} and ":1441 closed" in gate["replica"] and "mssql-secondary" in gate["replica"], gate
    assert len(naps) == RETRIES - 1, naps
    sick = unusable(True, **{**every, "roles": lambda: {**roles, "mssql-ag-secondary": "SECONDARY NOT_HEALTHY"}})
    assert "mssql-ag-secondary: SECONDARY NOT_HEALTHY" in sick["replica"], sick
    swapped = unusable(True, **{**every, "roles": lambda: {"mssql-ag-primary": "SECONDARY HEALTHY", "mssql-ag-secondary": "PRIMARY HEALTHY"}})
    assert "mssql-ag-primary: SECONDARY HEALTHY" in swapped["replica"], swapped
    assert "no reply" in unusable(True, **{**every, "roles": lambda: {}})["replica"]
    stores = unusable(True, **{**every, "store": lambda name: name != "gcs"})
    assert set(stores) == {"stores"} and "gcs" in stores["stores"] and "s3" not in stores["stores"], stores
    assert "replica" not in unusable(False, **{**every, "port_open": lambda port: False, "roles": lambda: {}})
    seen: list[int] = []
    naps.clear()
    flaky = lambda port: (seen.append(port), len(seen) > len(replica_ports()))[1]  # noqa: E731
    assert unusable(True, **{**every, "port_open": flaky}) == {} and naps, "a stand that answers on the retry is usable"
    import socket

    with socket.socket() as held, socket.socket() as spare:
        held.bind(("127.0.0.1", 0))
        held.listen()
        spare.bind(("127.0.0.1", 0))
        gone = spare.getsockname()[1]
        spare.close()
        assert port_up(held.getsockname()[1]) and not port_up(gone), "the default probe tells a listening port from a closed one"
    assert isinstance(unusable(True, **{k: v for k, v in every.items() if k != "port_open"}), dict), "the default probe runs"
    text = refusal(gate)
    assert text.startswith("STAND-PROFILE-DOWN: replica: ") and "dev/mssql-ag/setup.sh" in text and "docker compose" in text, text


def profiles_for(halves: Collection[str]) -> dict[str, dict]:
    """The gate profiles a run whose stages sit in `halves` starts: those with no `half` in the registry, and those whose `half` is one of `halves`."""
    return {n: p for n, p in registry.gate_profiles().items() if p.get("half") in (None, *halves)}


def preflight(replica: bool, halves: Collection[str]) -> str:
    """The refusal text for a stand that is not ready to start the gate ("" = start): the profiles of `halves` brought up, then the replica and store checks."""
    profiles = profiles_for(halves)
    return refusal({**bring_up(profiles), **unusable(replica)}, profiles)


def work_self_test() -> None:
    """A stand whose `/work` containers mount two checkouts is recreated together, or refused with the one command that does it."""
    import contextlib
    import io

    work = {"duckdb": "rivet-duckdb", "clickhouse": "rivet-clickhouse"}
    assert work_services() == work, f"the compose file's /work services: {work_services()}"
    assert work_split({"rivet-duckdb": "/a", "rivet-clickhouse": "/a"}) == "" and work_split({"rivet-duckdb": "/a", "rivet-clickhouse": None}) == ""
    assert work_split({}) == "" and work_split({"rivet-duckdb": None, "rivet-clickhouse": None}) == ""
    said = work_split({"rivet-duckdb": "/old/tests/.live-tmp", "rivet-clickhouse": "/new/tests/.live-tmp"})
    assert "two checkouts" in said and "rivet-duckdb mounts /old/tests/.live-tmp" in said and "rivet-clickhouse mounts /new/tests/.live-tmp" in said, said
    spec = {"clickhouse": {"services": ["clickhouse"], "url": "tcp://127.0.0.1:1", "profile": ""},
            "pg18": {"services": ["pg"], "url": "tcp://127.0.0.1:2", "profile": "batch", "project": "stand", "file": "dev/stand/docker-compose.yaml"}}
    up = lambda url: True  # noqa: E731
    healthy = lambda name, s: []  # noqa: E731
    mounted = {"rivet-duckdb": "/old", "rivet-clickhouse": "/new"}
    calls: list[list[str]] = []

    def compose(args: list[str]) -> bool:
        calls.append(args)
        mounted.update({c: "/new" for c in work.values()})
        return True

    split = lambda: work_split(mounted)  # noqa: E731
    with contextlib.redirect_stdout(io.StringIO()):
        left = bring_up(spec, up=up, compose=compose, mounts=healthy, split=split, work=lambda: work)
    assert left == {} and calls == [["up", "-d", "--wait", "--wait-timeout", str(UP_WAIT_SECS), "--force-recreate", "--no-deps", "clickhouse", "duckdb"]], \
        f"a split recreates every /work container in one command: {calls} {left}"
    calls.clear()
    with contextlib.redirect_stdout(io.StringIO()):
        assert bring_up(spec, up=up, compose=compose, mounts=healthy, split=split, work=lambda: work) == {} and calls == [], "one checkout is left alone"
    mounted.update({"rivet-duckdb": "/old"})
    with contextlib.redirect_stdout(io.StringIO()):
        stuck = bring_up(spec, up=up, compose=lambda args: True, mounts=healthy, split=split, work=lambda: work)
    assert set(stuck) == {WORK} and "two checkouts" in stuck[WORK], f"a split that survives the recreate is refused before any cell: {stuck}"
    text = refusal(stuck, spec)
    assert text.startswith("STAND-PROFILE-DOWN: work-mount: the stand was started from two checkouts") and \
        "up -d --wait --force-recreate --no-deps duckdb clickhouse" in text, text
    mounted.update({"rivet-duckdb": "/old"})
    with contextlib.redirect_stdout(io.StringIO()):
        bring_up({"pg18": spec["pg18"]}, up=up, compose=compose, mounts=healthy, split=split, work=lambda: work)
    assert all("duckdb" not in c for c in calls), "a profile that holds no /work container is not recreated with them"
    for vol, want in (("./tests/.live-tmp:/work", True), ("/abs/dir:/work:ro", True), ("${DIR}/x:/work/", True), ("./x:/work/sub", False),
                      ("somevol:/work", False), ("/work", False), ("./x:/other", False),
                      ({"type": "bind", "source": "./x", "target": "/work"}, True), ({"type": "bind", "source": "./x", "target": "/work/"}, True),
                      ({"type": "volume", "source": "somevol", "target": "/work"}, False), ({"type": "bind", "source": "./x", "target": "/other"}, False)):
        assert binds_work(vol) is want, f"binds_work({vol!r}) must be {want}"
    from unittest import mock

    for code, out, err, want in ((1, "", "Error response from daemon: No such container: rivet-x", None), (1, "", "Error: no such object: rivet-x", None),
                                 (1, "", "permission denied", Unreadable("permission denied")),
                                 (1, "", "Cannot connect: failed to connect to the docker API: no such file or directory", Unreadable("Cannot connect: failed to connect to the docker API: no such file or directory")),
                                 (127, "", "[Errno 2] No such file or directory: 'docker'", Unreadable("[Errno 2] No such file or directory: 'docker'")),
                                 (0, "\n", "", ""), (0, "/a/tests/.live-tmp\n", "", "/a/tests/.live-tmp")):
        with mock.patch.object(sys.modules[__name__], "run", lambda argv, timeout=0, c=code, o=out, e=err: Proc(argv, c, o, e)):
            got = work_source("rivet-x")
            assert got == want and isinstance(got, Unreadable) is isinstance(want, Unreadable), f"work_source for exit {code} err {err!r} must be {want!r}, got {got!r}"
    said = work_split({"rivet-duckdb": Unreadable("failed to connect"), "rivet-clickhouse": "/a"})
    assert said == "cannot learn where rivet-duckdb mounts /work: failed to connect", said
    bare = work_split({"rivet-duckdb": "", "rivet-clickhouse": "/a"})
    assert "rivet-duckdb exists but mounts nothing at /work" in bare and work_split({"rivet-duckdb": "", "rivet-clickhouse": None}) != "", bare
    assert work_split({"rivet-duckdb": None, "rivet-clickhouse": "/a"}) == "", "a container that does not exist is ignored"
    mounted.update({"rivet-duckdb": "", "rivet-clickhouse": "/new"})
    calls.clear()
    with contextlib.redirect_stdout(io.StringIO()):
        assert bring_up(spec, up=up, compose=compose, mounts=healthy, split=split, work=lambda: work) == {} and len(calls) == 1, "a /work container with no /work mount is recreated"
    mounted.update({"rivet-duckdb": ""})
    with contextlib.redirect_stdout(io.StringIO()):
        stuck = bring_up(spec, up=up, compose=lambda args: True, mounts=healthy, split=split, work=lambda: work)
    assert set(stuck) == {WORK} and "mounts nothing" in stuck[WORK], f"a /work container that still mounts nothing is refused: {stuck}"
    mounted.update({"rivet-duckdb": Unreadable("failed to connect")})
    with contextlib.redirect_stdout(io.StringIO()):
        stuck = bring_up(spec, up=up, compose=lambda args: True, mounts=healthy, split=split, work=lambda: work)
    assert set(stuck) == {WORK} and stuck[WORK].startswith("cannot learn where rivet-duckdb mounts /work: failed to connect"), f"an unreadable mount is refused with docker's text: {stuck}"


def self_test() -> None:
    """Bring-up starts a stand that is down or mounts a gone source (recreating it), and a stand that stays broken is named in the refusal."""
    import contextlib
    import io
    import socket
    import threading
    from unittest import mock

    import yaml

    no_docker = mock.patch.dict(globals(), {"work_problem": lambda: "", "work_services": dict})
    no_docker.start()
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    late_port = probe.getsockname()[1]
    probe.close()
    late = socket.socket()

    def listen_late() -> None:
        time.sleep(1.5)
        late.bind(("127.0.0.1", late_port))
        late.listen(1)

    threading.Thread(target=listen_late, daemon=True).start()
    assert is_up(f"tcp://127.0.0.1:{late_port}"), "a stand that starts listening a moment after the first probe is up, not skipped"
    late.close()

    spec = {"a": {"services": ["sa"], "url": "tcp://127.0.0.1:1"}, "b": {"services": ["sb1", "sb2"], "url": "tcp://127.0.0.1:2"},
            "c": {"services": ["sc"], "url": "tcp://127.0.0.1:3", "profile": ""}}
    state = {"a": True, "b": False, "c": True}
    calls: list[list[str]] = []

    def is_it_up(url: str) -> bool:
        return state[{"1": "a", "2": "b", "3": "c"}[url[-1]]]

    def compose(args: list[str]) -> bool:
        calls.append(args)
        state[{"sa": "a", "sb1": "b", "sc": "c"}[next(x for x in args if x in ("sa", "sb1", "sc"))]] = True
        return True

    healthy = lambda name, s: []  # noqa: E731
    assert bring_up(spec, up=is_it_up, compose=compose, mounts=healthy) == {}
    assert calls == [["--profile", "b", "up", "-d", "--wait", "--wait-timeout", str(UP_WAIT_SECS), "sb1", "sb2"]], calls
    state.update(a=True, b=False, c=True)
    printed = io.StringIO()
    stuck_calls: list[list[str]] = []
    with contextlib.redirect_stdout(printed):
        stuck = bring_up(spec, up=is_it_up, compose=lambda args: stuck_calls.append(args) or False, mounts=healthy, explain=lambda name, s: f"CAUSE-OF-{name}: {s['services']}")
    assert stuck == {"b": "did not come up"} and "CAUSE-OF-b: ['sb1', 'sb2']" in printed.getvalue() and "CAUSE-OF-a" not in printed.getvalue(), printed.getvalue()
    assert len(stuck_calls) == 2 == UP_ATTEMPTS and "--force-recreate" not in stuck_calls[0] and "--force-recreate" in stuck_calls[1], stuck_calls
    state.update(a=True, b=False, c=True)
    tries: list[list[str]] = []

    def exits_once(args: list[str]) -> bool:
        tries.append(args)
        state["b"] = len(tries) > 1
        return state["b"]

    with contextlib.redirect_stdout(io.StringIO()) as again:
        assert bring_up(spec, up=is_it_up, compose=exits_once, mounts=healthy) == {}, "a container that exited on its first start comes up on the recreate"
    assert len(tries) == 2 and "--force-recreate" in tries[1] and "attempt 1 of" in again.getvalue(), (tries, again.getvalue())
    failed = Proc(["docker", "compose", "up"], 1, "", "container rivet-x-1 is unhealthy\n")
    assert "docker compose up exited 1" in compose_text(["up"], failed) and "container rivet-x-1 is unhealthy" in compose_text(["up"], failed)
    assert "(no output)" in compose_text(["up"], Proc(["x"], 3, "", "")) and compose_text(["up"], Proc(["x"], 3, "\n".join(map(str, range(500))), "")).endswith("499")
    with mock.patch.object(sys.modules[__name__], "run", lambda argv, **kw: failed), contextlib.redirect_stdout(io.StringIO()) as seen_out:
        assert compose_logged(["up", "-d", "mongo-auth-rs"]) is False
    assert "container rivet-x-1 is unhealthy" in seen_out.getvalue(), "a failed compose call prints what compose said"
    with mock.patch.object(sys.modules[__name__], "run", lambda argv, **kw: Proc(argv, 0, "up", "")), contextlib.redirect_stdout(io.StringIO()) as quiet:
        assert compose_logged(["up"]) is True and quiet.getvalue() == ""
    seeded = {"c": {**spec["c"], "seed_sql": "SELECT 1"}}
    seen: list[list[str]] = []
    state.update(a=True, b=True, c=True)
    assert bring_up(seeded, up=is_it_up, compose=lambda args: seen.append(args) or True, mounts=healthy) == {}
    assert seen == [seed_args(seeded["c"])] and seen[0][:3] == ["exec", "-T", "sc"] and seen[0][-1] == "SELECT 1", seen
    assert bring_up(seeded, up=is_it_up, compose=lambda args: False, mounts=healthy) == {"c": "its seed statement failed"}
    assert registry.gate_profiles()["governor"]["seed_sql"] == "IF DB_ID('rivet') IS NULL CREATE DATABASE rivet"
    assert profile_flag("pg18-batch", registry.gate_profiles()["pg18-batch"]) == \
        ["-p", "stand", "-f", "dev/stand/docker-compose.yaml", "--profile", "batch"], "pg18-batch is the `stand` project's service, not the gate's"
    assert {p["half"] for p in registry.gate_profiles().values() if "half" in p} <= set(HALVES), "a gate profile names a half the gate does not have"
    assert "pg18-batch" not in profiles_for({HOSTED}) and "pg18-batch" in profiles_for({HOSTED, DEVBOX}) and "pg18-batch" in profiles_for({DEVBOX}), \
        "a profile the registry places in the devbox half is not started by a hosted run"
    calls.clear()
    state.update(a=True, b=True, c=True)
    gone = {"c": ["sc: source gone: /deleted/worktree/dev/x.xml"]}
    broken = bring_up(spec, up=is_it_up, compose=compose, mounts=lambda name, s: gone.get(name, []))
    assert calls == [["up", "-d", "--wait", "--wait-timeout", str(UP_WAIT_SECS), "--force-recreate", "--no-deps", "sc"]], calls
    assert broken == {"c": "stale bind mount: sc: source gone: /deleted/worktree/dev/x.xml"}, broken
    text = refusal(broken, spec)
    assert "c: stale bind mount" in text and "up -d --wait --force-recreate --no-deps sc" in text, text
    assert refusal({}, spec) == "" and "--profile b up -d --wait --force-recreate --no-deps sb1 sb2" in refusal({"b": "did not come up"}, spec)
    with tempfile.TemporaryDirectory() as d:
        mounts = json.dumps([{"Type": "bind", "Source": d}, {"Type": "bind", "Source": d + "/deleted"}, {"Type": "volume", "Source": "/var/lib/docker/volumes/x"}])
        assert missing_sources(mounts) == [d + "/deleted"] and missing_sources("") == [] and missing_sources("null") == []
    xml = "dev/clickhouse/rivet_user.xml"
    held = json.dumps([{"Type": "bind", "Source": f"/other/checkout/{xml}", "Destination": "/etc/u.xml"},
                       {"Type": "bind", "Source": "/other/checkout/dev/clickhouse/tls", "Destination": "/etc/tls"}])
    here = (ROOT / xml).read_text()
    assert drifted_files(held, "/other/checkout", lambda path: here) == [], "the same text from another checkout is not drift"
    for old in (here.replace("<access_management>1</access_management>", ""), None):
        assert drifted_files(held, "/other/checkout", lambda path: old) == [f"{xml} read in the container differs from this checkout"], \
            "a container reading an older or unreadable config is stale"
    stand = ROOT / "dev/stand"
    seed = "seeds/common/postgres.sql"
    replies = {"compose": "cid\n", "{{json .Mounts}}": json.dumps([{"Type": "bind", "Source": f"{stand}/{seed}", "Destination": "/s.sql"}]),
               "exec": (stand / seed).read_text()}
    docker = lambda args, **kw: Proc(args, 0, replies.get(args[1], replies.get(args[3], f"{stand}\n")), "")  # noqa: E731
    with mock.patch.dict(globals(), {"run": docker}):
        assert stale_mounts("pg18-batch", registry.gate_profiles()["pg18-batch"]) == [], "a mount is read against its compose file's directory"
    assert set(registry.gate_profiles()) >= {"shard", "tz", "mysql-stmt", "clickhouse", "governor", "minio", "fake-gcs", "azurite", "mongo-auth"}, \
        "the gate must start shard, tz, mysql-stmt, clickhouse, governor, mongo-auth and the three object stores"
    for name, p in registry.gate_profiles().items():
        compose_file = yaml.safe_load((ROOT / p.get("file", "docker-compose.yaml")).read_text())["services"]
        for svc in p["services"]:
            assert p.get("profile", name) in (compose_file[svc].get("profiles") or [""]), f"gate profile {name}: compose service {svc} is not in it"
    owned = {(p.get("profile", n), s) for n, p in registry.gate_profiles().items() for s in p["services"]}
    hints = set(ENV_HINT.findall((ROOT / "tests/common/env.rs").read_text()))
    assert hints, "tests/common/env.rs names no `--profile P up -d SERVICE` hint to compare with the gate profiles"
    missing = sorted(h for h in hints if h not in owned)
    assert not missing, f"a live cell hints a stand the gate never starts (add it to dev/stand/registry.yaml gate_profiles): {missing}"
    no_docker.stop()
    work_self_test()
    check_self_test()
    print("stand_profiles self-test ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
