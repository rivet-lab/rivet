"""A seed that fails, or is killed midway, never turns its container healthy: one throwaway compose project per seeded-health row, image and scenario (ADR-0043 H14).

    python3 -m dev.pytools.seed_never_healthy --plan               # offline: resolve every cell with `docker compose config`, refuse an unsafe one, print the plan
    python3 -m dev.pytools.seed_never_healthy                      # run every cell and scenario (needs a Docker daemon and the images)
    python3 -m dev.pytools.seed_never_healthy --engines postgres-standby,mongo-shard --scenarios fail,kill
    python3 -m dev.pytools.seed_never_healthy --self-test

A cell is one (compose file, `seeded_health` row, image, loader) of the stand; the services come from the compose files and the rows from the registry, never from a list here.
Scenarios: `fail` seeds a statement that errors before the marker, `kill` seeds one that stalls, kills the containers and starts them again, `control` seeds the unchanged seed and requires healthy, `gate` (setup-script cells) removes the marker after a good run and requires a poisoned re-run to fail and a real one to recover.
A `fail` or `kill` cell passes only when it proves it reached the poison (the poison token, which only the failing statement holds, in the container log or the setup output; for `kill` the reached signal the poisoned seed printed after the object it wrote before it stalled) and reads the marker absent through the engine's own client, never through the healthcheck.
Every cell runs on its own project `rivetseedcell<uuid>` with no published port, no fixed container name and no external volume or network, and is removed with `down -v` on that project only.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import types
import uuid
from pathlib import Path

import yaml

if __package__:
    from . import registry
else:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import registry

ROOT = registry.ROOT
PREFIX = "rivetseedcell"
SCENARIOS = ("fail", "kill", "control", "gate")
POLL_S = 2.0
POISON_MARK = "rivet_poison_xk9q"
REACHED_MARK = "rivet_reached_xk9q"
RUN_LIMIT_S = 600.0
READ_LIMIT_S = 30.0
HEALTH_SUFFIX = "-seeded-health"
IMAGE_DEFAULT = re.compile(r"\$\{[A-Za-z_]\w*:-([^}]*)\}")
COUNT = re.compile(r"^\s*(\d+)\s*$")


class CellFault(Exception):
    """A cell that cannot be run safely, whose plan cannot be derived or that failed its grade."""


@dataclasses.dataclass(frozen=True)
class Cell:
    """One graded group of the stand: a compose file, a seeded-health row, an image and a loader, with the services it starts in order."""

    service: str
    row: str
    engine: str
    file: str
    image: str
    files: tuple[str, ...]
    loaded_by: str
    script: str | None
    loader: str
    stages: tuple[tuple[tuple[str, ...], bool], ...]

    @property
    def services(self) -> tuple[str, ...]:
        """The graded services in start order."""
        return tuple(s for names, _ in self.stages for s in names)

    @property
    def scenarios(self) -> tuple[str, ...]:
        """The scenarios that apply: `gate` only to a setup-script cell."""
        return tuple(s for s in SCENARIOS if s != "gate" or self.loaded_by == "setup_script")


def compose_env() -> dict[str, str]:
    """The environment every compose and setup command runs in: the caller's own without any `RIVET_` variable, so every default applies."""
    return {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}


def health_anchors(doc: dict) -> dict[str, dict]:
    """The `x-<key>-seeded-health` mappings of a compose document, by row key."""
    return {k[2 : -len(HEALTH_SUFFIX)]: v for k, v in doc.items() if k.startswith("x-") and k.endswith(HEALTH_SUFFIX)}


def row_of(svc: dict, anchors: dict[str, dict]) -> str | None:
    """The row key whose anchor is exactly the service's healthcheck mapping."""
    return next((k for k, a in anchors.items() if svc.get("healthcheck") == a), None)


def primary_of(doc: dict, entries: dict[str, dict], standby: str) -> str:
    """The seeded init entry a standby waits healthy on."""
    wait = doc["services"][standby].get("depends_on") or {}
    wait = wait if isinstance(wait, dict) else {}
    mates = [n for n, c in wait.items() if isinstance(c, dict) and c.get("condition") == "service_healthy" and (entries.get(n, {}).get("seed") or {}).get("loaded_by") == "init"]
    if len(mates) != 1:
        raise CellFault(f"{standby} waits healthy on {len(mates)} seeded init entries, not one")
    return mates[0]


def group_cell(doc: dict, entries: dict[str, dict], key: tuple, names: list[str]) -> Cell:
    """The cell of one group of services that share a file, row, image and loader; the representative prefers an empty profile."""
    file, row, image, loaded_by, script = key
    names = sorted(names, key=lambda n: (entries[n]["profile"] != "", n))
    rep = entries[names[0]]
    if loaded_by == "setup_script":
        loader, stages = "", ((tuple(names), False),)
    elif loaded_by == "replication":
        loader = primary_of(doc, entries, names[0])
        stages = (((loader,), False), ((names[0],), True))
    else:
        loader, stages = names[0], (((names[0],), False),)
    return Cell(names[0], row, rep["subject"]["engine"], file, image, tuple(rep["seed"]["files"]), loaded_by, script, loader, stages)


def cells() -> list[Cell]:
    """One cell per (compose file, seeded-health row, image, loader) over every stand entry whose healthcheck is a registry row."""
    entries = registry.stand_entries()
    groups: dict[tuple, list[str]] = {}
    docs: dict[str, dict] = {}
    for file in sorted({e["file"] for e in entries.values()}):
        docs[file] = yaml.safe_load((ROOT / file).read_text())
        anchors = health_anchors(docs[file])
        for name, svc in docs[file]["services"].items():
            row = row_of(svc, anchors)
            entry = entries.get(name)
            if row is None or entry is None or entry["file"] != file or not entry["seed"]:
                continue
            seed = entry["seed"]
            image = IMAGE_DEFAULT.sub(r"\1", str(svc.get("image") or svc.get("build") or ""))
            groups.setdefault((file, row, image, seed["loaded_by"], seed.get("script") or ""), []).append(name)
    keys = sorted(groups)
    return [group_cell(docs[k[0]], entries, (*k[:4], k[4] or None), groups[k]) for k in keys]


def marker_lines(engine: str) -> list[str]:
    """The last-file marker lines the registry names for an engine."""
    forms = registry.load()["seeded_marker"].values()
    return [f["via"]["last_file"] for f in forms if f["engine"] == engine and "last_file" in f["via"]]


def poisoned(text: str, marker: str | None, statement: str) -> str:
    """`text` with `statement` on its own line just before the marker line, or at the end when the form has no marker line."""
    lines = text.splitlines(keepends=True)
    at = len(lines)
    if marker is not None:
        hits = [i for i, line in enumerate(lines) if line.strip() == marker]
        if len(hits) != 1:
            raise CellFault(f"the marker line {marker!r} occurs {len(hits)} times, not once")
        at = hits[0]
    return "".join([*lines[:at], statement + "\n", *lines[at:]])


def closure(config: dict, roots: tuple[str, ...]) -> set[str]:
    """The services a `compose up` of `roots` starts: the roots and everything they depend on."""
    seen: set[str] = set()
    todo = list(roots)
    while todo:
        name = todo.pop()
        if name not in seen:
            seen.add(name)
            todo += list(config["services"][name].get("depends_on") or {})
    return seen


def refusals(config: dict, project: str, roots: tuple[str, ...]) -> list[str]:
    """Why the services a cell starts are not a throwaway: a published port, a fixed container name, an external or foreign-named volume or network."""
    out = []
    used = closure(config, roots)
    volumes, networks = set(), set()
    for name in sorted(used):
        svc = config["services"][name]
        if svc.get("ports"):
            out.append(f"{name} publishes a port")
        if svc.get("container_name"):
            out.append(f"{name} has a fixed container_name")
        volumes |= {m["source"] for m in svc.get("volumes") or [] if m.get("type") == "volume" and m.get("source")}
        networks |= set(svc.get("networks") or ["default"])
    for kind, names in (("volumes", volumes), ("networks", networks)):
        for name in sorted(names):
            spec = (config.get(kind) or {}).get(name) or {}
            if spec.get("external"):
                out.append(f"{kind[:-1]} {name} is external")
            if not str(spec.get("name", project)).startswith(project):
                out.append(f"{kind[:-1]} {name} is named {spec['name']}, outside the project")
    if not project.startswith(PREFIX):
        out.append(f"the project {project} is not a {PREFIX} project")
    return out


def compose_argv(project: str, cell: Cell, extra: list[str]) -> list[str]:
    """The `docker compose` command of one throwaway project over the cell's compose file and an override, with every profile on."""
    docker = shutil.which("docker") or "docker"
    argv = [docker, "compose", "-p", project, "-f", str(ROOT / cell.file)]
    argv += [a for f in extra for a in ("-f", f)]
    return [*argv, "--profile", "*"]


def run(argv: list[str], **kw) -> subprocess.CompletedProcess:
    """A subprocess run capturing text output in the compose environment; one that outlives `RUN_LIMIT_S` is killed and reads as exit 124."""
    try:
        return subprocess.run(argv, capture_output=True, text=True, check=False, env=kw.pop("env", compose_env()), timeout=kw.pop("timeout", RUN_LIMIT_S), **kw)
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess(argv, 124, "", f"timed out after {RUN_LIMIT_S:.0f}s")


def resolved(project: str, cell: Cell, extra: list[str]) -> dict:
    """The resolved compose config of the cell as JSON."""
    got = run([*compose_argv(project, cell, extra), "config", "--format", "json"])
    if got.returncode != 0:
        raise CellFault(f"docker compose config failed: {got.stderr.strip()[:300]}")
    return json.loads(got.stdout)


@dataclasses.dataclass(frozen=True)
class Site:
    """Where a seed is poisoned: the mounted source (a file or a directory), its target in the container, the file inside it that is edited and the marker line to edit before."""

    source: Path
    target: str | None
    victim: Path
    marker: str | None


def seed_files(source: Path) -> list[Path]:
    """The files a seed mount holds: the file itself, or every file of a directory in name order."""
    return [source] if source.is_file() else sorted(f for f in source.rglob("*") if f.is_file())


def seed_mounts(config: dict, cell: Cell) -> list[dict]:
    """The bind mounts of the cell's loader whose source is one of the cell's seed files or directories, in the order the image loads them (by target name)."""
    named = {ROOT / f for f in cell.files}
    mounts = config["services"][cell.loader].get("volumes") or []
    mine = [m for m in mounts if m.get("type") == "bind" and Path(m["source"]) in named]
    return sorted(mine, key=lambda m: m["target"])


def last_statement(text: str) -> str:
    """The last line of a seed that is neither blank nor a `GO` separator."""
    rows = [r.strip() for r in text.splitlines() if r.strip() and r.strip().upper() != "GO"]
    return rows[-1]


def poison_site(config: dict, cell: Cell) -> Site:
    """The seed to poison: the setup script's file before its last statement, else the mounted file holding the engine's marker line, else the last mounted file at its end."""
    if cell.loaded_by == "setup_script":
        path = ROOT / cell.files[-1]
        return Site(path, None, path, last_statement(path.read_text()))
    mounts = seed_mounts(config, cell)
    if not mounts:
        raise CellFault(f"{cell.loader} mounts none of its seed files")
    for line in marker_lines(cell.engine):
        for mount in mounts:
            for file in seed_files(Path(mount["source"])):
                if any(row.strip() == line for row in file.read_text().splitlines()):
                    return Site(Path(mount["source"]), mount["target"], file, line)
    last = mounts[-1]
    return Site(Path(last["source"]), last["target"], seed_files(Path(last["source"]))[-1], None)


def override_text(config: dict, cell: Cell, target: str | None, source: Path | None) -> str:
    """The override file: no published port on a service the cell starts, and the poisoned seed mounted over the real one's target."""
    rows = ["services:"]
    for name in sorted(closure(config, cell.services)):
        svc = config["services"][name]
        mount = source is not None and target is not None and name == cell.loader
        if not svc.get("ports") and not mount:
            continue
        rows.append(f"  {name}:")
        if svc.get("ports"):
            rows.append("    ports: !reset []")
        if mount:
            rows += ["    volumes:", "      - type: bind", f"        source: {json.dumps(str(source))}", f"        target: {json.dumps(target)}", "        read_only: true"]
    return "\n".join(rows) + "\n"


@dataclasses.dataclass
class Prepared:
    """A cell and scenario made ready: its project, its compose files and the poisoned seed it will boot."""

    cell: Cell
    scenario: str
    project: str
    extra: list[str]
    seed: str | None
    site: str


def statement_of(cell: Cell, scenario: str) -> str | None:
    """The poison a scenario seeds: the `reached` object, then the failing (fail, gate) or stalling (kill) statement; None for the control."""
    row = registry.load()["seed_poison"][cell.engine]
    tail = {"fail": row["fail"], "gate": row["fail"], "kill": row["stall"], "control": None}[scenario]
    return None if tail is None else f"{row['reached']}\n{tail}"


def prepare(cell: Cell, scenario: str, project: str, work: Path) -> Prepared:
    """Write the override and the poisoned seed of one cell, refuse it unless it is a throwaway, and return the plan."""
    base = resolved(project, cell, [])
    site = poison_site(base, cell)
    statement = statement_of(cell, scenario)
    seed = None
    if statement is not None:
        seed = work / f"{project}-{site.source.name}"
        if site.source.is_dir():
            shutil.copytree(site.source, seed)
        victim = seed / site.victim.relative_to(site.source) if site.source.is_dir() else seed
        victim.write_text(poisoned(site.victim.read_text(), site.marker, statement))
    over = work / f"{project}-override.yaml"
    over.write_text(override_text(base, cell, site.target, seed))
    if bad := refusals(resolved(project, cell, [str(over)]), project, cell.services):
        raise CellFault("; ".join(bad))
    name = site.victim.relative_to(ROOT)
    where = f"{name} before {site.marker!r}" if site.marker else f"{name} at its end"
    return Prepared(cell, scenario, project, [str(over)], str(seed) if seed else None, where)


def inspect_state(container: str) -> dict:
    """The `State` of a container as docker inspect reports it."""
    got = run(["docker", "inspect", "-f", "{{json .State}}", container])
    return json.loads(got.stdout) if got.returncode == 0 and got.stdout.strip() else {}


def container_id(p: Prepared, service: str) -> str:
    """The id of a service's container in the project, empty when none exists."""
    return run([*compose_argv(p.project, p.cell, p.extra), "ps", "-a", "-q", service]).stdout.strip()


def watch(p: Prepared, service: str, end: float, want_healthy: bool) -> str:
    """Poll a service's health until the monotonic time `end`, at least once: raise on `healthy` unless it is wanted, return `healthy`, `exited` or `running`."""
    while True:
        state = inspect_state(container_id(p, service))
        health = (state.get("Health") or {}).get("Status")
        if health == "healthy":
            if want_healthy:
                return "healthy"
            raise CellFault(f"{service} turned healthy over a seed that did not finish")
        if state.get("Status") in ("exited", "dead"):
            return "exited"
        if time.monotonic() >= end:
            return state.get("Status", "running")
        time.sleep(POLL_S)


def await_logs(p: Prepared, service: str, token: str, seconds: float) -> str:
    """The service's log once it holds `token`, else its log read after the container was seen exited, or after `seconds` pass."""
    end = time.monotonic() + seconds
    while True:
        gone = inspect_state(container_id(p, service)).get("Status") in ("exited", "dead")
        logs = run([*compose_argv(p.project, p.cell, p.extra), "logs", "--no-color", service]).stdout
        if token in logs or gone or time.monotonic() >= end:
            return logs
        time.sleep(POLL_S)


def reseeded(p: Prepared, service: str, before: int, seconds: float) -> bool:
    """True once the service's log holds the reached signal more often than `before`: the restart found no finished seed (an empty data directory or no marker), so the seed ran again from its first file."""
    end = time.monotonic() + seconds
    while True:
        if run([*compose_argv(p.project, p.cell, p.extra), "logs", "--no-color", service]).stdout.count(REACHED_MARK) > before:
            return True
        if time.monotonic() >= end:
            return False
        time.sleep(POLL_S)


def client_command(cell: Cell) -> str:
    """The engine's client command of the registry with the row's arguments filled in."""
    text = registry.load()["seed_read"][cell.engine]["client"]
    for name, value in registry.load()["seeded_health"][cell.row].get("args", {}).items():
        text = text.replace(f"@{name}@", value)
    if left := re.search("@[a-z]+@", text):
        raise CellFault(f"the client of {cell.engine} still holds {left.group(0)}")
    return text


def read(p: Prepared, service: str, query: str) -> int | None:
    """The count the engine's own client prints for a query run inside the service's container, None when the client could not answer."""
    got = run([*compose_argv(p.project, p.cell, p.extra), "exec", "-T", service, "sh", "-c", client_command(p.cell), "sh", query], timeout=READ_LIMIT_S)
    if got.returncode != 0:
        return None
    for line in reversed(got.stdout.splitlines()):
        if m := COUNT.match(line):
            return int(m.group(1))
    return None


def marker_count(p: Prepared, service: str) -> int | None:
    """1 when the seeded marker is present, 0 when absent, None when unreadable: the marker file of a file form, else the engine client's query."""
    forms = registry.load()["seeded_marker"].values()
    files = sorted({f["file"] for f in forms if f["engine"] == p.cell.engine and "file" in f})
    if files:
        got = run([*compose_argv(p.project, p.cell, p.extra), "exec", "-T", service, "test", "-f", *files])
        return {0: 1, 1: 0}.get(got.returncode)
    return read(p, service, registry.load()["seed_read"][p.cell.engine]["marker"])


def reached_count(p: Prepared, service: str) -> int | None:
    """1 when the object the poisoned seed wrote before its poison exists, 0 when not, None when unreadable."""
    return read(p, service, registry.load()["seed_read"][p.cell.engine]["reached"])


def await_count(fetch, seconds: float, want: int | None = None) -> int | None:
    """The first answer of `fetch` that is not None (and equals `want` when given) within `seconds`, else the last answer."""
    end = time.monotonic() + seconds
    while True:
        got = fetch()
        if (got is not None and (want is None or got == want)) or time.monotonic() >= end:
            return got
        time.sleep(POLL_S)


def up(p: Prepared) -> None:
    """Start the cell's services detached, stage by stage; a stage that waits on a seeded service starts without its dependencies."""
    base = compose_argv(p.project, p.cell, p.extra)
    for names, alone in p.cell.stages:
        got = run([*base, "up", "-d", *(["--no-deps"] if alone else []), *names])
        if got.returncode != 0:
            raise CellFault(f"up failed: {got.stderr.strip()[-300:]}")


def ag_ready(p: Prepared, seconds: float) -> None:
    """Wait until every availability-group container answers a query through the engine's client."""
    def every() -> int | None:
        """1 when every container answered."""
        return 1 if all(read(p, s, "SELECT 1") == 1 for s in p.cell.services) else None

    if await_count(every, seconds) is None:
        raise CellFault("the availability-group containers never answered a query")


def setup_env(p: Prepared, seeded: bool) -> dict[str, str]:
    """The environment that points the AG setup script at the throwaway project, with the poisoned seed when `seeded`."""
    env = {**compose_env(), "RIVET_AG_PROJECT": p.project}
    return {**env, "RIVET_AG_SEED": p.seed} if seeded and p.seed else env


def run_setup(p: Prepared, limit: float, stop_at: str | None = None, seeded: bool = True) -> tuple[int | None, str]:
    """Run the setup script into a file and return its exit code and output; it is killed by pid, and its code is None, once `stop_at` is in the output or `limit` seconds pass, so a child that outlives it holds nothing open."""
    with tempfile.TemporaryDirectory(prefix="seed-never-healthy-setup-") as tmp:
        sink = Path(tmp) / "out"
        with sink.open("wb") as fd:
            proc = subprocess.Popen(["bash", str(ROOT / (p.cell.script or ""))], env=setup_env(p, seeded), stdout=fd, stderr=subprocess.STDOUT)
        end = time.monotonic() + limit
        while proc.poll() is None and time.monotonic() < end and not (stop_at and stop_at in sink.read_text(errors="replace")):
            time.sleep(POLL_S)
        if proc.poll() is None:
            proc.kill()
            proc.wait()
            return None, sink.read_text(errors="replace")
        return proc.returncode, sink.read_text(errors="replace")


def exit_text(code: int | None) -> str:
    """How a setup script's exit reads in a refusal: its code, or that it was stopped."""
    return "did not finish in time" if code is None else f"exited {code}"


def boot(p: Prepared, opts: argparse.Namespace) -> tuple[int | None, str]:
    """Bring the cell to the state the scenario grades; for a setup script run it (killed midway for `kill`) and return its exit code and output."""
    up(p)
    if p.cell.loaded_by != "setup_script":
        return 0, ""
    ag_ready(p, opts.boot_timeout)
    code, out = run_setup(p, opts.control_timeout, REACHED_MARK if p.scenario == "kill" else None)
    if p.scenario == "fail" and code in (0, None):
        raise CellFault(f"the setup script {exit_text(code)} over a seed that fails")
    if p.scenario == "control" and code != 0:
        raise CellFault(f"the setup script {exit_text(code)} over the real seed: {out[-200:]}")
    return code, out


def restart(p: Prepared) -> None:
    """Kill the cell's containers and start them again."""
    base = compose_argv(p.project, p.cell, p.extra)
    run([*base, "kill", *p.cell.services])
    run([*base, "start", *p.cell.services])


def fail_reach(setup_script: bool, code: int | None, out: str, logs: str) -> str | None:
    """The reach proof of a `fail` cell, or None when the poison error is absent from the output: a non-zero exit alone is not reach."""
    if setup_script:
        return f"setup exit {code} with the poison error" if code not in (None, 0) and POISON_MARK in out else None
    return "poison in log" if POISON_MARK in logs else None


def wait_reach(p: Prepared, opts: argparse.Namespace, out: str) -> str:
    """The output that holds the seed's reach signal: the setup script's own, else the loader's log once it holds the poison error (`fail`) or the reached signal (`kill`) or its container exits."""
    if p.cell.loaded_by == "setup_script":
        return out
    return await_logs(p, p.cell.loader or p.cell.services[0], POISON_MARK if p.scenario == "fail" else REACHED_MARK, opts.control_timeout)


def await_reached(p: Prepared, loader: str, before: int, seconds: float) -> str | None:
    """The proof that the killed seed's reached statement ran: its object is read back, else its signal is printed again after the restart; None when neither shows within `seconds`."""
    end = time.monotonic() + seconds
    while True:
        if reached_count(p, loader) == 1:
            return "stall reached"
        if reseeded(p, loader, before, 0.0):
            return "stall reached, the seed ran again after the restart"
        if time.monotonic() >= end:
            return None
        time.sleep(POLL_S)


def reached_poison(p: Prepared, code: int | None, out: str, opts: argparse.Namespace, before: int) -> str:
    """The proof a `fail` or `kill` cell reached its poison, else a CellFault: the poison error in the output, and for `kill` the reached signal and the object written just before the stall."""
    loader = p.cell.loader or p.cell.services[0]
    if p.scenario == "fail":
        if (proof := fail_reach(p.cell.loaded_by == "setup_script", code, out, out)) is None:
            raise CellFault("vacuous: no sign the seed reached its failing statement (the poison error is not in the output)")
        return proof
    if REACHED_MARK not in out:
        raise CellFault("vacuous: the seed never printed its reached signal, so it was killed before it reached the poison")
    if (proof := await_reached(p, loader, before, opts.control_timeout)) is None:
        raise CellFault("vacuous: the object written just before the stall does not exist, so the seed was killed before it reached the poison")
    return proof


def grade_services(p: Prepared, opts: argparse.Namespace, before: int) -> list[str]:
    """Watch every graded service and read its marker through the engine's client: a control is healthy with the marker present, any other cell never healthy with the marker absent."""
    want = p.scenario == "control"
    end = time.monotonic() + (opts.control_timeout if want else opts.window)
    seen = []
    for service in p.cell.services:
        follower = p.cell.loaded_by == "replication" and service != p.cell.loader
        got = watch(p, service, end, want)
        if want and got != "healthy":
            raise CellFault(f"{service} never turned healthy over the real seed")
        count = None if got == "exited" else await_count(lambda s=service: marker_count(p, s), opts.window if not want else 1.0)
        if want and count != 1:
            raise CellFault(f"{service}: the engine's client reads the marker as {count} over the real seed")
        if not want and count == 1:
            raise CellFault(f"{service}: the engine's client reads the marker over a seed that did not finish")
        if not want and count is None and got != "exited" and not follower and not (p.scenario == "kill" and reseeded(p, service, before, opts.window)):
            raise CellFault(f"{service}: the container runs but its client never answered, so the marker was not read absent")
        seen.append(f"{service}={got}:marker={count}")
    return seen


def recover(p: Prepared, opts: argparse.Namespace) -> str:
    """Re-run the setup script over the real seed on the same containers: it must exit 0, write the marker and turn every service healthy."""
    code, out = run_setup(p, opts.control_timeout, seeded=False)
    if code != 0:
        raise CellFault(f"the setup script re-run over the real seed {exit_text(code)}: {out[-200:]}")
    end = time.monotonic() + opts.control_timeout
    for service in p.cell.services:
        if watch(p, service, end, True) != "healthy" or marker_count(p, service) != 1:
            raise CellFault(f"{service} never turned healthy with the marker after the re-run")
    return "re-run healthy"


def grade_gate(p: Prepared, opts: argparse.Namespace) -> str:
    """A setup-script cell whose marker was lost after a good run: a poisoned re-run must fail and leave the marker absent, a real one must recover."""
    up(p)
    ag_ready(p, opts.boot_timeout)
    code, out = run_setup(p, opts.control_timeout, seeded=False)
    if code != 0:
        raise CellFault(f"the first setup run over the real seed {exit_text(code)}: {out[-200:]}")
    forms = registry.load()["seeded_marker"].values()
    files = sorted({f["file"] for f in forms if f["engine"] == p.cell.engine and "file" in f})
    base = compose_argv(p.project, p.cell, p.extra)
    for service in p.cell.services:
        run([*base, "exec", "-T", service, "rm", "-f", *files])
    code, out = run_setup(p, opts.control_timeout)
    if code in (None, 0) or POISON_MARK not in out:
        raise CellFault(f"the setup script re-run over a poisoned seed with the marker lost exited {code} without the poison error: the gate skipped the seed")
    counts = [marker_count(p, s) for s in p.cell.services]
    if counts != [0] * len(counts):
        raise CellFault(f"the marker is {counts} after a failed re-run, not absent on every node")
    return f"gate re-seeded (exit {code}); {recover(p, opts)}"


def grade(p: Prepared, opts: argparse.Namespace) -> str:
    """Boot one prepared cell and grade it; return the outcome line or raise CellFault."""
    if p.scenario == "gate":
        return grade_gate(p, opts)
    code, out = boot(p, opts)
    if p.scenario != "control":
        out = wait_reach(p, opts, out)
    before = out.count(REACHED_MARK)
    if p.scenario == "kill":
        restart(p)
        if p.cell.loaded_by == "setup_script":
            ag_ready(p, opts.boot_timeout)
    parts = grade_services(p, opts, before)
    if p.scenario != "control":
        parts.append(reached_poison(p, code, out, opts, before))
        if p.cell.loaded_by == "setup_script":
            parts.append(recover(p, opts))
    return " ".join(parts)


def down(p: Prepared) -> None:
    """Remove the cell's own project with its volumes."""
    run([*compose_argv(p.project, p.cell, p.extra), "down", "-v", "--remove-orphans", "-t", "1"])


def selected(opts: argparse.Namespace) -> list[tuple[Cell, str]]:
    """The cells and scenarios the command line names: a name matches a cell's service, row or engine, and a name that matches none is refused."""
    names = set(opts.engines.split(",")) if opts.engines else None
    wanted = opts.scenarios.split(",")
    if unknown := [s for s in wanted if s not in SCENARIOS]:
        raise CellFault(f"unknown scenario {unknown}")
    every = cells()
    if names and (lost := names - {n for c in every for n in (c.service, c.row, c.engine)}):
        raise CellFault(f"no cell is named {sorted(lost)}")
    return [(c, s) for c in every if names is None or names & {c.service, c.row, c.engine} for s in c.scenarios if s in wanted]


def main_run(opts: argparse.Namespace) -> int:
    """Plan or run every selected cell; exit 1 on any failed cell."""
    fails = 0
    with tempfile.TemporaryDirectory(prefix="seed-never-healthy-") as tmp:
        for cell, scenario in selected(opts):
            project = f"{PREFIX}{uuid.uuid4().hex[:12]}"
            tag = f"{cell.file}:{cell.row}:{cell.service}/{scenario}"
            try:
                p = prepare(cell, scenario, project, Path(tmp))
            except CellFault as why:
                print(f"REFUSED {tag}: {why}")
                fails += 1
                continue
            if opts.plan:
                what = f"seed poisoned in {p.site}" if p.seed else "the real seed"
                print(f"PLAN {tag}: image {cell.image}, loader {cell.loader or cell.loaded_by}, services {','.join(cell.services)}, {what}")
                continue
            try:
                print(f"PASS {tag}: {grade(p, opts)}")
            except CellFault as why:
                print(f"FAIL {tag}: {why}")
                fails += 1
            finally:
                down(p)
    return 1 if fails else 0


def uncovered_rows() -> list[str]:
    """The `seeded_health` rows of the registry that no cell grades."""
    return sorted(set(registry.load()["seeded_health"]) - {c.row for c in cells()})


def setup_script_bounds() -> None:
    """A setup script whose child outlives it is stopped at its limit and at its signal, and neither wait is longer than the limit."""
    cell = Cell("s", "r", "e", "f", "i", (), "setup_script", None, "", ())
    with tempfile.TemporaryDirectory(prefix="seed-never-healthy-self-") as tmp:
        script, pids = Path(tmp) / "setup.sh", Path(tmp) / "pids"
        script.write_text(f'sleep 300 &\necho $! >> {pids}\necho "$SIGNAL"\nwait\n')
        fake = Prepared(dataclasses.replace(cell, script=str(script)), "kill", "rivetseedcellself", [], None, "")
        try:
            for stop_at, limit in ((None, 2.0), (REACHED_MARK, 60.0)):
                os.environ["SIGNAL"] = REACHED_MARK
                began = time.monotonic()
                code, out = run_setup(fake, limit, stop_at)
                assert code is None and REACHED_MARK in out, (code, out)
                assert time.monotonic() - began < (limit if stop_at is None else 10.0) + 2 * POLL_S, "a child holding the output kept run_setup past its bound"
        finally:
            for pid in pids.read_text().split() if pids.exists() else []:
                os.kill(int(pid), 15)


def await_reached_bounds() -> None:
    """The read-back of a killed seed's object waits the whole `seconds` for an object that is absent or an engine that does not answer, and returns at once when the object is there."""
    global reached_count, reseeded
    kept = reached_count, reseeded
    reseeded = lambda *_: False
    try:
        for got, expect in ((None, None), (0, None), (1, "stall reached")):
            reached_count = lambda *_, got=got: got
            began = time.monotonic()
            assert await_reached(None, "s", 0, 2.0) == expect, got
            took = time.monotonic() - began
            assert (took >= 2.0) == (expect is None) and took < 2.0 + 2 * POLL_S, (got, took)
    finally:
        reached_count, reseeded = kept


def await_logs_sees_the_exit_log() -> None:
    """A container that exits between one log read and the next state read is returned with the log it wrote on its way out."""
    global inspect_state, container_id, compose_argv, run
    kept = inspect_state, container_id, compose_argv, run
    reads = [0]

    def logs(*_a, **_k) -> types.SimpleNamespace:
        reads[0] += 1
        return types.SimpleNamespace(stdout="boot\n" if reads[0] < 2 else f"boot\n{POISON_MARK}\n")

    inspect_state, container_id, compose_argv, run = (lambda _id: {"Status": "exited" if reads[0] >= 1 else "running"}), (lambda *_: "id"), (lambda *_: []), logs
    try:
        fake = types.SimpleNamespace(project="x", cell=None, extra=None)
        assert POISON_MARK in await_logs(fake, "s", "never-printed", 60.0), "the log read before the exit was returned"
    finally:
        inspect_state, container_id, compose_argv, run = kept


def self_test() -> int:
    """Check the pure parts: the poisoned text, the refusals of an unsafe config, the row coverage and the registry's poison and client rows."""
    assert poisoned("a;\nM;\nb;\n", "M;", "X;") == "a;\nX;\nM;\nb;\n"
    assert poisoned("a;\n", None, "X;") == "a;\nX;\n"
    for text, marker in (("a;\n", "M;"), ("M;\nM;\n", "M;")):
        try:
            poisoned(text, marker, "X;")
        except CellFault:
            continue
        raise AssertionError(f"{marker!r} over {text!r} was accepted")
    project = PREFIX + "1"
    safe = {
        "services": {"a": {"volumes": [{"type": "volume", "source": "v"}], "depends_on": {"b": {}}}, "b": {}, "other": {"container_name": "x"}},
        "volumes": {"v": {"name": f"{project}_v"}},
        "networks": {"default": {"name": f"{project}_default"}},
    }
    assert refusals(safe, project, ("a",)) == []
    assert refusals(safe, project, ("other",)) == ["other has a fixed container_name"]
    bad = {
        "services": {"a": {"ports": [{"published": "1"}], "container_name": "rivet-a-1", "volumes": [{"type": "volume", "source": "v"}], "networks": {"n": None}}},
        "volumes": {"v": {"external": True, "name": "shared"}},
        "networks": {"n": {"name": "rivet_default"}},
    }
    assert len(refusals(bad, project, ("a",))) == 5, refusals(bad, project, ("a",))
    assert refusals(safe, "rivet", ("a",))
    assert fail_reach(False, 1, "", "no token here") is None, "a non-zero exit with no poison token was graded as reach"
    assert fail_reach(False, 0, "", f"ERROR {POISON_MARK}") == "poison in log"
    assert fail_reach(True, 1, "no token", "") is None and fail_reach(True, 0, POISON_MARK, "") is None
    assert fail_reach(True, 3, POISON_MARK, "") is not None
    assert not uncovered_rows(), f"seeded_health rows no cell grades: {uncovered_rows()}"
    every = cells()
    assert {c.loaded_by for c in every} == {"init", "replication", "setup_script"}, {c.loaded_by for c in every}
    keys = [(c.file, c.row, c.image, c.loaded_by, c.script) for c in every]
    assert len(keys) == len(set(keys)), "two cells share a file, row, image and loader"
    assert all(c.loader and c.loader != c.service for c in every if c.loaded_by == "replication")
    assert all("gate" in c.scenarios for c in every if c.loaded_by == "setup_script") and all("gate" not in c.scenarios for c in every if c.loaded_by != "setup_script")
    reg = registry.load()
    for engine in {c.engine for c in every}:
        poison, reads = reg["seed_poison"][engine], reg["seed_read"][engine]
        assert POISON_MARK in poison["fail"], engine
        elsewhere = [poison["reached"], poison["stall"], *reads.values(), PREFIX]
        assert not any(POISON_MARK in text for text in elsewhere), f"{engine}: the poison token occurs outside its failing statement"
        assert poison["reached"].count(REACHED_MARK) == 1, f"{engine}: the reached statement does not print the reached signal once"
        assert not any(REACHED_MARK in text for text in [poison["fail"], poison["stall"], *reads.values(), PREFIX]), f"{engine}: the reached signal occurs outside its statement"
        assert {"client", "reached"} <= set(reads) and "stall" in poison, engine
        assert not any("\\n" in text for text in [*poison.values(), *(q for k, q in reads.items() if k != "client")]), f"{engine}: a poison or read statement holds a literal backslash-n, which the server reads as a bad escape"
    for c in every:
        assert not re.search("@[a-z]+@", client_command(c)), c.row
    assert len({uuid.uuid4().hex[:12] for _ in range(1000)}) == 1000
    setup_script_bounds()
    await_reached_bounds()
    await_logs_sees_the_exit_log()
    print("seed_never_healthy self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    """Parse the command line and dispatch."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--plan", action="store_true", help="resolve and refuse-check every cell offline, run nothing")
    ap.add_argument("--engines", help="comma list of services, rows or engines (default: all)")
    ap.add_argument("--scenarios", default=",".join(SCENARIOS))
    ap.add_argument("--window", type=float, default=120.0, help="seconds a failed seed's container is watched")
    ap.add_argument("--control-timeout", type=float, default=900.0, help="seconds a seed may take to load, to reach its poison or to turn healthy, and a setup script to run")
    ap.add_argument("--boot-timeout", type=float, default=300.0, help="seconds the containers of a setup-script cell may take to answer a query")
    opts = ap.parse_args(argv)
    if opts.self_test:
        return self_test()
    return main_run(opts)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
