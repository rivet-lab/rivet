"""A seed that fails, or is killed midway, never turns its container healthy: one throwaway compose project per engine and scenario (ADR-0043 H14).

    python3 -m dev.pytools.seed_never_healthy --plan               # offline: resolve every cell with `docker compose config`, refuse an unsafe one, print the plan
    python3 -m dev.pytools.seed_never_healthy                      # run every engine and scenario (needs a Docker daemon and the images)
    python3 -m dev.pytools.seed_never_healthy --engines postgres,mssql --scenarios fail,kill
    python3 -m dev.pytools.seed_never_healthy --self-test

Scenarios: `fail` seeds a statement that errors before the marker, `kill` seeds one that stalls, kills the container and starts it again, `control` seeds the unchanged seed and requires healthy.
Every cell runs on its own project `rivetseedcell<pid><n>` with no published port, no fixed container name and no external volume or network, and is removed with `down -v` on that project only.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

if __package__:
    from . import registry
else:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import registry

ROOT = registry.ROOT
PREFIX = "rivetseedcell"
SCENARIOS = ("fail", "kill", "control")
POLL_S = 2.0


class CellFault(Exception):
    """A cell that cannot be run safely or whose plan cannot be derived."""


@dataclasses.dataclass(frozen=True)
class Cell:
    """One stand entry whose seed is graded: its service, engine, compose file, profile, seed files and loader."""

    service: str
    engine: str
    file: str
    profile: str
    files: tuple[str, ...]
    loaded_by: str
    script: str | None
    services: tuple[str, ...]


def graded_names(entries: dict[str, dict]) -> list[str]:
    """The entries whose seed is graded: each engine's primary source loaded by init, and the first entry of each setup script."""
    init = [k for k, e in entries.items() if e["project"] == "rivet" and e["primary_source"] and (e["seed"] or {}).get("loaded_by") == "init"]
    first: dict[str, str] = {}
    for k, e in sorted(entries.items()):
        script = (e["seed"] or {}).get("script")
        if script:
            first.setdefault(script, k)
    return [*init, *first.values()]


def cells() -> list[Cell]:
    """The graded entries with the services their loader builds."""
    entries = registry.stand_entries()
    out = []
    for name in graded_names(entries):
        entry = entries[name]
        seed = entry["seed"]
        script = seed.get("script")
        mates = sorted(k for k, e in entries.items() if script and (e["seed"] or {}).get("script") == script)
        out.append(
            Cell(name, entry["subject"]["engine"], entry["file"], entry["profile"], tuple(seed["files"]), seed["loaded_by"], script, tuple(mates) if script else (name,))
        )
    return out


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
    """The `docker compose` command of one throwaway project over the cell's compose file and an override."""
    docker = shutil.which("docker") or "docker"
    argv = [docker, "compose", "-p", project, "--project-directory", str(ROOT), "-f", str(ROOT / cell.file)]
    argv += [a for f in extra for a in ("-f", f)]
    return argv + (["--profile", cell.profile] if cell.profile else [])


def run(argv: list[str], **kw) -> subprocess.CompletedProcess:
    """A subprocess run capturing text output."""
    return subprocess.run(argv, capture_output=True, text=True, check=False, **kw)


def resolved(project: str, cell: Cell, extra: list[str]) -> dict:
    """The resolved compose config of the cell as JSON."""
    got = run([*compose_argv(project, cell, extra), "config", "--format", "json"])
    if got.returncode != 0:
        raise CellFault(f"docker compose config failed: {got.stderr.strip()[:300]}")
    return json.loads(got.stdout)


def files_mounted(config: dict, cell: Cell) -> list[dict]:
    """The file bind mounts of the cell's service."""
    mounts = config["services"][cell.service].get("volumes") or []
    return [m for m in mounts if m.get("type") == "bind" and Path(m["source"]).is_file()]


def seed_mounts(config: dict, cell: Cell) -> list[dict]:
    """The seed-file bind mounts of the cell's service, in the order the image loads them (by target name)."""
    mine = [m for m in files_mounted(config, cell) if Path(m["source"]).is_relative_to(ROOT) and str(Path(m["source"]).relative_to(ROOT)) in cell.files]
    return sorted(mine, key=lambda m: m["target"])


def last_statement(text: str) -> str:
    """The last line of a seed that is neither blank nor a `GO` separator."""
    rows = [r.strip() for r in text.splitlines() if r.strip() and r.strip().upper() != "GO"]
    return rows[-1]


def poison_site(config: dict, cell: Cell) -> tuple[Path, str | None, str | None]:
    """The seed file to poison, the target it is mounted at (None for a setup script) and the line to poison before (None to append)."""
    if cell.loaded_by == "setup_script":
        path = ROOT / cell.files[-1]
        return path, None, last_statement(path.read_text())
    mounts = seed_mounts(config, cell)
    if not mounts:
        raise CellFault(f"{cell.service} mounts none of its seed files")
    for line in marker_lines(cell.engine):
        for mount in files_mounted(config, cell):
            if any(row.strip() == line for row in Path(mount["source"]).read_text().splitlines()):
                return Path(mount["source"]), mount["target"], line
    return Path(mounts[-1]["source"]), mounts[-1]["target"], None


def override_text(config: dict, cell: Cell, target: str | None, source: Path | None) -> str:
    """The override file: no published port on a service the cell starts, and the poisoned seed mounted over the real one's target."""
    rows = ["services:"]
    for name in sorted(closure(config, cell.services)):
        svc = config["services"][name]
        mount = source is not None and target is not None and name == cell.service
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


def prepare(cell: Cell, scenario: str, project: str, work: Path) -> Prepared:
    """Write the override and the poisoned seed of one cell, refuse it unless it is a throwaway, and return the plan."""
    base = resolved(project, cell, [])
    path, target, marker = poison_site(base, cell)
    poison = registry.load()["seed_poison"][cell.engine]
    fail, stall = poison["fail"], poison["stall"]
    statement = {"fail": fail, "kill": stall, "control": None}[scenario]
    seed = None
    if statement is not None:
        seed = work / f"{project}-{path.name}"
        seed.write_text(poisoned(path.read_text(), marker, statement))
    over = work / f"{project}-override.yaml"
    over.write_text(override_text(base, cell, target, seed))
    if bad := refusals(resolved(project, cell, [str(over)]), project, cell.services):
        raise CellFault("; ".join(bad))
    where = f"{path.relative_to(ROOT)} before {marker!r}" if marker else f"{path.relative_to(ROOT)} at its end"
    return Prepared(cell, scenario, project, [str(over)], str(seed) if seed else None, where)


def inspect_state(container: str) -> dict:
    """The `State` of a container as docker inspect reports it."""
    got = run(["docker", "inspect", "-f", "{{json .State}}", container])
    return json.loads(got.stdout) if got.returncode == 0 and got.stdout.strip() else {}


def container_id(p: Prepared, service: str) -> str:
    """The id of a service's container in the project, empty when none exists."""
    return run([*compose_argv(p.project, p.cell, p.extra), "ps", "-a", "-q", service]).stdout.strip()


def watch(p: Prepared, service: str, seconds: float, want_healthy: bool) -> str:
    """Poll a service's health for `seconds`: raise on `healthy` unless it is wanted, return `healthy`, `exited` or `running`."""
    end = time.monotonic() + seconds
    status = "running"
    while time.monotonic() < end:
        state = inspect_state(container_id(p, service))
        health = (state.get("Health") or {}).get("Status")
        if health == "healthy":
            if want_healthy:
                return "healthy"
            raise CellFault(f"{service} turned healthy over a seed that did not finish")
        if state.get("Status") in ("exited", "dead"):
            return "exited"
        status = state.get("Status", "running")
        time.sleep(POLL_S)
    return status


def probe_exit(p: Prepared, service: str, config: dict) -> int:
    """The exit code of the service's own healthcheck command run inside its container."""
    test = config["services"][service]["healthcheck"]["test"][1].replace("$$", "$")
    return run([*compose_argv(p.project, p.cell, p.extra), "exec", "-T", service, "sh", "-c", test]).returncode


def up(p: Prepared) -> None:
    """Start the cell's services detached."""
    got = run([*compose_argv(p.project, p.cell, p.extra), "up", "-d", *p.cell.services])
    if got.returncode != 0:
        raise CellFault(f"up failed: {got.stderr.strip()[-300:]}")


def ag_ready(p: Prepared, seconds: float) -> None:
    """Wait until both availability-group containers answer a query."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if all(run(["docker", "exec", f"{p.project}-{s}-1", "/opt/mssql-tools18/bin/sqlcmd", "-S", "localhost", "-U", "sa", "-P", "Rivet_Passw0rd!", "-C", "-Q", "SELECT 1"]).returncode == 0 for s in p.cell.services):
            return
        time.sleep(POLL_S)
    raise CellFault("the availability-group containers never answered a query")


def setup_env(p: Prepared) -> dict[str, str]:
    """The environment that points the AG setup script at the throwaway project and the poisoned seed."""
    env = {**os.environ, "RIVET_AG_PROJECT": p.project}
    return {**env, "RIVET_AG_SEED": p.seed} if p.seed else env


def run_setup(p: Prepared, kill_after: float | None) -> int | None:
    """Run the setup script; with `kill_after`, kill it by pid after that long and return None."""
    proc = subprocess.Popen(["bash", str(ROOT / (p.cell.script or ""))], env=setup_env(p), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        return proc.wait(timeout=kill_after)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        return None


def boot(p: Prepared, opts: argparse.Namespace) -> None:
    """Bring the cell to the state the scenario grades: services up, and for a setup script the script run (killed midway for `kill`)."""
    up(p)
    if p.cell.loaded_by != "setup_script":
        return
    ag_ready(p, opts.boot_timeout)
    killed = run_setup(p, opts.settle if p.scenario == "kill" else None)
    if p.scenario == "fail" and killed == 0:
        raise CellFault("the setup script exited 0 over a seed that fails")
    if p.scenario == "control" and killed != 0:
        raise CellFault(f"the setup script exited {killed} over the real seed")


def restart(p: Prepared) -> None:
    """Kill the cell's containers and start them again."""
    base = compose_argv(p.project, p.cell, p.extra)
    run([*base, "kill", *p.cell.services])
    run([*base, "start", *p.cell.services])


def grade(p: Prepared, opts: argparse.Namespace) -> str:
    """Boot one prepared cell and grade its health; return the outcome line or raise CellFault."""
    config = resolved(p.project, p.cell, p.extra)
    boot(p, opts)
    if p.scenario == "kill":
        if p.cell.loaded_by == "init":
            time.sleep(opts.settle)
        restart(p)
    want = p.scenario == "control"
    seen = []
    for service in p.cell.services:
        got = watch(p, service, opts.control_timeout if want else opts.window, want)
        if want and got != "healthy":
            raise CellFault(f"{service} never turned healthy over the real seed")
        if got == "running" and (code := probe_exit(p, service, config)) == 0 and not want:
            raise CellFault(f"{service}: the marker probe passed over a seed that did not finish")
        seen.append(f"{service}={got}")
    return " ".join(seen)


def down(p: Prepared) -> None:
    """Remove the cell's own project with its volumes."""
    run([*compose_argv(p.project, p.cell, p.extra), "down", "-v", "--remove-orphans", "-t", "1"])


def selected(opts: argparse.Namespace) -> list[tuple[Cell, str]]:
    """The cells and scenarios the command line names."""
    names = set(opts.engines.split(",")) if opts.engines else None
    scenarios = opts.scenarios.split(",")
    unknown = [s for s in scenarios if s not in SCENARIOS]
    if unknown:
        raise CellFault(f"unknown scenario {unknown}")
    return [(c, s) for c in cells() if names is None or c.service in names or c.engine in names for s in scenarios]


def main_run(opts: argparse.Namespace) -> int:
    """Plan or run every selected cell; exit 1 on any failed cell."""
    fails = 0
    with tempfile.TemporaryDirectory(prefix="seed-never-healthy-") as tmp:
        for n, (cell, scenario) in enumerate(selected(opts)):
            project = f"{PREFIX}{os.getpid()}{n}"
            tag = f"{cell.service}/{scenario}"
            try:
                p = prepare(cell, scenario, project, Path(tmp))
            except CellFault as why:
                print(f"REFUSED {tag}: {why}")
                fails += 1
                continue
            if opts.plan:
                print(f"PLAN {tag}: project {project}, seed poisoned in {p.site}" if p.seed else f"PLAN {tag}: project {project}, the real seed")
                continue
            try:
                print(f"PASS {tag}: {grade(p, opts)}")
            except CellFault as why:
                print(f"FAIL {tag}: {why}")
                fails += 1
            finally:
                down(p)
    return 1 if fails else 0


def self_test() -> int:
    """Check the pure parts: the poisoned text, the refusals of an unsafe config and the cell list."""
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
    primary = {e["subject"]["engine"] for e in registry.stand_entries().values() if e["primary_source"] and e["project"] == "rivet" and (e["seed"] or {}).get("loaded_by") == "init"}
    assert primary <= {c.engine for c in cells() if c.loaded_by == "init"}, primary
    assert any(c.loaded_by == "setup_script" for c in cells())
    assert {c.engine for c in cells()} <= set(registry.load()["seed_poison"]), "an engine has no poison"
    print("seed_never_healthy self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    """Parse the command line and dispatch."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--plan", action="store_true", help="resolve and refuse-check every cell offline, run nothing")
    ap.add_argument("--engines", help="comma list of services or engines (default: all)")
    ap.add_argument("--scenarios", default=",".join(SCENARIOS))
    ap.add_argument("--window", type=float, default=120.0, help="seconds a failed seed's container is watched")
    ap.add_argument("--settle", type=float, default=60.0, help="seconds a stalled seed runs before the kill")
    ap.add_argument("--control-timeout", type=float, default=900.0, help="seconds the real seed may take to turn healthy")
    ap.add_argument("--boot-timeout", type=float, default=300.0, help="seconds a setup-script container may take to answer")
    opts = ap.parse_args(argv)
    if opts.self_test:
        return self_test()
    return main_run(opts)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
