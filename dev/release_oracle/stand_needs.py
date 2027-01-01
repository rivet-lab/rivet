"""The servers a gate run needs, asked before its first cell (ADR-0043 H4).

The cells' own declarations are read through one nextest listing and checked through one nextest run of one listed cell
(`RIVET_STAND_NEEDS`, tests/common/need.rs); a stage that opens a server from its own Python declares it in
`Stage.servers`, and a harness URL variable names the entry whose port it points at. A server that is down refuses the
run before any cell.

    python3 -m dev.release_oracle.stand_needs --self-test
"""

from __future__ import annotations

import inspect
import os
import re
import sys
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from ..pytools import registry
from ..pytools.engines import on_a_server
from . import fix_cells, live_modules, live_owners, readiness, regression, scenarios, stand_health
from .halves import FIX_STAGES, OWN_RUNNERS
from .core import ROOT, is_harness_env, nextest_outcomes, nextest_panics, release_bin_env, run

__all__ = ["Answer", "ask", "entries_at", "gate_nextest", "needs_of"]

#: The names tests/common/need.rs reads and prints; the self-test reads them there.
LIST_VAR, LIST_VALUE, CHECK_PREFIX = "RIVET_STAND_NEEDS", "list", "check:"
LIST_MARK, UP_MARK = "RIVET-STAND-NEEDS", "RIVET-STAND-UP"
NEEDS_LINE = re.compile(rf"^\s*{LIST_MARK} (\S+) (\S+)\s*$", re.M)
QUEUES_LINE = re.compile(r"^\s*RIVET-STAND-QUEUES (\S+) (\S+)\s*$", re.M)
UP_LINE = re.compile(rf"^\s*{UP_MARK} ([\w.-]+)\s*$", re.M)
DOWN_ANSWER = re.compile(rf"^\s*{stand_health.DOWN_MARK} ([\w.-]+): (.*)$", re.M)
#: Every local host:port of a URL, a multi-host Mongo one included.
LOCAL_PORT = re.compile(r"(?<=[/@,])(?:127\.0\.0\.1|localhost):(\d+)")
#: Every live cell is `#[ignore]`d, so the unit tests beside them never run here; each answer is printed by a passing test.
CELLS_ARGS = ("--run-ignored", "ignored-only", "--no-fail-fast", "--success-output", "immediate", "--failure-output", "immediate")
#: What `cargo nextest run` exits with when its filter matches no test: cells that are no live cell need no server.
NO_TESTS_RUN = 4
#: The stages that read a replica topology, left out under `--without-replica-topologies` (they record their own SKIP).
REPLICA_FUNCTIONS = frozenset({"verify_replica_read", "verify_cdc_standby"})

#: The arguments after the binary selection and the extra env of one `cargo nextest run`, answered with (exit code, output).
Nextest = Callable[[Sequence[str], dict[str, str]], tuple[int, str]]
#: The entries that are object stores -> the name `scenarios.store_up` asks each by: an open port does not say a store answers.
STORES = {"minio": "s3", "fake-gcs": "gcs", "azurite": "azure"}
STORE_MUTE = "its port accepts but its health probe does not answer; start: docker compose up -d --force-recreate {}"
#: A live cell selector: (module, the test's name); "" is a seed or fix cell, which may be an offline test.
Pick = tuple[str, str]


def gate_nextest(args: Sequence[str], env: dict[str, str]) -> tuple[int, str]:
    """One run of this tree's live_suite; `--locked`, because this compiles before the release build path reads the committed lock."""
    p = run(["cargo", "nextest", "run", "--locked", "--manifest-path", str(ROOT / "Cargo.toml"), "--test", "live_suite", *args],
            env={**release_bin_env(), **env}, timeout=None)
    return p.returncode, p.out


@dataclass
class Listing:
    """What the listing said: each declaring cell's services, those it queues for and env, the cells that declared nothing, and why it cannot be trusted."""

    needs: dict[str, tuple[str, ...]] = field(default_factory=dict)
    queues: dict[str, tuple[str, ...]] = field(default_factory=dict)
    env: dict[str, dict[str, str]] = field(default_factory=dict)
    silent: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def list_cells(nextest: Nextest, env: dict[str, str], again: dict[str, str] | None = None, only: str = "") -> Listing:
    """List what every cell of `only` ("" = every one) declares; a cell that printed nothing is listed once more under `again`."""
    out = Listing()

    def one(base: dict[str, str], expr: str) -> None:
        """One listing run under `base`."""
        asked = {**base, **live_modules.EXCLUSIVE_ENV}
        code, text = nextest([*CELLS_ARGS, *(["-E", expr] if expr else [])], {**asked, LIST_VAR: LIST_VALUE})
        outcomes = nextest_outcomes(text)
        if expr and not outcomes and code == NO_TESTS_RUN:
            return
        if not outcomes:
            out.problems.append(f"the listing ran no test (nextest exit {code}): {text.strip()[-600:]}")
            return
        panics = nextest_panics(text)
        bad = sorted(name for name, status in outcomes.items() if status not in ("PASS", "LEAK"))
        out.problems.extend(f"`{name}` FAILED in list mode: {panics.get(name, outcomes[name])}" for name in bad)
        if code and not bad:
            out.problems.append(f"the listing exited {code} with no failed cell: {text.strip()[-600:]}")
        for cell, services in NEEDS_LINE.findall(text):
            out.needs[cell], out.env[cell] = tuple(services.split(",")), asked
        out.queues.update({cell: tuple(services.split(",")) for cell, services in QUEUES_LINE.findall(text)})
        out.silent = sorted({*out.silent, *(n for n, s in outcomes.items() if s in ("PASS", "LEAK"))} - set(out.needs))

    one(env, only)
    if again and out.silent:
        one({**env, **again}, "|".join(f"test(={cell})" for cell in out.silent))
    return out


def picks(cell: str, module: str, name: str) -> bool:
    """Whether the selector (module, name) names the listed `cell`."""
    return module in ("", cell.split("::")[0]) and (cell == name or cell.endswith("::" + name))


def check(nextest: Nextest, vehicle: str, env: dict[str, str], services: Sequence[str]) -> tuple[dict[str, str], list[str]]:
    """Ask the readiness of `services` through the declaration of the listed cell `vehicle`: (down service -> why, unanswered)."""
    code, text = nextest([*CELLS_ARGS, "-E", f"test(={vehicle})"], {**env, LIST_VAR: CHECK_PREFIX + ",".join(services)})
    up, down = set(UP_LINE.findall(text)), dict(DOWN_ANSWER.findall(text))
    missing = [f"the check through `{vehicle}` answered nothing for {s} (nextest exit {code}): {text.strip()[-400:]}"
               for s in services if s not in up and s not in down]
    return down, missing


def unreachable(service: str) -> str:
    """Why the entry's published port does not answer ("" = it does): the check of a run that lists no cell."""
    entry = registry.stand_entries()[service]
    port = registry.port_of(entry)
    if port is None:
        return f"stand entry `{service}` publishes no port to ask and no cell was listed to ask through"
    if readiness.reach_tcp("127.0.0.1", port):
        return ""
    elsewhere = entry["file"] != registry.ROOT_COMPOSE
    flags = " ".join(readiness.profile_flag(service, {"profile": entry["profile"], "file": entry["file"] if elsewhere else "",
                                                      "project": entry["project"]}))
    return f"nothing accepts on 127.0.0.1:{port}; start: docker compose {flags} up -d {service}".replace("compose  ", "compose ")


def refusal(down: Mapping[str, str], needs: Mapping[str, Sequence[str]], opened: Mapping[str, Sequence[str]], problems: Sequence[str]) -> str:
    """The text the gate refuses with ("" = start): one line per down service with who needs it, then what could not be asked."""
    if not down and not problems:
        return ""
    lines = ["STAND-DOWN: no cell ran." if down else "STAND-NOT-ASKED: no cell ran."]
    for service in sorted(down):
        cells = needs.get(service, ())
        who = [f"{len(cells)} cell(s) ({', '.join(cells[:3])}{', ...' if len(cells) > 3 else ''})"] if cells else []
        lines.append(f"  {service}: {down[service]}; needed by {'; '.join([*who, *opened.get(service, ())])}")
    return "\n".join([*lines, *(f"  {p}" for p in problems)])


@dataclass(frozen=True)
class Answer:
    """The stand's answer to one run's needs: the refusal ("" = start), the services needed, the cells that need one and the cells that declared none."""

    refusal: str
    services: tuple[str, ...]
    cells: int
    silent: int = 0

    @property
    def line(self) -> str:
        """The one line of a stand that answered."""
        rest = f"; {self.silent} cell(s) ended before declaring a server (their own SKIP says why)" if self.silent else ""
        return f"stand: {len(self.services)} server(s) needed by {self.cells} cell(s): all up{rest}"

    @property
    def containers(self) -> list[str]:
        """The containers of the needed services, for the watchdog."""
        return [registry.stand_entries()[s]["container"] for s in self.services if s in registry.stand_entries()]


def ask(nextest: Nextest, env: dict[str, str], picked: Collection[Pick], opened: Mapping[str, Sequence[str]], *,
        again: dict[str, str] | None = None, only: str = "", is_down: Callable[[str], str] = unreachable,
        roles: Callable[[], dict[str, str]] = readiness.ag_roles, store: Callable[[str], bool] = scenarios.store_up,
        sleep: Callable[[float], None] = time.sleep) -> Answer:
    """List the `picked` cells, ask every server they and `opened` need, and give a down one a few more tries."""
    listing = list_cells(nextest, env, again, only) if picked else Listing()
    problems = list(listing.problems)
    cells = sorted(c for c in listing.needs if any(picks(c, m, n) for m, n in picked))
    silent = [c for c in listing.silent if any(picks(c, m, n) for m, n in picked)]
    if picked and not problems:
        problems += [f"no live cell is named `{m}::{n}`" for m, n in sorted(picked)
                     if m and not any(picks(c, m, n) for c in (*cells, *silent))]
    needs: dict[str, list[str]] = {}
    for cell in cells:
        for service in listing.needs[cell]:
            needs.setdefault(service, []).append(cell)
    services = sorted({*needs, *opened})
    vehicle = next(iter([*cells, *sorted(listing.needs)]), "")
    down: dict[str, str] = {}
    pending = services

    def still_down() -> str:
        """Ask the services not yet seen up."""
        nonlocal down, pending
        if not pending:
            return ""
        if vehicle:
            down, missing = check(nextest, vehicle, listing.env[vehicle], pending)
            problems.extend(m for m in missing if m not in problems)
        else:
            down = {s: why for s in pending if (why := is_down(s))}
        pending = sorted(down)
        return ", ".join(pending)

    readiness.settled(still_down, sleep)
    group = [s for s in services if s in readiness.AG_ROLES and s not in down]
    if group and (why := readiness.settled(lambda: readiness.ag_problem(roles), sleep)):
        down.update(dict.fromkeys(group, why))
    for service in (s for s in services if s in STORES and s not in down):
        if why := readiness.settled(lambda s=service: "" if store(STORES[s]) else STORE_MUTE.format(s), sleep):
            down[service] = why
    return Answer(refusal(down, needs, opened, problems), tuple(services), len(cells), len(silent))


def entries_at(*urls: str) -> tuple[str, ...]:
    """The stand entries whose compose port the `urls` of a stage point at; a URL no entry publishes raises."""
    ports = {e["host_port"]: s for s, e in registry.stand_entries().items() if e["host_port"] is not None}
    return tuple(dict.fromkeys(ports[urlsplit(url).port] for url in urls))


def url_servers(environ: Mapping[str, str]) -> dict[str, list[str]]:
    """service -> the harness URL variables of `environ` that point at its published port."""
    ports = {registry.port_of(e): s for s, e in registry.stand_entries().items() if e["host_port"] is not None}
    out: dict[str, list[str]] = {}
    for name in sorted(environ):
        if name.startswith("RIVET_") and name.endswith("_URL") and is_harness_env(name):
            for port in LOCAL_PORT.findall(environ[name]):
                if service := ports.get(int(port)):
                    out.setdefault(service, []).append(name)
    return out


def stage_functions(step: Callable) -> list[tuple[str, str]]:
    """(file, function) of what a stage's `run` calls: itself, or every function its lambda names."""
    if step.__name__ != "<lambda>":
        found = [step]
    else:
        names, scope = step.__code__.co_names, step.__globals__
        found = [scope[n] for n in names if inspect.isfunction(scope.get(n))]
        found += [f for m in (scope[n] for n in names if inspect.ismodule(scope.get(n)))
                  for n in names if inspect.isfunction(f := getattr(m, n, None))]
    return [(Path(f.__code__.co_filename).name, f.__name__) for f in found]


def live_picks(engines: list[str], part: str, shard: tuple[int, int] | None) -> set[Pick]:
    """The cells the live-modules stage of `part` runs."""
    chosen = live_modules.live_selection(engines, part, shard)
    full = [f"{m}::{n}" for m, names in chosen.plan.items() for n in names]
    return {(t.split("::", 1)[0], t.split("::", 1)[1]) for t in live_owners.kept(full, chosen.left, set(chosen.sel.engines))}


def fix_picks(part: str) -> set[Pick]:
    """The cells the fix-cells stage of `part` runs; none without a baseline binary (the stage says so itself)."""
    prev = regression.prev_binary()
    if prev is None:
        return set()
    return {("", cell) for cell in fix_cells.placed(fix_cells.derive(fix_cells.prev_tag(prev))[-1], part, live_modules.live_test_table())}


def needs_of(stages: Sequence, *, build: Sequence = (), live_parts: Mapping[str, tuple[str, tuple[int, int] | None]],
             engines: list[str], seed_cells: Iterable[str], state_url: str, replicas: bool,
             environ: Mapping[str, str] | None = None) -> tuple[set[Pick], dict[str, list[str]]]:
    """(cells, service -> who opens it) of a run of `stages` after `build`: `live_parts` names the live-modules stages with their part and slice. A stage of a runner without the lean stand declares every server it opens, so the URL variables are not read for it."""
    environ = os.environ if environ is None else environ
    known = {spelled for module, name, _ in live_modules.live_test_table() for spelled in (name, f"{module}::{name}")}
    picked: set[Pick] = {("", cell) for cell in seed_cells if cell in known}
    opened: dict[str, list[str]] = {}

    def opens(service: str, who: str) -> None:
        """Note that `who` needs `service`."""
        if who not in opened.setdefault(service, []):
            opened[service].append(who)

    for stage in [*build, *stages]:
        functions = stage_functions(stage.run)
        if not replicas and REPLICA_FUNCTIONS & {name for _, name in functions}:
            continue
        for service in stage.servers:
            opens(service, stage.name)
        if stage.name in live_parts:
            picked |= live_picks(engines, *live_parts[stage.name])
            continue
        if ("fix_cells.py", "verify_fix_cells") in functions:
            picked |= fix_picks(FIX_STAGES[stage.name])
        for file, function in functions:
            picked |= live_modules.stage_rows(file, function)
    own = {name for stack, names in OWN_RUNNERS.values() if stack != "lean" for name in names}
    variables = url_servers(environ) if any(s.name not in live_parts and s.name not in own for s in stages) else {}
    if on_a_server(state_url):
        for service, names in url_servers({"RIVET_GATE_STATE_URL": state_url}).items():
            variables.setdefault(service, []).extend(names)
    for service, names in variables.items():
        for name in names:
            opens(service, name)
    return picked, opened


def _fake(cells: Mapping[str, str | None], down: Collection[str] = (), mute: Collection[str] = (), status: Mapping[str, str] | None = None,
          calls: list | None = None) -> Nextest:
    """A scripted `cargo nextest`: `cells` is name -> services (None = declares only under RIVET_GATE_STATE_URL), `down` and `mute` services."""
    def nextest(args: Sequence[str], env: dict[str, str]) -> tuple[int, str]:
        asked = env[LIST_VAR]
        expr = args[args.index("-E") + 1] if "-E" in args else ""
        ran = [c for c in cells if not expr or f"test(={c})" in expr]
        if calls is not None:
            calls.append((asked, env, ran))
        out = [f"        {(status or {}).get(c, 'PASS')} [   0.01s] (1/1) rivet-cli::live_suite {c}" for c in ran]
        for c in ran:
            if asked == LIST_VALUE:
                services = cells[c] or ("postgres-state" if env.get("RIVET_GATE_STATE_URL") else "")
                out += [f"    {LIST_MARK} {c} {services}"] if services else []
                continue
            out += [f"    {stand_health.DOWN_MARK} {s}: down words" if s in down else f"    {UP_MARK} {s}"
                    for s in asked.removeprefix(CHECK_PREFIX).split(",") if s not in mute]
        return (1 if status else 0), "\n".join(out)
    return nextest


def _listing_self_test() -> None:
    """A listing is read per cell, a failed cell and a listing that ran nothing refuse, a silent cell is listed again under the leg's second env."""
    cells = {"live_a::t": "postgres,mysql", "live_b::m::t": "mysql", "live_b::state": None}
    calls: list = []
    got = list_cells(_fake(cells, calls=calls), {"X": "1"})
    assert got.needs == {"live_a::t": ("postgres", "mysql"), "live_b::m::t": ("mysql",)} and got.silent == ["live_b::state"] and not got.problems, got
    assert calls[0][1]["RIVET_TEST_EXCLUSIVE"] == "1", "a live+exclusive cell skips before its declaration unless the listing says it is alone"
    got = list_cells(_fake(cells, calls=calls), {"X": "1"}, {"RIVET_GATE_STATE_URL": "postgresql://s"})
    assert got.needs["live_b::state"] == ("postgres-state",) and got.silent == [] and calls[-1][2] == ["live_b::state"], got
    assert got.env["live_b::state"]["RIVET_GATE_STATE_URL"] and "RIVET_GATE_STATE_URL" not in got.env["live_a::t"], got.env
    red = list_cells(_fake(cells, status={"live_a::t": "FAIL"}), {})
    assert len(red.problems) == 1 and red.problems[0].startswith("`live_a::t` FAILED in list mode: "), red.problems
    none = list_cells(lambda args, env: (101, "error: could not compile `rivet-cli`"), {})
    assert not none.needs and "ran no test" in none.problems[0] and "could not compile" in none.problems[0], "a build that fails reads as no needs"
    empty: Nextest = lambda args, env: (NO_TESTS_RUN, "error: no tests to run")
    assert list_cells(empty, {}, only="test(=gone)").problems == [], "cells that match no live test refuse a recall their `lib:` cells can grade"
    assert "ran no test" in list_cells(empty, {}).problems[0], "a whole suite that lists nothing reads as no needs"
    assert picks("live_b::m::t", "live_b", "t") and picks("live_b::m::t", "", "m::t") and not picks("live_b::m::t", "live_a", "t")
    assert not picks("live_b::at", "", "t"), "a test is named by its whole last segment"


def _ask_self_test() -> None:
    """Every needed server is answered for; a missing answer refuses; a down one is asked again; the refusal names who needs it."""
    cells = {"live_a::t": "postgres,mysql", "live_b::u": "toxiproxy"}
    naps: list[float] = []
    quiet = dict(sleep=naps.append, roles=lambda: {}, store=lambda name: True)
    calls: list = []
    ok = ask(_fake(cells, calls=calls), {}, [("", "t")], {"minio": ["object stores"]}, **quiet)
    assert ok.refusal == "" and ok.services == ("minio", "mysql", "postgres") and ok.cells == 1 and not naps, ok
    assert calls[-1][0] == "check:minio,mysql,postgres" and calls[-1][2] == ["live_a::t"], calls[-1]
    assert ok.line == "stand: 3 server(s) needed by 1 cell(s): all up", ok.line
    assert registry.stand_entries()["mysql"]["container"] in ok.containers, ok.containers
    mum = ask(_fake({**cells, "live_c::v": None}), {}, [("", "t"), ("live_c", "v")], {}, **quiet)
    assert mum.refusal == "" and mum.silent == 1 and "1 cell(s) ended before declaring a server" in mum.line, mum
    assert ask(_fake(cells), {}, [("", "t"), ("", "an_offline_seed_cell")], {}, **quiet).refusal == "", "a seed's offline cell needs no server"
    lost = ask(_fake(cells), {}, [("", "t"), ("live_c", "gone")], {}, **quiet)
    assert "no live cell is named `live_c::gone`" in lost.refusal, f"a selected cell the listing lacks is read as needing nothing: {lost}"
    hung = ask(_fake(cells), {}, [("", "t")], {"minio": ["object stores"]}, **{**quiet, "store": lambda name: name != "s3"})
    assert "\n  minio: its port accepts but" in hung.refusal and len(naps) == readiness.RETRIES - 1, f"a store that accepts and does not answer reads as up: {hung}"
    naps.clear()
    calls.clear()
    bad = ask(_fake(cells, down={"mysql", "minio"}, calls=calls), {}, [("", "t")], {"minio": ["object stores"]}, **quiet)
    assert bad.refusal.startswith("STAND-DOWN: no cell ran.\n"), bad.refusal
    assert "\n  mysql: down words; needed by 1 cell(s) (live_a::t)" in bad.refusal, bad.refusal
    assert "\n  minio: down words; needed by object stores" in bad.refusal and "postgres:" not in bad.refusal, bad.refusal
    assert len(naps) == readiness.RETRIES - 1 and calls[-1][0] == "check:minio,mysql", "only the down ones are asked again"
    naps.clear()
    answers = iter([{"mysql"}, set()])
    flaky: Nextest = lambda args, env: _fake(cells, down=() if env[LIST_VAR] == LIST_VALUE else next(answers))(args, env)
    assert ask(flaky, {}, [("", "t")], {}, **quiet).refusal == "" and len(naps) == 1, "a server that answers on the retry is up"
    mute = ask(_fake(cells, mute={"mysql"}), {}, [("", "t")], {}, **quiet)
    assert "answered nothing for mysql" in mute.refusal, f"a missing answer is read as up: {mute}"
    service = "clickhouse"
    bare = ask(lambda a, e: (_ for _ in ()).throw(AssertionError("no cell is listed")), {}, [], {service: ["perf"]},
               is_down=lambda s: "gone", **quiet)
    assert "clickhouse: gone; needed by perf" in bare.refusal, bare.refusal
    group = {"live_a::t": "mssql-ag-primary,mssql-ag-secondary"}
    assert "no reply" in ask(_fake(group), {}, [("", "t")], {}, **quiet).refusal, "a group whose roles cannot be read starts a run"
    roles = lambda: dict(readiness.AG_ROLES)  # noqa: E731
    assert ask(_fake(group), {}, [("", "t")], {}, sleep=naps.append, roles=roles).refusal == ""
    entry = registry.stand_entries()["mysql"]
    reach = readiness.reach_tcp
    try:
        readiness.reach_tcp = lambda *a, **k: False
        why = unreachable("mysql")
    finally:
        readiness.reach_tcp = reach
    assert f"127.0.0.1:{registry.port_of(entry)}" in why and why.endswith("up -d mysql") and "  " not in why, why


def _needs_self_test() -> None:
    """The stages' cells are the harness's dedicated set, every declared server is a stand entry, and variables and escapes are read."""
    from . import __main__ as driver

    ns = driver.parse_args([])
    build, stages = driver.build_stages(ns, {}), driver.gate_stages(ns)
    entries = registry.stand_entries()
    unknown = {s for st in (*build, *stages) for s in st.servers} - set(entries)
    assert not unknown, f"Stage.servers names no stand entry: {sorted(unknown)}"
    unaskable = {s for st in (*build, *stages) for s in st.servers if entries[s]["host_port"] is None}
    assert not unaskable, f"Stage.servers names an entry with no port: {sorted(unaskable)}"
    modules, tests = set(), set()
    pool: set[str] = set()
    for st in stages:
        for file, function in stage_functions(st.run):
            named, filters = live_modules.stage_strings(file, function)
            modules |= {m for m in live_modules.live_suite_modules() if m in named}
            tests |= {n for _, n, _ in live_modules.live_test_table() if n in named}
            pool |= filters
    want = live_modules.dedicated_live()
    assert (modules, tests) == want, ("the stages' cells differ from the dedicated set",
                                      sorted(modules ^ want[0]), sorted(tests ^ want[1]))
    assert pool == {"live_pool_toxiproxy::pool_apply", "live_pool_toxiproxy::pool_split"}, pool
    owed_modules, owed_tests = live_modules.dedicated_live()
    owing = [st for st in stages if st.name not in (driver.LIVE_DEVBOX_STAGE, driver.LIVE_REPLICAS_STAGE, driver.LIVE_HOSTED_STAGE)]
    held = needs_of(owing, live_parts={}, engines=[], seed_cells=[], state_url="", replicas=True, environ={})[0]
    lost = [f"{m}::{n}" for m, n, place in live_modules.live_test_table()
            if (n in owed_tests or (m in owed_modules and place == live_modules.HOSTED)) and not any(picks(f"{m}::{n}", *pick) for pick in held)]
    assert not lost, f"{len(lost)} dedicated cell(s) are in no stage's needs: {lost[:5]}"
    by_name = {st.name: stage_functions(st.run) for st in stages}
    replica = [n for n, fns in by_name.items() if REPLICA_FUNCTIONS & {f for _, f in fns}]
    assert len(replica) == len(REPLICA_FUNCTIONS), replica
    seeded = "rivet_binary_reachable_via_env_constant"
    some = [st for st in stages if st.name in (*replica, "network faults")]
    kw = dict(live_parts={}, engines=[], seed_cells=[seeded, f"live_harness_canary::{seeded}", "an_offline_seed_cell"], state_url="", environ={})
    with_replicas = needs_of(some, replicas=True, **kw)[0]
    without = needs_of(some, replicas=False, **kw)[0]
    assert ("", "an_offline_seed_cell") not in without, "a seed's offline cell makes the whole suite be listed"
    assert {("", seeded), ("", f"live_harness_canary::{seeded}")} <= without and without < with_replicas, "the replica stages' cells are asked for under the escape"
    assert any(m == "live_cdc_replica" for m, _ in with_replicas - without), with_replicas - without
    source, stream, state = (registry.url_of(entries[s]) for s in ("postgres", "mysql-cdc", "postgres-state"))
    env = {"RIVET_CONC_SRC_URL": source, "RIVET_REGRESSION_SOURCE_URL": source, "RIVET_CDC_MYSQL_URL": stream.replace("127.0.0.1", "localhost")}
    env |= {"RIVET_NOT_HARNESS_URL": stream, "DATABASE_URL": stream, "RIVET_TEST_STATE_URL": source.replace("127.0.0.1", "db.example")}
    assert url_servers(env) == {"mysql-cdc": ["RIVET_CDC_MYSQL_URL"], "postgres": ["RIVET_CONC_SRC_URL", "RIVET_REGRESSION_SOURCE_URL"]}, url_servers(env)
    two = f"{source.rsplit('/', 1)[0]},localhost:{urlsplit(stream).port}/?replicaSet=rs0"
    assert sorted(url_servers({"RIVET_CDC_MONGO_URL": two})) == ["mysql-cdc", "postgres"], "every host of a URL names its entry"
    assert entries_at(source, stream, source) == ("postgres", "mysql-cdc"), "a stage's URLs name each entry once"
    live = next(st for st in stages if st.name == driver.LIVE_HOSTED_STAGE)
    sliced = dict(live_parts={live.name: (driver.HOSTED, (1, 4))}, engines=[], seed_cells=[], replicas=True, environ=env)
    picked, opened = needs_of([live], state_url=state, **sliced)
    assert opened == {"postgres-state": ["RIVET_GATE_STATE_URL"]} and picked, f"a live slice asks what its cells declare and the state DB: {opened}"
    _, opened = needs_of([st for st in stages if st.name == "tls required"], replicas=True, **{**kw, "environ": env})
    assert opened["mysql-cdc"] == ["RIVET_CDC_MYSQL_URL"], opened


def self_test() -> None:
    """The listing, the check, the needs of the stages and the names need.rs shares."""
    need_rs = (ROOT / "tests" / "common" / "need.rs").read_text()
    for name, value in (("LIST_VAR", LIST_VAR), ("LIST_VALUE", LIST_VALUE), ("CHECK_PREFIX", CHECK_PREFIX), ("LIST_MARK", LIST_MARK),
                        ("UP_MARK", UP_MARK), ("DOWN_MARK", stand_health.DOWN_MARK)):
        assert f'pub const {name}: &str = "{value}";' in need_rs, f"need.rs and stand_needs spell {name} differently"
    _listing_self_test()
    _ask_self_test()
    _needs_self_test()
    print("stand_needs self-test: ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    else:
        print(__doc__)
