"""Every live_suite module the gate has not already run, through the gate's release binary.

The gate used to name its live tests by hand, cell by cell, so a regression test written for
a defect found later (a keyset anchor resumed by the wrong runner shape, a split re-run, a
ClickHouse idle load) never entered it. This cell DERIVES the set: every `mod` in
tests/live_suite.rs, minus the modules and tests the dedicated cells already ran this gate
(they register what they run), minus the named exclusions below — each with its reason.
It runs last so the registry is complete.
"""

from __future__ import annotations

import ast
import functools
import importlib
import os
import re
import subprocess
import sys
from collections.abc import Collection
from dataclasses import dataclass
from pathlib import Path

from ..pytools.engines import on_a_server
from . import live_needs, live_owners, module_minutes
from .core import DEVBOX, HOSTED, REPLICAS, PLAN_PIN_BASE_ENV, RAN_LIVE_MODULES, RAN_LIVE_TESTS, ROOT, Ledger, SkipCause, release_bin_env, run
from .halves import NEED_HALF, STAGE_HALF, live_place, live_slices, needs_problems, slice_modules, slice_runner, slice_stack
from .scenarios import _run_live_modules, cfg

__all__ = ["verify_live_modules", "live_suite_modules", "exclusive_tests", "EXCLUDED", "select_modules", "engines_arg"]

#: Modules the derived run skips, each for a reason (a stale entry fails the offline guard).
EXCLUDED = {
    "common": "the shared test helpers — no tests of its own",
}


@dataclass(frozen=True)
class Selection:
    """Which live modules an `--engines` selection runs: engine modules, engine-less modules, and what each other engine left out."""

    engines: tuple[str, ...]
    run: tuple[str, ...]
    engineless: tuple[str, ...]
    left_out: dict[str, tuple[str, ...]]

    @property
    def narrowed(self) -> bool:
        """Whether any engine was named."""
        return bool(self.engines)

    def line(self) -> str:
        """The report line: the selection is not a gate, what is excluded, and the engine-less modules by name."""
        out = "; ".join(f"{e} {len(m)}" for e, m in self.left_out.items())
        return (f"live modules NARROWED to {', '.join(self.engines)}: not a gate verdict, release.py refuses it; the other engines are not graded here "
                f"(excluded modules per engine: {out}); {len(self.engineless)} engine-less module(s) RUN under any selection: "
                f"{', '.join(self.engineless) or 'none'}")


def select_modules(engines: list[str], modules: list[str], owners: dict[str, set[str]], known: list[str]) -> Selection:
    """The `modules` `engines` run: those naming a selected source engine plus those naming none; no engine runs all. An unknown engine or a module with no owner entry raises."""
    if unknown := [e for e in engines if e not in known]:
        raise ValueError(f"--engines names {unknown}, the gate's engines are {sorted(known)}")
    sources = set(live_owners.SOURCE_ENGINES)
    run, engineless = [], []
    left_out: dict[str, list[str]] = {e: [] for e in known if engines and e not in engines}
    for m in sorted(modules):
        if m not in owners:
            raise ValueError(f"live module {m} has no tests/live/{m}.rs to say which engine it exercises")
        mine = owners[m] & sources
        if not mine:
            engineless.append(m)
        elif not engines or mine & set(engines):
            run.append(m)
        else:
            for e in mine:
                left_out.setdefault(e, []).append(m)
    return Selection(tuple(engines), tuple(sorted(run + engineless)), tuple(engineless), {e: tuple(m) for e, m in left_out.items()})


def engines_arg(spec: str) -> list[str]:
    """The engines `--engines` names, each one a gate engine; an unknown name raises ValueError."""
    engines = [e for e in spec.split(",") if e]
    select_modules(engines, [], {}, cfg("engines").split())
    return engines


def live_suite_modules() -> list[str]:
    """Every module tests/live_suite.rs declares."""
    text = (ROOT / "tests" / "live_suite.rs").read_text()
    return re.findall(r"^mod ([a-z0-9_]+);", text, re.M)


#: What a `live+exclusive` test runs under, one at a time with nothing else on the stand.
EXCLUSIVE_ENV = {"RIVET_TEST_EXCLUSIVE": "1"}


def exclusive_tests(modules: set[str] | None = None) -> list[str]:
    """Bare names of live tests marked `live+exclusive` (each needs the stand to itself), of `modules` when given."""
    names = []
    for f in sorted((ROOT / "tests" / "live").glob("*.rs")):
        if modules is not None and f.stem not in modules:
            continue
        names += re.findall(r'#\[ignore = "live\+exclusive[^\n]*\n(?:\s*#\[[^\n]*\n)*\s*(?:pub )?fn ([a-z0-9_]+)',
                            f.read_text())
    return names


#: A live test's `#[ignore = "<reason>"]` (or a bare `#[ignore]`, reason "") followed by its fn: (reason, fn name).
IGNORED_TEST = re.compile(r'^\s*#\[ignore(?: = "([^"\n]*)")?\]\s*(?:(?:#\[|//)[^\n]*\n\s*)*(?:pub )?(?:async )?fn ([a-z0-9_]+)', re.M)
IGNORE_ATTR = re.compile(r'^\s*#\[ignore(?: = "|\])', re.M)
IGNORE_ANY = re.compile(r'^\s*(?:#\[ignore\b|(?:state_)?cells!\s*[({])', re.M)
#: The runner table of `cells! { body: .., engine: ..; rows }`: a module that holds it unfolds `<phase hook>::<runner>` cells.
RUNNER_CELLS = re.compile(r'\bcells!\s*\{\s*body:')
#: One phase of the product's `for_each_unit_phase!` table: its hook name.
UNIT_PHASE_HOOK = re.compile(r'^\s*[A-Z]\w* => (\w+), parks: (?:true|false);', re.M)
#: One engine entry of a generated cell set: `Kind => "<ignore reason>" [runner: Adapter, ..];`.
GENERATED_RUNNERS = re.compile(r'^\s*(?:#\[cfg[^\n]*\n\s*)?[A-Z]\w* => "([^"\n]*)" \[((?:\w+: \w+(?:, )?)+)\];', re.M)
PHASE_TABLE = Path("crates") / "rivet-core" / "src" / "runner.rs"
#: A `cells!(fn <body>);` invocation (or its `state_cells!` spelling): one cell per state backend, `<body>::<label>`.
STATE_CELLS = re.compile(r"\b(?:state_)?cells!\(\s*fn\s+(\w+)")
STATE_LABEL_FN = re.compile(r"fn label\(self\)[^{]*\{\s*match self \{(.*?)\n\s*\}", re.S)
STATE_LABEL = re.compile(r'StateBackend::\w+ => "(\w+)"')
CELL_IGNORE = re.compile(r'@leaf \$label,\s*"([^"\n]*)"')
STATE_DB, CELLS_RS = Path("tests") / "common" / "state_db.rs", Path("tests") / "common" / "cells.rs"
BASE_REF = "origin/main"


def unit_phase_hooks(text: str) -> list[str]:
    """The hook of every phase in the product's unit-phase table."""
    return UNIT_PHASE_HOOK.findall(text)


def state_backends(root: Path = ROOT) -> list[tuple[str, str]]:
    """(label, ignore reason) of each state backend a `cells!(fn ..)` body is graded over, read from `StateBackend::label` and the cell macro."""
    reason = CELL_IGNORE.search((root / CELLS_RS).read_text())
    assert reason, f"no `@leaf $label` cell with an ignore reason in {CELLS_RS}"
    labels = STATE_LABEL_FN.search((root / STATE_DB).read_text())
    assert labels, f"no `fn label` match in {STATE_DB}"
    return [(label, reason.group(1)) for label in STATE_LABEL.findall(labels.group(1))]


def scan_tests(sources: dict[str, str], hooks: list[str], backends: list[tuple[str, str]] = ()) -> list[tuple[str, str, str]]:
    """(module, ignore reason, test name) of every ignored live test in `sources` (module -> text): each `#[ignore = ".."] fn`, the `<phase hook>::<runner>` cells a module unfolds from its `cells! { body: .. }` table over `hooks`, and the `<body>::<label>` cells of each `cells!(fn ..)` body over `backends`."""
    out = []
    for module, text in sources.items():
        out += [(module, reason, name) for reason, name in IGNORED_TEST.findall(text)]
        out += [(module, reason, f"{body}::{label}") for body in STATE_CELLS.findall(text) for label, reason in backends]
        if RUNNER_CELLS.search(text):
            for reason, runners in GENERATED_RUNNERS.findall(text):
                out += [(module, reason, f"{hook}::{runner.split(':')[0]}") for hook in hooks for runner in runners.split(", ")]
    return out


def live_sources(root: Path = ROOT) -> dict[str, str]:
    """module -> text of every tests/live/*.rs under `root`."""
    return {f.stem: f.read_text() for f in sorted((root / "tests" / "live").glob("*.rs"))}


#: The calls through which a stage names the live tests or modules it runs itself.
REGISTRARS = frozenset({"_drive_live_tests", "run_rig_tests", "_run_live_modules"})


@functools.cache
def _need_map() -> dict[tuple[str, str], frozenset[str]]:
    """The needs each live test carries, scanned once per process."""
    return live_needs.test_needs()


def live_test_table() -> list[tuple[str, str, str]]:
    """Every ignored live test as (module, test name, place), read from tests/live/*.rs; `halves.live_place` names the place."""
    return list(_live_test_rows())


@functools.cache
def _live_test_rows() -> tuple[tuple[str, str, str], ...]:
    """The rows of `live_test_table`, read once per process."""
    problems = needs_problems(live_needs.need_variants())
    if problems:
        raise ValueError("; ".join(problems))
    needs = _need_map()
    hooks = unit_phase_hooks((ROOT / PHASE_TABLE).read_text())
    return tuple((m, name, live_place(reason, needs.get((m, name.split("::")[0]), ()))) for m, reason, name in scan_tests(live_sources(), hooks, state_backends()))


def state_bodies() -> set[str]:
    """The bare names of the live test bodies graded once per state backend."""
    labels = {label for label, _ in state_backends()}
    return {body for body, _, label in (name.rpartition("::") for _, name, _ in live_test_table()) if label in labels and "::" not in body and body}


def unplanned_modules(sources: dict[str, str], table: list[tuple[str, str, str]]) -> list[str]:
    """The modules that hold an `#[ignore` of any shape and no row in `table`: the planner drops a module with no names, so the gate would never run it."""
    planned = {m for m, _, _ in table}
    return sorted(m for m, text in sources.items() if IGNORE_ANY.search(text) and m not in planned)


def listed_live_tests() -> set[str]:
    """Every `module::test` nextest lists as ignored in live_suite, built the way the gate's legs build it."""
    p = run(["cargo", "nextest", "list", "--manifest-path", str(ROOT / "Cargo.toml"), "--test", "live_suite", "--run-ignored", "ignored-only", "--message-format", "oneline"],
            env=release_bin_env(), timeout=None)
    if p.returncode:
        raise RuntimeError(f"cargo nextest list over live_suite exited {p.returncode}: {p.stderr.strip()[-400:]}")
    return {rest.strip() for head, _, rest in (line.partition(" ") for line in p.stdout.splitlines()) if head.endswith("::live_suite")}


INNER_MOD = re.compile(r"^\s*(?:pub )?mod (\w+) \{", re.M)


def inner_modules(sources: dict[str, str]) -> dict[str, set[str]]:
    """The `mod` blocks each module's text declares: the only paths nextest may put between a module and a planned test name."""
    return {m: set(INNER_MOD.findall(text)) for m, text in sources.items()}


def listing_problems(table: list[tuple[str, str, str]], listed: Collection[str], inner: dict[str, set[str]]) -> list[str]:
    """One line per side where the planned table and nextest's ignored listing differ: a listed test no planned (module, name) reads, or a planned one nextest does not list; a planned name is read at `name` or under a `mod` its module declares."""
    accepted: dict[str, dict[str, set[str]]] = {}
    for m, n, _ in table:
        accepted.setdefault(m, {})[n] = {n, *(f"{i}::{n}" for i in inner.get(m, ()))}
    rests: dict[str, set[str]] = {}
    for full in listed:
        m, _, rest = full.partition("::")
        rests.setdefault(m, set()).add(rest)
    unread = sorted(f"{m}::{r}" for m, rs in rests.items() for r in rs if not any(r in paths for paths in accepted.get(m, {}).values()))
    ghost = sorted(f"{m}::{n}" for m, ns in accepted.items() for n, paths in ns.items() if not paths & rests.get(m, set()))
    out = []
    if unread:
        out.append(f"{len(unread)} ignored live test(s) nextest lists and the planner reads none of, so no part runs them: {unread[:8]}")
    if ghost:
        out.append(f"{len(ghost)} planned live test(s) nextest does not list as ignored: {ghost[:8]}")
    return out


def live_listing_problems(table: list[tuple[str, str, str]]) -> list[str]:
    """`listing_problems` of `table` against nextest's listing of the tree, with the tree's own `mod` blocks."""
    return listing_problems(table, listed_live_tests(), inner_modules(live_sources()))


def plan_count_drops(base: dict[str, int], head: dict[str, int], head_modules: Collection[str]) -> list[str]:
    """The modules still in the head's suite that the base plans tests for and the head plans none for."""
    return [f"{m}: {n} planned test(s) at base, 0 at head" for m, n in sorted(base.items()) if n and m in head_modules and not head.get(m)]


def git_live_sources(ref: str) -> tuple[dict[str, str], list[str]] | None:
    """(module -> text, unit-phase hooks) of tests/live and the unit-phase table at git `ref`, or None when `ref` does not resolve."""
    def show(path: str) -> str | None:
        """The text of `path` at `ref`, or None."""
        p = subprocess.run(["git", "show", f"{ref}:{path}"], cwd=ROOT, capture_output=True, text=True)
        return p.stdout if p.returncode == 0 else None

    names = subprocess.run(["git", "ls-tree", "--name-only", ref, "tests/live/"], cwd=ROOT, capture_output=True, text=True)
    if names.returncode != 0:
        return None
    texts = {Path(n).stem: show(n) for n in names.stdout.split() if n.endswith(".rs")}
    table = subprocess.run(["git", "grep", "-l", "^macro_rules! for_each_unit_phase", ref, "--", "src", "crates"], cwd=ROOT, capture_output=True, text=True).stdout.split()
    assert len(table) == 1, f"{ref} defines the unit-phase table in {table}, not in one file"
    hooks = unit_phase_hooks(show(table[0].removeprefix(f"{ref}:")) or "")
    assert hooks, f"no phase hook read from {table[0]}"
    return {m: t for m, t in texts.items() if t is not None}, hooks


def plan_counts(sources: dict[str, str], hooks: list[str], backends: list[tuple[str, str]] = ()) -> dict[str, int]:
    """The number of tests the planner names per module of `sources`."""
    counts: dict[str, int] = {}
    for module, _, _ in scan_tests(sources, hooks, backends):
        counts[module] = counts.get(module, 0) + 1
    return counts


def lib_live_tests() -> set[str]:
    """Bare names of the ignored tests under src/ that need a service: every `#[ignore = ..]` fn but a measurement."""
    return {name for f in sorted(p for d in ("src", "crates") for p in (ROOT / d).rglob("*.rs")) for reason, name in IGNORED_TEST.findall(f.read_text())
            if reason and not reason.startswith("measurement")}


def part_tests(part: str, table: list[tuple[str, str, str]] | None = None) -> set[str]:
    """Bare names of the live tests the place `part` (hosted, replicas or devbox) runs."""
    return {name for _, name, place in (live_test_table() if table is None else table) if place == part}


def _strings(node: ast.AST, consts: dict[str, set[str]]) -> set[str]:
    """Every string literal under `node`, with a bare name replaced by the strings of the constant it names."""
    out: set[str] = set()
    for n in ast.walk(node):
        if isinstance(n, ast.Constant) and isinstance(n.value, str):
            out.add(n.value)
        elif isinstance(n, ast.Name) and n.id in consts:
            out |= consts[n.id]
    return out


@functools.cache
def _harness_trees() -> dict[str, ast.Module]:
    """file name -> syntax tree of every harness module on disk but this one, parsed once per process."""
    return {f.name: ast.parse(f.read_text()) for f in sorted(ROOT.joinpath("dev", "release_oracle").glob("*.py")) if f.name != "live_modules.py"}


def _parsed(sources: dict[str, str] | None) -> dict[str, ast.Module]:
    """The syntax trees of `sources`, or of the harness modules on disk when None."""
    return _harness_trees() if sources is None else {name: ast.parse(text) for name, text in sources.items()}


def _consts(trees: dict[str, ast.Module]) -> dict[str, set[str]]:
    """The strings of every module-level constant of `trees`, by name."""
    consts: dict[str, set[str]] = {}
    for tree in trees.values():
        for n in tree.body:
            if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
                consts.setdefault(n.targets[0].id, set()).update(_strings(n.value, {}))
    return consts


def _built(name: str, assigned: dict[str, ast.expr]) -> bool:
    """Whether module constant `name` holds a formatted string, itself or through a constant it names, or starts as an empty list that later calls fill."""
    return name in assigned and any(isinstance(n, ast.JoinedStr) or isinstance(n, ast.List) and not n.elts or isinstance(n, ast.Name) and n.id != name and _built(n.id, assigned) for n in ast.walk(assigned[name]))


@functools.cache
def _harness_consts() -> dict[str, set[str]]:
    """`_consts` of the harness modules on disk, with the values of every built constant a registrar call names, read from its imported module; once per process."""
    consts = _consts(_harness_trees())
    for file, tree in _harness_trees().items():
        assigned = {t.id: n.value for n in tree.body if isinstance(n, (ast.Assign, ast.AnnAssign)) and n.value
                    for t in (n.targets if isinstance(n, ast.Assign) else [n.target]) if isinstance(t, ast.Name)}
        for name in {n.id for call in _registrar_calls(tree) for n in ast.walk(call) if isinstance(n, ast.Name)}:
            if _built(name, assigned):
                consts.setdefault(name, set()).update(_held(getattr(importlib.import_module(f"{__package__}.{Path(file).stem}"), name)))
    return consts


def _held(value: object) -> set[str]:
    """Every string a built constant holds, in its keys, values and items."""
    if isinstance(value, str):
        return {value}
    if isinstance(value, dict):
        return _held([*value, *value.values()])
    return set().union(*map(_held, value)) if isinstance(value, (list, tuple, set, frozenset)) else set()


def _call_name(f: ast.expr) -> str:
    """The bare name of what a call calls."""
    return f.id if isinstance(f, ast.Name) else f.attr if isinstance(f, ast.Attribute) else ""


def _registrar_calls(node: ast.AST) -> list[ast.Call]:
    """Every call under `node` that registers live tests or modules as run."""
    return [n for n in ast.walk(node) if isinstance(n, ast.Call) and (
        _call_name(n.func) in REGISTRARS or isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name) and n.func.value.id in ("RAN_LIVE_TESTS", "RAN_LIVE_MODULES"))]


def _registered(node: ast.AST, consts: dict[str, set[str]]) -> set[str]:
    """Every string an argument of a registrar call under `node` carries, a bare name read as the strings of its module constant."""
    return set().union(*(_strings(call, consts) for call in _registrar_calls(node)))


def _registrar_strings(trees: dict[str, ast.Module], consts: dict[str, set[str]]) -> frozenset[str]:
    """`_registered` over every tree of `trees`."""
    return frozenset().union(*(_registered(tree, consts) for tree in trees.values()))


def stage_strings(file: str, function: str, sources: dict[str, str] | None = None) -> tuple[set[str], set[str]]:
    """(registrar strings, pool test filters) of `function` of harness module `file` and of the functions of that module it names."""
    trees = _parsed(sources)
    consts = _harness_consts() if sources is None else _consts(trees)
    defs = {n.name: n for n in trees[file].body if isinstance(n, ast.FunctionDef)} if file in trees else {}
    todo, seen = [function], set()
    named: set[str] = set()
    filters: set[str] = set()
    while todo:
        name = todo.pop()
        if name in seen or name not in defs:
            continue
        seen.add(name)
        named |= _registered(defs[name], consts)
        for n in ast.walk(defs[name]):
            if isinstance(n, ast.Call) and _call_name(n.func) == "_run_pool_module":
                filters |= {k.value.value for k in n.keywords if k.arg == "test_filter" and isinstance(k.value, ast.Constant)}
        todo += [n.id for n in ast.walk(defs[name]) if isinstance(n, ast.Name) and n.id in defs]
    return named, filters


def stage_rows(file: str, function: str) -> set[tuple[str, str]]:
    """(module, test) of every live test the stage `function` of `file` runs: its whole modules' hosted tests, its named tests and its pool filters' matches."""
    named, filters = stage_strings(file, function)
    modules = {m for m in live_suite_modules() if m in named}
    return {(m, n) for m, n, place in live_test_table()
            if (m in modules and place == HOSTED) or n in named or any(f in f"{m}::{n}" for f in filters)}


@functools.cache
def _harness_registrar_strings() -> frozenset[str]:
    """`_registrar_strings` of the harness modules on disk, read once per process."""
    return _registrar_strings(_harness_trees(), _harness_consts())


def dedicated_live(sources: dict[str, str] | None = None) -> tuple[set[str], set[str]]:
    """(modules, tests) the gate's dedicated stages run, read from the harness's own calls to the registrars: a string an argument carries that names a live module or test."""
    named = _harness_registrar_strings() if sources is None else _registrar_strings(_parsed(sources), _consts(_parsed(sources)))
    modules = {m for m in live_suite_modules() if m in named}
    tests = {name for _, name, _ in live_test_table() if name in named}
    return modules, tests


def dedicated_expr(modules: list[str]) -> str:
    """The nextest filter of a dedicated stage over whole `modules`: their hosted tests only, the devbox ones being the devbox part's."""
    return part_filter(" | ".join(f"test(/^{m}::/)" for m in modules), HOSTED, live_test_table())


def dedicated_stage_problems(sources: dict[str, str] | None = None) -> list[str]:
    """A stage that runs whole live modules (a `_run_live_modules` call with no `expr`) and is not placed in the hosted half: it filters its modules to the hosted tests, so another half would leave them to no one."""
    mods = set(live_suite_modules())
    out = []
    for name, tree in _parsed(sources).items():
        for n in ast.walk(tree):
            if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "_run_live_modules") or any(k.arg == "expr" for k in n.keywords):
                continue
            label = n.args[2].value if len(n.args) > 2 and isinstance(n.args[2], ast.Constant) else None
            named = sorted(mods & _strings(n.args[4], {})) if len(n.args) > 4 else []
            if named and STAGE_HALF.get(label) != HOSTED:
                out.append(f"{name}: stage {label!r} runs {named} whole and is not placed in the hosted half")
    return out


def verify_registry_covered(led: Ledger) -> None:
    """A test or module a stage registered at run time that `dedicated_live` did not read from source is a FAIL: the static set is what the other half and the live slices subtract."""
    modules, tests = dedicated_live()
    missed = sorted((set(RAN_LIVE_TESTS) - tests) | (set(RAN_LIVE_MODULES) - modules))
    if missed:
        led.failed("-", "-", "live_registry", "-", f"live registry: {len(missed)} registration(s) the static dedicated set does not hold: {', '.join(missed[:8])}",
                   "static dedicated set incomplete")
        return
    led.passed("-", "-", "live_registry", "-", f"live registry: {len(RAN_LIVE_TESTS)} test(s) and {len(RAN_LIVE_MODULES)} module(s) registered, all held by the static dedicated set")


def grade_listing(led: Ledger, table: list[tuple[str, str, str]]) -> None:
    """The planned table equals nextest's ignored listing of live_suite: a test the planner does not read is run by no part, which no other check sees."""
    try:
        bad = live_listing_problems(table)
    except RuntimeError as e:
        led.failed("-", "-", "live_listing", "-", f"live listing: {e}", "nextest list failed")
        return
    if bad:
        led.failed("-", "-", "live_listing", "-", f"live listing: {' | '.join(bad)}", "plan differs from nextest listing")
        return
    led.passed("-", "-", "live_listing", "-", f"live listing: {len(table)} planned live test(s) equal nextest's ignored listing")


def derived_filter(modules: list[str], ran_modules: set[str], ran_tests: set[str],
                   owners: frozenset[str] = frozenset()) -> tuple[list[str], str]:
    """The modules left to run and the nextest filter over them, minus tests already run and, under `owners`, tests named for another engine."""
    left = [m for m in modules if m not in EXCLUDED and m not in ran_modules]
    expr = live_owners.narrow_foreign(f"test(/^({'|'.join(left)})::/)", left, set(owners))
    if ran_tests:
        names = "|".join(sorted(re.escape(t) for t in ran_tests))
        expr = f"({expr}) - test(/::({names})$/)"
    return left, expr


def live_modules_env(state: str) -> tuple[dict[str, str], tuple[str, dict[str, str]] | None]:
    """The env this stage gives every Rig cell under the gate's Postgres state `state` (or ""), and the leg a self-skip naming RIVET_GATE_STATE_URL runs again under; seeded recall runs its cells in the same."""
    # A warehouse project and bucket for the cloud tests, a Postgres state URL for the ones that share
    # one, and NO ambient RIVET_STATE_URL, which would move every SQLite-reading test onto Postgres
    # (the batch_resume lesson).
    env = {"RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": "", "RIVET_TEST_STATE_URL": state}
    # A test that grades the Postgres state alone says so by its self-skip; it runs again on the gate's.
    again = ("RIVET_GATE_STATE_URL", {"RIVET_STATE_URL": state, "RIVET_GATE_STATE_URL": state}) if on_a_server(state) else None
    return env, again


def part_filter(expr: str, part: str, table: list[tuple[str, str, str]]) -> str:
    """`expr` narrowed to the tests `part` runs: the devbox and the replicas part keep their own tests, the hosted part drops both."""
    names = "|".join(re.escape(n) for p in ((DEVBOX, REPLICAS) if part == HOSTED else (part,)) for n in sorted(part_tests(p, table)))
    return f"({expr}) - test(/::({names})$/)" if part == HOSTED else f"({expr}) & test(/::({names})$/)"


def part_plan(table: list[tuple[str, str, str]], modules: list[str], part: str, gone: set[str], dedicated_modules: set[str],
              shard: tuple[int, int] | None = None, costs: module_minutes.Table | None = None) -> dict[str, list[str]]:
    """The tests each of `modules` runs in `part`, minus the tests in `gone` and, in the hosted part, the dedicated modules (their hosted tests run in their own stage; their other tests stay in their part); under `shard` (i, n) the i-th slice of those modules only, cut by measured minutes."""
    own = part_tests(part, table)
    skipped_modules = dedicated_modules if part == HOSTED else set()
    plan = {m: sorted(name for mod, name, _ in table if mod == m and name in own and name not in gone) for m in modules if m not in skipped_modules}
    plan = {m: names for m, names in plan.items() if names}
    if shard is not None:
        costs = costs or module_minutes.load()
        weights = {m: module_minutes.module_cost(costs, m, len(names)) for m, names in plan.items()}
        keep = slice_modules(weights, shard[1], {m for m in plan if module_minutes.measured(costs, m)})[shard[0] - 1]
        plan = {m: plan[m] for m in keep}
    return plan


def coverage_problems(table: list[tuple[str, str, str]], modules: list[str], dedicated_modules: set[str], dedicated_tests: set[str], slices: int) -> list[str]:
    """Live tests that run in no place or in two: a dedicated test or a hosted test of a dedicated module must run in no live part, every other one in exactly one of the devbox part, the replicas part and the hosted slices."""
    runs: dict[tuple[str, str], int] = {}
    plans = [part_plan(table, modules, p, set(dedicated_tests), dedicated_modules) for p in (DEVBOX, REPLICAS)] + [
        part_plan(table, modules, HOSTED, set(dedicated_tests), dedicated_modules, (i, slices)) for i in range(1, slices + 1)]
    for plan in plans:
        for m, names in plan.items():
            for n in names:
                runs[(m, n)] = runs.get((m, n), 0) + 1
    out = []
    for mod, name, place in table:
        if mod not in modules:
            continue
        want = 0 if name in dedicated_tests or (mod in dedicated_modules and place == HOSTED) else 1
        if runs.get((mod, name), 0) != want:
            out.append(f"{mod}::{name} runs {runs.get((mod, name), 0)} time(s) in the live parts, wants {want}")
    return out


#: 2026-11-16: wall-time budget of a hosted slice, 70 min of total_min; the old count-based cut predicts 77 and 74; raised 50 to 70 on the re-measured basis (run 43775080610: slices of 67 and 72 min ran). Not a runner-survival bound: the build starves the runner of memory (runs 43633356678, 43820913848).
SLICE_CEILING_MIN = 70


def plan_cost(plan: dict[str, list[str]], costs: module_minutes.Table) -> float:
    """The test-minutes of the modules of one slice plan."""
    return sum(module_minutes.module_cost(costs, m, len(names)) for m, names in plan.items())


def hosted_slice_plans(slices: int, costs: module_minutes.Table | None = None) -> list[dict[str, list[str]]]:
    """The tests each live slice 1..`slices` runs, planned exactly as `verify_live_modules` plans a slice of an unnarrowed run."""
    modules = [m for m in live_suite_modules() if m not in EXCLUDED]
    run = select_modules([], modules, live_owners.module_owners(), []).run
    dedicated_modules, dedicated_tests = dedicated_live()
    return [part_plan(live_test_table(), list(run), HOSTED, set(dedicated_tests), set(dedicated_modules), (i, slices), costs) for i in range(1, slices + 1)]


def slice_budget_problems(plans: list[dict[str, list[str]]], ceiling: float = SLICE_CEILING_MIN, costs: module_minutes.Table | None = None) -> list[str]:
    """One line per slice whose estimated minutes exceed `ceiling`: the planner refuses to start a slice a runner is not known to survive."""
    costs = costs or module_minutes.load()
    out = []
    for i, plan in enumerate(plans, 1):
        if (m := module_minutes.slice_minutes(costs, plan_cost(plan, costs))) > ceiling:
            out.append(f"live slice {i}/{len(plans)}: {sum(len(v) for v in plan.values())} tests in {len(plan)} modules estimate {m:.0f} min, over the {ceiling:.0f} min ceiling; raise LIVE_SLICES in gate-hosted.yml")
    return out


def plan_matrix(slices: int) -> str:
    """The gate-hosted matrix JSON for slices 0..`slices` with the runner image and the stand stack of each, or a SystemExit naming every live slice over the ceiling."""
    import json

    plans = hosted_slice_plans(live_slices(slices))
    costs = module_minutes.load()
    for i, plan in enumerate(plans, 1):
        tests = sum(len(v) for v in plan.values())
        unmeasured = sum(not module_minutes.measured(costs, m) for m in plan)
        print(f"live slice {i}/{len(plans)}: {tests} tests, {len(plan)} modules ({unmeasured} unmeasured), ~{module_minutes.slice_minutes(costs, plan_cost(plan, costs)):.0f} min", file=sys.stderr)
    if bad := slice_budget_problems(plans):
        raise SystemExit("\n".join(bad))
    return json.dumps({"include": [{"slice": i, "stack": slice_stack(i, slices), "runner": slice_runner(i, slices)} for i in range(slices + 1)]})


@dataclass(frozen=True)
class LiveSelection:
    """What the live-modules stage of one part runs: the engine selection, each module's tests, the modules left and the nextest filter over them."""

    sel: Selection
    plan: dict[str, list[str]]
    left: list[str]
    expr: str


def live_selection(engines: list[str], part: str, shard: tuple[int, int] | None = None) -> LiveSelection:
    """The live-modules stage of `part`, computed once for the run and for the stand preflight."""
    modules = [m for m in live_suite_modules() if m not in EXCLUDED]
    sel = select_modules(engines, modules, live_owners.module_owners(), cfg("engines").split())
    table = live_test_table()
    dedicated_modules, dedicated_tests = dedicated_live()
    gone = set(RAN_LIVE_TESTS) | dedicated_tests
    ran_modules = dedicated_modules | set(RAN_LIVE_MODULES) if part == HOSTED else set()
    plan = part_plan(table, list(sel.run), part, gone, ran_modules, shard)
    left, expr = derived_filter(list(plan), ran_modules, gone, frozenset(sel.engines))
    return LiveSelection(sel, plan, left, part_filter(expr, part, table))


def live_threads(part: str) -> int | None:
    """How many tests of `part` run at once: two per core in the devbox half, whose tests wait on a warehouse; nextest's own one per core elsewhere."""
    return 2 * (os.cpu_count() or 1) if part == DEVBOX else None


def verify_live_modules(led: Ledger, engines: list[str] | None = None, part: str = HOSTED, shard: tuple[int, int] | None = None) -> None:
    """Run the live_suite modules and tests no dedicated cell ran and `part` (hosted, replicas or devbox) can run, those of `engines` only when named and of slice `shard` (i, n) only when given; one ledger row per test."""
    grade_listing(led, live_test_table())
    picked = live_selection(engines or [], part, shard)
    sel, plan, left, expr = picked.sel, picked.plan, picked.left, picked.expr
    owners = frozenset(sel.engines)
    run_modules = list(plan)
    if sel.narrowed:
        led.skip(sel.line())
        for e, mods in sel.left_out.items():
            led.skipped(e, "-", "live modules", "-", f"--engines {','.join(sel.engines)}: {len(mods)} {e} live module(s) not run",
                        cause=SkipCause.REDUCED)
    label = "live modules" if part == HOSTED else f"live modules {part}"
    if not run_modules:
        led.skipped("-", "-", label, "-", f"{label}: no live test left for this part and slice", cause=SkipCause.DESIGN)
        return
    excl = [n for n in exclusive_tests(set(run_modules)) if n in {t for names in plan.values() for t in names}]
    env, again = live_modules_env(os.environ.get("RIVET_CDC_STATE_URL") or os.environ.get("RIVET_GATE_STATE_URL") or "")
    _run_live_modules(led, "live" if part == HOSTED else f"live_{part}", label,
                      f"every other live_suite module ({len(left)}), derived from tests/live_suite.rs",
                      left, env=env, again=again, keep=True, register=False, threads=live_threads(part),
                      expr=f"({expr}) - test(/::({'|'.join(excl)})$/)" if excl else expr)
    if excl:
        _run_live_modules(led, "live_modules" if part == HOSTED else f"live_{part}_excl", f"{label} (exclusive)",
                          f"tests that need the stand to themselves ({len(excl)}), one at a time",
                          left, env={**env, **EXCLUSIVE_ENV}, threads=1, again=again, keep=True, register=False,
                          expr=live_owners.narrow_foreign("(" + " | ".join(f"test(/::{n}$/)" for n in excl) + ")", left, set(owners)))


def _slices_by_minutes_self_test() -> None:
    """Slices are cut by measured minutes: two heavy modules with few tests part, a test added elsewhere or an unmeasured module moves no measured module, and a slice over the ceiling is refused."""
    shape = {"light_a": 30, "light_b": 20, "slow_1": 2, "slow_2": 2}
    table = [(m, f"{m}_t{i}", HOSTED) for m, n in shape.items() for i in range(n)]
    costs = module_minutes.Table({"light_a": (30, 3.0), "light_b": (20, 2.0), "slow_1": (2, 60.0), "slow_2": (2, 60.0)}, 30.0, 0.3, 15.0)

    def cut(tab: list[tuple[str, str, str]], c: module_minutes.Table, n: int) -> list[dict[str, list[str]]]:
        """Every slice of `tab` under `c`."""
        mods = sorted({m for m, _, _ in tab})
        return [part_plan(tab, mods, HOSTED, set(), set(), (i, n), c) for i in range(1, n + 1)]

    base = cut(table, costs, 2)
    assert not any({"slow_1", "slow_2"} <= set(p) for p in base), f"two modules of 60 minutes each share a slice: {[sorted(p) for p in base]}"
    assert base == cut(table, costs, 2), "the slices are not deterministic"
    ten = module_minutes.Table({f"m{i}": (10, 5.0 + i * 0.1) for i in range(12)}, 30.0, 0.3, 15.0)
    ten_table = [(m, f"{m}_t{i}", HOSTED) for m in ten.modules for i in range(10)]
    before = cut(ten_table, ten, 3)
    for m in ten.modules:
        grown = [*ten_table, (m, f"{m}_extra", HOSTED)]
        assert [sorted(p) for p in cut(grown, ten, 3)] == [sorted(p) for p in before], f"a test added to {m} moved modules between slices"
    unseen = [*ten_table, *[("zz_new", f"z{i}", HOSTED) for i in range(40)]]
    placed = cut(unseen, ten, 3)
    assert [sorted(set(p) - {"zz_new"}) for p in placed] == [sorted(p) for p in before], "an unmeasured module moved a measured one"
    assert any("zz_new" in p for p in placed), "an unmeasured module is in no slice"
    heavy = [{"m": ["t"] * 100}]
    assert slice_budget_problems(heavy, 1000.0, ten) == [] and len(slice_budget_problems(heavy, 1.0, ten)) == 1, "the ceiling is not read"
    over = module_minutes.Table({"m": (100, 200.0)}, 30.0, 0.3, 15.0)
    assert len(slice_budget_problems([{"m": ["t"] * 100}, {"x": ["t"]}], 70.0, over)) == 1, "a slice over the ceiling is not refused alone"


def _plan_pin_self_test(sources: dict[str, str], real: list[tuple[str, str, str]]) -> None:
    """A module of generated cells is planned, a module the planner reads nothing of is named, and no module the base plans tests for drops to none at the head."""
    hooks = unit_phase_hooks((ROOT / PHASE_TABLE).read_text())
    assert hooks, "no phase hook read from the unit-phase table"
    gen = 'cells! {\n    body: c, engine: E;\n    Postgres => "live: stand" [postgres: Postgres];\n    #[cfg(feature = "x")]\n    Mongo => "live: mongo" [mongo: K, mongo_single: S];\n}\n'
    cells = scan_tests({"g": gen}, ["a", "b"])
    assert sorted(n for _, _, n in cells) == sorted(f"{h}::{r}" for h in "ab" for r in ("postgres", "mongo", "mongo_single")), cells
    cells = scan_tests({"s": "state_cells!(fn a);\ncells!(fn b);\n"}, [], [("x", "why"), ("y", "why")])
    assert sorted(n for _, _, n in cells) == ["a::x", "a::y", "b::x", "b::y"], "a cells!(fn ..) body is planned once per backend"
    assert [label for label, _ in state_backends()] and all(reason for _, reason in state_backends()), "no state backend read from StateBackend::label"
    assert unplanned_modules({"g": gen}, []) == ["g"] and unplanned_modules({"g": gen}, [("g", "a::postgres", HOSTED)]) == [], "a module with no planned test is not named"
    assert plan_count_drops({"m": 3, "n": 2}, {"m": 3}, {"m", "n"}) == ["n: 2 planned test(s) at base, 0 at head"], "a module dropping to none is not named"
    assert not plan_count_drops({"m": 3}, {"m": 1}, {"m"}) and not plan_count_drops({"n": 2}, {}, {"m"}), "a shrunk or a removed module is named"
    shapes = {"m": '#[test]\nfn visible() {}\n#[cfg_attr(all(), ignore = "live: x")]\nfn hidden() {}\n#[ignore = "live: y"]\nfn plain() {}\n'}
    shape_table = [(m, n, HOSTED) for m, _, n in scan_tests(shapes, [])]
    bare: dict[str, set[str]] = {}
    assert [n for _, n, _ in shape_table] == ["plain"], shape_table
    assert len(listing_problems(shape_table, {"m::plain", "m::hidden"}, bare)) == 1, "an attribute shape the reader misses is not named by the nextest listing"
    assert len(listing_problems(shape_table, {"m::plain", "m::g::a"}, bare)) == 1 and len(listing_problems(shape_table, {"m::plain", "m::g::a", "m::hidden"}, bare)) == 1, "a third generator's cells are not named by the nextest listing"
    assert listing_problems(shape_table, {"m::plain"}, bare) == [] and len(listing_problems(shape_table, set(), bare)) == 1, "the listing pin is not exact"
    nested = inner_modules({"m": "mod g {\n    #[ignore = \"live: z\"]\n    fn plain() {}\n}\n"})
    assert nested == {"m": {"g"}} and listing_problems(shape_table, {"m::g::plain"}, nested) == [], "a test under a mod its module declares is not read"
    assert len(listing_problems(shape_table, {"m::g::plain"}, bare)) == 2, "a planned name satisfied by a test under an undeclared inner module"
    assert len(listing_problems(shape_table, {"m::plain", "m::g::plain"}, bare)) == 1, "an unplanned same-name test under an undeclared module is not named"
    base = git_live_sources(BASE_REF)
    if base is None:
        assert not os.environ.get(PLAN_PIN_BASE_ENV), f"{BASE_REF} does not resolve under {PLAN_PIN_BASE_ENV}: the checkout is too shallow to compare the base-versus-head plan counts, which then guard nothing"
        print(f"live plan pin: {BASE_REF} does not resolve here, the base-versus-head plan counts were NOT compared", file=sys.stderr)
        return
    base_counts = plan_counts(*base, state_backends())
    drops = plan_count_drops(base_counts, plan_counts(sources, hooks, state_backends()), sources)
    assert not drops, f"module(s) planned at {BASE_REF} the gate no longer plans: {drops}"
    print(f"live plan pin: compared {len(base_counts)} module(s) planned at {BASE_REF} with the head's plan, none dropped", file=sys.stderr)


def self_test() -> None:
    """With fake owners and no stand: `--engines mysql` runs the mysql and engine-less modules only, no selector runs all, a bad name or an ownerless module is an error."""
    import contextlib
    from unittest import mock

    known = list(live_owners.SOURCE_ENGINES)
    owners = {**{f"{e}_a": {e} for e in known}, "my_b": {"mysql", "bigquery"}, "mix": {"postgres", "mysql"}, "cloud": {"snowflake"}, "plain": set()}
    mods = sorted(owners)
    one = select_modules(["mysql"], mods, owners, known)
    assert one.run == ("cloud", "mix", "my_b", "mysql_a", "plain") and one.engineless == ("cloud", "plain"), one
    assert one.left_out == {e: (f"{e}_a",) for e in known if e != "mysql"}, one.left_out
    both = select_modules(["mysql", "mssql"], mods, owners, known)
    assert "mssql_a" in both.run and "postgres_a" not in both.run and set(both.left_out) == set(known) - {"mysql", "mssql"}, both
    every = select_modules([], mods, owners, known)
    assert every.run == tuple(mods) and every.left_out == {} and not every.narrowed, every
    for bad, why in ((lambda: select_modules(["mysq"], mods, owners, known), "unknown engine"),
                     (lambda: select_modules([], [*mods, "ghost"], owners, known), "module without an owner entry")):
        try:
            bad()
        except ValueError:
            continue
        raise AssertionError(f"{why} was accepted")
    gate_engines = cfg("engines").split()
    assert set(gate_engines) <= set(live_owners.SOURCE_ENGINES), f"a gate engine no live module can be tied to: {gate_engines}"

    table = [(m, f"{m}_t{i}", HOSTED) for m in mods for i in (1, 2)] + [("cloud", "cloud_bq", DEVBOX)]

    def stage(engines: list[str] | None, part: str = HOSTED, shard: tuple[int, int] | None = None) -> tuple[list[str], str, list]:
        """Run verify_live_modules over the fake owners; return the modules handed to nextest, the report line and the ledger rows."""
        seen: list[list[str]] = []
        led = Ledger(colour=False)
        led._buf = []
        with contextlib.ExitStack() as st:
            st.enter_context(mock.patch.object(live_owners, "module_owners", lambda: owners))
            st.enter_context(mock.patch.object(live_owners, "kept_by_body", lambda *a: []))
            st.enter_context(mock.patch(f"{__name__}.live_suite_modules", lambda: mods))
            st.enter_context(mock.patch(f"{__name__}.cfg", lambda *q: " ".join(known)))
            st.enter_context(mock.patch(f"{__name__}.exclusive_tests", lambda modules=None: []))
            st.enter_context(mock.patch(f"{__name__}.live_test_table", lambda: table))
            st.enter_context(mock.patch(f"{__name__}.grade_listing", lambda led, table: None))
            st.enter_context(mock.patch(f"{__name__}.dedicated_live", lambda: (set(), set())))
            st.enter_context(mock.patch(f"{__name__}._run_live_modules", lambda led, s, label, phase, left, **k: seen.append(list(left))))
            verify_live_modules(led, engines, part, shard)
        return (seen[0] if seen else []), "\n".join(led._buf), led.cells

    for listed, red in (({f"{m}::{n}" for m, n, _ in table}, False), ({f"{m}::{n}" for m, n, _ in table[1:]}, True), ({*(f"{m}::{n}" for m, n, _ in table), "postgres_a::stray"}, True)):
        led = Ledger(colour=False)
        with mock.patch(f"{__name__}.listed_live_tests", lambda: listed):
            grade_listing(led, table)
        assert led.red is red and len(led.cells) == 1, f"the nextest listing pin graded {len(listed)} listed tests {'green' if led.red is False else 'red'} wrongly"
    ran, said, cells = stage(["mysql"])
    assert ran == list(one.run), ran
    for e in one.left_out:
        assert e in said, f"the narrowed run does not print that {e} is excluded: {said}"
    assert "cloud, plain" in said and "RUN under any selection" in said and "not a gate verdict" in said, said
    assert sorted(c.engine for c in cells if c.cause == SkipCause.REDUCED) == sorted(one.left_out), cells
    assert select_modules(["mysql"], ["mysql_a"], owners, known).line().endswith("none"), "an empty engine-less set is said, not left blank"
    ran, said, cells = stage(None)
    assert ran == mods and "NARROWED" not in said and not cells, (ran, said)
    dev_ran, _, _ = stage(None, DEVBOX)
    assert dev_ran == ["cloud"], f"the devbox part runs the module with a credentials test and nothing else: {dev_ran}"
    cut = [stage(None, HOSTED, (i, 3))[0] for i in (1, 2, 3)]
    assert sorted(m for c in cut for m in c) == mods and sum(map(len, cut)) == len(mods), f"the slices do not partition the modules: {cut}"
    assert cut == [stage(None, HOSTED, (i, 3))[0] for i in (1, 2, 3)], "the slices are not deterministic"
    left, expr = derived_filter(["live_cdc", "live_mssql_variant"], set(), set(), frozenset({"mysql"}))
    assert left == ["live_cdc", "live_mssql_variant"] and "mssql" in expr and expr.startswith("(test(/^(live_cdc|"), expr
    assert derived_filter(["live_cdc"], set(), set())[1] == "test(/^(live_cdc)::/)", "no selector narrows no test"
    live_owners.self_test()
    real = live_test_table()
    sources = live_sources()
    marked = sum(len(IGNORE_ATTR.findall(text)) for text in sources.values())
    literal = sum(len(IGNORED_TEST.findall(text)) for text in sources.values())
    assert literal == marked, f"{marked - literal} ignored live test(s) the reason scan does not read: the hosted/devbox split would lose them"
    assert not unplanned_modules(sources, real), f"live module(s) with an #[ignore] and no planned test, which the gate never runs: {unplanned_modules(sources, real)}"
    _plan_pin_self_test(sources, real)
    placed = [part_tests(p, real) for p in (HOSTED, REPLICAS, DEVBOX)]
    assert all(placed) and set().union(*placed) == {n for _, n, _ in real} and sum(map(len, placed)) == len(set().union(*placed)), "a live test runs in no part or in two, or a part is empty"
    derived = _need_map()
    carried = set().union(*derived.values())
    strays = sorted(n for m, n, place in real if place != DEVBOX and any(NEED_HALF[v] == DEVBOX for v in derived.get((m, n), ())))
    assert not strays, f"{len(strays)} live test(s) carry a need only the devbox half meets and run elsewhere: {strays[:5]}"
    assert carried == set(NEED_HALF), f"a Need variant no live test carries, or one the scanner does not read: {sorted(carried ^ set(NEED_HALF))}"
    assert needs_problems(live_needs.need_variants()) == [] and len(needs_problems([*live_needs.need_variants(), "Ghost"])) == 1 and len(needs_problems([])) == len(NEED_HALF), "the Need placement guard does not name an unplaced or a stale variant"
    live_needs.self_test()
    assert dedicated_stage_problems() == [], dedicated_stage_problems()
    audit = 'x = 1\n_run_live_modules(led, "a", "{}", "p", ["live_audit_suspects"]%s)\n'
    devbox_stage = next(n for n, h in STAGE_HALF.items() if h == DEVBOX)
    assert dedicated_stage_problems({"a.py": audit.replace("{}", "audit suspects") % ""}) == [], "a hosted stage over whole modules is refused"
    assert len(dedicated_stage_problems({"a.py": audit.replace("{}", devbox_stage) % ""})) == 1, "a devbox stage over whole modules goes unnoticed"
    assert dedicated_stage_problems({"a.py": audit.replace("{}", devbox_stage) % ", expr=E"}) == [], "a stage with its own filter is not a whole-module run"
    audit_devbox = sorted(n for m, n, place in real if m == "live_audit_suspects" and place == DEVBOX)
    assert audit_devbox, f"the audit stage's credential tests are not placed in the devbox half: {audit_devbox}"
    audit_expr = dedicated_expr(["live_audit_suspects"])
    assert all(n in audit_expr for n in audit_devbox) and audit_expr.count(" - test(") == 1, f"the audit stage's filter must drop its devbox tests: {audit_expr[:200]}"
    real_mods = [m for m in live_suite_modules() if m not in EXCLUDED]
    real_dedicated = dedicated_live()
    for n in (1, 3, 5):
        bad = coverage_problems(real, real_mods, *real_dedicated, n)
        assert not bad, f"{len(bad)} live test(s) run in no part or in two with {n} slice(s): {bad[:5]}"
    dedicated_m, dedicated_t = dedicated_live({"a.py": 'X = ("same_named_configs_share_a_postgres_state_cdc_cycle",)\nrun_rig_tests(led, "s", X)\nother("live_cdc")\n'})
    assert dedicated_t == {"same_named_configs_share_a_postgres_state_cdc_cycle"} and not dedicated_m, (dedicated_m, dedicated_t)
    assert dedicated_live({"a.py": 'RAN_LIVE_TESTS.add(T)\nT = "roast_pg_cdc_bounded_on_a_standby_fails_loud"\n'})[1] == {"roast_pg_cdc_bounded_on_a_standby_fails_loud"}, "a registration through a named constant is not read"
    real_dedicated_modules, real_dedicated_tests = dedicated_live()
    from . import cdc_schema_drift, clickhouse_load, init_delta, scenarios

    replicas = {test for _, _, test, _ in scenarios.REPLICA_CELLS}
    unread = sorted({*clickhouse_load.CELLS, *cdc_schema_drift.CELLS, *init_delta.CELLS, *replicas} - real_dedicated_tests)
    assert not unread, f"a stage registers a test the static dedicated set does not read: {unread}"
    held, ghost = sorted(real_dedicated_tests)[0], "a_test_no_source_names_registered_at_run_time"
    saved_tests, saved_modules = set(RAN_LIVE_TESTS), set(RAN_LIVE_MODULES)
    try:
        for ran, red in (({held}, False), ({held, ghost}, True)):
            RAN_LIVE_MODULES.clear()
            RAN_LIVE_TESTS.clear()
            RAN_LIVE_TESTS.update(ran)
            led = Ledger(colour=False)
            verify_registry_covered(led)
            assert led.red is red, f"registered {sorted(ran)}: the static dedicated set reads as {'complete' if not red else 'incomplete'} wrongly"
            assert len(led.cells) == 1, f"registered {sorted(ran)}: the stage recorded {len(led.cells)} ledger row(s), want exactly one whichever way it grades"
    finally:
        RAN_LIVE_TESTS.clear()
        RAN_LIVE_TESTS.update(saved_tests)
        RAN_LIVE_MODULES.clear()
        RAN_LIVE_MODULES.update(saved_modules)
    _slices_by_minutes_self_test()
    declared = int(re.search(r'^  LIVE_SLICES: "(\d+)"', (ROOT / ".github" / "workflows" / "gate-hosted.yml").read_text(), re.M)[1])
    module_minutes.self_test()
    refused = slice_budget_problems(hosted_slice_plans(live_slices(declared)))
    assert not refused, f"gate-hosted.yml declares LIVE_SLICES {declared} and the planner refuses its live slices: {refused}"
    print("self-test ok: --engines runs the named engines' live modules and the engine-less ones, prints the rest as excluded, and no selector runs all")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "plan":
        print(plan_matrix(int(sys.argv[2])))
    elif len(sys.argv) == 2 and sys.argv[1] == "listing":
        problems = live_listing_problems(live_test_table())
        print("\n".join(problems) or "live listing: the planned table equals nextest's ignored listing")
        raise SystemExit(1 if problems else 0)
    else:
        raise SystemExit("usage: python3 -m dev.release_oracle.live_modules plan N | listing")
