#!/usr/bin/env python3
"""Reads the cargo lanes and Python entries a repo runs from its workflows, the Makefile targets they reach and the exit status each keeps; a form it cannot read raises LaneError."""

from __future__ import annotations

import dataclasses
import itertools
import re
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path

import yaml

if __package__:
    from . import gha_if, lane_shell
    from .lane_shell import Cmd, LaneError, Shell
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import gha_if  # type: ignore[no-redef]
    import lane_shell  # type: ignore[no-redef]
    from lane_shell import Cmd, LaneError, Shell  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
ASSIGN = re.compile(r"^([A-Za-z_]\w*)=(.*)$", re.S)
EXPR = re.compile(r"\$\{\{\s*([^}]*?)\s*\}\}|\$\{([A-Za-z_]\w*)\}|\$([A-Za-z_]\w*)")
WRAPPERS = frozenset({"env", "time", "sudo", "nice"})
MENTIONS = re.compile(r"\bcargo\b|\bmake\b|\bnextest\b|\$\(MAKE\)|-m\s+dev\.|property_refusal_names_true_cause")
MAKE_FLAGS = frozenset({"-s", "--silent", "--quiet", "-k", "--keep-going", "-B", "--always-make", "-w", "--print-directory", "--no-print-directory"})
MAKE_CONTROL = frozenset({"SHELL", "MAKEFLAGS", "GNUMAKEFLAGS", "MAKEOVERRIDES", "MAKEFILES", ".SHELLFLAGS", ".IGNORE", ".ONESHELL", ".POSIX"})
MAKE_SETTINGS = re.compile(r"(?<![\w.$({])(\.IGNORE|\.ONESHELL|\.SHELLFLAGS|\.POSIX|SHELL|MAKEFLAGS|GNUMAKEFLAGS|MAKEOVERRIDES|MAKEFILES)\b|^\s*-?s?include\b")
EVENTS = frozenset({"push", "pull_request", "schedule", "merge_group"})
NESTED_CARGO = re.compile(r"\bcargo\b.*\b(test|nextest)\b", re.S)

KEEP_VALUE = frozenset({"--filterset", "--run-ignored", "--profile", "--test", "--bin", "--package", "--exclude", "-E", "-P", "-p"})
KEEP_BOOL = frozenset({"--lib", "--bins", "--tests", "--all-targets", "--workspace", "--all"})
DROP_BOOL = frozenset({"--release", "--no-fail-fast", "--fail-fast", "--no-capture", "--nocapture", "--locked", "--frozen", "--offline",
                       "--extract-overwrite", "-v", "--verbose", "--show-progress"})
DROP_VALUE = frozenset({"--retries", "--test-threads", "-j", "--jobs", "--build-jobs", "--archive-file", "--extract-to", "--workspace-remap",
                        "--target-dir-remap", "--binaries-metadata", "--cargo-metadata", "--failure-output", "--success-output", "--status-level",
                        "--final-status-level", "--message-format", "--color", "--junit-path"})
NOT_A_RUN = frozenset({"--no-run", "--list", "--doc"})
CARGO_GLOBAL_BOOL = frozenset({"-q", "--quiet", "-v", "-vv", "--verbose", "--locked", "--frozen", "--offline"})
CARGO_GLOBAL_VALUE = frozenset({"--color", "-Z", "--config"})
NEXTEST_NOT_RUN = frozenset({"list", "archive", "show-config", "self", "help", "--version"})
PARTITION = re.compile(r"^(count|hash):(\d+)/(\d+)$")
IGNORED_MODES = {"ignored-only": "ignored-only", "only": "ignored-only", "all": "all"}
ENTRY_MODULES = {"dev.release_oracle": "gate", "dev.seeded": "seeded", "dev.release_oracle.open_defects": "open_defects"}
REFUSAL_SCRIPT = "property_refusal_names_true_cause.py"
RECIPE_IGNORED = "a `-` recipe prefix ignores its exit status"


@dataclasses.dataclass(frozen=True)
class Origin:
    """The step a lane was found under, and why it is not known to run (None when it is)."""

    step: str
    problem: str | None = None
    pre_release: bool = False


@dataclasses.dataclass(frozen=True)
class Lane:
    """A command lane: where it lives, the `cargo nextest list` arguments that select what it runs, and the step it sits under."""

    label: str
    args: tuple[str, ...]
    origin: Origin


@dataclasses.dataclass(frozen=True)
class Entry:
    """A Python entry point a step starts: its kind (`gate`, `seeded`, `open_defects`, `refusal`) and its argv."""

    kind: str
    argv: tuple[str, ...]
    origin: Origin


@dataclasses.dataclass(frozen=True)
class MakeCall:
    """A `make` command: the targets it names and the `NAME=value` overrides it passes down."""

    target: str
    overrides: tuple[tuple[str, str], ...] = ()


@dataclasses.dataclass
class Scope:
    """What a script's words may be substituted from: shell variables (all values assigned), the job's matrix combination (None: unresolved), and env."""

    vars: dict[str, list[str]] = dataclasses.field(default_factory=dict)
    matrix: Mapping | None = dataclasses.field(default_factory=dict)
    env: Mapping[str, str] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class Found:
    """What the reachable commands give: the cargo lanes, the Python entries, and the partition values each lane step takes."""

    lanes: list[Lane] = dataclasses.field(default_factory=list)
    entries: list[Entry] = dataclasses.field(default_factory=list)
    partitions: dict[tuple[str, tuple[str, ...]], list[str]] = dataclasses.field(default_factory=dict)


def matrix_value(combo: Mapping, path: str) -> str | None:
    """The scalar `matrix.<path>` takes in one matrix combination (booleans as true/false), or None when it names none."""
    cur: object = combo
    for seg in path.split("."):
        if not isinstance(cur, Mapping) or seg not in cur:
            return None
        cur = cur[seg]
    if isinstance(cur, (Mapping, list)):
        return None
    return ("true" if cur else "false") if isinstance(cur, bool) else str(cur)


def expand(word: str, scope: Scope, depth: int = 0) -> list[str]:
    """Every value `word` can take: each `$NAME`, `${NAME}` and `${{ matrix.X }}` replaced by its values; one with none stays an `@unresolved(..)@` marker."""
    parts: list[list[str]] = []
    last = 0
    for m in EXPR.finditer(word):
        parts.append([word[last : m.start()]])
        expr, braced, bare = m.groups()
        name = braced or bare
        values: list[str] = []
        if expr and expr.startswith("matrix."):
            one = matrix_value(scope.matrix, expr[len("matrix.") :]) if scope.matrix is not None else None
            values = [] if one is None else [one]
        elif name and name in scope.vars:
            values = scope.vars[name]
        elif name and name in scope.env and depth < 4:
            values = expand(str(scope.env[name]), scope, depth + 1)
        parts.append(values or [f"@unresolved({m.group(0)})@"])
        last = m.end()
    parts.append([word[last:]])
    return ["".join(p) for p in itertools.product(*parts)]


def assignments(cmds: Sequence[Cmd], scope: Scope) -> None:
    """Record every `NAME=value` a script assigns (alone or after `export`) in `scope.vars`, all values of a name kept."""
    for cmd in cmds:
        if all(ASSIGN.match(w) for w in cmd.words):
            for w in cmd.words:
                m = ASSIGN.match(w)
                if m:
                    scope.vars.setdefault(m.group(1), [])
                    scope.vars[m.group(1)] += [v for v in expand(m.group(2), scope) if v not in scope.vars[m.group(1)]]


def split_flag(word: str) -> tuple[str, str | None]:
    """`--flag=value` as (flag, value); a word with no `=` as (word, None)."""
    if word.startswith("--") and "=" in word:
        flag, value = word.split("=", 1)
        return flag, value
    return word, None


def cargo_subcommand(rest: Sequence[str]) -> tuple[str, tuple[str, ...]]:
    """(subcommand, words after it) of the words after `cargo`: a `+toolchain` and the global flags are skipped."""
    i = 0
    while i < len(rest):
        w = rest[i]
        flag, inline = split_flag(w)
        if w.startswith("+") or w in CARGO_GLOBAL_BOOL:
            i += 1
        elif flag in CARGO_GLOBAL_VALUE:
            i += 1 if inline is not None else 2
        elif w.startswith("-"):
            raise LaneError(f"`cargo {w}` is a global flag this module does not read: add it to CARGO_GLOBAL_*")
        else:
            return w, tuple(rest[i + 1 :])
    return "", ()


def cargo_tail(words: Sequence[str]) -> tuple[str, ...] | None:
    """The words after `cargo` for one `cargo test` or `cargo nextest` command (behind env words, a wrapper or its `--`), else None; a shape that could run ignored tests and is not read raises LaneError."""
    runs_ignored = any("ignored" in w for w in words)
    if "cargo" not in words:
        if runs_ignored and any(" " in w and NESTED_CARGO.search(w) for w in words):
            raise LaneError(f"a cargo test or nextest run inside a shell string is not read: {' '.join(words)[:160]}")
        return None
    i = words.index("cargo")
    head = [w for w in words[:i] if not ASSIGN.match(w)]
    sub, after = cargo_subcommand(words[i + 1 :])
    names_tests = sub in ("test", "nextest") or any(w in ("test", "nextest") for w in after)
    if head and not (set(head) <= WRAPPERS or head[-1] == "--"):
        if names_tests and runs_ignored:
            raise LaneError(f"cargo {sub} behind an unknown wrapper: {' '.join(words[:i])}")
        return None
    if sub not in ("test", "nextest"):
        if names_tests and runs_ignored:
            raise LaneError(f"`cargo {sub}` next to test or nextest is not read: {' '.join(words[i:])[:160]}")
        return None
    return (sub, *after)


def selection_args(tail: Sequence[str], kind: str) -> tuple[list[str], list[str], str | None]:
    """(list args, libtest args after `--`, partition) of the words after `cargo nextest run` / `cargo test`; an unknown flag raises LaneError."""
    keep: list[str] = []
    libtest: list[str] = []
    partition: str | None = None
    after = False
    it = iter(tail)
    for w in it:
        if after:
            if w in ("--skip", "--test-threads"):
                value = next(it, "")
                libtest += [w, value] if w == "--skip" else []
            elif w in ("--ignored", "--include-ignored", "--exact"):
                libtest.append(w)
            elif w in ("--nocapture", "--show-output", "--quiet", "-q") or w.startswith("--test-threads="):
                continue
            elif w.startswith("-"):
                raise LaneError(f"`{kind}` libtest argument `{w}` is not one this module reads")
            else:
                libtest.append(w)
            continue
        flag, inline = split_flag(w)
        if w == "--":
            after = True
        elif flag in KEEP_VALUE or flag == "--partition" or flag in DROP_VALUE:
            value = inline if inline is not None else next(it, "")
            if flag in KEEP_VALUE:
                keep += [flag, value]
            elif flag == "--partition":
                partition = value
        elif flag in KEEP_BOOL:
            keep.append(flag)
        elif flag in DROP_BOOL:
            continue
        elif w.startswith("-"):
            raise LaneError(f"`{kind}` flag `{w}` is not one this module reads: add it to KEEP_*/DROP_* so its effect on the selection is known")
        else:
            libtest.append(w)
    return keep, libtest, partition


def drop_pair(words: Sequence[str], flag: str) -> list[str]:
    """`words` without every `flag value` pair."""
    out: list[str] = []
    skip = False
    for w in words:
        if skip:
            skip = False
        elif w == flag:
            skip = True
        else:
            out.append(w)
    return out


def lane_args(tail: Sequence[str], kind: str) -> tuple[tuple[str, ...], str | None] | None:
    """(`cargo nextest list` arguments, partition) for one `cargo nextest run` or `cargo test` command that selects ignored tests, else None (it runs none, or only doc tests)."""
    if NOT_A_RUN & set(tail):
        return None
    keep, libtest, partition = selection_args(tail, kind)
    flags = {"--ignored": "ignored-only", "--include-ignored": "all"}
    mode = next((flags[a] for a in libtest if a in flags), None)
    if kind == "cargo nextest run":
        mode = mode or next((IGNORED_MODES.get(keep[i + 1]) for i, k in enumerate(keep) if k == "--run-ignored"), None)
    libtest = [a for a in libtest if a not in flags]
    keep = drop_pair(keep, "--run-ignored")
    if mode is None:
        return None
    bad = next((k for k in keep + libtest if "@unresolved(" in k), None)
    if bad:
        raise LaneError(f"`{kind}` selection holds a value this module cannot resolve: {bad[:120]}")
    return (*keep, "--run-ignored", mode, *(["--", *libtest] if libtest else [])), partition


def partition_problem(values: Iterable[str]) -> str | None:
    """Why the partitions a lane takes over its matrix do not add up to the whole run, else None."""
    shaped = [PARTITION.match(v) for v in values]
    found = {(m.group(1), int(m.group(3)), int(m.group(2))) for m in shaped if m}
    modes = {(mode, n) for mode, n, _ in found}
    if len(modes) != 1 or len(found) != len(set(values)):
        return f"partition values {sorted(values)} are not one scheme"
    (mode, n), = modes
    missing = sorted(set(range(1, n + 1)) - {i for _, _, i in found})
    return f"partition {mode}:*/{n} lacks part(s) {missing}: the lane would not run the rest" if missing else None


def lane_of(variant: Sequence[str]) -> tuple[tuple[str, ...], str | None] | None:
    """(args, partition) of one expanded command when it is a cargo command selecting ignored tests, else None."""
    tail = cargo_tail(variant)
    if tail is None:
        return None
    kind = "cargo nextest run" if tail[:2] == ("nextest", "run") else "cargo test" if tail[:1] == ("test",) else None
    if kind is None:
        if tail[:1] == ("nextest",) and not (len(tail) > 1 and tail[1] in NEXTEST_NOT_RUN):
            raise LaneError(f"`cargo nextest {' '.join(tail[1:2])}` is not a form this module reads: {' '.join(variant)[:160]}")
        return None
    return lane_args(tail[2:] if kind == "cargo nextest run" else tail[1:], kind)


def make_calls(words: Sequence[str]) -> list[MakeCall] | None:
    """The `make` command's targets with the overrides it passes, or None when the command is not `make`; a flag outside MAKE_FLAGS and `-j` raises LaneError."""
    if not words or words[0] != "make":
        return None
    targets: list[str] = []
    overrides: list[tuple[str, str]] = []
    rest = list(words[1:])
    while rest:
        w = rest.pop(0)
        if w in ("-j", "--jobs"):
            if rest and rest[0].isdigit():
                rest.pop(0)
        elif re.fullmatch(r"-j\d+|--jobs=\d+", w) or w in MAKE_FLAGS:
            continue
        elif m := ASSIGN.match(w):
            if m.group(1) in MAKE_CONTROL:
                raise LaneError(f"make {m.group(1)}=...: a command-line setting that changes how recipes run or end: not read here")
            overrides.append((m.group(1), m.group(2)))
        elif w in ("-C", "-f", "--directory", "--file"):
            raise LaneError(f"make {w}: a Makefile other than the repo's is not read here")
        elif w.startswith("-"):
            raise LaneError(f"make {w}: a flag this module does not read (it may ignore errors, run another Makefile or run nothing): {' '.join(words)[:120]}")
        else:
            targets.append(w)
    return [MakeCall(t, tuple(overrides)) for t in targets]


def entry_of(words: Sequence[str]) -> tuple[str, tuple[str, ...]] | None:
    """(kind, argv) when the command starts a Python entry point the lanes read, else None."""
    for i, w in enumerate(words):
        if w == "-m" and i + 1 < len(words) and words[i + 1] in ENTRY_MODULES:
            return ENTRY_MODULES[words[i + 1]], tuple(words[i + 2 :])
        if w.endswith(REFUSAL_SCRIPT) and tuple(words[i + 1 : i + 2]) == ("live",):
            return "refusal", tuple(words[i + 1 :])
    return None


@dataclasses.dataclass
class Reading:
    """What one command gives: its lanes with their partitions, its Python entries and the make calls it makes."""

    lanes: list[tuple[tuple[str, ...], str | None]] = dataclasses.field(default_factory=list)
    entries: list[tuple[str, tuple[str, ...]]] = dataclasses.field(default_factory=list)
    makes: list[MakeCall] = dataclasses.field(default_factory=list)


def read_command(cmd: Cmd, scope: Scope) -> Reading:
    """The lanes, Python entries and make calls of one shell command, one per value its variables take."""
    out = Reading()
    for variant in itertools.product(*[expand(w, scope) for w in cmd.words]):
        calls = make_calls(variant)
        if calls is not None:
            out.makes += calls
        elif (entry := entry_of(variant)) is not None:
            out.entries.append(entry)
        elif (lane := lane_of(variant)) is not None:
            out.lanes.append(lane)
    return out


def with_problem(origin: Origin, problem: str | None) -> Origin:
    """`origin` with `problem` added to the reasons it is not known to run."""
    return origin if not problem or problem in (origin.problem or "") else dataclasses.replace(origin, problem="; ".join(p for p in (origin.problem, problem) if p))


def record(found: Found, reading: Reading, label: str, origin: Origin, problem: str | None) -> None:
    """Add one command's lanes and entries to `found` under `origin`, with `problem` (why its exit status is not kept) among the reasons it is not known to run."""
    origin = with_problem(origin, problem)
    for args, partition in reading.lanes:
        found.lanes.append(Lane(label, args, origin))
        if partition is not None:
            found.partitions.setdefault((origin.step, args), []).append(partition)
    for kind, argv in reading.entries:
        found.entries.append(Entry(kind, argv, origin))


@dataclasses.dataclass(frozen=True)
class Script:
    """One `run:` step in one matrix combination: its text, where it lives, what its words are substituted from, its shell, and whether it is known to run."""

    label: str
    text: str
    scope: Scope
    origin: Origin
    shell: Shell = lane_shell.STEP_SHELL


def events_of(doc: Mapping) -> list[object]:
    """The trigger events of a workflow (its `on:`, which YAML reads as `True`) that make a lane: push, pull_request, schedule and merge_group; a composite action has none: its event is unknown."""
    on = doc.get("on", doc.get(True))
    if on is None:
        return [gha_if.UNKNOWN]
    return [e for e in ([on] if isinstance(on, str) else list(on)) if e in EVENTS]


def combo_values(spec: object, resolve: Callable[[str], object]) -> list | None:
    """The values one matrix key takes: a list as it is, a scalar as itself, an expression through `resolve` (None when it cannot)."""
    if isinstance(spec, str) and "${{" in spec:
        spec = resolve(spec)
    if spec is None:
        return None
    return spec if isinstance(spec, list) else [spec]


def combos(matrix: object, resolve: Callable[[str], object]) -> list[dict] | None:
    """Every combination of a job's matrix, with `include` and `exclude` as GitHub applies them; None when the matrix is an expression nothing resolves."""
    if matrix is None:
        return [{}]
    if isinstance(matrix, str):
        matrix = resolve(matrix)
        if not isinstance(matrix, Mapping):
            return None
    base = {k: combo_values(v, resolve) for k, v in matrix.items() if k not in ("include", "exclude")}
    if any(v is None for v in base.values()):
        return None
    grid = [dict(zip(base, vals)) for vals in itertools.product(*base.values())] if base else []
    grid = [c for c in grid if not any(all(c.get(k) == v for k, v in ex.items()) for ex in matrix.get("exclude") or [])]
    for inc in matrix.get("include") or []:
        hits = [c for c in grid if all(c.get(k) == v for k, v in inc.items() if k in base)]
        if base and hits:
            for c in hits:
                c.update({k: v for k, v in inc.items() if k not in base})
        else:
            grid.append(dict(inc))
    return grid or [{}]


def condition_text(node: Mapping, key: str) -> str | None:
    """The text of the `if:` (or other condition key) of a job or step, or None when it has none."""
    return None if key not in node else gha_if.unwrap(node[key])


def lookup_in(combo: Mapping | None) -> Callable[[str], object]:
    """A matrix lookup for the evaluator: UNKNOWN when the matrix is unresolved, '' for a key the combination lacks."""
    def lookup(path: str) -> object:
        if combo is None:
            return gha_if.UNKNOWN
        cur: object = combo
        for seg in path.split("."):
            cur = cur.get(seg, "") if isinstance(cur, Mapping) else ""
        return cur
    return lookup


def standing(events: Sequence[object], job: Mapping, step: Mapping, combo: Mapping | None) -> tuple[bool, str | None]:
    """(runs at all, why it is not known to run): False when `if:` is False on every trigger; the problem names an `if:` or `continue-on-error` the run decides."""
    try:
        return standing_of(events, job, step, combo)
    except gha_if.ConditionError as e:
        raise LaneError(str(e)) from e


def standing_of(events: Sequence[object], job: Mapping, step: Mapping, combo: Mapping | None) -> tuple[bool, str | None]:
    """`standing` over the evaluator, which raises its own ConditionError."""
    lookup = lookup_in(combo)
    texts = [(name, t) for name, node in (("job if", job), ("if", step)) if (t := condition_text(node, "if")) is not None]
    results = []
    for event in events:
        values = [gha_if.evaluate(t, event, lookup) for _, t in texts]
        results.append(False if False in values else (True if all(v is True for v in values) else gha_if.UNKNOWN))
    if all(r is False for r in results):
        return False, None
    problems = []
    if not any(r is True for r in results):
        problems.append("; ".join(f"{name}: {t}" for name, t in texts))
    for name, node in (("job", job), ("step", step)):
        if (t := condition_text(node, "continue-on-error")) is not None:
            values = [gha_if.evaluate(t, e, lookup) for e, r in zip(events, results) if r is not False]
            if any(v is True for v in values):
                problems.append(f"{name} continue-on-error: {t}")
            elif any(v is gha_if.UNKNOWN for v in values):
                problems.append(f"{name} continue-on-error: {t} (decided at run time)")
    return True, "; ".join(problems) or None


def dead_jobs(jobs: Mapping[str, Mapping], events: Sequence[object]) -> set[str]:
    """The jobs that never run: an `if:` False on every trigger, or a `needs:` job that never runs while its own `if:` does not run after a skipped job on any trigger."""
    dead: set[str] = set()
    grew = True
    while grew:
        grew = False
        for job_id, job in jobs.items():
            text = condition_text(job, "if")
            needs = job.get("needs") or []
            own = text is not None and all(gha_if.evaluate(text, e, lookup_in({})) is False for e in events)
            rescued = text is not None and any(gha_if.runs_after_skipped(text, e, lookup_in({})) is not False for e in events)
            blocked = any(n in dead for n in ([needs] if isinstance(needs, str) else needs)) and not rescued
            if job_id not in dead and (not events or own or blocked):
                dead.add(job_id)
                grew = True
    return dead


Planner = Callable[[Sequence[str]], object]


def planned_slices(argv: Sequence[str]) -> object:
    """The gate-hosted matrix `live_modules plan N` prints."""
    from dev.release_oracle import live_modules

    if len(argv) != 2 or argv[0] != "plan" or not argv[1].isdigit():
        raise LaneError(f"live_modules {' '.join(argv)}: not `plan N`")
    return live_modules.matrix_of(int(argv[1]))


def planned_shards(argv: Sequence[str]) -> object:
    """The seeded-recall shards `dev.seeded.shards` prints, for the seeds `--seeds` names (every hosted seed when it is empty or unresolved)."""
    from dev.seeded import shards

    only: list[str] = []
    if "--seeds" in argv and "@unresolved(" not in argv[argv.index("--seeds") + 1 :][0]:
        only = [s for s in argv[argv.index("--seeds") + 1].split(",") if s]
    rows, devbox, live = shards.load()
    try:
        return shards.plan(rows, devbox, live, only)
    except SystemExit as e:
        raise LaneError(f"dev.seeded.shards: {e}") from e


PLANNERS: dict[tuple[str, str], Planner] = {
    ("dev.release_oracle.live_modules", "matrix"): planned_slices,
    ("dev.seeded.shards", "shards"): planned_shards,
}


def planner_resolver(doc: Mapping, env: Mapping[str, str]) -> Callable[[str], object]:
    """A resolver for `fromJSON(needs.JOB.outputs.KEY)` matrices: the planner step that writes the output is run in-process (None for any other expression)."""
    def resolve(expr: str) -> object:
        m = re.search(r"fromJSON\(\s*needs\.([\w\-]+)\.outputs\.([\w\-]+)\s*\)", expr)
        job = (doc.get("jobs") or {}).get(m.group(1)) if m else None
        out = ((job or {}).get("outputs") or {}).get(m.group(2)) if m else None
        src = re.search(r"steps\.([\w\-]+)\.outputs\.([\w\-]+)", str(out or ""))
        if not src:
            return None
        for step in job.get("steps") or []:
            if isinstance(step, Mapping) and step.get("id") == src.group(1) and "run" in step:
                scope = Scope(env={**(doc.get("env") or {}), **(step.get("env") or {})})
                for cmd in lane_shell.commands(str(step["run"])):
                    for variant in itertools.product(*[expand(w, scope) for w in cmd.words]):
                        for i, w in enumerate(variant):
                            planner = PLANNERS.get((variant[i + 1], src.group(2))) if w == "-m" and i + 1 < len(variant) else None
                            if planner:
                                return planner(variant[i + 2 :])
        return None
    return resolve


def workflow_scripts(root: Path = ROOT) -> list[Script]:
    """Every `run:` step of every workflow and composite action under .github, once per matrix combination it can run in; a step that never runs is left out."""
    out = []
    for path in sorted([*(root / ".github" / "workflows").glob("*.yml"), *(root / ".github" / "actions").glob("*/action.yml")]):
        doc = yaml.safe_load(path.read_text()) or {}
        jobs = doc.get("jobs") or {"action": {"steps": (doc.get("runs") or {}).get("steps", [])}}
        events = events_of(doc)
        try:
            dead = dead_jobs(jobs, events)
        except gha_if.ConditionError as e:
            raise LaneError(str(e)) from e
        for job_id, job in jobs.items():
            if job_id in dead:
                continue
            env_job = {**(doc.get("env") or {}), **(job.get("env") or {})}
            shell_default = ((job.get("defaults") or {}).get("run") or {}).get("shell") or ((doc.get("defaults") or {}).get("run") or {}).get("shell") or ""
            matrix = (job.get("strategy") or {}).get("matrix")
            grid = combos(matrix, planner_resolver(doc, doc.get("env") or {}))
            for i, step in enumerate(job.get("steps") or []):
                if not isinstance(step, Mapping) or "run" not in step or not MENTIONS.search(str(step["run"])):
                    continue
                name = f"{path.name}:{job_id}:{step.get('name') or f'step {i + 1}'}"
                for combo in grid if grid is not None else [None]:
                    runs, problem = standing(events, job, step, combo)
                    if runs:
                        scope = Scope(matrix=combo, env={**env_job, **(step.get("env") or {})})
                        out.append(Script(f"{path.name}:{job_id}", str(step["run"]), scope, Origin(name, problem), lane_shell.shell_of(str(step.get("shell") or shell_default))))
    return out


@dataclasses.dataclass
class Recipe:
    """A Makefile target: its prerequisites and recipe lines as written, each with whether a `-` prefix ignores its errors."""

    prereqs: str
    lines: list[tuple[str, bool]]


def make_vars(text: str) -> dict[str, str]:
    """The Makefile's `NAME = value` / `?=` / `:=` definitions (the first of a name wins, as `?=` does)."""
    out: dict[str, str] = {}
    for line in text.replace("\\\n", " ").splitlines():
        m = re.match(r"^([A-Za-z_]\w*)\s*[?:+]?=\s*(.*?)\s*(?:#.*)?$", line)
        if m and not line.startswith("\t"):
            out.setdefault(m.group(1), m.group(2))
    return out


def expand_make(line: str, vars_: Mapping[str, str], overrides: Mapping[str, str]) -> str:
    """`line` with `$(NAME)` / `${NAME}` replaced (a command-line override first, then the Makefile); an unset name ending in ARGS is operator input (empty), any other stays a marker."""
    for _ in range(6):
        def sub(m: re.Match) -> str:
            name = m.group(1) or m.group(2)
            if name in overrides:
                return overrides[name]
            if name in vars_:
                return vars_[name]
            return "" if name.endswith("ARGS") else "make" if name == "MAKE" else f"@unresolved($({name}))@"
        new = re.sub(r"\$\(([A-Za-z_]\w*)\)|\$\{([A-Za-z_]\w*)\}", sub, line)
        if new == line:
            break
        line = new
    return drop_make_calls(line).replace("$$", "$")


def drop_make_calls(line: str) -> str:
    """`line` without the make function calls (`$(if ...)`, `$(shell ...)`) that expansion left: they are make text, never shell."""
    out, i = [], 0
    while i < len(line):
        if line.startswith("$(", i) and not line.startswith("$$(", max(i - 1, 0)):
            depth, j = 0, i + 1
            while j < len(line):
                depth += (line[j] == "(") - (line[j] == ")")
                j += 1
                if depth == 0:
                    break
            i = j
        else:
            out.append(line[i])
            i += 1
    return "".join(out)


def make_recipes(text: str) -> dict[str, Recipe]:
    """Every rule of the Makefile by target name; recipe lines are kept as written, continuation lines joined."""
    out: dict[str, Recipe] = {}
    current: list[Recipe] = []
    for line in text.replace("\\\n", " ").splitlines():
        if MAKE_SETTINGS.search(line):
            raise LaneError(f"Makefile `{line.strip()[:60]}` changes how recipes run or end, or reads another Makefile: not read here")
        if line.startswith("\t"):
            body = line.strip()
            for r in current:
                r.lines.append((body.lstrip("@-+ "), "-" in body[: len(body) - len(body.lstrip("@-+ "))]))
            continue
        m = re.match(r"^([A-Za-z0-9_.%\- ]+?)\s*:(?![=:])\s*([^#]*)", line)
        if m and not line.startswith(".PHONY"):
            recipe = Recipe(m.group(2), [])
            current = [out.setdefault(t, recipe) for t in m.group(1).split()]
        elif line.strip():
            current = []
    return out


def scan_make(roots: Sequence[tuple[MakeCall, str, Origin]], recipes: Mapping[str, Recipe], vars_: Mapping[str, str], found: Found) -> None:
    """Follow the make calls through prerequisites and `make` lines, adding each recipe's cargo lanes and Python entries under the origin of the call that reached them."""
    seen: set[tuple[str, tuple]] = set()
    todo = list(roots)
    while todo:
        call, via, origin = todo.pop()
        if (call.target, call.overrides) in seen:
            continue
        seen.add((call.target, call.overrides))
        if call.target not in recipes:
            raise LaneError(f"{via}: `make {call.target}` names no Makefile target")
        recipe, over = recipes[call.target], dict(call.overrides)
        label = f"make {call.target}"
        todo += [(MakeCall(p, call.overrides), label, origin) for p in expand_make(recipe.prereqs, vars_, over).split() if not p.startswith("@unresolved")]
        for text, ignored in recipe.lines:
            line = expand_make(text, vars_, over)
            if not MENTIONS.search(line):
                continue
            for cmd in lane_shell.commands(line, lane_shell.RECIPE_SHELL):
                reading = read_command(cmd, Scope())
                problem = "; ".join(p for p in (RECIPE_IGNORED if ignored else None, cmd.problem) if p) or None
                todo += [(MakeCall(m.target, (*call.overrides, *m.overrides)), label, with_problem(origin, problem)) for m in reading.makes]
                record(found, reading, label, origin, problem)


def scan_script(script: Script, found: Found, roots: list[tuple[MakeCall, str, Origin]]) -> None:
    """Add one workflow step's lanes and entries to `found`, and the make calls it makes to `roots`."""
    if not MENTIONS.search(script.text):
        return
    cmds = lane_shell.commands(script.text, script.shell)
    assignments(cmds, script.scope)
    for cmd in cmds:
        reading = read_command(cmd, script.scope)
        if reading.makes and (named := MAKE_CONTROL & (set(script.scope.env) | set(script.scope.vars))):
            raise LaneError(f"{script.label}: `{sorted(named)[0]}` is set where `make` runs: it changes how recipes run or end")
        roots += [(m, script.label, with_problem(script.origin, cmd.problem)) for m in reading.makes]
        record(found, reading, script.label, script.origin, cmd.problem)


def reachable(root: Path = ROOT, pre_release: Sequence[str] = ()) -> Found:
    """The lanes and entries reachable from the workflows, then the Makefile targets those call; `pre_release` targets are roots too, marked as run before a release."""
    found = Found()
    roots: list[tuple[MakeCall, str, Origin]] = []
    for script in workflow_scripts(root):
        scan_script(script, found, roots)
    roots += [(MakeCall(t), "pre-release", Origin(f"make {t} (pre-release)", None, True)) for t in pre_release]
    text = (root / "Makefile").read_text()
    scan_make(roots, make_recipes(text), make_vars(text), found)
    for (step, args), values in found.partitions.items():
        if why := partition_problem(values):
            raise LaneError(f"{step}: {why}")
    return found
