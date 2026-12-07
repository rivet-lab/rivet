#!/usr/bin/env python3
"""Every `#[ignore]` test runs in at least one lane, or sits in the ledger with a dated reason.

    ignored_lanes.py check      grade the tree: needs the test binaries built (the CI `test` job and `make pr-ready` build them first)
    ignored_lanes.py report     every lane with its test count, and the ignored tests no lane selects as ledger rows
    ignored_lanes.py --self-test

The universe is nextest's own list of ignored tests. A lane is read from where it lives, never copied:
workflow `run:` steps and the Makefile targets they reach, the argv in dev/release_oracle/open_defects.py, the gate's live-test table
(dev/release_oracle/live_modules.py), the seed `cells:` (dev/seeded/seeds.yaml) and the sabotage cells of
dev/pytools/property_refusal_names_true_cause.py. Each command lane is evaluated by `cargo nextest list` itself, so the filterset
grammar and `.config/nextest.toml` profiles are nextest's. A selector this module cannot read is an error, never a skip.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import itertools
import json
import re
import shlex
import shutil
import subprocess
import sys
import types
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path

import yaml

if __package__:
    from . import review_dates
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import review_dates  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
LEDGER = ROOT / "dev" / "pytools" / "ignored_lanes_ledger.yaml"
CARGO = str(Path.home() / ".cargo/bin/cargo") if (Path.home() / ".cargo/bin/cargo").exists() else (shutil.which("cargo") or "cargo")
LIVE_SUITE = "rivet-cli::live_suite"
OPENS_DEFECT = "dev.release_oracle.open_defects"

SEPARATORS = frozenset(";&|()\n")
ASSIGN = re.compile(r"^([A-Za-z_]\w*)=(.*)$", re.S)
EXPR = re.compile(r"\$\{\{\s*([^}]*?)\s*\}\}|\$\{([A-Za-z_]\w*)\}|\$([A-Za-z_]\w*)")
KEYWORDS = frozenset({"do", "then", "else", "elif", "if", "while", "until", "!", "time", "export"})
WRAPPERS = frozenset({"env", "time", "sudo", "nice"})
MENTIONS = re.compile(r"\bcargo\b|\bmake\b|\bnextest\b|\$\(MAKE\)")

#: A flag a nextest or cargo-test command may carry, by what it does to the selection.
KEEP_VALUE = frozenset({"-E", "--filterset", "--run-ignored", "--profile", "-P", "--test", "--bin", "-p", "--package", "--exclude"})
KEEP_BOOL = frozenset({"--lib", "--bins", "--tests", "--all-targets", "--workspace", "--all"})
DROP_BOOL = frozenset({"--release", "--no-fail-fast", "--fail-fast", "--no-capture", "--nocapture", "--locked", "--frozen", "--offline",
                       "--extract-overwrite", "-v", "--verbose", "--show-progress"})
DROP_VALUE = frozenset({"--retries", "--test-threads", "-j", "--jobs", "--build-jobs", "--archive-file", "--extract-to", "--workspace-remap",
                        "--target-dir-remap", "--binaries-metadata", "--cargo-metadata", "--failure-output", "--success-output", "--status-level",
                        "--final-status-level", "--message-format", "--color", "--junit-path"})
NOT_A_RUN = frozenset({"--no-run", "--list", "--doc"})
PARTITION = re.compile(r"^(count|hash):(\d+)/(\d+)$")
IGNORED_MODES = {"ignored-only": "ignored-only", "only": "ignored-only", "all": "all"}


class LaneError(ValueError):
    """A selector this module cannot read: the check refuses instead of skipping."""


@dataclasses.dataclass(frozen=True)
class Case:
    """One test of a nextest binary."""

    binary: str
    name: str

    @property
    def key(self) -> str:
        """The ledger key: the binary id and the test path."""
        return f"{self.binary} {self.name}"


@dataclasses.dataclass(frozen=True)
class Lane:
    """A command lane: where it lives, and the `cargo nextest list` arguments that select what it runs."""

    label: str
    args: tuple[str, ...]


Lister = Callable[[tuple[str, ...]], frozenset[Case]]
Selector = Callable[[frozenset[Case]], frozenset[Case]]


# ── the shell, read ─────────────────────────────────────────────────────────


def tokens(text: str) -> list[str]:
    """The shell words of `text` with separators and redirections kept as their own tokens; a quote left open raises LaneError."""
    lex = shlex.shlex(text.replace("\\\n", " "), posix=True, punctuation_chars=";&|()<>\n")
    lex.whitespace_split = True
    lex.whitespace = " \t\r"
    try:
        return list(lex)
    except ValueError as e:
        raise LaneError(f"cannot tokenise a script that mentions cargo, make or nextest: {e}") from e


def commands(text: str) -> list[list[str]]:
    """The commands of a shell script, one word list each: separators split them, redirections and their targets are dropped, leading keywords stripped."""
    out: list[list[str]] = [[]]
    skip = 0
    for tok in tokens(text):
        if skip:
            skip -= 1
            continue
        if set(tok) <= SEPARATORS:
            out.append([])
        elif set(tok) <= SEPARATORS | {"<", ">"}:
            skip = 1
            if out[-1] and out[-1][-1].isdigit():
                out[-1].pop()
        else:
            out[-1].append(tok)
    done = []
    for words in out:
        while words and words[0] in KEYWORDS and (words[0] != "export" or len(words) > 1):
            if words[0] == "export":
                words = words[1:]
                break
            words = words[1:]
        if words:
            done.append(words)
    return done


@dataclasses.dataclass
class Scope:
    """What a script's words may be substituted from: shell variables (all values assigned), and the job's matrix."""

    vars: dict[str, list[str]] = dataclasses.field(default_factory=dict)
    matrix: Mapping = dataclasses.field(default_factory=dict)
    env: Mapping[str, str] = dataclasses.field(default_factory=dict)


def matrix_values(matrix: Mapping, path: str) -> list[str]:
    """Every value `${{ matrix.<path> }}` takes over the job's matrix (`include` entries too), or [] when it names nothing."""
    pool: list = [matrix, *(i for i in matrix.get("include", []) if isinstance(i, Mapping))]
    for seg in path.split("."):
        pool = [x for c in pool if isinstance(c, Mapping) and seg in c for x in (c[seg] if isinstance(c[seg], list) else [c[seg]])]
    return [str(x) for x in pool if not isinstance(x, (Mapping, list))]


def expand(word: str, scope: Scope, depth: int = 0) -> list[str]:
    """Every value `word` can take: each `$NAME`, `${NAME}` and `${{ matrix.X }}` replaced by all its values; one with none stays an `@unresolved(..)@` marker."""
    parts: list[list[str]] = []
    last = 0
    for m in EXPR.finditer(word):
        parts.append([word[last : m.start()]])
        expr, braced, bare = m.groups()
        name = braced or bare
        if expr and expr.startswith("matrix."):
            values = matrix_values(scope.matrix, expr[len("matrix.") :])
        elif name and name in scope.vars:
            values = scope.vars[name]
        elif name and name in scope.env and depth < 4:
            values = [v for raw in [scope.env[name]] for v in expand(str(raw), scope, depth + 1)]
        else:
            values = []
        parts.append(values or [f"@unresolved({m.group(0)})@"])
        last = m.end()
    parts.append([word[last:]])
    return ["".join(p) for p in itertools.product(*parts)]


def assignments(cmds: list[list[str]], scope: Scope) -> None:
    """Record every `NAME=value` a script assigns (alone or after `export`) in `scope.vars`, all values of a name kept."""
    for words in cmds:
        if all(ASSIGN.match(w) for w in words):
            for w in words:
                m = ASSIGN.match(w)
                if m:
                    scope.vars.setdefault(m.group(1), [])
                    scope.vars[m.group(1)] += [v for v in expand(m.group(2), scope) if v not in scope.vars[m.group(1)]]


# ── a cargo command, read ───────────────────────────────────────────────────


def split_flag(word: str) -> tuple[str, str | None]:
    """`--flag=value` as (flag, value); a word with no `=` as (word, None)."""
    if word.startswith("--") and "=" in word:
        flag, value = word.split("=", 1)
        return flag, value
    return word, None


def cargo_tail(words: Sequence[str]) -> tuple[str, ...] | None:
    """The words after `cargo` when the command is one `cargo` invocation (behind env words or a wrapper's `--`), else None; a `cargo test` behind anything else raises LaneError."""
    if "cargo" not in words:
        return None
    i = words.index("cargo")
    head = [w for w in words[:i] if not ASSIGN.match(w)]
    if head and not (set(head) <= WRAPPERS or head[-1] == "--"):
        if words[i + 1 : i + 2] in (["test"], ["nextest"]):
            raise LaneError(f"cargo {words[i + 1]} behind an unknown wrapper: {' '.join(words[:i])}")
        return None
    return tuple(words[i + 1 :])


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


def partition_problem(values: Iterable[str]) -> str | None:
    """Why the partitions a command takes over its matrix do not add up to the whole run, else None."""
    shaped = [PARTITION.match(v) for v in values]
    found = {(m.group(1), int(m.group(3)), int(m.group(2))) for m in shaped if m}
    modes = {(mode, n) for mode, n, _ in found}
    if len(modes) != 1:
        return f"partition values {sorted(values)} are not one scheme"
    (mode, n), = modes
    missing = sorted(set(range(1, n + 1)) - {i for _, _, i in found})
    return f"partition {mode}:*/{n} lacks part(s) {missing}: the lane would not run the rest" if missing else None


def command_lanes(words: Sequence[str], scope: Scope, label: str) -> list[Lane]:
    """The lanes of one shell command: [] when it is no ignored-selecting cargo run, else one per value its variables take."""
    expanded = [expand(w, scope) for w in words]
    variants = [list(v) for v in itertools.product(*expanded)]
    lanes: dict[tuple[str, ...], Lane] = {}
    partitions: list[str] = []
    for variant in variants:
        tail = cargo_tail(variant)
        if tail is None:
            return []
        kind = "cargo nextest run" if tail[:2] == ("nextest", "run") else "cargo test" if tail[:1] == ("test",) else None
        if kind is None:
            return []
        parsed = lane_args(tail[2:] if kind == "cargo nextest run" else tail[1:], kind)
        if parsed is None:
            continue
        args, partition = parsed
        lanes[args] = Lane(label, args)
        if partition is not None:
            partitions.append(partition)
    if partitions and (why := partition_problem(partitions)):
        raise LaneError(f"{label}: {why}")
    return list(lanes.values())


# ── where the commands live ─────────────────────────────────────────────────


@dataclasses.dataclass(frozen=True)
class Script:
    """One `run:` step: its text, where it lives, and what its words may be substituted from."""

    label: str
    text: str
    scope: Scope


def is_off(node: Mapping) -> bool:
    """Whether a job or step is switched off by a literal `if: false`."""
    cond = node.get("if")
    return cond is False or (isinstance(cond, str) and cond.strip().strip("${} ").strip() == "false")


def workflow_scripts(root: Path = ROOT) -> list[Script]:
    """Every `run:` step of every workflow and composite action under .github, with its job's matrix and env."""
    out = []
    for path in sorted([*(root / ".github" / "workflows").glob("*.yml"), *(root / ".github" / "actions").glob("*/action.yml")]):
        doc = yaml.safe_load(path.read_text()) or {}
        jobs = doc.get("jobs") or {"action": {"steps": (doc.get("runs") or {}).get("steps", [])}}
        for job_id, job in jobs.items():
            if is_off(job):
                continue
            matrix = (job.get("strategy") or {}).get("matrix")
            matrix = matrix if isinstance(matrix, Mapping) else {}
            for step in job.get("steps") or []:
                if not isinstance(step, Mapping) or "run" not in step or is_off(step):
                    continue
                env = {**(doc.get("env") or {}), **(job.get("env") or {}), **(step.get("env") or {})}
                out.append(Script(f"{path.name}:{job_id}", str(step["run"]), Scope(matrix=matrix, env=env)))
    return out


@dataclasses.dataclass
class Recipe:
    """A Makefile target: its prerequisites and its recipe lines with the make variables expanded."""

    prereqs: list[str]
    lines: list[str]


def make_vars(text: str) -> dict[str, str]:
    """The Makefile's `NAME = value` / `?=` / `:=` definitions (the first of a name wins, as `?=` does)."""
    out: dict[str, str] = {}
    for line in text.replace("\\\n", " ").splitlines():
        m = re.match(r"^([A-Za-z_]\w*)\s*[?:+]?=\s*(.*?)\s*(?:#.*)?$", line)
        if m and not line.startswith("\t"):
            out.setdefault(m.group(1), m.group(2))
    return out


def expand_make(line: str, vars_: Mapping[str, str]) -> str:
    """`line` with `$(NAME)` / `${NAME}` replaced from the Makefile; an unset name ending in ARGS is operator input (empty), any other stays a marker."""
    for _ in range(6):
        def sub(m: re.Match) -> str:
            name = m.group(1) or m.group(2)
            if name in vars_:
                return vars_[name]
            return "" if name.endswith("ARGS") else "make" if name == "MAKE" else f"@unresolved($({name}))@"
        new = re.sub(r"\$\(([A-Za-z_]\w*)\)|\$\{([A-Za-z_]\w*)\}", sub, line)
        if new == line:
            break
        line = new
    return line.replace("$$", "$")


def make_recipes(text: str) -> dict[str, Recipe]:
    """Every rule of the Makefile by target name; recipe lines are expanded, continuation lines joined."""
    vars_ = make_vars(text)
    out: dict[str, Recipe] = {}
    current: list[Recipe] = []
    for line in text.replace("\\\n", " ").splitlines():
        if line.startswith("\t"):
            for r in current:
                r.lines.append(expand_make(line.strip().lstrip("@-+ "), vars_))
            continue
        m = re.match(r"^([A-Za-z0-9_.%\- ]+?)\s*:(?![=:])\s*([^#]*)", line)
        if m and not line.startswith(".PHONY"):
            recipe = Recipe([p for p in expand_make(m.group(2), vars_).split() if not p.startswith("@unresolved")], [])
            current = [out.setdefault(t, recipe) for t in m.group(1).split()]
        elif line.strip():
            current = []
    return out


def make_targets(words: Sequence[str]) -> list[str] | None:
    """The targets of a `make` command's words, or None when the command is not `make`; a flag that takes a value raises LaneError."""
    if not words or words[0] != "make":
        return None
    out = []
    for w in words[1:]:
        if w in ("-C", "-f", "--directory", "--file"):
            raise LaneError(f"make {w}: a Makefile other than the repo's is not read here")
        if not (w.startswith("-") or ASSIGN.match(w)):
            out.append(w)
    return out


@dataclasses.dataclass
class Found:
    """What the reachable commands give: the cargo lanes, and every line a Python entry point may sit on."""

    lanes: list[Lane] = dataclasses.field(default_factory=list)
    lines: list[str] = dataclasses.field(default_factory=list)


def scan_script(script: Script, found: Found, targets: list[tuple[str, str]]) -> None:
    """Add one script's cargo lanes and Python lines to `found`, and the make targets it calls to `targets` as (target, label)."""
    if not MENTIONS.search(script.text) and "python" not in script.text:
        return
    cmds = commands(script.text) if MENTIONS.search(script.text) else []
    assignments(cmds, script.scope)
    found.lines.append(script.text)
    for words in cmds:
        for variant in itertools.product(*[expand(w, script.scope) for w in words]):
            tgt = make_targets(variant)
            if tgt is not None:
                targets += [(t, script.label) for t in tgt]
        found.lanes += command_lanes(words, script.scope, script.label)


def scan_make(root_targets: list[tuple[str, str]], recipes: Mapping[str, Recipe], found: Found) -> None:
    """Follow the make targets the workflows call through prerequisites and `make` lines, adding each recipe's cargo lanes and Python lines."""
    seen: set[str] = set()
    todo = list(root_targets)
    while todo:
        target, via = todo.pop()
        if target in seen:
            continue
        seen.add(target)
        if target not in recipes:
            raise LaneError(f"{via}: `make {target}` names no Makefile target")
        recipe = recipes[target]
        todo += [(p, f"make {target}") for p in recipe.prereqs]
        for line in recipe.lines:
            found.lines.append(line)
            scope = Scope()
            if not MENTIONS.search(line):
                continue
            for words in commands(line):
                nxt = make_targets(words)
                if nxt is not None:
                    todo += [(t, f"make {target}") for t in nxt]
                found.lanes += command_lanes(words, scope, f"make {target}")


def reachable(root: Path = ROOT) -> Found:
    """The lanes and Python lines reachable from the workflows: their own commands, then the Makefile targets those call."""
    found = Found()
    targets: list[tuple[str, str]] = []
    for script in workflow_scripts(root):
        scan_script(script, found, targets)
    scan_make(targets, make_recipes((root / "Makefile").read_text()), found)
    return found


# ── Python-held lanes ───────────────────────────────────────────────────────


def named(universe: frozenset[Case], binary: str | None, names: Iterable[str]) -> frozenset[Case]:
    """The cases of `universe` (of `binary` when given) whose last path segment is one of `names`: the gate's whole-segment match."""
    wanted = set(names)
    return frozenset(c for c in universe if (binary is None or c.binary == binary) and c.name.rsplit("::", 1)[-1] in wanted)


def gate_selector(universe: frozenset[Case]) -> frozenset[Case]:
    """The live tests the release gate runs: every `#[ignore = "reason"]` test of a live_suite module the gate derives, as live_modules reads them."""
    from dev.release_oracle import live_modules

    modules = set(live_modules.live_suite_modules()) - set(live_modules.EXCLUDED)
    table = {(m, n) for m, n, _ in live_modules.live_test_table() if m in modules}
    return frozenset(c for c in universe if c.binary == LIVE_SUITE and tuple(c.name.split("::", 1)) in table)


def seed_selector(universe: frozenset[Case]) -> frozenset[Case]:
    """The cells the seeded-recall rows name, each in the binary the recall run picks for it."""
    from dev.seeded import recall

    rows = recall.parse_manifest(yaml.safe_load(recall.MANIFEST.read_text()))
    probe = types.SimpleNamespace(tree=ROOT)
    out: set[Case] = set()
    for cell in sorted({c for r in rows if not r.na for c in r.cells}):
        flags = recall.Cargo.binaries(probe, [cell])
        binaries = {"rivet-cli" if flags[i] == "--lib" else f"rivet-cli::{flags[i + 1]}" for i in range(len(flags)) if flags[i] in ("--lib", "--test")}
        for b in binaries:
            out |= named(universe, b, [cell.removeprefix(recall.LIB)])
    return frozenset(out)


def refusal_selector(universe: frozenset[Case]) -> frozenset[Case]:
    """The live_suite tests the sabotage matrix names, each by a name only one live_suite test carries."""
    from dev.pytools import property_refusal_names_true_cause as prnc

    doc = yaml.safe_load((ROOT / "docs" / "sabotage-matrix.yaml").read_text())
    wanted = {cell["test"] for _, _, cell in prnc.sabotage_cells(doc) if "test" in cell}
    hits = named(universe, LIVE_SUITE, wanted)
    by_name = defaultdict(list)
    for c in hits:
        by_name[c.name.rsplit("::", 1)[-1]].append(c)
    return frozenset(c for group in by_name.values() if len(group) == 1 for c in group)


#: Python entry points a workflow can reach: the line pattern that reaches one, its label and what it selects.
PY_LANES: tuple[tuple[str, re.Pattern, Selector], ...] = (
    ("the release gate", re.compile(r"-m\s+dev\.release_oracle(?![.\w])"), gate_selector),
    ("seeded recall", re.compile(r"-m\s+dev\.seeded(?![.\w])"), seed_selector),
    ("refusal names the true cause (live)", re.compile(r"property_refusal_names_true_cause\.py\s+live\b"), refusal_selector),
)


def python_lanes(lines: Iterable[str]) -> list[tuple[str, Selector]]:
    """The Python-held lanes some reachable line starts, each once."""
    text = "\n".join(lines)
    return [(label, sel) for label, pat, sel in PY_LANES if pat.search(text)]


def open_defect_lane(lines: Iterable[str]) -> list[Lane]:
    """The open-defects lane when a reachable line runs `dev.release_oracle.open_defects`: its own argv, read like any other command."""
    if not re.search(rf"-m\s+{re.escape(OPENS_DEFECT)}\b", "\n".join(lines)):
        return []
    from dev.release_oracle import open_defects

    return command_lanes(list(open_defects.RUN), Scope(), "open-defects (open_defects.RUN)")


# ── nextest as the oracle ───────────────────────────────────────────────────


def parse_listing(raw: str) -> frozenset[Case]:
    """The ignored tests a `cargo nextest list --message-format json` selected."""
    suites = json.loads(raw)["rust-suites"]
    return frozenset(Case(sid, name) for sid, s in suites.items() for name, t in s["testcases"].items()
                     if t["ignored"] and t["filter-match"]["status"] == "matches")


def nextest_list(args: tuple[str, ...]) -> frozenset[Case]:
    """Run `cargo nextest list` with `args` over the built test binaries; a failed list raises LaneError."""
    p = subprocess.run([CARGO, "nextest", "list", "--message-format", "json", *args], cwd=ROOT, capture_output=True, text=True)
    if p.returncode != 0:
        raise LaneError(f"`cargo nextest list {' '.join(args)}` exited {p.returncode}: {p.stderr.strip()[-300:]}")
    return parse_listing(p.stdout)


# ── the ledger ──────────────────────────────────────────────────────────────

REASON = re.compile(r"^\d{4}-\d{2}-\d{2}: \S")



def load_ledger(path: Path = LEDGER) -> list[dict]:
    """The ledger rows; a file that is not a list of mappings raises LaneError."""
    doc = yaml.safe_load(path.read_text()) if path.exists() else []
    if doc is None:
        return []
    if not isinstance(doc, list) or not all(isinstance(r, dict) for r in doc):
        raise LaneError(f"{path.name}: want a list of rows")
    return doc


def row_problems(rows: Sequence[dict], today: dt.date) -> list[str]:
    """Rows that are malformed, duplicated, or past their review date."""
    out, seen = [], set()
    for r in rows:
        key = str(r.get("test", ""))
        if key in seen:
            out.append(f"ledger row {key!r} is listed twice")
        seen.add(key)
        for field in ("test", "reason", "runs_with", "review"):
            if not str(r.get(field, "")).strip():
                out.append(f"ledger row {key!r} has no `{field}`")
        if r.get("reason") and not REASON.match(str(r["reason"])):
            out.append(f"ledger row {key!r}: `reason` must open with its date and a colon (`YYYY-MM-DD: why`)")
        if r.get("runs_with") and len(str(r["runs_with"]).split()) < review_dates.MIN_WORDS:
            out.append(f"ledger row {key!r}: `runs_with` names what would run it in at least {review_dates.MIN_WORDS} words")
        if r.get("review") and (why := review_dates.date_problem(str(r["review"]), today)):
            out.append(f"ledger row {key!r}: {why}")
    return out


# ── the verdict ─────────────────────────────────────────────────────────────


@dataclasses.dataclass
class Measure:
    """What the lanes selected: each lane's cases, and every ignored test with the lanes that run it."""

    universe: frozenset[Case]
    per_lane: dict[str, frozenset[Case]]
    covered: dict[str, list[str]]


def all_lanes(root: Path = ROOT) -> tuple[list[Lane], list[tuple[str, Selector]]]:
    """Every lane the tree defines: command lanes and Python-held ones; a tree with no command lane at all raises LaneError."""
    found = reachable(root)
    lanes = [*found.lanes, *open_defect_lane(found.lines)]
    if not lanes:
        raise LaneError("no workflow or Makefile command selects an ignored test: the lane reader is blind")
    return lanes, python_lanes(found.lines)


def measure(universe: frozenset[Case], lanes: Sequence[Lane], held: Sequence[tuple[str, Selector]], lister: Lister) -> Measure:
    """Evaluate every lane against `universe`: command lanes through `lister` (once per distinct argument list), held lanes through their selector."""
    cache: dict[tuple[str, ...], frozenset[Case]] = {}
    per_lane: dict[str, frozenset[Case]] = {}
    for lane in lanes:
        if lane.args not in cache:
            cache[lane.args] = lister(lane.args) & universe
        per_lane[lane.label] = per_lane.get(lane.label, frozenset()) | cache[lane.args]
    for label, selector in held:
        per_lane[label] = selector(universe) & universe
    covered: dict[str, list[str]] = {}
    for label, cases in per_lane.items():
        for c in cases:
            covered.setdefault(c.key, []).append(label)
    return Measure(universe, per_lane, covered)


def verdict(m: Measure, rows: Sequence[dict], today: dt.date) -> list[str]:
    """Every problem: an ignored test no lane selects and no row holds, and each row that is stale, expired or malformed."""
    problems = row_problems(rows, today)
    keys = {c.key for c in m.universe}
    held = {str(r.get("test")) for r in rows}
    for key in sorted(keys - set(m.covered) - held):
        problems.append(f"{key}: no lane selects this ignored test and the ledger has no row for it")
    for r in rows:
        key = str(r.get("test"))
        if key not in keys:
            problems.append(f"ledger row {key!r} is stale: no ignored test has this key")
        elif key in m.covered:
            problems.append(f"ledger row {key!r} is stale: {m.covered[key][0]} now selects it, delete the row")
    return problems


def universe_of(lister: Lister) -> frozenset[Case]:
    """Every ignored test of every built test binary; an empty list raises LaneError."""
    universe = lister(("--all-targets", "--run-ignored", "ignored-only"))
    if not universe:
        raise LaneError("nextest lists no ignored test: the universe is blind")
    return universe


def check(today: dt.date | None = None, lister: Lister = nextest_list) -> tuple[list[str], str]:
    """(problems, summary line) of the tree as it stands."""
    today = today or dt.date.today()
    try:
        universe = universe_of(lister)
        lanes, held = all_lanes()
        m = measure(universe, lanes, held, lister)
        rows = load_ledger()
    except LaneError as e:
        return [f"REFUSING (a selector this check cannot read is not a pass): {e}"], "ignored-test lanes: refused"
    problems = verdict(m, rows, today)
    ran = sum(1 for c in universe if c.key in m.covered)
    return problems, f"{len(universe)} ignored tests: {ran} in a lane across {len(m.per_lane)} lanes, {len(rows)} in the ledger"


def report() -> int:
    """Print every lane with its count, then the ignored tests no lane selects as ready-to-paste ledger rows."""
    try:
        universe = universe_of(nextest_list)
        lanes, held = all_lanes()
        m = measure(universe, lanes, held, nextest_list)
    except LaneError as e:
        print(f"REFUSING: {e}", file=sys.stderr)
        return 1
    for label, cases in sorted(m.per_lane.items()):
        print(f"{len(cases):6}  {label}")
    bare = sorted(c.key for c in universe if c.key not in m.covered)
    print(f"{len(bare)} ignored tests no lane selects:")
    for key in bare:
        print(f"- test: {key}")
    return 0


# ── self-test ───────────────────────────────────────────────────────────────


def fake_lister(universe: frozenset[Case]) -> Lister:
    """A stand-in for nextest: a lane selects the tests whose name holds a `test(NAME)` of its `-E`, minus those named by a `--skip`."""
    def lister(args: tuple[str, ...]) -> frozenset[Case]:
        expr = args[args.index("-E") + 1] if "-E" in args else ""
        names = re.findall(r"test\(([^)]*)\)", expr)
        skips = [args[i + 1] for i, a in enumerate(args) if a == "--skip"]
        pick = names or [""]
        return frozenset(c for c in universe if any(n in c.name for n in pick) and not any(s in c.name for s in skips))
    return lister


WORKFLOW = """\
jobs:
  live:
    steps:
      - name: lane
        run: |
          cargo nextest run --run-ignored ignored-only --no-fail-fast \\
            -E 'test(alpha) or test(beta)'
"""


def crafted_tree(tmp: Path, workflow: str = WORKFLOW, makefile: str = "all:\n\ttrue\n") -> Path:
    """A throwaway repo root holding one workflow and a Makefile."""
    (tmp / ".github" / "workflows").mkdir(parents=True)
    (tmp / ".github" / "workflows" / "w.yml").write_text(workflow)
    (tmp / "Makefile").write_text(makefile)
    return tmp


def self_test() -> int:
    """Each failure branch goes RED on its crafted input and each near miss stays GREEN."""
    import tempfile

    day = dt.date(2026, 12, 7)
    universe = frozenset({Case("b", "m::alpha"), Case("b", "m::beta"), Case("b", "m::gamma")})
    lister = fake_lister(universe)

    def run(workflow: str, rows: list[dict], makefile: str = "all:\n\ttrue\n") -> list[str]:
        with tempfile.TemporaryDirectory() as t:
            root = crafted_tree(Path(t), workflow, makefile)
            lanes = reachable(root).lanes
            return verdict(measure(universe, lanes, [], lister), rows, day)

    def row(test: str, review: str = "2027-01-15", reason: str = "2026-12-07: nobody runs it") -> dict:
        return {"test": test, "reason": reason, "runs_with": "a nightly -E filter naming it", "review": review}

    held = row("b m::gamma")
    assert run(WORKFLOW, [held]) == [], "alpha and beta are in a lane and gamma is held: GREEN"
    assert any("b m::gamma: no lane" in p for p in run(WORKFLOW, [])), "a new ignored test with no lane and no row must be RED"
    widened = WORKFLOW.replace("test(beta)", "test(beta) or test(gamma)")
    assert run(widened, []) == [], "a test added to a nightly filter must be GREEN"
    assert any("stale" in p and "gamma" in p for p in run(widened, [held])), "a row for a test a lane now selects must be RED (stale)"
    assert any("stale" in p for p in run(WORKFLOW, [held, row("b m::vanished")])), "a row for a test that no longer exists must be RED (stale)"
    assert any("has passed" in p for p in run(WORKFLOW, [row("b m::gamma", review="2026-12-01")])), "an expired review date must be RED"
    assert any("no `runs_with`" in p for p in run(WORKFLOW, [{**held, "runs_with": ""}])), "a row that says nothing runs it must be RED"
    assert any("must open with its date" in p for p in run(WORKFLOW, [row("b m::gamma", reason="because")])), "an undated reason must be RED"
    skipped = WORKFLOW.replace("'test(alpha) or test(beta)'", "'test(alpha) or test(beta)' -- --skip beta")
    assert any("m::beta: no lane" in p for p in run(skipped, [held])), "a --skip that drops a test from its only lane must be RED"
    for bad in (WORKFLOW.replace("--no-fail-fast", "--some-new-flag"), WORKFLOW.replace("-E 'test(alpha)", "-E \"test($UNSET)")):
        try:
            run(bad, [held])
        except LaneError:
            continue
        raise AssertionError("a selector this module cannot read must raise, never pass")
    partial = WORKFLOW.replace("--no-fail-fast", '--partition "count:${{ matrix.leg }}"').replace("steps:", "strategy:\n      matrix:\n        leg: [1/3, 2/3]\n    steps:")
    try:
        run(partial, [held])
    except LaneError as e:
        assert "lacks part" in str(e), e
    else:
        raise AssertionError("a partitioned lane whose matrix misses a part must raise")
    chained = "all: inner\n\t@$(MAKE) inner\ninner:\n\tcargo nextest run --run-ignored all -E 'test(alpha) or test(gamma)'\n"
    via_make = "jobs:\n  j:\n    steps:\n      - run: make all\n"
    assert run(via_make, [row("b m::beta")], chained) == [], "a make target a workflow calls is a lane through its recipe and `$(MAKE)`"
    assert any("m::gamma: no lane" in p for p in run(via_make, [row("b m::beta")], chained.replace("gamma", "nope"))), "a lane that stops naming a test must be RED"
    off = via_make.replace("- run:", "- if: false\n        run:")
    assert any("m::alpha: no lane" in p for p in run(off, [], chained)), "a step switched off by `if: false` is no lane"
    parsed = commands("A=1 cargo test --test x -- --ignored 2>&1 | tee log\necho done")
    assert parsed[0][:3] == ["A=1", "cargo", "test"] and "2" not in parsed[0] and parsed[1] == ["tee", "log"], parsed
    assert lane_args(("--test", "x", "--", "--ignored"), "cargo test") == (("--test", "x", "--run-ignored", "ignored-only"), None)
    assert lane_args(("--test", "x"), "cargo test") is None and lane_args(("--doc", "--", "--ignored"), "cargo test") is None
    assert partition_problem(["count:1/2", "count:2/2"]) is None
    print("ignored_lanes self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    """`check` (exit 1 with every problem), `report`, or `--self-test`."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", nargs="?", choices=["check", "report"])
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args(argv)
    if args.self_test:
        return self_test()
    if args.cmd == "report":
        return report()
    if args.cmd != "check":
        ap.error("name a command or --self-test")
    problems, line = check()
    for p in problems:
        print(f"FAIL {p}")
    print(f"ignored-test lanes: {'FAIL' if problems else 'PASS'}: {line}" + (f"; {len(problems)} problem(s)" if problems else ""))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
