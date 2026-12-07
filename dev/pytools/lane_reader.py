#!/usr/bin/env python3
"""Reads the cargo lanes and Python entries a repo runs from its workflows, the Makefile targets they reach and the exit status each keeps; a form it cannot read raises LaneError."""

from __future__ import annotations

import dataclasses
import itertools
import re
import shlex
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path

import yaml

if __package__:
    from . import gha_if
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import gha_if  # type: ignore[no-redef]

ROOT = Path(__file__).resolve().parents[2]
SEPARATORS = frozenset(";&|()\n")
ASSIGN = re.compile(r"^([A-Za-z_]\w*)=(.*)$", re.S)
EXPR = re.compile(r"\$\{\{\s*([^}]*?)\s*\}\}|\$\{([A-Za-z_]\w*)\}|\$([A-Za-z_]\w*)")
KEYWORDS = frozenset({"do", "then", "else", "elif", "if", "while", "until", "!", "time", "export"})
WRAPPERS = frozenset({"env", "time", "sudo", "nice"})
MENTIONS = re.compile(r"\bcargo\b|\bmake\b|\bnextest\b|\$\(MAKE\)|-m\s+dev\.|property_refusal_names_true_cause")
OPERATOR = re.compile(r"&&|\|\||;;|[|&;()\n]")
COND_OPEN = frozenset({"if", "elif", "while", "until"})
COND_CLOSE = frozenset({"then", "do", "else"})
CAPTURE = re.compile(r"^([A-Za-z_]\w*)=(\$\?|\$\{PIPESTATUS\[(\d+)\]\})$")
MAKE_FLAGS = frozenset({"-s", "--silent", "--quiet", "-k", "--keep-going", "-B", "--always-make", "-w", "--print-directory", "--no-print-directory"})
STATUS_FUNCTION = re.compile(r"\b(always|failure|cancelled)\(\)")
MAKE_SETTINGS = re.compile(r"^(\.IGNORE|\.ONESHELL|\.SHELLFLAGS|SHELL|MAKEFLAGS)\b")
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
CAPTURED = "its exit status is captured in a variable that no later `exit` re-raises"
RECIPE_IGNORED = "a `-` recipe prefix ignores its exit status"


class LaneError(ValueError):
    """A selector this module cannot read: the check refuses instead of skipping."""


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
class Cmd:
    """One shell command: its words, and why its exit status is not known to reach the step's (None when it is)."""

    words: tuple[str, ...]
    problem: str | None = None


@dataclasses.dataclass(frozen=True)
class Shell:
    """How a shell runs a script: whether a failing command stops it, whether a pipeline fails with any member, and why neither is known."""

    errexit: bool
    pipefail: bool
    problem: str | None = None


STEP_SHELL = Shell(True, False)
RECIPE_SHELL = Shell(False, False)


def shell_of(name: str) -> Shell:
    """The shell a `run:` step starts: GitHub's default is `bash -e`, `bash` adds pipefail, `sh` is `-e`; any other shell is not read."""
    if name in ("", "sh"):
        return STEP_SHELL
    if name == "bash":
        return Shell(True, True)
    return Shell(True, False, f"shell `{name}`: how it ends on a failing command is not read")


@dataclasses.dataclass(frozen=True)
class Item:
    """One shell chunk: the separator before it, the keywords stripped from its front, its words, and whether it sits in a condition."""

    sep: str
    kws: tuple[str, ...]
    words: tuple[str, ...]
    cond: bool

    @property
    def op(self) -> str:
        """The operator that joins this chunk to the one before it (`&&` of `&&\\n`), empty for the first."""
        return OPERATOR.search(self.sep)[0] if OPERATOR.search(self.sep) else ""

    @property
    def parens(self) -> int:
        """How many groups this chunk opens minus how many it closes."""
        return self.sep.count("(") - self.sep.count(")")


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


def tokens(text: str) -> list[str]:
    """The shell words of `text` with separators and redirections kept as their own tokens; a quote left open raises LaneError."""
    lex = shlex.shlex(text.replace("\\\n", " "), posix=True, punctuation_chars=";&|()<>\n")
    lex.whitespace_split = True
    lex.whitespace = " \t\r"
    try:
        return list(lex)
    except ValueError as e:
        raise LaneError(f"cannot tokenise a script that mentions cargo, make or nextest: {e}") from e


def chunks_of(text: str) -> list[tuple[str, list[str]]]:
    """(separator before, words) for each command of `text`; redirections and their targets are dropped."""
    out: list[tuple[str, list[str]]] = [("", [])]
    skip = 0
    for tok in tokens(text):
        if skip:
            skip -= 1
        elif set(tok) <= SEPARATORS:
            out.append((tok, []))
        elif set(tok) <= SEPARATORS | {"<", ">"}:
            skip = 1
            if out[-1][1] and out[-1][1][-1].isdigit():
                out[-1][1].pop()
        else:
            out[-1][1].append(tok)
    return out


def strip_keywords(words: list[str]) -> list[str]:
    """`words` without the leading shell keywords (`then`, `do`, `export`, ..)."""
    while words and words[0] in KEYWORDS:
        words = words[1:]
    return words


def items_of(text: str) -> list[Item]:
    """The chunks of `text` as items, each knowing whether an `if`, `while`, `until` or `!` makes its exit a test."""
    out: list[Item] = []
    cond = False
    for sep, words in chunks_of(text):
        kws: list[str] = []
        while words and words[0] in KEYWORDS:
            kws.append(words[0])
            words = words[1:]
        for kw in kws:
            cond = True if kw in COND_OPEN else False if kw in COND_CLOSE else cond
        out.append(Item(sep, tuple(kws), tuple(words), cond or "!" in kws))
    return out


def set_options(words: Sequence[str], errexit: bool, pipefail: bool) -> tuple[bool, bool]:
    """(errexit, pipefail) after a `set` command with `words`: `-e`, `+e`, `-o errexit`, `-eo pipefail`, `+o pipefail`."""
    it = iter(words[1:])
    for w in it:
        if not (w[:1] in ("-", "+") and w[1:].isalpha()):
            continue
        on = w[0] == "-"
        errexit = on if "e" in w[1:] else errexit
        if w.endswith("o") and (opt := next(it, "")):
            errexit = on if opt == "errexit" else errexit
            pipefail = on if opt == "pipefail" else pipefail
    return errexit, pipefail


def pipeline_end(items: Sequence[Item], i: int) -> int:
    """The index of the last command of the pipeline item `i` belongs to."""
    while i + 1 < len(items) and items[i + 1].op == "|":
        i += 1
    return i


def flows_to_end(items: Sequence[Item], start: int) -> bool:
    """Whether everything from item `start` on is chained by `&&`, so the failing command's status is the script's."""
    return all(it.op == "&&" for it in items[start:] if it.words)


def captured(items: Sequence[Item], i: int, end: int) -> str | None:
    """The variable the statement right after the pipeline `i..end` assigns its status to (`rc=$?`, `rc=${PIPESTATUS[k]}` with k the position of command `i`), or None."""
    cap = end + 1
    if cap >= len(items) or len(items[cap].words) != 1 or items[cap].kws:
        return None
    m = CAPTURE.match(items[cap].words[0])
    if not m or (m.group(3) is None and end != i) or (m.group(3) is not None and int(m.group(3)) != i - pipeline_start(items, i)):
        return None
    return m.group(1)


def reraised(items: Sequence[Item], i: int, end: int) -> bool:
    """Whether the status of the pipeline `i..end` is captured and a later straight-line `exit "$rc"` re-raises it."""
    name = captured(items, i, end)
    depth = 0
    for it in items[end + 2 :] if name else ():
        depth += it.parens
        if it.kws or it.cond:
            return False
        if it.words[:1] == ("exit",):
            return depth == 0 and it.op in (";", "\n") and len(it.words) == 2 and it.words[1] in (f"${name}", f"${{{name}}}")
        if any(w.startswith(f"{name}=") for w in it.words):
            return False
    return False


def pipeline_start(items: Sequence[Item], i: int) -> int:
    """The index of the first command of the pipeline item `i` belongs to."""
    while i > 0 and items[i].op == "|":
        i -= 1
    return i


def status_problem(items: Sequence[Item], i: int, shell: Shell, depth: int, trapped: bool) -> str | None:
    """Why the exit status of command `i` is not shown to reach the script's (None when it is): only a shape proven to keep it passes."""
    it = items[i]
    end = pipeline_end(items, i)
    nxt = items[end + 1] if end + 1 < len(items) else None
    nsep = nxt.op if nxt else ""
    kept = reraised(items, i, end)
    lost = CAPTURED if captured(items, i, end) else None
    if shell.problem:
        return shell.problem
    if it.cond:
        return "its exit status is tested by an `if`, `while`, `until` or `!`, not kept"
    if depth > 0:
        return "it runs in a subshell or group whose status is not read"
    if trapped:
        return "a `trap` can replace its exit status"
    if nsep == "&":
        return "it runs in the background"
    if end != i and not shell.pipefail and not kept:
        return lost or "it feeds a pipe without pipefail: only the last command's status counts"
    if nsep in ("", ";", "\n", ")", ";;"):
        tail = any(t.words for t in items[end + 1 :])
        return None if shell.errexit or not tail or kept else lost or "errexit is off and a later command replaces its exit status"
    if nsep == "&&":
        return None if flows_to_end(items, end + 1) else "a command after `&&` ... `;` replaces its exit status"
    handler = nxt.words if nxt else ()
    if nsep == "||" and (kept or (handler[:1] == ("exit",) and handler[1:] != ("0",))):
        return None
    return lost or "a `||` handler can swallow its exit status"


def commands(text: str, shell: Shell = STEP_SHELL) -> list[Cmd]:
    """The commands of a shell script, leading keywords stripped, each with why its exit status is not shown to reach the script's."""
    items = items_of(text)
    out: list[Cmd] = []
    errexit, pipefail, depth, trapped = shell.errexit, shell.pipefail, 0, False
    for i, it in enumerate(items):
        depth += it.parens
        if it.words:
            out.append(Cmd(it.words, status_problem(items, i, Shell(errexit, pipefail, shell.problem), depth, trapped)))
        if it.words[:1] == ("set",):
            errexit, pipefail = set_options(it.words, errexit, pipefail)
        trapped = trapped or it.words[:1] == ("trap",)
    return out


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
    shell: Shell = STEP_SHELL


def events_of(doc: Mapping) -> list[object]:
    """The trigger events of a workflow (its `on:`, which YAML reads as `True`), `workflow_dispatch` apart: a hand-started run is no lane; a composite action has none: its event is unknown."""
    on = doc.get("on", doc.get(True))
    if on is None:
        return [gha_if.UNKNOWN]
    return [e for e in ([on] if isinstance(on, str) else list(on)) if e != "workflow_dispatch"]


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
    """The jobs that never run: an `if:` False on every trigger, or a `needs:` job that never runs while its own `if:` names no status function."""
    dead: set[str] = set()
    grew = True
    while grew:
        grew = False
        for job_id, job in jobs.items():
            text = condition_text(job, "if")
            needs = job.get("needs") or []
            own = text is not None and all(gha_if.evaluate(text, e, lookup_in({})) is False for e in events)
            blocked = any(n in dead for n in ([needs] if isinstance(needs, str) else needs)) and not (text and STATUS_FUNCTION.search(text))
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
                for cmd in commands(str(step["run"])):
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
                        out.append(Script(f"{path.name}:{job_id}", str(step["run"]), scope, Origin(name, problem), shell_of(str(step.get("shell") or shell_default))))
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
        if line.startswith("\t"):
            body = line.strip()
            for r in current:
                r.lines.append((body.lstrip("@-+ "), "-" in body[: len(body) - len(body.lstrip("@-+ "))]))
            continue
        if MAKE_SETTINGS.match(line):
            raise LaneError(f"Makefile `{line.strip()[:60]}` changes how recipes run or end: not read here")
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
            for cmd in commands(line, RECIPE_SHELL):
                reading = read_command(cmd, Scope())
                problem = "; ".join(p for p in (RECIPE_IGNORED if ignored else None, cmd.problem) if p) or None
                todo += [(MakeCall(m.target, (*call.overrides, *m.overrides)), label, with_problem(origin, problem)) for m in reading.makes]
                record(found, reading, label, origin, problem)


def scan_script(script: Script, found: Found, roots: list[tuple[MakeCall, str, Origin]]) -> None:
    """Add one workflow step's lanes and entries to `found`, and the make calls it makes to `roots`."""
    if not MENTIONS.search(script.text):
        return
    cmds = commands(script.text, script.shell)
    assignments(cmds, script.scope)
    for cmd in cmds:
        reading = read_command(cmd, script.scope)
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
