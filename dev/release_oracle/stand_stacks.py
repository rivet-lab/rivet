"""The services a CI stack starts, read from the stand view (dev/stand/stand.json): every entry whose `stacks` names the stack.

A workflow, the live-stack action and the jobs of nightly-live name a stack and call `up STACK`; no step starts a compose service by
name. `up` starts every root-compose entry of the stack in one `compose_up` (the compose profiles come from the entries, `--wait` from
the stack's `wait` in dev/stand/registry.yaml), then brings the stack's gate profiles up and checks them. The CI files are read as parsed
steps: each `run:` is split into the shell commands it executes (continuations joined, comments, `echo`/`printf` text and quotes
dropped), so the callers are derived from the commands, never listed. The self-test fails on a compose start outside `up STACK`, on an
`up` naming no registry stack, on a step that execs or copies into a service no earlier step of its job started, on a live service in
no stack and on a stack with no `wait` flag.

    python3 -m dev.release_oracle.stand_stacks up STACK
    python3 -m dev.release_oracle.stand_stacks --callers
    python3 -m dev.release_oracle.stand_stacks --self-test
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from typing import NamedTuple

import yaml

from ..pytools import registry
from . import stand_profiles
from .core import ROOT

COMPOSE = ROOT / "docker-compose.yaml"
LIVE_STACKS = ("lean", "full")
MODULE = "dev.release_oracle.stand_stacks"
STARTS = {"up", "start", "create", "run", "restart"}
USES = {"exec", "cp"}
TEXT = {"echo", "printf", ":"}
PREFIXES = {"sudo", "env", "time", "nohup", "exec", "command", "if", "then", "do", "else", "elif", "while", "until", "!", "{", "}"}
COMPOSE_VALUED = {"-f", "--file", "-p", "--project-name", "--profile", "--env-file", "--project-directory", "--ansi", "--progress", "--parallel"}
SUB_VALUED = {"-t", "--timeout", "--wait-timeout", "--scale", "--pull", "--exit-code-from", "--attach", "--no-attach", "-e", "--env",
              "--name", "-w", "--workdir", "-u", "--user", "--entrypoint", "-v", "--volume", "--publish", "-l", "--label", "--index"}
ASSIGN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
INPUT_SKIP = re.compile(r"^\$\{\{\s*inputs\.(\w+)\s*!=\s*'([^']*)'\s*\}\}$")
INPUT_REF = re.compile(r"^\$\{\{\s*inputs\.(\w+)\s*\}\}$")


class Step(NamedTuple):
    """One CI step that starts or uses compose services: where it is, the stack it starts (None for a hand start), the services it names."""

    where: str
    file: str
    job: str
    index: int
    kind: str
    stack: str | None
    services: tuple[str, ...]
    text: str


def stacks_spec(spec: dict | None = None) -> dict[str, dict]:
    """stack -> its registry row (`wait`), from dev/stand/registry.yaml."""
    return registry.load()["stacks"] if spec is None else spec


def waits(stack: str, spec: dict | None = None) -> bool:
    """Whether the stack starts with `--wait`; a stack whose row has no boolean `wait` is an error."""
    row = stacks_spec(spec)[stack]
    if not isinstance(row, dict) or not isinstance(row.get("wait"), bool):
        raise ValueError(f"registry stack {stack!r} declares no boolean `wait`: {row!r}")
    return row["wait"]


def profiles_of(stack: str, profiles: dict[str, dict] | None = None, stacks: list[str] | None = None) -> dict[str, dict]:
    """The gate profiles that name `stack`; a stack the registry does not list is an error, never an empty start."""
    profiles = registry.gate_profiles() if profiles is None else profiles
    stacks = list(stacks_spec()) if stacks is None else stacks
    if stack not in stacks:
        raise ValueError(f"stack {stack!r} is not one of the registry's stacks {stacks}")
    return {n: p for n, p in profiles.items() if stack in p.get("stacks", [])}


def stack_services(stack: str, entries: dict[str, dict] | None = None) -> dict[str, str]:
    """service -> compose profile of every root-compose entry that names `stack`, in the stand view's order."""
    entries = registry.stand_entries() if entries is None else entries
    return {n: e["profile"] for n, e in entries.items() if stack in e["stacks"] and e["file"] == registry.ROOT_COMPOSE}


def compose_args(stack: str, entries: dict[str, dict] | None = None, spec: dict | None = None) -> list[str]:
    """The `compose_up` arguments that start the stack: one `--profile` per compose profile of its entries, `up -d`, `--wait` if the stack waits, the services."""
    members = stack_services(stack, entries)
    profiles = sorted({p for p in members.values() if p})
    flags = [f for p in profiles for f in ("--profile", p)]
    return ["docker", "compose", *flags, "up", "-d", *(["--wait"] if waits(stack, spec) else []), *members]


def up(stack: str) -> int:
    """Start the stack's entries, then its gate profiles; 0 when every one is up, 1 with the refusal text when one is not, 2 for an unknown stack."""
    try:
        profiles = profiles_of(stack)
        args = compose_args(stack)
    except ValueError as e:
        print(e, flush=True)
        return 2
    started = subprocess.run([sys.executable, "-m", "dev.pytools.compose_up", *args], cwd=ROOT, check=False).returncode
    if started:
        print(f"stack {stack}: `{' '.join(args)}` exited {started}", flush=True)
        return 1
    down = stand_profiles.bring_up(profiles)
    text = stand_profiles.refusal(down, profiles)
    print(text or f"stack {stack}: {len(stack_services(stack))} services up, gate profiles up: {', '.join(profiles) or 'none'}", flush=True)
    return 1 if text else 0


def required_services(live: dict[str, str], compose_services: set[str]) -> set[str]:
    """The compose services a live test names in the stand registry."""
    return {n for n in live if n in compose_services}


def gaps(required: set[str], started: dict[str, set[str]]) -> list[str]:
    """`stack: service` for each required service a stack does not start."""
    return [f"{stack}: {svc}" for stack, have in started.items() for svc in sorted(required - have)]


def tokens(script: str) -> list[tuple[str, str]]:
    """The shell tokens of `script` as (kind, text): `word` (quotes removed), `op` (a run of `;&|()<>` or a newline); comments dropped."""
    out: list[tuple[str, str]] = []
    word, have, i, n = [], False, 0, len(script)
    while i < n:
        c = script[i]
        if c == "\\" and i + 1 < n:
            if script[i + 1] != "\n":
                word.append(script[i + 1])
                have = True
            i += 2
            continue
        if c in "'\"":
            end = script.find(c, i + 1)
            while c == '"' and end > 0 and script[end - 1] == "\\":
                end = script.find(c, end + 1)
            if end < 0:
                raise ValueError(f"unbalanced {c} quote")
            word.append(script[i + 1:end])
            have, i = True, end + 1
            continue
        if c == "#" and not have:
            nl = script.find("\n", i)
            i = n if nl < 0 else nl
            continue
        if c in " \t\r\n;&|()<>":
            if have:
                out.append(("word", "".join(word)))
                word, have = [], False
            if c in " \t\r":
                i += 1
                continue
            j = i + 1
            while c != "\n" and j < n and script[j] in ";&|<>":
                j += 1
            out.append(("op", script[i:j]))
            i = j
            continue
        word.append(c)
        have, i = True, i + 1
    if have:
        out.append(("word", "".join(word)))
    return out


def commands(script: str) -> list[list[str]]:
    """The executed commands of a shell script, each a word list: assignments and `sudo`-like prefixes dropped, `echo`/`printf` text and redirect targets skipped, `$(...)` and `sh -c` bodies read too."""
    out: list[list[str]] = []
    cmd: list[str] = []
    skip = False
    for kind, text in [*tokens(script), ("op", "\n")]:
        if kind == "word" and "$(" in text:
            out += commands(text[text.index("$(") + 2:text.rindex(")") if ")" in text else len(text)])
        if kind == "op":
            if set(text) & set("<>"):
                skip = True
                continue
            if cmd and cmd[0] not in TEXT:
                out.append(cmd)
            cmd = []
            continue
        if skip:
            skip = False
            continue
        if not cmd and (ASSIGN.match(text) or text in PREFIXES):
            continue
        cmd.append(text)
    for words in list(out):
        for k, w in enumerate(words):
            if w == "-c" and k > 0 and os.path.basename(words[k - 1]) in ("sh", "bash") and k + 1 < len(words):
                out += commands(words[k + 1])
    return out


def _compose_sub(words: list[str]) -> tuple[str, list[str]] | None:
    """(subcommand, its operand words) of a `docker compose` / `docker-compose` command, None for any other command."""
    for i, w in enumerate(words):
        if w == "docker-compose":
            rest = words[i + 1:]
        elif w == "docker" and words[i + 1:i + 2] == ["compose"]:
            rest = words[i + 2:]
        else:
            continue
        j = 0
        while j < len(rest) and rest[j].startswith("-"):
            j += 2 if rest[j] in COMPOSE_VALUED else 1
        if j >= len(rest):
            return None
        operands, k = [], j + 1
        while k < len(rest):
            if rest[k].startswith("-"):
                k += 2 if rest[k] in SUB_VALUED else 1
                continue
            operands.append(rest[k])
            k += 1
        return rest[j], operands
    return None


def judge(words: list[str], services: set[str]) -> tuple[str, str | None, tuple[str, ...]] | None:
    """What one command does to the stand: ("stack", STACK, ()), ("start", None, services) for a compose start, ("use", None, services) for an exec or cp; None otherwise."""
    for i, w in enumerate(words[:-2]):
        if w == "-m" and words[i + 1] == MODULE and words[i + 2] == "up" and any(os.path.basename(p).startswith("python") for p in words[:i]):
            return ("stack", words[i + 3] if i + 3 < len(words) else "", ())
    sub = _compose_sub(words)
    if sub is None:
        return None
    name, operands = sub
    if name in STARTS:
        return ("start", None, tuple(operands))
    if name in USES:
        used = tuple(o.split(":", 1)[0] for o in (operands[:1] if name == "exec" else operands) if name == "exec" or ":" in o)
        return ("use", None, tuple(s for s in used if s in services))
    return None


def _steps_of(doc: dict) -> dict[str, list[dict]]:
    """job -> steps of a workflow, or `runs` -> steps of a composite action."""
    if "runs" in doc:
        return {"runs": doc["runs"].get("steps") or []}
    return {job: spec.get("steps") or [] for job, spec in (doc.get("jobs") or {}).items()}


def _resolve(text: str, step: dict, inputs: dict[str, str]) -> str:
    """`text` with each `$NAME` / `${NAME}` of the step's env replaced by the caller's input it is bound to, when it is bound to one."""
    for name, value in (step.get("env") or {}).items():
        ref = INPUT_REF.match(str(value))
        if ref and ref.group(1) in inputs:
            text = text.replace(f"${{{name}}}", inputs[ref.group(1)]).replace(f"${name}", inputs[ref.group(1)])
    return text


def steps(path: str, doc: dict, services: set[str], inputs: dict[str, str] | None = None) -> list[Step]:
    """Every step of one parsed CI file that starts a stack, starts compose services or uses one; a local action a step uses is read with its inputs."""
    out: list[Step] = []
    for job, items in _steps_of(doc).items():
        for index, step in enumerate(items):
            where = f"{path}: {job}: {step.get('name') or step.get('uses') or f'step {index + 1}'}"
            skip = INPUT_SKIP.match(str(step.get("if", "")).strip())
            if inputs is not None and skip and inputs.get(skip.group(1)) == skip.group(2):
                continue
            uses = str(step.get("uses", ""))
            if uses.startswith("./") and (ROOT / uses / "action.yml").is_file():
                action = yaml.safe_load((ROOT / uses / "action.yml").read_text())
                given = {k: str(v.get("default", "")) for k, v in (action.get("inputs") or {}).items()}
                given.update({k: str(v) for k, v in (step.get("with") or {}).items()})
                out += [s._replace(where=f"{where} -> {s.where}", file=path, job=job, index=index) for s in steps(f"{uses}/action.yml", action, services, given) if s.kind != "use"]
                continue
            run = step.get("run")
            if not isinstance(run, str):
                continue
            try:
                cmds = commands(_resolve(run, step, inputs or {}))
            except ValueError as e:
                out.append(Step(where, path, job, index, "unparsed", None, (), str(e)))
                continue
            for words in cmds:
                verdict = judge(words, services)
                if verdict:
                    out.append(Step(where, path, job, index, verdict[0], verdict[1], verdict[2], " ".join(words)))
    return out


def ci_files() -> list[str]:
    """The workflows and composite actions the stand's stacks are started from, as repo-relative paths."""
    return sorted(str(p.relative_to(ROOT)) for pat in (".github/workflows/*.yml", ".github/actions/*/action.yml") for p in ROOT.glob(pat))


def step_gaps(found: list[Step], stacks: dict[str, set[str]]) -> list[str]:
    """A compose start outside `up STACK`, an `up` naming no registry stack, a service used before any step of its job started it, a run that cannot be read."""
    out: list[str] = []
    started: dict[tuple[str, str], set[str]] = {}
    every = set().union(*stacks.values()) if stacks else set()
    for s in found:
        have = started.setdefault((s.file, s.job), set())
        if s.kind == "unparsed":
            out.append(f"{s.where}: the run cannot be read as shell: {s.text}")
        elif s.kind == "start":
            out.append(f"{s.where}: `{s.text}` starts {', '.join(s.services) or 'every default service'} outside `{MODULE} up STACK`")
            have |= set(s.services)
        elif s.kind == "stack" and s.stack and s.stack.startswith("$"):
            have |= every
        elif s.kind == "stack" and s.stack not in stacks:
            out.append(f"{s.where}: `{s.text}` names no registry stack ({', '.join(stacks)})")
        elif s.kind == "stack":
            have |= stacks[s.stack]
        else:
            out += [f"{s.where}: uses `{svc}` (`{s.text[:60]}`) but no earlier step of the job starts a stack holding it" for svc in s.services if svc not in have]
    return out


def ci_steps(files: list[str] | None = None) -> list[Step]:
    """The derived callers: every step of the CI files that starts or uses compose services, in file and step order."""
    services = set(yaml.safe_load(COMPOSE.read_text())["services"])
    return [s for f in (ci_files() if files is None else files) for s in steps(f, yaml.safe_load((ROOT / f).read_text()), services)]


def live_gaps() -> list[str]:
    """The gaps of this checkout: a live service in no stack, a stack without a `wait` flag, and the step gaps of every CI file."""
    compose = set(yaml.safe_load(COMPOSE.read_text())["services"])
    required = required_services(registry.live_services(), compose)
    found = gaps(required, {s: set(stack_services(s)) for s in LIVE_STACKS})
    for stack in stacks_spec():
        try:
            waits(stack)
        except ValueError as e:
            found.append(str(e))
    found += step_gaps(ci_steps(), {s: set(stack_services(s)) for s in stacks_spec()})
    return found


def _probe(run: str) -> list[str]:
    """The step gaps of one job whose only step is `run`, on the stand's compose services and its `full` stack."""
    services = set(yaml.safe_load(COMPOSE.read_text())["services"])
    doc = {"jobs": {"j": {"steps": [{"name": "s", "run": run}]}}}
    return step_gaps(steps("probe.yml", doc, services), {"full": set(stack_services("full"))})


def self_test() -> None:
    """A stack starts exactly its entries with its registry `wait`, and every way of starting or hiding a compose start in a `run:` is read as the shell runs it."""
    spec = {"a": {"services": ["sa"], "stacks": ["lean"]}, "b": {"services": ["sb1", "sb2"], "stacks": ["lean", "mongo"]}, "c": {"services": ["sc"]}}
    known = ["core", "lean", "mongo"]
    assert list(profiles_of("lean", spec, known)) == ["a", "b"] and list(profiles_of("mongo", spec, known)) == ["b"] and profiles_of("core", spec, known) == {}
    try:
        profiles_of("lan", spec, known)
    except ValueError:
        pass
    else:
        raise AssertionError("a stack the registry does not list must be refused")
    assert up("no-such-stack") == 2
    entry = {"file": registry.ROOT_COMPOSE, "profile": "", "stacks": ["lean", "full"]}
    view = {"p": entry, "q": {**entry, "profile": "pool"}, "r": {**entry, "stacks": ["full"], "profile": "replica"}, "s": {**entry, "file": "dev/other.yaml"}, "t": {**entry, "stacks": ["mongo"], "profile": "shard"}}
    flags = {"lean": {"wait": False}, "full": {"wait": False}, "mongo": {"wait": True}, "bare": {}}
    assert stack_services("lean", view) == {"p": "", "q": "pool"} and compose_args("lean", view, flags) == ["docker", "compose", "--profile", "pool", "up", "-d", "p", "q"]
    assert compose_args("full", view, flags)[:6] == ["docker", "compose", "--profile", "pool", "--profile", "replica"] and compose_args("full", view, flags)[-3:] == ["p", "q", "r"]
    assert compose_args("mongo", view, flags) == ["docker", "compose", "--profile", "shard", "up", "-d", "--wait", "t"]
    try:
        waits("bare", flags)
    except ValueError:
        pass
    else:
        raise AssertionError("a stack with no `wait` flag must be refused")
    assert gaps({"x", "y"}, {"lean": {"x", "y", "z"}, "full": {"x"}}) == ["full: y"]
    call = f"uv run --frozen python -m {MODULE} up"
    assert _probe(f"{call} full\ndocker compose exec -T postgres psql") == []
    assert len(_probe("python3 -m dev.pytools.compose_up docker compose up -d mysql postgres")) == 1, "a two-service hand list passed"
    assert len(_probe("docker compose --profile cdc up -d mysql-cdc")) == 1, "a one-service hand start passed"
    assert len(_probe("docker compose up -d \\\n  mysql \\\n  postgres \\\n  oracle")) == 1, "a list split over continuations passed"
    assert len(_probe("docker compose up -d")) == 1, "a start of every default service passed"
    assert len(_probe("( docker compose up -d mysql > log 2>&1 ) &")) == 1 and len(_probe("bash -c 'docker compose up -d mysql'")) == 1
    assert len(_probe('x="$(docker compose up -d mysql)"')) == 1, "a start inside a command substitution passed"
    assert _probe(f"# {call} full\ndocker compose exec -T postgres psql") != [], "a commented-out `up` counted as a start"
    assert _probe(f'echo {call} "$STACK"\ndocker compose exec -T postgres psql') != [], "an echoed `up` counted as a start"
    assert _probe(f'printf "%s" "{call} full"; docker compose exec -T postgres psql') != [], "a printed `up` counted as a start"
    assert _probe(f"{call} nostack") != [], "an `up` naming no registry stack passed"
    assert _probe(f"( {call} full > log 2>&1; echo $? > rc ) &\ndocker compose cp init.sql oracle:/tmp/i.sql") == []
    assert _probe("docker compose cp init.sql oracle:/tmp/i.sql") != [] and _probe("echo 'docker compose up -d mysql'") == []
    assert _probe("echo 'unbalanced") != [], "an unreadable run passed"
    assert required_services({"a": "", "b": "p", "z": ""}, {"a", "b", "c"}) == {"a", "b"}
    assert len(required_services(registry.live_services(), set(yaml.safe_load(COMPOSE.read_text())["services"]))) >= 20, "the stand registry names too few live services; the guard is vacuous"
    assert set(stacks_spec()) >= {"core", *LIVE_STACKS, "mongo"}
    assert {s for e in registry.stand_entries().values() for s in e["stacks"]} <= set(stacks_spec()), "an entry names a stack the registry does not list"
    assert all(stack_services(s) for s in stacks_spec()), "a registry stack no entry names starts nothing"
    assert set(stack_services("core")) <= set(stack_services("lean")) <= set(stack_services("full")), "a larger stack must hold every service of a smaller one"
    derived = ci_steps()
    assert sum(s.kind == "stack" for s in derived) >= 4 and sum(s.kind == "use" for s in derived) >= 10, f"the CI files parsed to too few stack calls or uses; the guard is vacuous: {derived}"
    found = live_gaps()
    assert not found, f"a stack is not derived from the stand entries: {found}"
    print("stand_stacks self-test ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    elif sys.argv[1:] == ["--callers"]:
        for s in ci_steps():
            if s.kind in ("stack", "start"):
                print("\t".join([s.file, s.job, str(s.index), s.stack or "-", " ".join(s.services) or "-", "action" if " -> " in s.where else "run"]))
    elif len(sys.argv) == 3 and sys.argv[1] == "up":
        sys.exit(up(sys.argv[2]))
    else:
        sys.exit("usage: python3 -m dev.release_oracle.stand_stacks (up STACK | --callers | --self-test)")
