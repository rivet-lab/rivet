"""The CI files of the repository as the steps they run, each judged by what it does to the stand's containers.

Every workflow and composite action is parsed; each job is read once per matrix cell with its `${{ matrix.* }}`, `${{ inputs.* }}` and
`${{ env.* }}` rendered; each `run:` is read as shell by `ci_shell` (wrappers, heredocs, `-c` bodies, make recipes and script files
included). The judge allows a container command only when it is a read (`compose exec|cp|logs|ps|down`, a foreground `docker run --rm`,
`docker stats`) or `stand_stacks up STACK`; anything else that names a container tool, a command no expansion resolves, a job `services:`
block, a `docker://` or compose action is a refusal with its reason.
"""

from __future__ import annotations

import itertools
import json
import os
import re
import tempfile
from pathlib import Path
from typing import NamedTuple

import yaml

from . import ci_shell, live_run
from .core import ROOT

STACK_MODULE = "dev.release_oracle.stand_stacks"
CONTAINER_BINS = {"docker", "docker-compose", "podman", "podman-compose", "nerdctl"}
UNREAD_BINS = {"podman", "podman-compose", "nerdctl"}
COMPOSE_READ = {"exec", "cp", "logs", "ps", "down", "config", "ls", "port", "top", "images", "version", "events"}
DOCKER_READ = {"ps", "logs", "stats", "inspect", "exec", "cp", "images", "info", "version", "top", "port", "rm", "stop", "kill", "rmi", "pull", "build",
               "buildx", "login", "logout", "tag", "push", "save", "load", "manifest", "context", "builder", "image", "system", "volume", "network",
               "wait", "events", "diff", "history", "search"}
CONTAINER_READ = {"ls", "ps", "inspect", "logs", "exec", "cp", "stop", "kill", "rm", "stats", "top", "port", "prune"}
BUILD_ACTIONS = "docker/"
ACTION_WORDS = ("compose", "podman", "docker", "nerdctl")
COMPOSE_VALUED = {"-f", "--file", "-p", "--project-name", "--profile", "--env-file", "--project-directory", "--ansi", "--progress", "--parallel"}
SUB_VALUED = {"-t", "--timeout", "--wait-timeout", "--scale", "--pull", "--exit-code-from", "--attach", "--no-attach", "-e", "--env",
              "--name", "-w", "--workdir", "-u", "--user", "--entrypoint", "-v", "--volume", "--publish", "-l", "--label", "--index"}
DOCKER_VALUED = {"--context", "-c", "-H", "--host", "--config", "-l", "--log-level", "--tlscacert", "--tlscert", "--tlskey"}
RUN_VALUED = {"-v", "--volume", "-e", "--env", "-p", "--publish", "-w", "--workdir", "-u", "--user", "--name", "--entrypoint", "--network", "--mount",
              "-l", "--label", "--env-file", "-h", "--hostname", "--platform", "--cpus", "-m", "--memory", "--add-host", "--cap-add", "--device"}
SPECIAL = CONTAINER_BINS | ci_shell.SHELLS | set(ci_shell.WRAPPERS) | ci_shell.INTERPRETERS | ci_shell.SOURCES | {"make", "eval", "trap", "cargo", "uv", "nextest", "python"}
CI_GLOBS = tuple(f".github/{d}.{ext}" for d in ("workflows/*", "actions/*/action") for ext in ("yml", "yaml"))
INPUT_SKIP = re.compile(r"^\$\{\{\s*inputs\.(\w+)\s*!=\s*'([^']*)'\s*\}\}$")
EXPR = re.compile(r"\$\{\{\s*(.*?)\s*\}\}")


class Step(NamedTuple):
    """One judged command of a CI step: where it is, what it does (`stack`, `start`, `use`, `suite`, `refuse`), the stack or services it names."""

    where: str
    file: str
    job: str
    cell: str
    index: int
    kind: str
    stack: str | None
    services: tuple[str, ...]
    text: str


Verdict = tuple[str, str | None, tuple[str, ...], str]


def lookup(path: str, ctx: dict) -> str | None:
    """The scalar `path` (`matrix.part.stack`) names in the context; "" for a key a static matrix cell lacks, None when it cannot be known."""
    top, *rest = path.split(".")
    node = ctx.get(top)
    if node is None:
        return None
    for part in rest:
        if not isinstance(node, dict):
            return None
        if part not in node:
            return "" if top == "matrix" else None
        node = node[part]
    if isinstance(node, bool):
        return str(node).lower()
    return str(node) if isinstance(node, (str, int, float)) else None


def evaluate(expr: str, ctx: dict) -> str | None:
    """The value of a `a || b || 'lit'` expression, None when its first operand cannot be known."""
    for alt in (a.strip() for a in expr.split("||")):
        lit = re.fullmatch(r"'([^']*)'", alt)
        value = lit.group(1) if lit else lookup(alt, ctx)
        if value is None:
            return None
        if value:
            return value
    return ""


def render(text: str, ctx: dict) -> str:
    """`text` with each `${{ expr }}` the context can answer replaced by its value; the rest stays as written."""
    def one(m: re.Match) -> str:
        value = evaluate(m.group(1), ctx)
        return m.group(0) if value is None else value
    return EXPR.sub(one, text)


def cells(spec: dict) -> list[dict | None]:
    """The matrix cells of a job (`include` merged, `exclude` dropped, one built by an expression drops none), [None] for a job with no matrix or one built by an expression."""
    matrix = (spec.get("strategy") or {}).get("matrix")
    if not isinstance(matrix, dict):
        return [None]
    axes = {k: (v if isinstance(v, list) else [v]) for k, v in matrix.items() if k not in ("include", "exclude")}
    base = [dict(zip(axes, combo)) for combo in itertools.product(*axes.values())] if axes else []
    excluded = matrix.get("exclude") if isinstance(matrix.get("exclude"), list) else []
    base = [c for c in base if not any(all(c.get(k) == v for k, v in ex.items()) for ex in excluded)]
    for inc in matrix.get("include") or []:
        hit = [c for c in base if all(c.get(k) == inc[k] for k in axes if k in inc)]
        for c in hit:
            c.update({k: v for k, v in inc.items() if k not in c})
        if not hit:
            base.append(dict(inc))
    return base or [None]


def env_of(ctx: dict, *scopes: dict | None) -> dict[str, str]:
    """The `env:` values of a workflow, job and step, rendered in order, the inner scope winning; a value the context cannot answer keeps its `${{ }}` text."""
    env: dict[str, str] = {}
    for scope in scopes:
        for k, v in (scope or {}).items():
            env[k] = render(str(v), {**ctx, "env": env})
    return env


def stack_call(words: list[str]) -> Verdict | None:
    """("stack", STACK, ...) for `python -m dev.release_oracle.stand_stacks up STACK` anywhere in the command."""
    for i, w in enumerate(words[:-2]):
        if w == "-m" and words[i + 1] == STACK_MODULE and words[i + 2] == "up" and any(os.path.basename(p).startswith("python") for p in words[:i]):
            return ("stack", words[i + 3] if i + 3 < len(words) else "", (), " ".join(words))
    return None


def compose_sub(rest: list[str]) -> tuple[str, list[str]] | None:
    """(subcommand, its operand words) of the words after `compose`, None when there is no subcommand."""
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


def compose_verdict(rest: list[str], text: str, services: set[str]) -> Verdict | None:
    """A compose command judged: a read passes (`exec` and `cp` name the services they enter), any other subcommand is a start."""
    sub = compose_sub(rest)
    if sub is None:
        return ("start", None, (), text)
    name, operands = sub
    if name not in COMPOSE_READ:
        return ("start", None, tuple(operands), text)
    if name in ("exec", "cp"):
        used = tuple(o.split(":", 1)[0] for o in (operands[:1] if name == "exec" else operands) if name == "exec" or ":" in o)
        return ("use", None, tuple(s for s in used if s in services), text)
    return None


def run_is_foreground_oneshot(rest: list[str]) -> bool:
    """Whether the words after `docker run` are a `--rm` run that is not detached."""
    flags, skip = [], False
    for w in rest:
        if skip:
            skip = False
        elif w.startswith("--"):
            flags.append(w)
            skip = w in RUN_VALUED
        elif w.startswith("-") and len(w) > 1:
            flags.append(w)
            skip = w in RUN_VALUED
        else:
            break
    detached = any(f in ("--detach", "-d") or (re.fullmatch(r"-[A-Za-z]+", f) and "d" in f and f not in RUN_VALUED) for f in flags)
    return "--rm" in flags and not detached


def docker_verdict(rest: list[str], text: str, services: set[str]) -> Verdict | None:
    """A `docker` command judged by its verb: compose goes to `compose_verdict`, a read verb passes, `run` passes as a foreground `--rm` one-shot, the rest is a start."""
    j = 0
    while j < len(rest) and rest[j].startswith("-"):
        j += 2 if rest[j] in DOCKER_VALUED else 1
    verb = rest[j] if j < len(rest) else ""
    if verb == "compose":
        return compose_verdict(rest[j + 1:], text, services)
    if verb == "run":
        return None if run_is_foreground_oneshot(rest[j + 1:]) else ("start", None, (), text)
    if verb == "container":
        sub = next((w for w in rest[j + 1:] if not w.startswith("-")), "")
        return None if sub in CONTAINER_READ else ("start", None, (), text)
    return None if verb in DOCKER_READ else ("start", None, (), text)


def container_calls(words: list[str], head: int) -> list[int]:
    """The indexes of the words that call a container tool: the command itself, or a later word followed by `compose`, a flag or a verb."""
    out = []
    for k in range(head, len(words)):
        if os.path.basename(words[k]) not in CONTAINER_BINS:
            continue
        nxt = words[k + 1] if k + 1 < len(words) else ""
        if k == head or nxt == "compose" or nxt.startswith("-") or nxt in DOCKER_READ or nxt in COMPOSE_READ:
            out.append(k)
    return out


def container_verdict(words: list[str], head: int, services: set[str]) -> Verdict | None:
    """The first non-read verdict among the container calls of a command."""
    text = " ".join(words)
    for k in container_calls(words, head):
        tool = os.path.basename(words[k])
        if tool in UNREAD_BINS:
            return ("refuse", None, (), f"`{text[:80]}` runs `{tool}`, a container tool the guard does not read")
        rest = words[k + 1:]
        verdict = compose_verdict(rest, text, services) if tool == "docker-compose" else docker_verdict(rest, text, services)
        if verdict:
            return verdict
    return None


def judge(cmd: ci_shell.Cmd, services: set[str]) -> Verdict | None:
    """What one command does to the stand: a Verdict (kind, stack, services, text), None when it touches no container and runs no live suite."""
    if cmd.note:
        return ("refuse", None, (), cmd.note)
    words = list(cmd.words)
    head, _ = ci_shell.split_head(words)
    if head < 0 or head >= len(words):
        return None
    called = stack_call(words)
    if called:
        return called
    text = " ".join(words)
    if ci_shell.literal_name(words[head]) is None and not ci_shell.inert_prefix(words[head], SPECIAL):
        return ("refuse", None, (), f"`{text[:80]}` runs a command named by an expansion that resolves to no known binary")
    try:
        live = live_run.classify(words[head:])
    except ValueError as e:
        return ("refuse", None, (), f"`{text[:80]}`: {e}")
    if live == "broad":
        return ("suite", None, (), text)
    return container_verdict(words, head, services)


def uses_problem(uses: str) -> str | None:
    """Why a step's `uses:` is refused (a container image or a container-starting action), None when it is not."""
    low = uses.lower()
    if low.startswith("./"):
        return None
    if low.startswith("docker://"):
        return f"`uses: {uses}` runs a container image"
    name = low.split("@")[0]
    if not name.startswith(BUILD_ACTIONS) and any(w in name for w in ACTION_WORDS):
        return f"`uses: {uses}` is an action that runs container tools the guard does not read"
    return None


def shell_of(step: dict, *defaults: dict | None) -> str:
    """The `shell:` a step runs under: its own, else the first `defaults.run.shell` of the job and workflow, `bash` otherwise."""
    if step.get("shell"):
        return str(step["shell"])
    return next((str(d["run"]["shell"]) for d in defaults if isinstance(d, dict) and isinstance(d.get("run"), dict) and d["run"].get("shell")), "bash")


def commands_of(run: str, shell: str, env: dict[str, str]) -> list[ci_shell.Cmd]:
    """The commands of a `run:` under its shell: shell text is read, `python` code is checked for a spawned container tool, any other shell is a note."""
    name = os.path.basename(shell.split()[0]) if shell.split() else "bash"
    if name in ci_shell.SHELLS:
        return ci_shell.commands(run, env)
    if ci_shell.PYTHON.match(name):
        note = ci_shell.interpreter_note(run)
        return [ci_shell.Cmd((), note)] if note else []
    return [ci_shell.Cmd((), f"the step shell `{shell}` is not one the guard reads")]


def action_file(uses: str) -> Path | None:
    """The `action.yml` or `action.yaml` of the local action `uses` names, None when there is none."""
    return next((p for p in (ROOT / uses / "action.yml", ROOT / uses / "action.yaml") if p.is_file()), None)


def jobs_of(doc: dict) -> dict[str, dict]:
    """job -> its spec for a workflow, `runs` -> the action's runs block for a composite action."""
    if "runs" in doc:
        return {"runs": doc["runs"]}
    return {job: spec for job, spec in (doc.get("jobs") or {}).items() if isinstance(spec, dict)}


class Reader:
    """The reading of one CI file: its path, document, the compose services and the inputs its caller gave."""

    def __init__(self, path: str, doc: dict, services: set[str], inputs: dict[str, str] | None) -> None:
        defaults = {k: str(v.get("default", "")) for k, v in (doc.get("inputs") or {}).items()} if "runs" in doc else None
        self.path, self.doc, self.services, self.inputs = path, doc, services, inputs if inputs is not None else defaults

    def run(self) -> list[Step]:
        """Every judged command of every cell of every job."""
        out: list[Step] = []
        for job, spec in jobs_of(self.doc).items():
            if spec.get("services"):
                out.append(Step(f"{self.path}: {job}", self.path, job, "", 0, "refuse", None, (), "the job declares `services:` containers the stack does not start"))
            matrix = cells(spec)
            for n, cell in enumerate(matrix):
                label = f" [cell {n + 1}/{len(matrix)}]" if len(matrix) > 1 else ""
                ctx = {"matrix": cell, "inputs": self.inputs or {}}
                for index, step in enumerate(spec.get("steps") or []):
                    out += self.step(job, label, index, step, spec, ctx)
        return out

    def elided(self, step: dict) -> bool:
        """Whether the step's `if: inputs.X != 'V'` is false for the caller's inputs."""
        skip = INPUT_SKIP.match(str(step.get("if", "")).strip())
        return bool(self.inputs is not None and skip and self.inputs.get(skip.group(1)) == skip.group(2))

    def step(self, job: str, label: str, index: int, step: dict, spec: dict, ctx: dict) -> list[Step]:
        """The judged commands of one step: its `uses:`, a local action it calls, or its `run:`."""
        where = f"{self.path}: {job}{label}: {step.get('name') or step.get('uses') or f'step {index + 1}'}"
        if self.elided(step):
            return []
        uses = str(step.get("uses", ""))
        problem = uses_problem(uses)
        if problem:
            return [Step(where, self.path, job, label, index, "refuse", None, (), problem)]
        if uses.startswith("./") and action_file(uses):
            return self.action(where, job, label, index, step, uses, ctx)
        if not isinstance(step.get("run"), str):
            return []
        return self.run_step(where, job, label, index, step, spec, ctx)

    def action(self, where: str, job: str, label: str, index: int, step: dict, uses: str, ctx: dict) -> list[Step]:
        """The steps of a local action, read with the `with:` inputs the step gives and the action's defaults; its own `exec`s are judged in its own file."""
        file = action_file(uses)
        doc = yaml.safe_load(file.read_text())
        given = {k: str(v.get("default", "")) for k, v in (doc.get("inputs") or {}).items()}
        given.update({k: render(str(v), ctx) for k, v in (step.get("with") or {}).items()})
        inner = Reader(str(file.relative_to(ROOT)), doc, self.services, given).run()
        return [s._replace(where=f"{where} -> {s.where}", file=self.path, job=job, cell=label, index=index) for s in inner if s.kind != "use"]

    def run_step(self, where: str, job: str, label: str, index: int, step: dict, spec: dict, ctx: dict) -> list[Step]:
        """The judged commands of a `run:` step, its text rendered with the cell, the inputs and the `env:` scopes."""
        env = env_of(ctx, self.doc.get("env"), None if "runs" in self.doc else spec.get("env"), step.get("env"))
        rendered = render(step["run"], {**ctx, "env": env})
        shell = shell_of(step, spec.get("defaults"), self.doc.get("defaults"))
        try:
            cmds = commands_of(rendered, shell, env)
        except ValueError as e:
            return [Step(where, self.path, job, label, index, "refuse", None, (), f"the run cannot be read as shell: {e}")]
        verdicts = [v for v in (judge(c, self.services) for c in cmds) if v]
        return [Step(where, self.path, job, label, index, v[0], v[1], v[2], v[3]) for v in verdicts]


def ci_files(root: Path = ROOT) -> list[str]:
    """The workflows and composite actions the stand's stacks are started from (`.yml` and `.yaml`), as paths relative to `root`."""
    return sorted(str(p.relative_to(root)) for pat in CI_GLOBS for p in root.glob(pat))


def steps(path: str, doc: dict, services: set[str]) -> list[Step]:
    """Every judged command of one parsed CI file."""
    return Reader(path, doc, services, None).run()


def step_gaps(found: list[Step], stacks: dict[str, set[str]], largest: str) -> list[str]:
    """A refusal, a compose start outside `up STACK`, an `up` naming no registry stack or a variable, a service used before any step of its cell started it, a live run broader than the `largest` stack the cell started."""
    out: list[str] = []
    started: dict[tuple[str, str, str], set[str]] = {}
    for s in found:
        have = started.setdefault((s.file, s.job, s.cell), set())
        if s.kind == "refuse":
            out.append(f"{s.where}: {s.text}")
        elif s.kind == "start":
            out.append(f"{s.where}: `{s.text[:80]}` starts or changes containers outside `{STACK_MODULE} up STACK`")
        elif s.kind == "suite":
            out += [f"{s.where}: runs the live suite with no narrowing filter but no earlier step of the cell starts `{svc}` of the `{largest}` stack" for svc in sorted(stacks[largest] - have)]
        elif s.kind == "stack":
            out += stack_gap(s, stacks, have)
        else:
            out += [f"{s.where}: uses `{svc}` (`{s.text[:60]}`) but no earlier step of the cell starts a stack holding it" for svc in s.services if svc not in have]
    return out


def stack_gap(s: Step, stacks: dict[str, set[str]], have: set[str]) -> list[str]:
    """The gap of one `up STACK` call, and the services it adds to `have`: a `${{ }}` stack no cell value answers starts nothing, a `$VAR` is refused."""
    name = s.stack or ""
    if name.startswith("${{"):
        return []
    if name.startswith("$"):
        return [f"{s.where}: `{s.text[:80]}` names its stack by `{name}`, which no assignment, `env:` or matrix value binds"]
    if name not in stacks:
        return [f"{s.where}: `{s.text[:80]}` names no registry stack ({', '.join(stacks)})"]
    have |= stacks[name]
    return []


CASES = Path(__file__).with_name("ci_cases.json")


def case_doc(case: dict) -> dict:
    """The workflow document of one self-test case: its `raw` text, or a job of its `pre` steps and one step running `run`."""
    if "raw" in case:
        return yaml.safe_load(case["raw"])
    step = {"name": "s", **({"run": case["run"]} if "run" in case else {}), **case.get("step", {})}
    return {"on": "push", "jobs": {"j": {"runs-on": "ubuntu-latest", **case.get("job", {}), "steps": [*case.get("pre", []), step]}}}


def case_gaps(case: dict, services: set[str], stacks: dict[str, set[str]], largest: str) -> list[str]:
    """The step gaps of one self-test case."""
    return step_gaps(steps("probe.yml", case_doc(case), services), stacks, largest)


def case_checks(services: set[str], stacks: dict[str, set[str]], largest: str) -> None:
    """Every case of ci_cases.json is refused when it says `refused` and passes otherwise: the bypasses, the false positives and the accepted gaps."""
    cases = json.loads(CASES.read_text())
    assert len({c["id"] for c in cases}) == len(cases) and {c["refused"] for c in cases} == {True, False}, "the CI reader cases hold a repeated id or only one verdict"
    for case in cases:
        found = case_gaps(case, services, stacks, largest)
        assert bool(found) == case["refused"], f"{case['id']}: expected {'a gap' if case['refused'] else 'none'}, got {found}"


def template_checks() -> None:
    """`${{ }}` is rendered from the matrix cell, the inputs and the `env:` scopes; a matrix is expanded into its cells."""
    ctx = {"matrix": {"a": "x", "p": {"stack": "lean"}}, "inputs": {"stack": "full"}, "env": {"E": "v"}}
    assert render("${{ matrix.a }} ${{ matrix.p.stack }} ${{ inputs.stack }} ${{ env.E }}", ctx) == "x lean full v"
    assert render("${{ matrix.p.none || 'dflt' }}", ctx) == "dflt" and render("${{ github.sha }}", ctx) == "${{ github.sha }}"
    spec = {"strategy": {"matrix": {"a": [1, 2], "b": ["x"], "include": [{"a": 2, "c": "z"}, {"a": 3, "b": "y"}], "exclude": [{"a": 1}]}}}
    assert cells(spec) == [{"a": 2, "b": "x", "c": "z"}, {"a": 3, "b": "y"}] and cells({}) == [None]
    assert cells({"strategy": {"matrix": {"a": [1, 2], "exclude": "${{ fromJSON(x) }}"}}}) == [{"a": 1}, {"a": 2}], "a cell that only some runs leave out is read"


def self_test(services: set[str], stacks: dict[str, set[str]], largest: str) -> None:
    """The judge refuses every way a CI step reaches a container outside `up STACK`, passes every read it must, and the matrix and template reading is exact."""
    template_checks()
    case_checks(services, stacks, largest)
    assert uses_problem("docker://x") and uses_problem("hoverkraft-tech/compose-action@v2") and not uses_problem("docker/login-action@v3") and not uses_problem("./.github/actions/live-stack")
    assert ci_files(ROOT) and all(f.endswith((".yml", ".yaml")) for f in ci_files(ROOT))
    with tempfile.TemporaryDirectory() as tmp:
        for name in (".github/workflows/a.yml", ".github/workflows/b.yaml", ".github/actions/c/action.yaml"):
            (Path(tmp) / name).parent.mkdir(parents=True, exist_ok=True)
            (Path(tmp) / name).write_text("{}")
        assert ci_files(Path(tmp)) == [".github/actions/c/action.yaml", ".github/workflows/a.yml", ".github/workflows/b.yaml"], "a `.yaml` CI file is not read"
