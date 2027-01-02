"""The services a CI stack starts, read from the stand view (dev/stand/stand.json): every entry whose `stacks` names the stack.

A running service of the stack that was started from another checkout is refused before anything is recreated (`STAND-STACK-FOREIGN-CHECKOUT`,
naming that checkout and the one command that fixes it); a stand with nothing running starts as before.

A workflow, the live-stack action and the jobs of nightly-live name a stack and call `up STACK`; no step starts a compose service by
name. `up` starts every root-compose entry of the stack in one `compose_up` (the compose profiles come from the entries, `--wait` from
the stack's `wait` in dev/stand/registry.yaml), once more when a service left its first start (`UP_ATTEMPTS`), then brings the stack's gate profiles up and checks them. The CI files are read by
`ci_steps` as an allowlist: every command of every `run:` (wrappers, heredocs, `-c` bodies, make recipes, script files and `${{ }}`
matrix cells read) is judged, and only `compose exec|cp|logs|ps|down`, a foreground `docker run --rm`, `docker stats` and `up STACK`
may touch a container; any other container command, a command no expansion resolves, a job `services:` block and a `docker://` or
compose action is a refusal. The self-test fails on a refusal, on an `up` naming no registry stack, on a step that execs or copies into
a service no earlier step of its cell started, on a cell that runs the live suite with no narrowing filter without starting every
service of the largest live stack, on a live service in no stack, on a stack with no `wait` flag and on a stack whose entries drift
from the statement-truth servers.

    python3 -m dev.release_oracle.stand_stacks up STACK
    python3 -m dev.release_oracle.stand_stacks --callers
    python3 -m dev.release_oracle.stand_stacks --self-test
"""

from __future__ import annotations

import contextlib
import io
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable, Collection
from dataclasses import dataclass
from pathlib import Path
from unittest import mock

import yaml

from ..pytools import registry, statement_truth_mysql
from . import ci_shell, ci_steps, live_run, readiness
from .ci_steps import ci_files, step_gaps
from .core import ROOT

COMPOSE = ROOT / "docker-compose.yaml"
LIVE_STACKS = ("lean", "full")
MODULE = ci_steps.STACK_MODULE
PROJECT_LABEL = "com.docker.compose.project"
SERVICE_LABEL = "com.docker.compose.service"
DIR_LABEL = "com.docker.compose.project.working_dir"
FOREIGN = "STAND-STACK-FOREIGN-CHECKOUT"


@dataclass(frozen=True)
class Placed:
    """A running container of the stand project: its compose service and the checkout it was started from."""

    service: str
    checkout: str


class Unreadable(Exception):
    """Docker could not say which containers run."""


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


def project_name() -> str:
    """The compose project of the stand: `COMPOSE_PROJECT_NAME`, else `rivet`."""
    return os.environ.get("COMPOSE_PROJECT_NAME") or "rivet"


def parse_placed(text: str) -> list[Placed]:
    """The `service<TAB>checkout` rows of a `docker ps` listing."""
    rows = [line.split("\t") for line in text.splitlines() if line.strip()]
    return [Placed(r[0], r[1] if len(r) > 1 else "") for r in rows]


def running_placed(project: str) -> list[Placed]:
    """Every running container of the compose project with the checkout it was started from, read from its compose labels."""
    fmt = f'{{{{.Label "{SERVICE_LABEL}"}}}}\t{{{{.Label "{DIR_LABEL}"}}}}'
    try:
        p = subprocess.run(["docker", "ps", "--filter", f"label={PROJECT_LABEL}={project}", "--format", fmt], capture_output=True, text=True, timeout=60, check=False)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise Unreadable(f"docker ps: {type(e).__name__}: {e}") from e
    if p.returncode:
        raise Unreadable(f"docker ps exited {p.returncode}: {p.stderr.strip()[-200:]}")
    return parse_placed(p.stdout)


def foreign_checkouts(services: Collection[str], placed: list[Placed], here: Path = ROOT) -> dict[str, list[str]]:
    """checkout -> the stack's services running from it, for every checkout other than `here`."""
    found: dict[str, list[str]] = {}
    for item in placed:
        if item.service in services and os.path.realpath(item.checkout) != os.path.realpath(here):
            found.setdefault(item.checkout, []).append(item.service)
    return {c: sorted(s) for c, s in sorted(found.items())}


def foreign_refusal(stack: str, project: str, foreign: dict[str, list[str]], here: Path = ROOT) -> str:
    """The coded refusal naming each other checkout the stack's running services were started from and the remedy; "" when there is none."""
    if not foreign:
        return ""
    parts = []
    for checkout, services in foreign.items():
        remedy = f"run `python3 -m {MODULE} up {stack}` from {checkout}" if Path(checkout).is_dir() else f"{checkout} is gone: `docker compose -p {project} down`, then run it again"
        parts.append(f"{', '.join(services)} run from {checkout} ({remedy})")
    return f"{FOREIGN}: stack {stack}: nothing was recreated, this checkout is {here}: " + "; ".join(parts)


def up(stack: str, running: Callable[[str], list[Placed]] = running_placed) -> int:
    """Start the stack's entries, then its gate profiles; 0 when every one is up, 1 with the refusal text when one is not or a running service of the stack was started from another checkout, 2 for an unknown stack."""
    try:
        profiles = profiles_of(stack)
        args = compose_args(stack)
    except ValueError as e:
        print(e, flush=True)
        return 2
    project = project_name()
    try:
        text = foreign_refusal(stack, project, foreign_checkouts(stack_services(stack), running(project)))
    except Unreadable as e:
        text = f"stack {stack}: cannot learn which checkout the running services were started from: {e}"
    if text:
        print(text, flush=True)
        return 1
    for attempt in range(1, readiness.UP_ATTEMPTS + 1):
        started = subprocess.run([sys.executable, "-m", "dev.pytools.compose_up", *args], cwd=ROOT, check=False).returncode
        if not started or attempt == readiness.UP_ATTEMPTS:
            break
        print(f"stack {stack}: attempt {attempt} of {readiness.UP_ATTEMPTS} exited {started}; starting it again", flush=True)
    if started:
        print(f"stack {stack}: `{' '.join(args)}` exited {started}", flush=True)
        return 1
    down = readiness.bring_up(profiles)
    text = readiness.refusal(down, profiles)
    print(text or f"stack {stack}: {len(stack_services(stack))} services up, gate profiles up: {', '.join(profiles) or 'none'}", flush=True)
    return 1 if text else 0


def required_services(live: dict[str, str], compose_services: set[str]) -> set[str]:
    """The compose services a live test names in the stand registry."""
    return {n for n in live if n in compose_services}


def gaps(required: set[str], started: dict[str, set[str]]) -> list[str]:
    """`stack: service` for each required service a stack does not start."""
    return [f"{stack}: {svc}" for stack, have in started.items() for svc in sorted(required - have)]


def derived_steps(files: list[str] | None = None) -> list[ci_steps.Step]:
    """The derived callers: every judged command of the CI files, per matrix cell, in file and step order."""
    services = set(yaml.safe_load(COMPOSE.read_text())["services"])
    return [s for f in (ci_files() if files is None else files) for s in ci_steps.steps(f, yaml.safe_load((ROOT / f).read_text()), services)]


def stack_sets() -> dict[str, set[str]]:
    """stack -> the compose services it starts, for every registry stack."""
    return {s: set(stack_services(s)) for s in stacks_spec()}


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
    return found + step_gaps(derived_steps(), stack_sets(), LIVE_STACKS[-1])


def unit_cases() -> None:
    """A stack starts exactly its entries with its registry `wait`, and a registry stack nobody lists is refused."""
    spec = {"a": {"services": ["sa"], "stacks": ["lean"]}, "b": {"services": ["sb1", "sb2"], "stacks": ["lean", "mongo"]}, "c": {"services": ["sc"]}}
    known = ["core", "lean", "mongo"]
    assert list(profiles_of("lean", spec, known)) == ["a", "b"] and list(profiles_of("mongo", spec, known)) == ["b"] and profiles_of("core", spec, known) == {}
    try:
        profiles_of("lan", spec, known)
    except ValueError:
        pass
    else:
        raise AssertionError("a stack the registry does not list must be refused")
    with contextlib.redirect_stdout(io.StringIO()):
        assert up("no-such-stack") == 2
    entry = {"file": registry.ROOT_COMPOSE, "profile": "", "stacks": ["lean", "full"]}
    view = {"p": entry, "q": {**entry, "profile": "pool"}, "r": {**entry, "stacks": ["full"], "profile": "replica"}, "s": {**entry, "file": "dev/other.yaml"}, "t": {**entry, "stacks": ["shards"], "profile": "shard"}}
    flags = {"lean": {"wait": False}, "full": {"wait": False}, "shards": {"wait": True}, "bare": {}}
    assert stack_services("lean", view) == {"p": "", "q": "pool"} and compose_args("lean", view, flags) == ["docker", "compose", "--profile", "pool", "up", "-d", "p", "q"]
    assert compose_args("full", view, flags)[:6] == ["docker", "compose", "--profile", "pool", "--profile", "replica"] and compose_args("full", view, flags)[-3:] == ["p", "q", "r"]
    assert compose_args("shards", view, flags) == ["docker", "compose", "--profile", "shard", "up", "-d", "--wait", "t"]
    try:
        waits("bare", flags)
    except ValueError:
        pass
    else:
        raise AssertionError("a stack with no `wait` flag must be refused")
    assert gaps({"x", "y"}, {"lean": {"x", "y", "z"}, "full": {"x"}}) == ["full: y"]
    assert required_services({"a": "", "b": "p", "z": ""}, {"a", "b", "c"}) == {"a", "b"}


def up_cases() -> None:
    """`up STACK` starts the stack through `dev.pytools.compose_up` with `compose_args`, then its gate profiles; a start that fails twice or a down profile exits 1."""
    ran: list[list[str]] = []

    def fake(cmd: list[str], **_: object) -> mock.Mock:
        """Records the command and exits as `code` says."""
        ran.append(cmd)
        return mock.Mock(returncode=codes[len(ran) - 1])

    for codes, down, want in (((0,), {}, 0), ((3, 0), {}, 0), ((3, 3), {}, 1), ((0,), {"mysql-stmt": "down"}, 1)):
        ran.clear()
        with mock.patch.object(subprocess, "run", fake), mock.patch.object(readiness, "bring_up", return_value=down), contextlib.redirect_stdout(io.StringIO()):
            assert up("mysql-stmt", lambda project: []) == want, f"`up` exited wrongly for compose_up {codes}, profiles down {down}"
        assert ran == [[sys.executable, "-m", "dev.pytools.compose_up", *compose_args("mysql-stmt")]] * len(codes), f"`up` did not start the stack through compose_up: {ran}"


def foreign_cases() -> None:
    """A running service of the stack started from another checkout is refused before anything is recreated; a fresh stand, this checkout and a service outside the stack are not."""
    here = ROOT
    services = set(stack_services("mysql-stmt"))
    one = sorted(services)[0]
    placed = [Placed(one, "/other/checkout"), Placed("not-in-the-stack", "/third"), Placed(one, str(here)), Placed("blank", "")]
    assert foreign_checkouts(services, placed, here) == {"/other/checkout": [one]}
    assert foreign_checkouts(services, [], here) == {} and foreign_checkouts(services, [Placed(one, str(here))], here) == {}
    assert parse_placed(f"{one}\t/a\n\nb\t\n") == [Placed(one, "/a"), Placed("b", "")]
    with tempfile.TemporaryDirectory() as tmp:
        live = foreign_refusal("lean", "rivet", {tmp: ["postgres", "duckdb"]}, here)
        assert live.startswith(f"{FOREIGN}: stack lean: nothing was recreated") and f"postgres, duckdb run from {tmp}" in live and f"run `python3 -m {MODULE} up lean` from {tmp}" in live, live
    gone = foreign_refusal("lean", "rivet", {"/no/such/checkout": ["postgres"]}, here)
    assert "/no/such/checkout is gone" in gone and "docker compose -p rivet down" in gone, gone
    assert foreign_refusal("lean", "rivet", {}, here) == ""
    for running, want, started in (([], 0, True), ([Placed(one, str(here))], 0, True), ([Placed(one, "/other/checkout")], 1, False)):
        ran: list[list[str]] = []
        brought: list[object] = []

        def fake(cmd: list[str], **_: object) -> mock.Mock:
            """Records the command and exits 0."""
            ran.append(cmd)
            return mock.Mock(returncode=0)

        with mock.patch.object(subprocess, "run", fake), mock.patch.object(readiness, "bring_up", lambda profiles: brought.append(profiles) or {}), contextlib.redirect_stdout(io.StringIO()) as out:
            assert up("mysql-stmt", lambda project: running) == want, f"`up` exited wrongly with {running} running"
        assert bool(ran) == started and bool(brought) == started, f"`up` recreated or started something past a foreign checkout: {ran}"
        assert (FOREIGN in out.getvalue()) == (not started), out.getvalue()

    def unreadable(project: str) -> list[Placed]:
        """A docker that cannot say."""
        raise Unreadable("daemon down")

    with mock.patch.object(subprocess, "run", side_effect=AssertionError("started past an unreadable docker")), contextlib.redirect_stdout(io.StringIO()) as out:
        assert up("mysql-stmt", unreadable) == 1 and "daemon down" in out.getvalue()


def plain_docs(root: Path = ROOT) -> dict[str, dict]:
    """Every YAML file under `.github/workflows` and `.github/actions` by a plain walk and parse, file -> document."""
    paths = [p for d in ("workflows", "actions") for p in (root / ".github" / d).rglob("*.y*ml")]
    return {str(p.relative_to(root)): yaml.safe_load(p.read_text()) for p in sorted(paths)}


def plain_steps(doc: dict) -> list[tuple[str, int, dict]]:
    """(job, index, step) of every step of a workflow or composite action document."""
    jobs = doc.get("jobs") or {"runs": doc.get("runs") or {}}
    return [(job, i, step) for job, body in jobs.items() for i, step in enumerate(body.get("steps") or [])]


def plain_sites(docs: dict[str, dict]) -> dict[str, set[tuple[str, str, int]]]:
    """(file, job, step index) of every step that calls `up STACK` (`stack`, a local action that does counts, `none` starts nothing) or runs a compose `exec`/`cp` (`use`), by a regex over the raw `run:` text, sharing no code with the reader."""
    out: dict[str, set[tuple[str, str, int]]] = {"stack": set(), "use": set()}
    skip: dict[str, str] = {}
    for f, doc in docs.items():
        for job, i, step in plain_steps(doc):
            run = step.get("run") or ""
            if re.search(r"stand_stacks\s+up\s", run):
                out["stack"].add((f, job, i))
                skipped = re.search(r"inputs\.stack\s*!=\s*'([^']*)'", str(step.get("if") or ""))
                if f.startswith(".github/actions/") and skipped:
                    skip[Path(f).parent.name] = skipped.group(1)
            if re.search(r"\b(?:compose|docker)\s+(?:-\S+\s+)*(?:exec|cp)\s", run):
                out["use"].add((f, job, i))
    for f, doc in docs.items():
        for job, i, step in plain_steps(doc):
            name = str(step.get("uses") or "").removeprefix("./.github/actions/")
            if name in skip and str((step.get("with") or {}).get("stack")) != skip[name]:
                out["stack"].add((f, job, i))
    return out


def same_nonempty(read: Collection, plain: Collection, what: str) -> None:
    """The reader's set equals the plain scan's and the plain scan finds something; two empty sets are a vacuous guard."""
    read, plain = set(read), set(plain)
    if not plain:
        raise ValueError(f"{what}: the plain scan finds nothing, so this equality is a vacuous guard (reader: {len(read)})")
    if read != plain:
        raise ValueError(f"{what}: the reader judged {len(read)}, a plain scan finds {len(plain)}: {sorted(read ^ plain)}")


def live_case(live: dict[str, str], x_stand: dict, compose: set[str]) -> None:
    """The live services the registry reads equal the compose services whose `x-stand` entry has `live`, and are not empty."""
    plain_live = {n for n, e in x_stand["services"].items() if e.get("live") and n in compose}
    same_nonempty(required_services(live, compose), plain_live, "the live services of the registry and the `live` entries of docker-compose.yaml")


def site_cases(derived: list[ci_steps.Step], docs: dict[str, dict], files: Collection[str]) -> None:
    """The reader's CI files, `stack` steps and `use` steps equal what a plain walk, YAML parse and regex find, each non-empty."""
    same_nonempty(files, docs, "the CI files of the reader and a plain walk of the workflows and actions")
    plain = plain_sites(docs)
    for kind in ("stack", "use"):
        same_nonempty({(s.file, s.job, s.index) for s in derived if s.kind == kind}, plain[kind], f"the `{kind}` steps")


def refusal(call: Callable[[], None]) -> str:
    """The message of the ValueError `call` raises; a call that returns is a failure."""
    try:
        call()
    except ValueError as e:
        return str(e)
    raise AssertionError("an equality that compares nothing must be refused")


def vacuous_cases() -> None:
    """Each equality refuses an empty plain side, and an empty tree refuses the file, stack, use and live-service cases."""
    same_nonempty({"a"}, {"a"}, "x")
    assert "vacuous" in refusal(lambda: same_nonempty(set(), set(), "x"))
    assert "vacuous" in refusal(lambda: same_nonempty({"a"}, set(), "x"))
    assert "judged 0" in refusal(lambda: same_nonempty(set(), {"a"}, "x"))
    with tempfile.TemporaryDirectory() as tmp:
        assert plain_docs(Path(tmp)) == {} and ci_files(Path(tmp)) == []
        assert "vacuous" in refusal(lambda: site_cases([], plain_docs(Path(tmp)), ci_files(Path(tmp))))
    up = "python3 -m dev.release_oracle.stand_stacks up core"
    calls = {"w.yml": {"jobs": {"j": {"steps": [{"run": up}]}}}}
    stack = ci_steps.Step("run", "w.yml", "j", "j", 0, "stack", "core", (), up)
    assert "`stack` steps" in refusal(lambda: site_cases([], {"w.yml": {"jobs": {}}}, ["w.yml"]))
    assert "`stack` steps" in refusal(lambda: site_cases([], calls, ["w.yml"]))
    assert "`use` steps" in refusal(lambda: site_cases([stack], calls, ["w.yml"]))
    unlisted = {"services": {"a": {}, "b": {}}}
    assert "vacuous" in refusal(lambda: live_case({}, unlisted, {"a", "b"}))
    assert "vacuous" in refusal(lambda: live_case({"a": ""}, unlisted, {"a", "b"}))
    live_case({"a": ""}, {"services": {"a": {"live": "x"}, "b": {}}}, {"a", "b"})


def tree_cases() -> None:
    """The stand registry, its stacks and the CI files of this checkout agree."""
    compose = set(yaml.safe_load(COMPOSE.read_text())["services"])
    live_case(registry.live_services(), yaml.safe_load(COMPOSE.read_text())["x-stand"], compose)
    assert set(stacks_spec()) >= {"core", *LIVE_STACKS, "mongo", "mysql-stmt"}
    assert {s for e in registry.stand_entries().values() for s in e["stacks"]} <= set(stacks_spec()), "an entry names a stack the registry does not list"
    assert all(stack_services(s) for s in stacks_spec()), "a registry stack no entry names starts nothing"
    assert set(stack_services("core")) <= set(stack_services("lean")) <= set(stack_services("full")), "a larger stack must hold every service of a smaller one"
    assert {sv.service for sv in statement_truth_mysql.SERVERS.values()} == set(stack_services("mysql-stmt")), "the statement-truth servers drift from the `mysql-stmt` stack"
    site_cases(derived_steps(), plain_docs(), ci_files())
    found = live_gaps()
    assert not found, f"a stack is not derived from the stand entries: {found}"


def self_test() -> None:
    """The stack derivation, `up`, the CI reader (shell, live-run filter, judge and its cases) and this checkout's CI files are all checked."""
    unit_cases()
    up_cases()
    foreign_cases()
    vacuous_cases()
    ci_shell.self_test()
    live_run.self_test()
    ci_steps.self_test(set(yaml.safe_load(COMPOSE.read_text())["services"]), stack_sets(), LIVE_STACKS[-1])
    tree_cases()
    print("stand_stacks self-test ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    elif sys.argv[1:] == ["--callers"]:
        rows = dict.fromkeys(
            "\t".join([s.file, s.job, str(s.index), s.stack or "-", " ".join(s.services) or "-", "action" if " -> " in s.where else "run"])
            for s in derived_steps()
            if s.kind in ("stack", "start")
        )
        sys.stdout.writelines(f"{row}\n" for row in rows)
    elif len(sys.argv) == 3 and sys.argv[1] == "up":
        sys.exit(up(sys.argv[2]))
    else:
        sys.exit("usage: python3 -m dev.release_oracle.stand_stacks (up STACK | --callers | --self-test)")
