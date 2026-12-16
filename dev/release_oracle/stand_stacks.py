"""The services a CI stack starts, read from the stand view (dev/stand/stand.json): every entry whose `stacks` names the stack.

A workflow, the live-stack action and the jobs of nightly-live name a stack and call `up STACK`; no job lists a compose service. `up` starts
every root-compose entry of the stack in one `compose_up` (the compose profiles come from the entries), then brings the stack's gate
profiles up and checks them. The self-test fails when a service a live test requires (a `live:` entry) is in no stack of its
own, when a CI file lists three or more compose services by hand, and when a stack's job does not call `up`.

    python3 -m dev.release_oracle.stand_stacks up STACK
    python3 -m dev.release_oracle.stand_stacks --self-test
"""

from __future__ import annotations

import re
import subprocess
import sys

import yaml

from ..pytools import registry
from . import stand_profiles
from .core import ROOT

ACTION = ROOT / ".github/actions/live-stack/action.yml"
NIGHTLY = ROOT / ".github/workflows/nightly-live.yml"
COMPOSE = ROOT / "docker-compose.yaml"
LIVE_STACKS = ("lean", "full")
CALLERS = {"live-full": "full", "e2e": "full", "mongo-versions": "mongo"}
CALL = "dev.release_oracle.stand_stacks up"
HAND_LIST = 3
WAIT_STACKS = ("mongo",)


def profiles_of(stack: str, profiles: dict[str, dict] | None = None, stacks: list[str] | None = None) -> dict[str, dict]:
    """The gate profiles that name `stack`; a stack the registry does not list is an error, never an empty start."""
    profiles = registry.gate_profiles() if profiles is None else profiles
    stacks = registry.load()["stacks"] if stacks is None else stacks
    if stack not in stacks:
        raise ValueError(f"stack {stack!r} is not one of the registry's stacks {stacks}")
    return {n: p for n, p in profiles.items() if stack in p.get("stacks", [])}


def stack_services(stack: str, entries: dict[str, dict] | None = None) -> dict[str, str]:
    """service -> compose profile of every root-compose entry that names `stack`, in the stand view's order."""
    entries = registry.stand_entries() if entries is None else entries
    return {n: e["profile"] for n, e in entries.items() if stack in e["stacks"] and e["file"] == registry.ROOT_COMPOSE}


def compose_args(stack: str, entries: dict[str, dict] | None = None) -> list[str]:
    """The `compose_up` arguments that start the stack: one `--profile` per compose profile its entries sit in, then `up -d` and the services."""
    members = stack_services(stack, entries)
    profiles = sorted({p for p in members.values() if p})
    flags = [f for p in profiles for f in ("--profile", p)]
    return ["docker", "compose", *flags, "up", "-d", *(["--wait"] if stack in WAIT_STACKS else []), *members]


def up(stack: str) -> int:
    """Start the stack's entries, then its gate profiles; 0 when every one is up, 1 with the refusal text when one is not, 2 for an unknown stack."""
    try:
        profiles = profiles_of(stack)
    except ValueError as e:
        print(e, flush=True)
        return 2
    args = compose_args(stack)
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


def hand_lists(text: str, services: set[str]) -> list[str]:
    """The lines of a CI file that name `HAND_LIST` or more distinct compose services."""
    lines = (line.strip() for line in text.splitlines())
    return [line for line in lines if not line.startswith("#") and len(services & set(re.findall(r"[A-Za-z0-9_.-]+", line))) >= HAND_LIST]


def ci_files() -> list[str]:
    """The workflows and composite actions the stand's stacks are started from, as repo-relative paths."""
    return sorted(str(p.relative_to(ROOT)) for pat in (".github/workflows/*.yml", ".github/actions/*/action.yml") for p in ROOT.glob(pat))


def calls_up(workflow: dict, job: str, stack: str) -> bool:
    """Does a step of the workflow's `job` run `up STACK`?"""
    return any(f"{CALL} {stack}" in (step.get("run") or "") for step in workflow["jobs"][job]["steps"])


def action_calls_up(action: dict) -> bool:
    """Does the live-stack action's `Start services` step run `up "$STACK"`?"""
    step = next(s for s in action["runs"]["steps"] if s.get("name") == "Start services")["run"]
    return f'{CALL} "$STACK"' in step


def live_gaps() -> list[str]:
    """The gaps of this checkout: a live service in no stack, a hand list in a CI file, a stack caller that does not call `up`."""
    compose = set(yaml.safe_load(COMPOSE.read_text())["services"])
    required = required_services(registry.live_services(), compose)
    found = gaps(required, {s: set(stack_services(s)) for s in LIVE_STACKS})
    found += [f"{f}: hand list: {line[:90]}" for f in ci_files() for line in hand_lists((ROOT / f).read_text(), compose)]
    nightly = yaml.safe_load(NIGHTLY.read_text())
    found += [f"{job}: no step runs `{CALL} {stack}`" for job, stack in CALLERS.items() if not calls_up(nightly, job, stack)]
    if not action_calls_up(yaml.safe_load(ACTION.read_text())):
        found.append(f"live-stack action: `Start services` does not run `{CALL} \"$STACK\"`")
    return found


def self_test() -> None:
    """A stack starts exactly the entries that name it, an unknown stack is refused, and a live service in no stack, a hand list or a caller without `up` is a gap."""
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
    assert stack_services("lean", view) == {"p": "", "q": "pool"} and compose_args("lean", view) == ["docker", "compose", "--profile", "pool", "up", "-d", "p", "q"]
    assert compose_args("full", view)[:6] == ["docker", "compose", "--profile", "pool", "--profile", "replica"] and compose_args("full", view)[-3:] == ["p", "q", "r"]
    assert compose_args("mongo", view) == ["docker", "compose", "--profile", "shard", "up", "-d", "--wait", "t"]
    assert gaps({"x", "y"}, {"lean": {"x", "y", "z"}, "full": {"x"}}) == ["full: y"]
    names = {"alpha", "beta", "gamma", "delta"}
    assert hand_lists("docker compose up -d alpha beta gamma", names) == ["docker compose up -d alpha beta gamma"]
    assert hand_lists("docker compose up -d alpha beta\n# alpha beta gamma delta\nservices=\"alpha beta delta\"", names) == ['services="alpha beta delta"']
    job = {"jobs": {"j": {"steps": [{"run": f"x\n{CALL} full"}, {"name": "n"}]}}}
    assert calls_up(job, "j", "full") and not calls_up(job, "j", "lean")
    job["jobs"]["j"]["steps"][0]["run"] = "x"
    assert not calls_up(job, "j", "full"), "a job that does not call `up` starts no stack"
    action = {"runs": {"steps": [{"name": "Start services", "run": f'{CALL} "$STACK"'}]}}
    assert action_calls_up(action)
    action["runs"]["steps"][0]["run"] = "true"
    assert not action_calls_up(action)
    assert required_services({"a": "", "b": "p", "z": ""}, {"a", "b", "c"}) == {"a", "b"}
    assert len(required_services(registry.live_services(), set(yaml.safe_load(COMPOSE.read_text())["services"]))) >= 20, "the stand registry names too few live services; the guard is vacuous"
    assert set(registry.load()["stacks"]) >= {"core", *LIVE_STACKS, "mongo"}
    assert {s for e in registry.stand_entries().values() for s in e["stacks"]} <= set(registry.load()["stacks"]), "an entry names a stack the registry does not list"
    assert all(stack_services(s) for s in registry.load()["stacks"]), "a registry stack no entry names starts nothing"
    assert set(stack_services("core")) <= set(stack_services("lean")) <= set(stack_services("full")), "a larger stack must hold every service of a smaller one"
    found = live_gaps()
    assert not found, f"a stack is not derived from the stand entries: {found}"
    print("stand_stacks self-test ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    elif len(sys.argv) == 3 and sys.argv[1] == "up":
        sys.exit(up(sys.argv[2]))
    else:
        sys.exit("usage: python3 -m dev.release_oracle.stand_stacks (up STACK | --self-test)")
