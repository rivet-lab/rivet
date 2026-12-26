#!/usr/bin/env python3
"""Wait until every started service of the docker stand answers, or fail naming the one that did not.

    stand_wait.py [SERVICE ...]   wait for the named compose services, or for every one compose has started
    stand_wait.py --self-test

Readiness is read from docker, not listed here: the compose healthcheck is its definition (ADR-0043 H2). A service
is ready when docker calls it healthy and its budget is that healthcheck's own (start period + retries x interval).
A running service that declares no healthcheck, a container that exited, or one that never started fails at once.
`--self-test` also grades the compose files: every service declares a healthcheck, and one that reads `/dev/tcp`
runs under `bash -c`. The failure prints `docker compose ps -a` and the log tail of each service that did not
answer, and exits 1.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILES = ("docker-compose.yaml", "dev/stand/docker-compose.yaml")
BASH_C = re.compile(r"\bbash\s+-[a-z]*c\b")
REQUEST_LINE = re.compile(r"\b[A-Z]+ /\S* (HTTP/\d\.\d)")
PRINTF_EOL = re.compile(r"\\r\\n|\\n")
POLL_S = 2
MARGIN_S = 60
LOG_TAIL = 40


@dataclass(frozen=True)
class Service:
    """One started container as docker reports it: what to probe and for how long."""

    name: str
    state: str
    health: str | None
    budget_s: float
    exit_code: int = 0


def run(argv: Sequence[str]) -> str:
    """The stdout of `argv`; a failing command raises with its stderr."""
    done = subprocess.run(list(argv), capture_output=True, text=True, check=False)
    if done.returncode:
        raise SystemExit(f"stand_wait: `{' '.join(argv)}` exited {done.returncode}: {done.stderr.strip()}")
    return done.stdout


def inspect_services(runner: Callable[[Sequence[str]], str], names: Sequence[str]) -> list[Service]:
    """The started services named in `names` (all when empty) with the readiness docker declares for each."""
    ids = runner(["docker", "compose", "ps", "-aq", *names]).split()
    if not ids:
        return []
    out = []
    for box in json.loads(runner(["docker", "inspect", *ids])):
        labels = box["Config"].get("Labels") or {}
        hc = box["Config"].get("Healthcheck") or {}
        health = (box["State"].get("Health") or {}).get("Status") if hc.get("Test") and hc["Test"] != ["NONE"] else None
        budget = (hc.get("StartPeriod", 0) + hc.get("Retries", 3) * max(hc.get("Interval", 30_000_000_000), hc.get("Timeout", 0))) / 1e9 + MARGIN_S
        out.append(Service(labels.get("com.docker.compose.service") or box["Name"].lstrip("/"), box["State"]["Status"], health, budget,
                           box["State"].get("ExitCode", 0)))
    return sorted(out, key=lambda s: s.name)


def declares_health(svc: dict) -> bool:
    """Whether a compose service's `healthcheck:` defines a check: `disable: true` or a `NONE` test defines none."""
    hc = svc.get("healthcheck")
    if not isinstance(hc, dict) or hc.get("disable") is True:
        return False
    test = hc.get("test")
    return not (isinstance(test, list) and test[:1] == ["NONE"])


def without_healthcheck(compose_text: str) -> list[str]:
    """Every service of a compose text that declares no healthcheck."""
    import yaml

    return sorted(name for name, svc in (yaml.safe_load(compose_text).get("services") or {}).items() if not declares_health(svc))


def tcp_healthchecks(compose_text: str) -> dict[str, bool]:
    """Every service whose healthcheck reads `/dev/tcp`, mapped to whether that test runs under `bash -c`."""
    import yaml  # the wait itself needs only the standard library

    found = {}
    for name, svc in (yaml.safe_load(compose_text).get("services") or {}).items():
        test = (svc.get("healthcheck") or {}).get("test") or []
        words = " ".join([test] if isinstance(test, str) else map(str, test))
        if "/dev/tcp" in words:
            found[name] = bool(BASH_C.search(words))
    return found


def request_has_host(words: str) -> bool:
    """Whether the printf'd HTTP request in `words` is HTTP/1.1 with a Host header before the blank line that ends its headers."""
    line = REQUEST_LINE.search(words)
    if line is None or line.group(1) != "HTTP/1.1":
        return False
    lines = PRINTF_EOL.split(words[line.end():])
    if lines[0] != "" or "" not in lines[1:]:
        return False
    headers = lines[1:lines.index("", 1)]
    return any(h.lower().startswith("host:") for h in headers)


def http_without_host(compose_text: str) -> list[str]:
    """Every service whose /dev/tcp healthcheck sends an HTTP request that is not HTTP/1.1 with a Host header inside its headers."""
    import yaml

    bad = []
    for name, svc in (yaml.safe_load(compose_text).get("services") or {}).items():
        test = (svc.get("healthcheck") or {}).get("test") or []
        words = " ".join([test] if isinstance(test, str) else map(str, test))
        if "/dev/tcp" in words and "HTTP/" in words and not request_has_host(words):
            bad.append(name)
    return sorted(bad)


def verdict(svc: Service) -> str:
    """`ready`, `waiting` or `failed` for one service from its container state and its docker health."""
    if svc.state in ("exited", "dead"):
        return "ready" if svc.state == "exited" and svc.exit_code == 0 else "failed"
    if svc.state == "created":
        return "failed"
    if svc.health is None:
        return "failed" if svc.state == "running" else "waiting"
    return {"healthy": "ready", "unhealthy": "failed"}.get(svc.health, "waiting")


def wait(names: Sequence[str] = (), *, runner: Callable[[Sequence[str]], str] = run,
         clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep, say: Callable[[str], None] = print) -> list[str]:
    """The names of the services that did not answer within their budgets (empty when all did)."""
    start = clock()
    pending = inspect_services(runner, names)
    if not pending:
        say("stand_wait: no started service to wait for")
        return []
    budgets = {s.name: s.budget_s for s in pending}
    say(f"stand_wait: waiting for {len(pending)} service(s): {', '.join(s.name for s in pending)}")
    failed: list[str] = []
    while pending:
        still = []
        for svc in pending:
            v = verdict(svc)
            if v == "ready":
                say(f"  ready   {svc.name} ({clock() - start:.0f}s)")
            elif v == "failed" and svc.health is None and svc.state == "running":
                say(f"  FAILED  {svc.name}: declares no healthcheck, so readiness has no definition (ADR-0043 H2)")
                failed.append(svc.name)
            elif v == "failed":
                say(f"  FAILED  {svc.name}: container {svc.state}, health {svc.health}")
                failed.append(svc.name)
            elif clock() - start > budgets[svc.name]:
                say(f"  FAILED  {svc.name}: not ready within {budgets[svc.name]:.0f}s")
                failed.append(svc.name)
            else:
                still.append(svc.name)
        if not still:
            break
        sleep(POLL_S)
        pending = inspect_services(runner, still)
        for gone in sorted(set(still) - {s.name for s in pending}):
            say(f"  FAILED  {gone}: the container is gone")
            failed.append(gone)
    return failed


def main(argv: Sequence[str]) -> int:
    """Wait; on failure show the stand and the log tail of every service that did not answer."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("services", nargs="*")
    ap.add_argument("--self-test", action="store_true")
    ns = ap.parse_args(argv)
    if ns.self_test:
        return self_test()
    failed = wait(ns.services)
    if failed:
        print(f"::error::stand_wait: {', '.join(failed)} did not become ready", flush=True)
        print(run(["docker", "compose", "ps", "-a"]))
        for name in failed:
            print(f"--- {name} ---\n{run(['docker', 'compose', 'logs', '--tail', str(LOG_TAIL), name])}")
        return 1
    return 0


def _box(name: str, state: str = "running", health: str | None = None, hc: bool = True, code: int = 0) -> dict:
    """A `docker inspect` record, as much of it as `inspect_services` reads."""
    cfg = {"Labels": {"com.docker.compose.service": name}}
    if hc:
        cfg["Healthcheck"] = {"Test": ["CMD", "true"], "Interval": 10_000_000_000, "Retries": 3, "StartPeriod": 5_000_000_000}
    st = {"Status": state, "ExitCode": code, **({"Health": {"Status": health}} if health else {})}
    return {"Name": "/" + name, "Config": cfg, "State": st}


def self_test() -> int:
    """A healthy stand passes; an unhealthy, an exited, a never-ready and a healthcheck-less service each fail by name."""
    now = [0.0]

    def play(boxes_by_poll: list[list[dict]], names: Sequence[str] = ()) -> tuple[list[str], list[str]]:
        polls, lines, now[0] = [0], [], 0.0

        def runner(argv: Sequence[str]) -> str:
            if not boxes_by_poll:
                return ""
            if argv[:3] == ["docker", "compose", "ps"]:
                boxes = boxes_by_poll[min(polls[0], len(boxes_by_poll) - 1)]
                return " ".join(b["Name"].lstrip("/") for b in boxes)
            polls[0] += 1
            return json.dumps(boxes_by_poll[min(polls[0] - 1, len(boxes_by_poll) - 1)])

        def sleep(s: float) -> None:
            now[0] += s

        return wait(names, runner=runner, clock=lambda: now[0], sleep=sleep, say=lines.append), lines

    failed, _ = play([[_box("a", health="healthy"), _box("b", health="healthy")]])
    assert failed == [], failed
    failed, _ = play([[_box("a", health="starting")], [_box("a", health="healthy")]])
    assert failed == [], "a service that turns healthy on the second look failed"
    failed, _ = play([[_box("a", health="healthy"), _box("b", health="unhealthy")]])
    assert failed == ["b"], failed
    failed, _ = play([[_box("a", state="exited", hc=False, code=1)]])
    assert failed == ["a"], "a crashed container was waited for"
    failed, _ = play([[_box("job", state="exited", hc=False, code=0)]])
    assert failed == [], "a one-shot container that finished was refused"
    failed, lines = play([[_box("c", state="created", health=None)]])
    assert failed == ["c"] and not any("not ready within" in x for x in lines), "a container that never started was waited for its whole budget"
    failed, lines = play([[_box("a", health="starting")]])
    assert failed == ["a"] and any("not ready within" in x for x in lines), "a service that never turned healthy did not fail"
    failed, lines = play([[_box("q", hc=False)]])
    assert failed == ["q"] and any("declares no healthcheck" in x for x in lines), "a running service without a healthcheck was ready"
    failed, lines = play([])
    assert failed == [] and any("no started service" in x for x in lines), lines
    bare = {rel: without_healthcheck((ROOT / rel).read_text()) for rel in COMPOSE_FILES}
    assert not any(bare.values()), f"a stand service declares no healthcheck: {bare}"
    assert without_healthcheck("services:\n  p:\n    image: x\n") == ["p"], "a service without a healthcheck was not found"
    compose = [(rel, tcp_healthchecks((ROOT / rel).read_text())) for rel in COMPOSE_FILES]
    checked = {f"{rel}:{name}": ok for rel, found in compose for name, ok in found.items()}
    assert checked, "no healthcheck reads /dev/tcp: the guard that every one runs under bash -c graded nothing"
    assert all(checked.values()), f"a /dev/tcp healthcheck runs under the image's sh, which has no /dev/tcp: {sorted(k for k, ok in checked.items() if not ok)}"
    shell = 'services:\n  p:\n    healthcheck:\n      test: ["CMD-SHELL", "%s"]\n'
    assert tcp_healthchecks(shell % "(echo > /dev/tcp/127.0.0.1/6033) || exit 1") == {"p": False}, "a /dev/tcp healthcheck under CMD-SHELL was accepted"
    assert tcp_healthchecks(shell % "bash -c '(echo > /dev/tcp/127.0.0.1/6033)' || exit 1") == {"p": True}, "a /dev/tcp healthcheck under bash -c was refused"
    http = {rel: http_without_host((ROOT / rel).read_text()) for rel in COMPOSE_FILES}
    assert not any(http.values()), f"a /dev/tcp HTTP healthcheck that is not HTTP/1.1 with a Host header inside its headers gets 400 from the server: {http}"
    assert http_without_host(shell % "printf 'GET / HTTP/1.0' >&3; exec 3<>/dev/tcp/h/1") == ["p"], "an HTTP/1.0 request without Host was accepted"
    assert http_without_host(shell % r"printf 'GET / HTTP/1.1\\r\\nHost: x\\r\\n\\r\\n' >&3; exec 3<>/dev/tcp/h/1") == [], "an HTTP/1.1 request with Host was refused"
    assert http_without_host(shell % r"printf 'GET /minio/health/live HTTP/1.1\\r\\n\\r\\nHost: localhost\\r\\n' >&3; exec 3<>/dev/tcp/h/1") == ["p"], "a Host after the blank line that ends the headers was accepted"
    assert http_without_host(shell % r"printf 'GET / HTTP/1.1 Host: x' >&3; exec 3<>/dev/tcp/h/1") == ["p"], "a Host on the request line, with no header block, was accepted"
    assert http_without_host(shell % r"printf 'GET / HTTP/1.1\\r\\nHost: x\\r\\n' >&3; exec 3<>/dev/tcp/h/1") == ["p"], "a request whose headers never end was accepted"
    assert without_healthcheck("services:\n  p:\n    healthcheck:\n      disable: true\n") == ["p"], "a disabled healthcheck counted as declared"
    assert without_healthcheck('services:\n  p:\n    healthcheck:\n      test: ["NONE"]\n') == ["p"], "a NONE healthcheck counted as declared"
    print(f"stand_wait compose guard: {len(checked)} /dev/tcp healthcheck(s) all under bash -c: {', '.join(sorted(checked))}")
    print("stand_wait self-test ok: healthy, late-healthy, unhealthy, crashed, finished one-shot, never-ready, no healthcheck, every compose service declares one")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
