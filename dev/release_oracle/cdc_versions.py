"""Every CDC live cell on the newest release of each supported server version (`cdc_versions` in dev/release-oracle/matrix.yaml).

The stand's CDC server is one pinned release, so a change of behaviour in a newer minor release is not seen there. This
stage resolves each version tag once, starts the stand's own CDC service on that digest, and runs the hosted live cells
that declare the service, then the engine's change-stream grid of `no silent null cdc`: it alters columns of every type
beside columns nobody altered, which no live cell did when PostgreSQL 17.12 began to stop such a stream. The cells come from their own
declarations (`stand_needs`), never from a list of names. An image that cannot be pulled or a server that does not start is
a FAIL row.

    python3 -m dev.release_oracle.cdc_versions --self-test
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import sys
import tempfile
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

from ..pytools import registry
from . import catalog_columns, live_modules, property_no_silent_null as nsn, property_no_silent_null_cdc as grid, stand_images, stand_needs
from .core import HOSTED, ROOT, Ledger, Proc, SkipCause, docker, read_yaml, run
from .scenarios import MATRIX, _run_live_modules
from .stand_stacks import project_name

__all__ = ["verify_cdc_versions", "declared", "STAGE"]

SCENARIO = "cdc_versions"
#: What the name of each version's stage starts with; the engine and the tag follow.
STAGE = "cdc versions "
#: The compose image of a service whose version one variable picks: `repo:${VAR:-default}`.
PICKED_IMAGE = re.compile(r"([\w./-]+):\$\{(\w+):-[^}]+\}")
#: Seconds `docker compose up --wait` gives a server to seed itself and turn healthy.
START_SECONDS = 600
Docker = Callable[..., Proc]


class NotStarted(Exception):
    """A version has no server to grade: its image or its container is not there."""


@dataclass(frozen=True)
class Server:
    """One engine's CDC service of the stand, the variable that picks its image, the image variable or the query that names the exact release, and the version tags to run it on."""

    engine: str
    service: str
    repo: str
    variable: str
    release_env: str
    release_sql: str
    tags: tuple[str, ...]


@dataclass(frozen=True)
class Release:
    """What a version tag named when the stage asked: the exact release, or the tag itself when only the server can say it, the digest every cell runs on and the release the server answered."""

    version: str
    digest: str
    answered: str = ""

    @property
    def pin(self) -> str:
        """The image tag compose and the cells' own identity check read."""
        return f"{self.version}@{self.digest}"


def servers(doc: dict, images: Mapping[str, str]) -> list[Server]:
    """The rows of `cdc_versions`, each joined to the variable in its service's compose image; a row that names nothing to run raises."""
    out = []
    for engine, row in doc["cdc_versions"].items():
        picked = PICKED_IMAGE.fullmatch(images[row["service"]])
        if picked is None:
            raise ValueError(f"cdc_versions {engine}: the image of `{row['service']}` is {images[row['service']]!r}, which no variable picks")
        if not row["tags"]:
            raise ValueError(f"cdc_versions {engine}: no version tag")
        by_env, by_sql = row.get("release_env", ""), row.get("release_sql", "")
        if bool(by_env) == bool(by_sql):
            raise ValueError(f"cdc_versions {engine}: exactly one of release_env and release_sql names the release")
        out.append(Server(engine, row["service"], picked[1], picked[2], by_env, by_sql, tuple(row["tags"])))
    if not out:
        raise ValueError("cdc_versions names no engine")
    return out


def declared() -> list[Server]:
    """The servers matrix.yaml declares over the stand's root compose file."""
    compose = read_yaml(ROOT / registry.ROOT_COMPOSE)["services"]
    return servers(read_yaml(MATRIX), {name: svc.get("image", "") for name, svc in compose.items()})


def resolve(server: Server, tag: str, ask: Docker = docker) -> Release:
    """Pull `tag` and read which release and digest it names now; anything short of both raises."""
    image = f"{server.repo}:{tag}"
    pulled = ask("pull", "-q", image)
    if pulled.returncode:
        raise NotStarted(f"docker pull {image} exited {pulled.returncode}: {pulled.stderr.strip()[-300:]}")
    seen = ask("image", "inspect", "--format", '{"env":{{json .Config.Env}},"digests":{{json .RepoDigests}}}', image)
    if seen.returncode:
        raise NotStarted(f"docker image inspect {image} exited {seen.returncode}: {seen.stderr.strip()[-300:]}")
    row = json.loads(seen.stdout)
    env = dict(e.split("=", 1) for e in row["env"])
    digests = [d.split("@", 1)[1] for d in row["digests"] or [] if d.startswith(f"{server.repo}@")]
    if server.release_sql and digests:
        return Release(tag, digests[0])
    version = re.match(r"\d+(?:\.\d+){1,2}", env.get(server.release_env, ""))
    if version is None or not digests:
        raise NotStarted(f"{image} names no release: {server.release_env}={env.get(server.release_env)!r}, digests {row['digests']}")
    if not f"{version[0]}.".startswith(f"{tag}."):
        raise NotStarted(f"{image} holds release {version[0]}, which is not {tag}")
    return Release(version[0], digests[0])


def start(server: Server, pin: str | None) -> None:
    """Recreate the service on an empty volume at `pin`, or on the stand's own image when None, and wait until it is healthy."""
    env = {**os.environ, "COMPOSE_PROJECT_NAME": project_name(), **({server.variable: pin} if pin else {})}
    up = run(["docker", "compose", "up", "-d", "--force-recreate", "--renew-anon-volumes", "--no-deps", "--wait", "--wait-timeout", str(START_SECONDS), server.service],
             cwd=ROOT, env=env, timeout=START_SECONDS + 120)
    if up.returncode:
        raise NotStarted(f"{server.service} on {pin or 'the stand image'} did not turn healthy: {up.stderr.strip()[-300:]}")


def answered(server: Server, release: Release, ask: Callable[[str, str, str], Proc] = nsn.sql) -> Release:
    """The release with what its running server says it is, for an image that does not name its version."""
    if not server.release_sql:
        return release
    p = ask(server.engine, grid.CDC_STAND[server.engine], server.release_sql)
    version = re.search(r"\d+(?:\.\d+){2,}", p.out)
    if not p.ok or version is None:
        raise NotStarted(f"{server.service} on {release.pin} does not say its release: {p.out.strip()[-300:]}")
    return replace(release, answered=version[0])


def declared_cells(server: Server, listing: stand_needs.Listing) -> Mapping[str, Collection[str]]:
    """What each cell declares of the server: every need of a stream server, only the cells that queue for a server batch cells read too."""
    return listing.needs if registry.stand_entries()[server.service]["stream_source"] else listing.queues


def cells_of(server: Server, needs: Mapping[str, Collection[str]], table: Sequence[tuple[str, str, str]]) -> list[str]:
    """The hosted live cells that declare the server's service."""
    hosted = {(module, name) for module, name, place in table if place == HOSTED}
    return sorted(cell for cell, services in needs.items() if server.service in services
                  and any(stand_needs.picks(cell, m, n) for m, n in hosted if m == cell.split("::")[0]))


def verify_cdc_versions(led: Ledger, server: Server, tag: str) -> None:
    """Run the server's CDC cells and its change-stream grid on the newest release `tag` names; the stand's own server is put back at the end."""
    led.phase(f"CDC on the newest release of {server.engine} {tag}")
    env, again = live_modules.live_modules_env(os.environ.get("RIVET_CDC_STATE_URL") or os.environ.get("RIVET_GATE_STATE_URL") or "")
    listing = stand_needs.list_cells(stand_needs.gate_nextest, env, again[1] if again else None)
    cells = cells_of(server, declared_cells(server, listing), live_modules.live_test_table())
    if listing.problems or not cells:
        led.failed(server.engine, tag, SCENARIO, "-", f"cdc versions[{server.engine} {tag}]: no cell to run: "
                   f"{next(iter(listing.problems), f'no hosted live cell declares {server.service}')}", "no cell")
        return
    try:
        release = resolve(server, tag)
        start(server, release.pin)
        grade(led, server, answered(server, release), cells, env, again)
    except NotStarted as e:
        led.failed(server.engine, tag, SCENARIO, "-", f"cdc versions[{server.engine} {tag}]: {e}", "version not started")
    finally:
        start(server, None)


def grade(led: Ledger, server: Server, release: Release, cells: Sequence[str], env: dict[str, str], again: tuple[str, dict[str, str]] | None) -> None:
    """Hold the release's catalog against the known one, then run `cells`, those that need the stand to themselves one at a time, then the engine's change-stream grid."""
    stand_images.record_to_target()
    version = release.answered or release.version
    print(f"  cdc versions: {server.engine} {version} runs {server.repo}:{release.pin}", flush=True)
    catalog_columns.verify_catalog_columns(led, server.engine, version)
    env = {**env, server.variable: release.pin}
    alone = set(live_modules.exclusive_tests())
    single = [c for c in cells if c.rsplit("::", 1)[-1] in alone]
    for names, extra, threads in (([c for c in cells if c not in single], {}, None), (single, live_modules.EXCLUSIVE_ENV, 1)):
        if names:
            _run_live_modules(led, f"{SCENARIO}_{server.engine}_{version}{'_alone' if threads else ''}", f"cdc versions[{server.engine} {version}]",
                              f"{len(names)} CDC cell(s) on {server.repo}:{release.pin}", [], env={**env, **extra}, threads=threads, again=again,
                              keep=True, register=False, expr=" | ".join(f"test(={c})" for c in names))
    with led.split(f"grid {server.engine} {version}"), tempfile.TemporaryDirectory(prefix=SCENARIO) as work:
        print(f"  the change-stream grid on {server.engine} {version}", flush=True)
        record_grid(led, server, version, grid.run_engine(server.engine, Path(work), led.phase))


def record_grid(led: Ledger, server: Server, version: str, results: list[nsn.Result]) -> None:
    """Record the grid of one release under the grid's own ledger line, so a defect known on the pinned release is the same defect here."""
    nsn.record(led, server.engine, results, scenario=grid.SCENARIO, cause=SkipCause.ENV, target=server.service, what=f"cells graded by a second reader on {version}")


def self_test() -> None:
    """The declared rows resolve against the compose file; a tag is read to one release and digest; every shape that names no server is refused; cells are chosen by declaration and place."""
    real = {s.engine: s for s in declared()}
    assert real["postgres"].variable == "POSTGRES_CDC_TAG" and real["postgres"].repo == "postgres", real
    entries = registry.stand_entries()
    assert all(entries[s.service]["subject"] == {"engine": s.engine} for s in real.values()), "a row names a service of another engine"
    assert all(stand_needs.entries_at(grid.CDC_STAND[s.engine]) == (s.service,) for s in real.values()), "the grid drives another server than the one restarted"
    doc = {"cdc_versions": {"db": {"service": "s", "release_env": "V", "tags": ["17"]}}}
    server = servers(doc, {"s": "db:${T:-1.2@sha256:aa}"})[0]
    assert server == Server("db", "s", "db", "T", "V", "", ("17",)), server
    for bad, images in ((doc, {"s": "db:1.2@sha256:aa"}), ({"cdc_versions": {}}, {}),
                        ({"cdc_versions": {"db": {**doc["cdc_versions"]["db"], "tags": []}}}, {"s": "db:${T:-1}"}),
                        ({"cdc_versions": {"db": {**doc["cdc_versions"]["db"], "release_sql": "q"}}}, {"s": "db:${T:-1}"})):
        try:
            servers(bad, images)
        except ValueError:
            continue
        raise AssertionError(f"accepted: {bad} over {images}")

    def scripted(env: Sequence[str], digests: Sequence[str] | None, pull: int = 0) -> Docker:
        """A docker whose pull exits `pull` and whose image has `env` and `digests`."""
        return lambda *args, **_: Proc(args, pull, "", "denied") if args[0] == "pull" else Proc(args, 0, json.dumps({"env": list(env), "digests": digests}), "")

    got = resolve(server, "17", scripted(["A=b=c", "V=17.12-1.pgdg13+1"], ["other@sha256:00", "db@sha256:ff"]))
    assert got.pin == "17.12@sha256:ff", got
    for what, ask in {"no pull": scripted(["V=17.12"], ["db@sha256:ff"], 1), "no version": scripted([], ["db@sha256:ff"]), "no digest": scripted(["V=17.12"], None),
                      "another version": scripted(["V=170.1"], ["db@sha256:ff"])}.items():
        try:
            resolve(server, "17", ask)
        except NotStarted:
            continue
        raise AssertionError(f"{what}: resolved")
    asked = replace(server, engine="mssql", release_env="", release_sql="q")
    tagged = resolve(asked, "2022-latest", scripted([], ["db@sha256:ff"]))
    assert tagged.pin == "2022-latest@sha256:ff", tagged
    said = answered(asked, tagged, lambda *_: Proc([], 0, "Server 2022 (CU28) - 16.0.4335.5 (X64)", ""))
    assert said.answered == "16.0.4335.5" and said.pin == tagged.pin, said
    try:
        answered(asked, tagged, lambda *_: Proc([], 1, "", "login failed"))
    except NotStarted:
        pass
    else:
        raise AssertionError("a server that does not say its release was graded")
    listing = stand_needs.Listing(needs={"m::a": ("oracle",), "m::b": ("oracle",)}, queues={"m::a": ("oracle",)})
    assert declared_cells(real["oracle"], listing) == listing.queues and declared_cells(real["postgres"], listing) == listing.needs, "a batch cell of a shared server is run, or a stream cell is dropped"
    table = [("m", "a", HOSTED), ("m", "b", "devbox"), ("m", "c", HOSTED), ("n", "a", "replicas")]
    needs = {"m::a": ("s", "x"), "m::b": ("s",), "m::c": ("x",), "n::a": ("s",)}
    assert cells_of(server, needs, table) == ["m::a"], cells_of(server, needs, table)
    led, red = Ledger(colour=False), [nsn.Result("postgres/a->b/delete/csv", nsn.REFUSED, "CHECK_RUN_SPLIT")]
    with contextlib.redirect_stdout(io.StringIO()) as printed:
        record_grid(led, real["postgres"], "18.7", red)
    assert nsn.failure_message("postgres", "CHECK_RUN_SPLIT", red, grid.SCENARIO) in printed.getvalue().splitlines()[0], printed.getvalue()
    print(f"cdc versions self-test: OK ({', '.join(f'{s.engine} {len(s.tags)} versions' for s in real.values())})")


if __name__ == "__main__":
    if sys.argv[1:] != ["--self-test"]:
        raise SystemExit(__doc__)
    self_test()
