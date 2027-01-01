"""Rivet Release Oracle — the go/no-go gate.

Brings up each pinned engine version, seeds it from the canonical seed, runs every
scenario against the local object-store fakes (MinIO / fake-gcs / Azurite), then
the BigQuery golden stage. GREEN everywhere ⇒ releasable.

    python3 -m dev.release_oracle                        # full gate
    python3 -m dev.release_oracle --engines postgres,mysql
    python3 -m dev.release_oracle --no-cloud             # local stage only
    python3 -m dev.release_oracle --keep                 # leave containers up

Every check is PASS only when it RAN and MATCHED; a down service or absent
credential is SKIP (never a silent pass). Exit 0 iff no non-skipped cell failed —
and that verdict is DERIVED from the recorded rows, so the printed table and the
exit code cannot disagree (the bash version tracked them as two separate facts).

PHASE ORDER IS LOAD-BEARING, not cosmetic:

* `verify_release_build_path` runs FIRST, before any other cargo command. It
  checks the committed lock with `cargo metadata --locked`, and `cargo build` /
  `cargo test` silently RECONCILE a stale lock in the working tree — so a later
  position would make the check read a lock that cargo had already fixed, i.e. a
  guaranteed pass. (0.16.1 shipped a desynced lock exactly this way, aborting
  `cargo publish --locked` after the tag was cut.)
* the state-migration parity check is source-agnostic, so it runs once, before
  the engine loop, rather than N times inside it.
* the coverage-ledger drift guards are pure file checks — cheap, and a drifted
  ledger means the rest of the run is being measured against a stale map, so it
  is worth knowing before spending twenty minutes.
* each engine version is torn down before the next, so peak container count stays
  at one engine + the three store fakes. Accumulating every version is what
  starves fresh connects and flakes the gate.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace

import argparse
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

from .core import DEVBOX, cleared_rivet_env, GATE_FAILURES, HALVES, HOSTED, REPLICAS, Ledger, SkipCause, Status, binary_stamp, keep_failure_log, release_bin_env, engine_container, verify_no_invariant_violations, docker, have, record_stage_runs, remove_engine_containers, rivet, read_yaml, rivet_bin, run, run_lanes, sqlcmd, target_dir, verify_nextest_grading, HERE, ROOT
from ..pytools.release import CANONICAL_CONFIG, ISLAND_GATE, binary_is_tree
from ..pytools.shell import find_keg_tools, loopback_publish, mysql_client
from . import seed_charset, typed_seed
from .journeys.stand import SOURCES
from .halves import FIX_STAGES, FULL_TIER, LIVE_DEVBOX_STAGE, LIVE_HOSTED_STAGE, LIVE_REPLICAS_STAGE, OWN_RUNNERS, half_seeds, live_slices, parse_live_shard, slice_stack, stage_half, stage_slices
from . import (
    bigquery,
    blessed_flow,
    cdc,
    cdc_schema_drift,
    cdc_versions,
    clickhouse_load,
    concurrency,
    failure,
    field_state,
    fix_cells,
    gifs,
    guarantees,
    init_delta,
    known_red,
    live_modules,
    memory_within_budget,
    property_no_silent_null,
    property_no_silent_null_grants,
    property_no_silent_null_cdc,
    property_no_silent_null_load,
    property_no_silent_null_matrix_only,
    type_legs,
    cloud_legs,
    partner_shape,
    perf,
    perf_reference,
    prebuilt,
    properties,
    property_no_secret_in_output,
    readiness,
    regression,
    release_path,
    scenarios,
    shared_state,
    skip_census,
    stand_health,
    stand_images,
    stand_needs,
    state_parity,
    tls_downgrade,
    upgrade,
    upgrade_matrix,
    warehouse_layout,
    operator_walk,
)


BUCKET = "rivet-oracle"


def start_stores(led: Ledger) -> None:
    """Bring up the local object-store fakes and make sure the bucket exists.

    Lives with the driver rather than in `scenarios`, mirroring the bash layout
    (`run.sh` owned this) — it is bring-up, not a check, and it records no ledger
    row. Every step is best-effort on purpose: a store that does not come up is
    reported in the summary line and every cell that needs it then SKIPs, which
    is strictly better than aborting the whole gate over one emulator.

    The bucket creation is idempotent, so a re-run against already-up stores is a
    no-op rather than an error.
    """
    led.phase("Local object stores (MinIO / fake-gcs / Azurite)")
    run(["docker", "compose", "up", "-d", "minio", "fake-gcs", "azurite"], cwd=ROOT, timeout=300)

    from .core import wait_until

    # Each store on its own: `s3 or gcs` returned as soon as fake-gcs answered, and a
    # MinIO the `up` had just RECREATED (no volume — its buckets gone) was not up yet,
    # so the bucket PUT below failed unread and every s3 cell then failed on
    # `bucket not found` (measured 2026-09-25: all four CDC cells).
    scenarios.store_up("s3", 30.0)
    scenarios.store_up("gcs", 15.0)

    # MinIO: a signed REST PUT (the `mc` images are no longer public); 409 = already there.
    from dev.pytools.e2e import s3_bucket_exists, s3_make_bucket

    wait_until(lambda: s3_make_bucket("http://127.0.0.1:9000", BUCKET,
                                      scenarios.MINIO_ACCESS_KEY, scenarios.MINIO_SECRET_KEY),
               tries=15, delay=1.0)

    # fake-gcs: the JSON API, because an upload 404s until the bucket exists.
    import json as _json
    import urllib.error
    import urllib.request

    req = urllib.request.Request(
        f"http://127.0.0.1:4443/storage/v1/b?project=oracle",
        data=_json.dumps({"name": BUCKET}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            r.read()
    except (urllib.error.HTTPError, urllib.error.URLError, OSError):
        pass  # already exists, or the emulator is down — the summary below says which

    if have("az"):
        run(["az", "storage", "container", "create", "--name", BUCKET,
             "--connection-string", scenarios.AZURITE_CONN], timeout=120)

    def mark(store: str) -> str:
        up = scenarios.store_up(store)
        if store == "s3":
            # Up is not enough: the cells write INTO the bucket, so say ✓ only when it exists.
            up = up and s3_bucket_exists("http://127.0.0.1:9000", BUCKET,
                                         scenarios.MINIO_ACCESS_KEY, scenarios.MINIO_SECRET_KEY)
        return "✓" if up else "✗"

    led.ok(f"stores up (bucket/container {BUCKET}: minio {mark('s3')} gcs {mark('gcs')} azure {mark('azure')})")


def env_flag(name: str) -> bool:
    """An environment variable read as a BOOLEAN, in the project's one grammar.

    `bool(os.environ.get(NAME))` is not that grammar: it is TRUE for the string
    `"0"`. Both gate-wide knobs below defaulted that way, so
    `RIVET_ORACLE_WITHOUT_PREV_RELEASE=0` — the natural spelling of "no, keep
    comparing against the last release" — TURNED THE ESCAPE ON, downgrading all
    three previous-release stages from FAIL to SKIP. `regression.py` already
    read the same variable with the opposite (correct) grammar, so one variable
    had two parsers written in the same change and the coarser one won.

    Empty/unset/`0`/`false`/`no`/`off` ⇒ False; anything else ⇒ True. The
    direction for an UNRECOGNISED value (`ture`) is stated rather than implied:
    strictly, the fail-safe answer for a knob that gives up grading is False,
    and this returns True — because `regression.without_prev_release_comparison`
    is the authoritative reader the stages themselves consult, and ONE grammar
    that is imperfect at the edge beats two that disagree in the middle (`0`
    parsed both ways is exactly the defect). The spellings an operator actually
    reaches for to say "no" are all False now, and an opt-in is loud: the run
    banner prints "previous-release comparison: GIVEN UP" and every affected
    stage records SKIP.

    Kept identical to `regression.without_prev_release_comparison`'s coercion;
    `--self-test` asserts the two agree value-by-value so they cannot drift.
    """
    return os.environ.get(name, "").strip().lower() not in ("", "0", "false", "no", "off")


_ENV_FLAG_TABLE = {
    "": False, "0": False, "false": False, "FALSE": False, "no": False, "off": False,
    " 0 ": False, "1": True, "true": True, "TRUE": True, "yes": True, "on": True,
    # An unrecognised value is TRUE — see env_flag's docstring on direction.
    "maybe": True,
}


def verify_seeded_recall(led: Ledger, enabled: bool, half: str = "") -> None:
    """Seeded-defect recall (dev/seeded): every known bug class re-introduced must turn its catching cells red; under `half`, the seeds halves.py places there."""
    if not enabled:
        led.skipped("-", "harness", "seeded_recall", "-",
                    "seeded-defect recall: not run (--with-seeded-recall, on in release-oracle-full); "
                    "this run is a reduced gate and cannot support a tag", cause=SkipCause.REDUCED)
        return
    from dev.seeded import recall as seeded

    rows, complete = gate_seed_rows(half)
    if not rows:
        led.skipped("-", "harness", "seeded_recall", "-",
                    f"seeded-defect recall: the {half} half runs none of its seeds here; the hosted ones run in the Nightly Recall workflow (one verdict per sha)",
                    cause=SkipCause.DESIGN)
        return
    seeded.recall(led, rows, complete=complete)


def gate_seed_rows(half: str) -> tuple[list, bool]:
    """(rows, whether they are every seed) the gate's recall grades under `half`; no rows where that half runs none."""
    from dev.seeded import recall as seeded

    rows = seeded.parse_manifest(read_yaml(seeded.MANIFEST))
    if not half:
        return rows, True
    names = sorted({r.seed for r in rows})
    mine = half_seeds(half)
    if half == HOSTED or not mine:
        return [], False
    return seeded.select(rows, ",".join(mine), ""), mine == names


def verify_seeded_platform_rows(led: Ledger) -> None:
    """The island's share of the seeded recall: the rows whose cells exist on one platform only, failing when this host is another one."""
    from dev.seeded import recall as seeded

    rows = seeded.platform_rows(seeded.parse_manifest(read_yaml(seeded.MANIFEST)))
    seeded.recall(led, rows, complete=False, owed_fails=True)


def ask_stand(ns: argparse.Namespace) -> stand_needs.Answer:
    """The servers this run's stages, cells, seeded rows and URL variables need, asked before the first cell."""
    from dev.seeded import recall as seeded

    if ns.island:
        rows = seeded.platform_rows(seeded.parse_manifest(read_yaml(seeded.MANIFEST))) if island_runs(ns, SEEDED_SHARE) else []
    else:
        rows = gate_seed_rows(ns.half)[0] if ns.with_seeded_recall else []
    state_url = ns.state_url or os.environ.get("RIVET_GATE_STATE_URL", "")
    env, again = live_modules.live_modules_env(ns.state_url or os.environ.get("RIVET_CDC_STATE_URL") or state_url)
    picked, opened = stand_needs.needs_of(
        selected_stages(ns, gate_stages(ns)), build=build_stages(ns, {}),
        live_parts={LIVE_DEVBOX_STAGE: (DEVBOX, None), LIVE_REPLICAS_STAGE: (REPLICAS, None), LIVE_HOSTED_STAGE: (HOSTED, live_cut(ns))},
        engines=live_modules.engines_arg(ns.engines), seed_cells=seeded.live_cells(rows), state_url=state_url,
        replicas=not ns.without_replica_topologies)
    return stand_needs.ask(stand_needs.gate_nextest, env, picked, opened, again=again[1] if again else None)


def gate_config(ns: argparse.Namespace) -> dict:
    """What this run is graded under, computed once from argv and the shell: the bless modes, every tolerance override and the state backends."""
    from .core import GRADING_KNOBS
    state_url = ns.state_url or os.environ.get("RIVET_GATE_STATE_URL", "")
    return {
        "bless": sorted(name for name, on in (("cdc", ns.bless_cdc), ("gifs", ns.bless_gifs), ("local", ns.bless_local)) if on),
        "knobs": {k: os.environ[k] for k in sorted(GRADING_KNOBS) if k in os.environ},
        "state": ["postgres", "sqlite"] if state_url else ["sqlite"],
    }


def gate_kind(ns: argparse.Namespace, config: dict | None = None) -> str:
    """The record kind of a run that gave nothing up (a clean build, no escape, the canonical configuration): `release-oracle-island` for `--island`, `release-oracle-full` (`-hosted`, `-hosted-shard` under `--live-shard`, or `-devbox` under `--half`) with seeded recall on; else `release-oracle`."""
    from .core import FULL_GATE, HOSTED_SHARD_GATE, REDUCED_GATE, half_gate
    reduced = (ns.engines or ns.versions or ns.no_cloud or ns.latest_only or ns.no_clean or ns.fast_clean
               or ns.without_prev_release_comparison or ns.without_replica_topologies
               or (ns.prebuilt and live_shard(ns) is None)
               or (config or gate_config(ns)) != CANONICAL_CONFIG)
    if reduced:
        return REDUCED_GATE
    if not ns.with_seeded_recall and not ns.island:
        return REDUCED_GATE
    if ns.island and ns.island_share:
        return REDUCED_GATE
    if live_shard(ns) is not None:
        return HOSTED_SHARD_GATE
    return ISLAND_GATE if ns.island else half_gate(ns.half) if ns.half else FULL_GATE


def live_shard(ns: argparse.Namespace) -> tuple[int, int] | None:
    """The (i, n) `--live-shard` names, or None."""
    return parse_live_shard(ns.live_shard) if ns.live_shard else None


def run_stack(ns: argparse.Namespace) -> str | None:
    """The stand stack the runner of this run's slice holds, or None for a run that is not one slice."""
    shard = live_shard(ns)
    return slice_stack(*shard) if shard else None


def runs_live_modules(ns: argparse.Namespace) -> bool:
    """Whether a stage of this run runs live modules, so the rig oracle must log verdicts."""
    return bool({LIVE_HOSTED_STAGE, LIVE_REPLICAS_STAGE, LIVE_DEVBOX_STAGE} & {st.name for st in selected_stages(ns, gate_stages(ns))})


def live_cut(ns: argparse.Namespace) -> tuple[int, int] | None:
    """The live-module slice this run takes, counted among the live slices only, or None when it is not cut."""
    shard = live_shard(ns)
    return (shard[0], live_slices(shard[1])) if shard else None


def _live_stage_takes_the_selector_self_test() -> None:
    """The live-modules stage of the table is handed the engines `--engines` names, none when it names none."""
    from unittest import mock

    for argv, want in ((["--engines", "mysql,mssql"], ["mysql", "mssql"]), ([], [])):
        seen: list = []
        stage = next(st for st in gate_stages(parse_args(argv)) if st.name == "live modules")
        with mock.patch.object(live_modules, "verify_live_modules", lambda led, engines=None, *a: seen.append(engines)):
            stage.run(Ledger(colour=False))
        assert seen == [want], f"the live-modules stage got {seen} for {argv}"


def _narrowed_run_has_no_tag_self_test(full_argv: list[str]) -> None:
    """A full gate's record is accepted by release.py, and the same record of a run narrowed by `--engines` is refused."""
    import json

    from ..pytools import release

    def refusal(argv: list[str]) -> str | None:
        ns = parse_args(argv)
        rec = {"at": "t", "sha": "a" * 40, "binary": "a" * 9, "gate": gate_kind(ns), "config": gate_config(ns), "dirty": False,
               "verdict": "RELEASE-READY", "skipped_env": []}
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "t.jsonl").write_text(json.dumps(rec) + "\n")
            return release.gate_refusal("a" * 40, Path(d) / "t.jsonl")

    assert refusal(full_argv) is None, "the control record of a full gate must be accepted"
    assert refusal([*full_argv, "--engines", "mysql"]) is not None, "release.py accepts a run narrowed by --engines"
    assert all(refusal([*full_argv, "--half", h]) is not None for h in HALVES), "release.py accepts one half as the whole gate"


def make_gate_argv(target: str) -> list[str] | None:
    """The arguments the Makefile target `target` hands the gate, or None when its recipe does not run `dev.release_oracle`."""
    import re

    recipe = re.search(rf"^{re.escape(target)}:.*?(?=^\S)", (ROOT / "Makefile").read_text(), re.M | re.S)
    assert recipe, f"the Makefile has no {target} target"
    call = re.search(r"-m dev\.release_oracle (.*?)\$\(ARGS\)", recipe.group(0))
    return call.group(1).split() if call else None


def devbox_stages_of_parts(parts: Sequence[Mapping[str, object]]) -> dict[str, list[str]]:
    """The devbox-half stages each part that runs the per-run gate selects, by part name; an island part is not read."""
    from .halves import STAGE_HALF

    found: dict[str, list[str]] = {}
    for part in parts:
        argv = make_gate_argv(str(part["target"]))
        if argv is None or "--island" in argv:
            continue
        names = stage_names(argv)
        assert names, f"Nightly Gate part {part['name']} (make {part['target']}) selects no stage"
        found[str(part["name"])] = [n for n in names if STAGE_HALF[n] == DEVBOX]
    return found


def _nightly_gate_stages_self_test() -> None:
    """No part of the Nightly Gate selects a stage the table places in the devbox half; a planted part that runs the whole gate is caught."""
    import yaml

    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "nightly-gate.yml").read_text())
    parts = wf["jobs"]["part"]["strategy"]["matrix"]["part"]
    assert parts, "the Nightly Gate has no part"
    planted = devbox_stages_of_parts([*parts, {"name": "planted", "target": "release-oracle-full"}])
    assert planted.pop("planted"), "a planted part that runs the whole gate selects no devbox-half stage"
    bad = {name: stages for name, stages in planted.items() if stages}
    assert not bad, f"Nightly Gate parts run devbox-half stages on a hosted runner: {bad}"
    print(f"self-test ok: {len(parts)} Nightly Gate part(s) select no devbox-half stage; a planted whole-gate part is caught")


def island_part_problems(plans: Mapping[str, Sequence[str]], whole: Sequence[str]) -> list[str]:
    """What is wrong with the Nightly Gate's island parts: a stage of the whole island that no part runs, and a stage that two parts run."""
    seen: dict[str, list[str]] = {}
    for part, plan in plans.items():
        for name in plan:
            seen.setdefault(name, []).append(part)
    return [f"island stage {n!r} runs in no Nightly Gate part" for n in whole if n not in seen] + [
        f"island stage {n!r} runs in {len(p)} Nightly Gate parts: {p}" for n, p in seen.items() if len(p) > 1] + [
        f"Nightly Gate parts run {n!r}, which the island does not have" for n in seen if n not in whole]


def _recompiled_plan_self_test(probe) -> None:
    """A SQL Server plan compiled again that reaches the same total counts whole: its compilation is part of the reading's key."""
    from types import SimpleNamespace
    from unittest import mock

    from . import cdc as _cdc
    from .perf import _mssql_reads, measured_harm

    def reading(compiled: str) -> dict[str, int] | None:
        """The reading of one cached plan compiled at `compiled`, its key holding what the query asks of it."""
        answer = lambda _url, q: SimpleNamespace(ok=True, stdout=f"~0xAB/0{f'/{compiled}' if 'qs.creation_time' in q else ''}~26138\n")  # noqa: E731
        with mock.patch.object(_cdc, "_sqlcmd", answer):
            return _mssql_reads("mssql://h", "t")

    got = measured_harm(probe, reading("10:00:00.000"), reading("10:00:07.000"), {})
    assert got == {"mssql_logical_reads": 26138}, f"a plan compiled again that reaches the same total lost its reads: {got}"


def _nightly_island_parts_self_test() -> None:
    """The Nightly Gate's island parts run, together, exactly the stages of the whole island and no stage twice; a mutant that drops the seeded recall from both or runs it in both is RED."""
    import yaml

    from .core import REDUCED_GATE

    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "nightly-gate.yml").read_text())
    plans = {}
    for part in wf["jobs"]["part"]["strategy"]["matrix"]["part"]:
        argv = make_gate_argv(part["target"])
        if argv is not None and "--island" in argv:
            plans[part["name"]] = island_plan([a for a in argv if a != "--island"])
    whole = island_plan()
    assert SEEDED_RECALL_STAGE in whole and len(whole) > 1, whole
    assert len(plans) >= 2 and not island_part_problems(plans, whole), island_part_problems(plans, whole)
    measured, seeded = island_plan(["--island-share", MEASURED_SHARE]), island_plan(["--island-share", SEEDED_SHARE])
    assert measured + seeded == whole and seeded == [SEEDED_RECALL_STAGE], "the two shares are the whole island, the measured stages first"
    dropped = {"a": measured, "b": measured}
    doubled = {"a": whole, "b": seeded}
    assert any("runs in no" in p for p in island_part_problems(dropped, whole)), "a mutant that drops the seeded recall from both parts passes"
    assert any("runs in 2" in p for p in island_part_problems(doubled, whole)), "a mutant that runs the seeded recall in both parts passes"
    assert any("does not have" in p for p in island_part_problems({**plans, "c": ["ghost"]}, whole)), "a part running a stage the island lacks passes"
    assert gate_kind(parse_args(["--island", "--island-share", MEASURED_SHARE])) == REDUCED_GATE, "a share of the island makes a tag record"
    print(f"self-test ok: {len(plans)} Nightly Gate island parts ({', '.join(plans)}) run the {len(whole)} island stages once each; a dropped or doubled seeded recall is RED")


def _warehouse_lines_self_test() -> None:
    """The full and island gates fill the cloud env as a gate; a run that gave anything up fills it as an ordinary run."""
    from unittest import mock
    from ..pytools import warehouse_env
    with mock.patch.dict(os.environ, {"RIVET_GATE_STATE_URL": "postgresql://state.invalid/rivet"}):
        for target, want in (("release-oracle-full", True), ("release-oracle-island", True), ("release-oracle-full", False)):
            argv = make_gate_argv(target)
            assert argv is not None, f"{target} does not run the gate"
            ns = parse_args(argv if want else [*argv, "--no-cloud"])
            with mock.patch.object(warehouse_env, "env_lines", lambda gate: [gate]):
                assert _warehouse_lines(ns) == [want], f"`make {target}` (gate: {want}) fills the cloud env as a gate: {not want}"


def _cloud_entries_self_test() -> None:
    """The cloud env seam and the registry of cloud entry points pass their own self-tests in the CI step that runs this one."""
    from ..pytools import cloud_entries, warehouse_env
    assert warehouse_env.self_test() == 0, "warehouse_env --self-test fails"
    assert cloud_entries.self_test() == 0, "cloud_entries --self-test fails"


def _gate_kind_self_test() -> None:
    """Only `make release-oracle-full`'s and `make release-oracle-island`'s arguments make their record kind; each escape, a missing recall or a narrowed scope makes a run reduced."""
    import re

    from .core import FULL_GATE, GRADING_KNOBS, HOSTED_SHARD_GATE, REDUCED_GATE, half_gate
    makefile = (ROOT / "Makefile").read_text()

    def argv_of(target: str) -> list[str]:
        argv = make_gate_argv(target)
        assert argv is not None, f"{target} does not run the gate"
        return argv

    watched = ("RIVET_ORACLE_SEEDED_RECALL", "RIVET_ORACLE_LATEST_ONLY", regression._ESCAPE_ENV, scenarios._REPLICA_ESCAPE_ENV,
               "RIVET_GATE_STATE_URL", *GRADING_KNOBS)
    saved = {k: os.environ.pop(k, None) for k in watched}
    try:
        os.environ["RIVET_GATE_STATE_URL"] = "postgresql://state.invalid/rivet"
        assert gate_kind(parse_args([])) == REDUCED_GATE, "a run without seeded recall is a full gate"
        for target, kind in (("release-oracle-full", FULL_GATE), ("release-oracle-island", ISLAND_GATE)):
            argv = argv_of(target)
            assert gate_kind(parse_args(argv)) == kind, f"`make {target}` runs {argv}: not a {kind} run"
            for extra in (["--no-cloud"], ["--no-clean"], ["--fast-clean"], ["--latest-only"], ["--engines", "postgres"],
                          ["--without-prev-release-comparison"], ["--without-replica-topologies"], ["--bless-cdc"],
                          ["--bless-local"], ["--bless-gifs"]):
                assert gate_kind(parse_args([*argv, *extra])) == REDUCED_GATE, f"{extra} still reads as a {kind} run"
            for knob in sorted(GRADING_KNOBS):
                os.environ[knob] = "10"
                assert gate_kind(parse_args(argv)) == REDUCED_GATE, f"{knob} still reads as a {kind} run"
                del os.environ[knob]
            os.environ["RIVET_GATE_STATE_URL"] = ""
            assert gate_kind(parse_args(argv)) == REDUCED_GATE, f"an empty state URL grades SQLite only and still reads as a {kind} run"
            os.environ["RIVET_GATE_STATE_URL"] = "postgresql://state.invalid/rivet"
            assert gate_config(parse_args([*argv, "--state-url", "postgresql://state.invalid/rivet"])) == CANONICAL_CONFIG
        full = argv_of("release-oracle-full")
        for half in HALVES:
            assert gate_kind(parse_args([*full, "--half", half])) == half_gate(half), f"--half {half} does not write its own record kind"
            assert gate_kind(parse_args([*full, "--half", half, "--engines", "postgres"])) == REDUCED_GATE, f"a narrowed {half} half reads as a half"
        assert gate_kind(parse_args(["--half", HOSTED])) == REDUCED_GATE, "a half without seeded recall is no half of a full gate"
        hosted = argv_of("release-oracle-hosted-half")
        assert gate_kind(parse_args(hosted)) == half_gate(HOSTED), "`make release-oracle-hosted-half` is not the hosted half"
        total = len(OWN_RUNNERS) + 1
        for i in range(4):
            assert gate_kind(parse_args([*hosted, "--live-shard", f"{i}/{total}"])) == HOSTED_SHARD_GATE, f"slice {i}/{total} does not write the slice record kind"
        assert gate_kind(parse_args([*hosted, "--live-shard", f"1/{total}", "--engines", "postgres"])) == REDUCED_GATE, "a narrowed slice reads as a slice"
        workflow = (ROOT / ".github" / "workflows" / "gate-hosted.yml").read_text()
        taken = ["--prebuilt", "f", "--prebuilt-sha256", "0" * 64, "--engine-parallel", "2", "--version-parallel", "2"]
        assert 'make release-oracle-hosted-half ARGS="--live-shard $SLICE/$LIVE_SLICES --prebuilt $PREBUILT --prebuilt-sha256 $PREBUILT_SHA256 --engine-parallel 2 --version-parallel 2"' in workflow, "the hosted workflow does not run the graded target"
        assert gate_kind(parse_args([*hosted, "--live-shard", f"1/{total}", *taken])) == HOSTED_SHARD_GATE, "a slice on the build job's binary does not write the slice record kind"
        for argv in (full, argv_of("release-oracle-island"), hosted):
            assert gate_kind(parse_args([*argv, "--hosted", *taken])) == REDUCED_GATE, f"a binary built elsewhere still makes a tag record: {argv}"
        _switch_is_recorded_knob_check(GRADING_KNOBS)
        _narrowed_run_has_no_tag_self_test(argv_of("release-oracle-full"))
        assert "--island" not in argv_of("release-oracle-full") and "--island" in argv_of("release-oracle-island")
        assert "--with-seeded-recall" in argv_of("release-oracle-full"), "the per-run gate runs the recall"
        bare = re.search(r"^release-oracle:.*?\n\t(.*)", makefile, re.M)
        assert bare and "--without-prev-release-comparison" in bare.group(1), "the bare gate gives nothing up"
    finally:
        for k in watched:
            os.environ.pop(k, None)
        os.environ.update({k: v for k, v in saved.items() if v is not None})
    print("self-test ok: only release-oracle-full's and release-oracle-island's arguments (nothing given up) make their record kinds")


def _gate_modules() -> list[object]:
    """Every module of this package (imported) plus this entry point: where a stage function can be bound."""
    import importlib
    import pkgutil
    pkg = sys.modules[__package__]
    mods: list[object] = [importlib.import_module(f"{__package__}.{m.name}")
                          for m in pkgutil.iter_modules(pkg.__path__) if m.name != "__main__"]
    return mods + [sys.modules[__name__]]


def _raising_stage_self_test() -> None:
    """A stage whose setup raises records one FAIL row naming it and its first error line; the run still reports NOT RELEASABLE and exits 1."""
    import contextlib
    import io
    import types

    from . import core

    def verify_boom(led: Ledger, engine: str) -> None:
        raise SystemExit("uv sync in /x/tree failed:\n  × Failed to build `pyarrow==18.1.0`")

    m = types.ModuleType("probe_raising_stage")
    m.verify_boom = verify_boom
    m.verify_after = lambda led: led.passed("-", "-", "after", "-", "the next stage still ran")
    record_stage_runs([m])
    led = Ledger(colour=False)
    out = io.StringIO()
    saved = core.TIMINGS_HISTORY
    with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out), \
            contextlib.redirect_stderr(io.StringIO()):
        core.TIMINGS_HISTORY = Path(tmp) / "timings.jsonl"
        try:
            m.verify_boom(led, "postgres")
            m.verify_after(led)
            rc = led.report(full=True, stages=["boom", "after"])
            wrote = core.TIMINGS_HISTORY.read_text()
        finally:
            core.TIMINGS_HISTORY = saved
    fails = [c for c in led.cells if c.status is Status.FAIL]
    assert len(fails) == 1 and fails[0].scenario == "verify_boom" and fails[0].engine == "postgres", led.cells
    assert fails[0].detail == "verify_boom raised SystemExit: uv sync in /x/tree failed:", fails[0].detail
    assert [c.scenario for c in led.cells] == ["verify_boom", "after"], led.cells
    assert rc == 1 and "NOT RELEASABLE" in out.getvalue() and '"verdict": "NOT RELEASABLE"' in wrote, (rc, wrote)
    assert '"stages": ["boom", "after"]' in wrote, f"Ledger.report hands the stages it was given to the record: {wrote}"
    print("self-test ok: a stage that raises is one FAIL row naming it; the gate still reports and exits 1")


#: Shell switches the gate branches on by value that only add work when set, each with why leaving them unrecorded weakens nothing.
SWITCHES_THAT_ONLY_ADD_WORK = {
    "RIVET_ORACLE_DOCKER": "2026-11-10: adds a docker build to the release-path stage; unset is the canonical run",
}


def _switch_is_recorded_knob_check(knobs: frozenset[str]) -> None:
    """Every RIVET_* variable the gate source compares to a literal is a recorded grading knob or a switch that only adds work."""
    import re

    switch = re.compile(r'environ\.get\("(RIVET_[A-Z0-9_]+)"[^)]*\)\s*[!=]=\s*"')
    found = {(m, f.name) for f in HERE.glob("*.py") for m in switch.findall(f.read_text())}
    assert len({n for n, _ in found}) >= 2, f"the switch scan found {sorted(found)}: the pattern drifted"
    loose = sorted(f"{n} (branched on in {f})" for n, f in found if n not in knobs and n not in SWITCHES_THAT_ONLY_ADD_WORK)
    assert not loose, f"a shell switch that changes what the gate runs belongs in GRADING_KNOBS (core.py), where gate_config records it: {loose}"


def _tree_identity_self_test() -> None:
    """The evidence ledger every gate run rewrites does not dirty the tree the next run records; an edited source file still does."""
    from . import core
    from ..pytools import evidence

    inherited = {k: os.environ.pop(k) for k in [k for k in os.environ if k.startswith("GIT_")]}
    try:
        _tree_identity_checks(core, evidence)
    finally:
        os.environ.update(inherited)
    print("self-test ok: the evidence ledger is exempt from the dirty-tree check, nothing else is")


def _tree_identity_checks(core, evidence) -> None:  # noqa: ANN001
    """The cases of `_tree_identity_self_test`, in a scratch repository outside any git hook's environment."""
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        git = lambda *a: run(["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@t", *a])  # noqa: E731
        (root / "docs/evidence").mkdir(parents=True)
        (root / "src").mkdir()
        (root / "docs/evidence/last-green.yaml").write_text("cells: {}\n")
        (root / "src/main.rs").write_text("fn main() {}\n")
        git("init", "-q")
        git("add", "-A")
        git("commit", "-q", "-m", "base")
        head = git("rev-parse", "HEAD").stdout.strip()
        assert core.tree_identity(root) == (head, False)
        (root / evidence.LEDGER_REL).write_text("cells: {m: {green: 2026-11-03}}\n")
        assert core.tree_identity(root) == (head, False), "a gate run's own ledger rewrite must not make the next run dirty"
        git("add", "-A")
        assert core.tree_identity(root) == (head, False), "a staged ledger must not either"
        (root / "src/main.rs").write_text("fn main() { panic!() }\n")
        assert core.tree_identity(root) == (head, True), "an edited source file must still be dirty"
        git("checkout", "-q", "--", "src/main.rs")
        (root / "docs/evidence/other.yaml").write_text("x: 1\n")
        git("add", "-A")
        assert core.tree_identity(root) == (head, True), "only the ledger's exact path is exempt"
        git("add", "-A")
        git("commit", "-q", "-m", "moved")
        _tree_moved_checks(core, root)


def _tree_moved_checks(core, root: Path) -> None:  # noqa: ANN001
    """A tree that is the same at the report as at the first stage is released; a commit or an edit in between gives TREE-MOVED, rc 1 and a record `release.py` refuses."""
    import contextlib
    import io
    import json as _json

    from ..pytools.release import gate_refusal

    def verdict(start: tuple[str, bool], move: Callable[[], None]) -> tuple[int, str, str, str | None]:
        led = Ledger(colour=False)
        led.passed("-", "-", "tree_moved", "-", "the one stage that ran")
        saved = core.TIMINGS_HISTORY
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()) as out:
            core.TIMINGS_HISTORY = Path(tmp) / "timings.jsonl"
            try:
                move()
                rc = led.report(full=True, gate=core.FULL_GATE, tree=start, config=CANONICAL_CONFIG, reread=lambda: core.tree_identity(root))
                line = {**_json.loads(core.TIMINGS_HISTORY.read_text().splitlines()[-1]), "binary": start[0][:9]}
                core.TIMINGS_HISTORY.write_text(_json.dumps(line) + "\n")
                refusal = gate_refusal(start[0], core.TIMINGS_HISTORY, core.FULL_GATE)
            finally:
                core.TIMINGS_HISTORY = saved
        return rc, out.getvalue(), line["verdict"], refusal

    git = lambda *a: run(["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@t", *a])  # noqa: E731
    rc, said, recorded, refusal = verdict(core.tree_identity(root), lambda: None)
    assert (rc, recorded, refusal) == (0, "RELEASE-READY", None), (rc, recorded, refusal, said)
    rc, said, recorded, refusal = verdict(core.tree_identity(root), lambda: (root / "src/main.rs").write_text("fn main() { 1; }\n"))
    assert rc == 1 and recorded == core.TREE_MOVED and "TREE-MOVED" in said and "RELEASE-READY" not in said and refusal, (rc, recorded, said, refusal)
    git("add", "-A")
    git("commit", "-q", "-m", "second")
    rc, said, recorded, refusal = verdict(("a" * 40, False), lambda: None)
    assert rc == 1 and recorded == core.TREE_MOVED and refusal, "a commit between the first stage and the report is a moved tree"


def _verdict_scope_self_test() -> None:
    """A partial run writes no timings line and never prints RELEASE-READY; an ungraded cell blocks without reading as a product failure."""
    import contextlib
    import io

    from . import core

    def report(led: Ledger, full: bool) -> tuple[int, str, str]:
        out, saved = io.StringIO(), core.TIMINGS_HISTORY
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out):
            core.TIMINGS_HISTORY = Path(tmp) / "timings.jsonl"
            try:
                rc = led.report(full=full)
                wrote = core.TIMINGS_HISTORY.read_text() if core.TIMINGS_HISTORY.exists() else ""
            finally:
                core.TIMINGS_HISTORY = saved
        return rc, out.getvalue(), wrote

    green = Ledger(colour=False)
    green.passed("-", "-", "s", "-", "four cells of a re-run")
    rc, said, wrote = report(green, full=False)
    assert rc == 0 and wrote == "" and "RELEASE-READY" not in said and "PARTIAL RUN" in said, (rc, said, wrote)
    rc, said, wrote = report(green, full=True)
    assert rc == 0 and '"verdict": "RELEASE-READY"' in wrote and "RELEASE-READY" in said, (rc, said, wrote)
    import json as _json
    line = _json.loads(wrote.splitlines()[-1])
    head = run(["git", "-C", str(ROOT), "rev-parse", "HEAD"]).stdout.strip()
    assert line["sha"] == head and line["gate"] == core.REDUCED_GATE and isinstance(line["dirty"], bool), line

    infra = Ledger(colour=False)
    infra.passed("-", "-", "s", "-", "a graded cell")
    infra.ungraded("-", "-", "s", "-", "the BigQuery read did not complete")
    rc, said, wrote = report(infra, full=True)
    assert rc == 1 and not infra.red and '"verdict": "NOT GRADED"' in wrote, (rc, wrote)
    assert "NOT GRADED" in said and "NOT RELEASABLE" not in said and "RELEASE-READY" not in said, said
    rc, said, _ = report(infra, full=False)
    assert rc == 1 and "PARTIAL RUN" not in said, "an ungraded cell must block a partial run too"
    infra.failed("-", "-", "s", "-", "the base differs from the source")
    assert infra.verdict() == "NOT RELEASABLE", "a product failure outranks an ungraded cell"

    from .core import Proc, first_error
    err = ("warning: 2 tables have no primary key\nError: [RIVET_LOAD_REFUSED] load refused: the base is ahead\n"
           "  hint: re-run with --run-id\nman" "ifests=1 parquet_files=1 expected_rows=5300")
    assert first_error(err) == "Error: [RIVET_LOAD_REFUSED] load refused: the base is ahead", first_error(err)
    assert first_error("no marker here\nlast line") == "last line" and first_error("") == ""
    with contextlib.redirect_stderr(io.StringIO()) as full_text:
        why = Proc(["rivet", "load"], 1, "", err).why
    assert why == "exit 1 [RIVET_LOAD_REFUSED]: Error: [RIVET_LOAD_REFUSED] load refused: the base is ahead", why
    assert "expected_rows=5300" in full_text.getvalue(), "the whole stderr belongs in the log"

    from .blessed_path import GOLDEN_TABLES, SCENARIOS, cell_export, same_name_outcome
    names = [cell_export(scenarios.Scope("mongo", v).dir("blessed", t, sc, store, st))
             for v in ("4.4", "8") for t in GOLDEN_TABLES for sc in SCENARIOS for store in ("local", "gcs") for st in ("pg", "sq")]
    assert len(set(names)) == len(names), "two blessed-path cells share an export name (and so a lease and a cursor)"
    assert [same_name_outcome(False, -1, 9), same_name_outcome(True, 9, 9), same_name_outcome(True, 4, 9)] == \
        ["refused", "independent", "collides"]
    print("self-test ok: partial runs write no verdict line; an oracle outage is NOT GRADED, not a product failure; "
          "rows keep the first error line; blessed-path cells have distinct export names")


def _skip_cause_self_test() -> None:
    """A tag gate (full or island) grades an unexcused env skip INFRA and its tag is refused; a design skip, a reduced gate and an excused skip are unchanged; the cause is required and survives a flush."""
    import contextlib
    import io
    import json as _json
    from datetime import date, timedelta

    from . import core, skip_allow
    from ..pytools.release import gate_refusal

    sha = "c" * 40

    def run_gate(led: Ledger, gate: str) -> tuple[int, str, dict, str | None]:
        out, saved = io.StringIO(), core.TIMINGS_HISTORY
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out):
            core.TIMINGS_HISTORY = Path(tmp) / "timings.jsonl"
            try:
                rc = led.report(full=True, gate=gate, tree=(sha, False), config=CANONICAL_CONFIG, reread=lambda: (sha, False))
                line = {**_json.loads(core.TIMINGS_HISTORY.read_text().splitlines()[-1]), "binary": sha[:9]}
                core.TIMINGS_HISTORY.write_text(_json.dumps(line) + "\n")
                refusal = gate_refusal(sha, core.TIMINGS_HISTORY, ISLAND_GATE if gate == ISLAND_GATE else core.FULL_GATE)
            finally:
                core.TIMINGS_HISTORY = saved
        return rc, out.getvalue(), line, refusal

    def stage_down() -> Ledger:
        led = Ledger(colour=False)
        led.passed("-", "-", "verify_failed_run_tail", "-", "the one stage that ran")
        for eng in ("postgres", "mongo", "mongo"):
            led.skipped(eng, "-", "verify_failed_run_tail", "-", "stand down", cause=SkipCause.ENV)
        return led

    rc, said, line, refusal = run_gate(stage_down(), core.FULL_GATE)
    assert rc == 1 and line["verdict"] == "NOT GRADED" and "NOT GRADED" in said and "RELEASE-READY" not in said, (rc, said)
    assert "INFRA" in said and "ENV 3" in said and line["skipped"] == 3, (said, line)
    assert "    postgres/verify_failed_run_tail/-: " in said and said.count("    mongo/verify_failed_run_tail/-: ") == 2, \
        "the NOT GRADED line names every cell it counts, whatever made it INFRA"
    assert line["skipped_env"] == [["verify_failed_run_tail", "mongo", "-"], ["verify_failed_run_tail", "postgres", "-"]], line
    assert refusal is not None and "NOT GRADED" in refusal, refusal

    forged = {**line, "verdict": "RELEASE-READY"}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "timings.jsonl"
        path.write_text(_json.dumps(forged) + "\n")
        refusal = gate_refusal(sha, path)
        assert refusal is not None and "no excuse in skip_allow.py" in refusal, refusal
        path.write_text(_json.dumps({k: v for k, v in forged.items() if k != "skipped_env"}) + "\n")
        refusal = gate_refusal(sha, path)
        assert refusal is not None and "no skipped_env list" in refusal, refusal

    design = Ledger(colour=False)
    design.passed("-", "-", "s", "-", "a graded cell")
    design.skipped("mysql", "-", "s", "-", "no such feature", cause=SkipCause.DESIGN)
    design.skipped("mysql", "-", "s", "-", "no downstream", cause=SkipCause.DOWNSTREAM)
    design.skipped("mysql", "-", "s", "-", "reduced by flag", cause=SkipCause.REDUCED)
    rc, said, line, refusal = run_gate(design, core.FULL_GATE)
    assert rc == 0 and line["verdict"] == "RELEASE-READY" and line["skipped"] == 3 and line["skipped_env"] == [], (rc, line)
    assert refusal is None and "DESIGN 1" in said and "DOWNSTREAM 1" in said and "REDUCED 1" in said, (refusal, said)

    rc, said, line, _ = run_gate(stage_down(), core.REDUCED_GATE)
    assert rc == 0 and line["verdict"] == "RELEASE-READY" and "INFRA" not in said and line["skipped"] == 3, (rc, said, line)
    rc, said, line, refusal = run_gate(stage_down(), ISLAND_GATE)
    assert rc == 1 and line["verdict"] == "NOT GRADED" and "INFRA" in said and line["skipped_env"], (rc, said, line)
    assert refusal is not None and "NOT GRADED" in refusal, "an island run that env-skipped a cell is not green"
    assert "postgres/verify_failed_run_tail/-: stand down" in said and "an env skip no skip_allow entry excuses" in said, said
    rc, said, line, refusal = run_gate(design, ISLAND_GATE)
    assert rc == 0 and line["verdict"] == "RELEASE-READY" and refusal is None, "an island run with design skips only is green"

    kept = skip_allow.EXCUSES
    far = (date.today() + timedelta(days=30)).isoformat()
    try:
        skip_allow.EXCUSES = tuple(skip_allow.Excuse("verify_failed_run_tail", e, "-", "self-test fixture", far) for e in (skip_allow.SourceEngine.POSTGRES, skip_allow.SourceEngine.MONGO))
        rc, _, line, refusal = run_gate(stage_down(), core.FULL_GATE)
        assert rc == 0 and line["verdict"] == "RELEASE-READY" and refusal is None, (rc, line, refusal)
        rc, _, line, refusal = run_gate(stage_down(), ISLAND_GATE)
        assert rc == 0 and line["verdict"] == "RELEASE-READY" and refusal is None, "a dated excuse covers an island env skip too"
        skip_allow.EXCUSES = tuple(skip_allow.Excuse("verify_failed_run_tail", e, "-", "self-test fixture", "2000-01-01") for e in (skip_allow.SourceEngine.POSTGRES, skip_allow.SourceEngine.MONGO))
        rc, _, line, refusal = run_gate(stage_down(), core.FULL_GATE)
        assert rc == 1 and line["verdict"] == "NOT GRADED" and refusal is not None, "an expired excuse stops excusing"
        rc, _, line, refusal = run_gate(stage_down(), ISLAND_GATE)
        assert rc == 1 and line["verdict"] == "NOT GRADED" and refusal is not None, "an expired excuse stops excusing on the island too"
    finally:
        skip_allow.EXCUSES = kept

    fifth = Ledger(colour=False)
    fifth.passed("-", "-", "s", "-", "a graded cell")
    fifth.skipped("all", "-", "fix_cells", "a_fifth_fix_cell_that_self_skips_mysql", "NOT GRADED: self-skipped there (lower_case_table_names=0)",
                  cause=SkipCause.ENV)
    assert fifth.verdict(core.FULL_GATE) == "NOT GRADED", "a fix cell that self-skips is never excused unless an entry names it"
    assert skip_allow.excused("fix_cells", "all", "a_fifth_fix_cell_that_self_skips_mysql", date(2026, 11, 3)) is None
    assert all(skip_allow.excused(a.scenario, a.engine.value, a.store, date.fromisoformat(a.expires)) is a
               and skip_allow.excused(a.scenario, a.engine.value, a.store, date.fromisoformat(a.expires) + timedelta(days=1)) is None
               for a in skip_allow.EXCUSES), "an excuse ends on its day"
    scale = [skip_allow.excused(regression._S_SCENARIO, e, regression._S_STORE, date(2026, 11, 14)) for e in ("postgres", "mysql", "mssql", "mongo")]
    assert all(scale), "the scale-memory env skip the island records on every engine is excused today"
    assert skip_allow.excused(regression._S_SCENARIO, "oracle", regression._S_STORE, date(2026, 11, 14)) is None, "the excuse names the four engines the stage loops"
    assert skip_allow.excused("verify_failed_run_tail", "postgres", "-", date(2026, 11, 14)) is None and skip_allow.excused("memory", "postgress", "-") is None, \
        "no excuse names another cell or a misspelled engine"
    assert skip_allow.excused("memory", "postgres", "-", date(2026, 11, 14), SkipCause.DESIGN) is None, "an excuse names the cause it excuses"
    for bad in (lambda: skip_allow.Excuse("memory", "postgres", "-", "2026-12-18: x", "2027-01-31"), lambda: skip_allow.SourceEngine("postgress"),
                lambda: skip_allow.Excuse("memory", skip_allow.SourceEngine.POSTGRES, "*", "2026-12-18: x", "2027-01-31"),
                lambda: skip_allow.Excuse("memory", skip_allow.SourceEngine.POSTGRES, "-", "2026-12-18: x", "2027-01-31", "ENV")):
        try:
            bad()
        except (TypeError, ValueError):
            continue
        raise AssertionError("a skip excuse keyed by a string engine, a misspelled engine, a pattern or an untyped cause is accepted")

    parent, child = Ledger(colour=False), Ledger(colour=False)
    child._buf = []
    child.skipped("postgres", "-", "s", "-", "stand down", cause=SkipCause.ENV)
    child.flush_into(parent)
    assert [c.cause for c in parent.cells] == [SkipCause.ENV] and parent.verdict(core.FULL_GATE) == "NOT GRADED", parent.cells
    assert parent.verdict(core.REDUCED_GATE) == "RELEASE-READY"

    for build in (lambda: getattr(parent, "skipped")("pg", "-", "s", "-", "m"),
                  lambda: core.Cell("pg", "-", "s", "-", Status.SKIP, "m"),
                  lambda: core.Cell("pg", "-", "s", "-", Status.PASS, "m", SkipCause.ENV)):
        try:
            build()
        except TypeError:
            continue
        raise AssertionError("a SKIP without a cause, or a cause on a non-SKIP, must be refused")
    print("self-test ok: an unexcused env skip is NOT GRADED in a full gate and in the island, and its tag is refused; design skips, "
          "a reduced gate and a dated excuse are unchanged; the cause is required and survives a flush")


def _skip_site_guard_self_test() -> None:
    """Every SKIP call under dev/release_oracle and dev/seeded names its cause; a planted call without one is found."""
    import ast

    def bare(source: str) -> list[int]:
        found = []
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.Call):
                continue
            f = node.func
            name = f.attr if isinstance(f, ast.Attribute) else f.id if isinstance(f, ast.Name) else ""
            skip_add = name == "add" and any(isinstance(a, ast.Attribute) and a.attr == "SKIP" for a in node.args)
            if (name in ("skipped", "_skipped") or skip_add) and not any(k.arg == "cause" for k in node.keywords):
                found.append(node.lineno)
        return found

    assert bare("led.skipped('a', 'b', 'c', 'd', 'm')") == [1] and bare("_skipped(led, 'a', 'b', 'c', 'd', 'm')") == [1]
    assert bare("led.add('a', 'b', 'c', 'd', Status.SKIP, 'm')") == [1]
    assert bare("led.skipped('a', 'b', 'c', 'd', 'm', cause=SkipCause.ENV)") == [] and bare("led.add('a', 'b', 'c', 'd', Status.PASS, 'm')") == []
    sources = [*HERE.glob("*.py"), *(ROOT / "dev" / "seeded").glob("*.py")]
    assert len(sources) > 30, sources
    loose = [f"{p.relative_to(ROOT)}:{n}" for p in sources for n in bare(p.read_text())]
    assert not loose, f"a SKIP with no cause: {loose}"
    print(f"self-test ok: all {len(sources)} harness modules name a cause on every SKIP call; a planted call without one is found")


def _first_red_self_test() -> None:
    """The red line a battery failure names is the failed test and its panic, never a passing test whose name says `failed`."""
    out = ("        PASS [   0.165s] (  14/6029) rivet-cli cli::args::tests::state_reset_chunks_accepts_export_or_stuck_or_failed_alias\n"
           "        FAIL [   9.882s] (4231/6029) rivet-cli source::mysql::folded_name::tests::a_megabyte\n"
           "  stderr ───\n\n    thread 'source::mysql::folded_name::tests::a_megabyte' panicked at src/x.rs:579:9:\n    9.88s\n")
    got = scenarios._first_red(out)
    assert got == "FAIL source::mysql::folded_name::tests::a_megabyte: 9.88s", got
    assert scenarios._first_red("       PASS [ 0.1s] (1/1) rivet-cli t::failed_alias\nerror: test run failed\n") == "error: test run failed"
    colon = out.replace("    9.88s\n", "    expected a value:\n")
    assert scenarios._first_red(colon) == "FAIL source::mysql::folded_name::tests::a_megabyte: expected a value:", scenarios._first_red(colon)
    bare = "        FAIL [   9.882s] (4231/6029) rivet-cli t::quiet\n"
    assert scenarios._first_red(bare) == "FAIL t::quiet: nextest FAIL [9.882s], no panic line (the test process timed out or was killed)", scenarios._first_red(bare)


def _lanes_self_test() -> None:
    """Lanes overlap, one lane's cells never do, rows flush in list order, a raise leaves an INFRA row and the lane goes on; the upgrade
    cells sharing a source server share a lane; grading a load leaves the process environment alone."""
    import threading

    both, busy, overlap = threading.Barrier(2, timeout=10), {"a": 0, "b": 0}, []

    def cell(lane: str, n: int, meet: bool = False):
        def run_cell(sub: Ledger) -> None:
            busy[lane] += 1
            overlap.append(busy[lane])
            if meet:
                both.wait()  # raises unless the other lane is inside its cell at the same time
            time.sleep(0.02)
            busy[lane] -= 1
            sub.passed("-", "-", "lanes", lane, f"{lane}{n}")
        return run_cell

    led = Ledger(colour=False)
    led._buf = []
    run_lanes(led, [("a", cell("a", 1, True)), ("b", cell("b", 1, True)), ("a", cell("a", 2)), ("b", cell("b", 2)),
                    ("a", cell("a", 3))])
    assert [c.detail for c in led.cells] == ["a1", "b1", "a2", "b2", "a3"], led.cells
    assert set(overlap) == {1}, f"two cells of one lane ran at once: {overlap}"

    def boom(sub: Ledger) -> None:
        raise RuntimeError("cell blew up")

    led = Ledger(colour=False)
    led._buf = []
    try:
        run_lanes(led, [("a", cell("a", 1)), ("b", boom), ("a", cell("a", 2))])
    except RuntimeError:
        pass
    else:
        raise AssertionError("a raising cell must reach the stage, which records it")
    assert [c.detail for c in led.cells] == ["a1", "run_lanes cell raised RuntimeError: cell blew up", "a2"], "rows recorded beside a raising cell were dropped"
    assert led.cells[1].status is Status.INFRA and led.cells[1].scenario == "run_lanes" and led.cells[1].store == "b", led.cells[1]

    def exits(sub: Ledger) -> None:
        raise SystemExit("cell asked to stop\nsecond line")

    led = Ledger(colour=False)
    led._buf = []
    try:
        run_lanes(led, [("a", cell("a", 1)), ("a", exits, ("mysql", "-", "scn", "cdc")), ("a", cell("a", 2)),
                        ("b", boom, ("oracle", "-", "scn", "batch"))])
    except SystemExit as e:
        assert "cell asked to stop" in str(e), "the first exception keeps its type and text"
    else:
        raise AssertionError("a SystemExit from a cell must reach the stage")
    got = [(c.engine, c.scenario, c.store, c.status, c.detail) for c in led.cells]
    assert got == [("-", "lanes", "a", Status.PASS, "a1"),
                   ("mysql", "scn", "cdc", Status.INFRA, "scn cell raised SystemExit: cell asked to stop"),
                   ("-", "lanes", "a", Status.PASS, "a2"),
                   ("oracle", "scn", "batch", Status.INFRA, "scn cell raised RuntimeError: cell blew up")], got

    # The gate's own URLs (Makefile GATE_ENV): nine servers; Oracle's batch, resume-load and CDC cells share one.
    urls = {"RIVET_ORACLE_POSTGRES_URL": "postgresql://rivet:rivet@127.0.0.1:5432/rivet",
            "RIVET_ORACLE_MYSQL_URL": "mysql://rivet:rivet@127.0.0.1:3306/rivet",
            "RIVET_ORACLE_MSSQL_URL": "mssql://sa:Rivet_Passw0rd!@127.0.0.1:1433/rivet",
            "RIVET_ORACLE_MONGO_URL": "mongodb://127.0.0.1:27017/rivet",
            "RIVET_ORACLE_ORACLE_URL": "oracle://rivet:rivet@localhost:1521/FREEPDB1",
            "RIVET_UPG_ORACLE_CDC_URL": "oracle://c%23%23rivetcdc:rivet@127.0.0.1:1521/FREEPDB1",
            "RIVET_ORACLE_SYSTEM_URL": "oracle://system:rivet@127.0.0.1:1521/FREEPDB1",
            "RIVET_CDC_POSTGRES_URL": "postgresql://rivet:rivet@127.0.0.1:5434/rivet",
            "RIVET_CDC_MYSQL_URL": "mysql://rivet:rivet@127.0.0.1:3307/rivet",
            "RIVET_CDC_MSSQL_URL": "mssql://sa:Rivet_Passw0rd!@127.0.0.1:1434/rivet",
            "RIVET_CDC_MONGO_URL": "mongodb://127.0.0.1:27018/rivet?directConnection=true",
            "BQ_ORACLE_PROJECT": "p", "BQ_ORACLE_BUCKET": "b"}
    saved = {k: os.environ.get(k) for k in urls}
    os.environ.update(urls)
    try:
        cells = upgrade.warehouse_lane_cells(Path("prev"), Path("root"))
    finally:
        for k, v in saved.items():
            os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)
    lanes: dict[object, int] = {}
    for lane, _ in cells:
        lanes[lane] = lanes.get(lane, 0) + 1
    ports = {str(k).rsplit(":", 1)[-1] for k in lanes if k is not None}
    assert ports == {"5432", "3306", "1433", "27017", "1521", "5434", "3307", "1434", "27018"} and None not in lanes, lanes
    fam = len(upgrade_matrix.rows()) * len(upgrade_matrix.TARGETS)
    assert lanes["127.0.0.1:1521"] == fam + 1 + 3, f"Oracle's matrix, resume-load and cdc-load cells are not one lane: {lanes}"
    # MySQL's CDC server: UTC, the non-UTC zone, init=this and the empty-baseline cell.
    assert lanes["127.0.0.1:3307"] == 4 and lanes["127.0.0.1:5432"] == fam + 1, lanes

    # grade_load hands its BigQuery target to the session; the environment every other lane reads stays as it was.
    import types

    from . import rig_oracle
    seen: dict = {}

    class _Stop(Exception):
        pass

    def _oracle(**kw):
        seen.update(kw)
        raise _Stop

    fake = types.ModuleType(f"{__package__}.duck")
    fake.Oracle = _oracle
    real, before = sys.modules.get(fake.__name__), dict(os.environ)
    sys.modules[fake.__name__] = fake
    try:
        rig_oracle.grade_load({"engine": "postgres", "mode": "batch", "state": "", "url": "postgresql://x/y",
                               "load": {"target": "bigquery", "project": "proj-of-the-cell", "dataset": "ds_of_the_cell"}})
    except _Stop:
        pass
    finally:
        sys.modules.pop(fake.__name__, None)
        if real is not None:
            sys.modules[fake.__name__] = real
    assert dict(os.environ) == before, "grade_load wrote the process environment: cells in other lanes read it"
    assert (seen.get("bq_project"), seen.get("bq_dataset")) == ("proj-of-the-cell", "ds_of_the_cell"), seen
    print(f"self-test ok: {len(cells)} upgrade cells in {len(lanes)} lanes, one per source server; lanes overlap, "
          "a lane is serial, rows flush in ledger order; grade_load leaves the environment alone")


def _stage_table_self_test() -> None:
    """A measuring stage shares its wave with nothing; holders and users of one resource never overlap; the table keeps its order and every stage."""
    def st(name: str, needs: set[str], uses: set[str] = frozenset()) -> Stage:
        return Stage(name, lambda led: None, frozenset(needs), frozenset(uses))

    cut = [[s.name for s in w] for w in waves([
        st("a", {"x"}), st("b", {"y"}), st("c", {"x"}), st("m", {ALONE}), st("d", {"z"}), st("u1", {"p"}, {"x"}),
        st("u2", {"q"}, {"x"}), st("h", {"x"}), st("u3", {"r"}, {"x"})])]
    assert cut == [["a", "b"], ["c"], ["m"], ["d", "u1", "u2"], ["h"], ["u3"]], cut
    order: list[str] = []
    probe = Ledger(colour=False)
    probe._buf = []
    run_stages(probe, [Stage(n, lambda led, n=n: (order.append(n), led.passed("-", "-", n, "-", n))[1], frozenset({ALONE}))
                       for n in ("one", "two")])
    assert order == ["one", "two"] and [c.scenario for c in probe.cells] == ["one", "two"], (order, probe.cells)
    for argv in ([], ["--no-cloud"], ["--no-clean"]):
        ns = parse_args(argv)
        table = build_stages(ns, {}) + gate_stages(ns)
        cut = waves(table)
        assert [s for w in cut for s in w] == table, "the waves must hold every stage once, in table order"
        measuring = {s.name for s in island_stages(table)}
        assert measuring, "the table marks no stage as measured"
        shared = [[s.name for s in w] for w in cut if len(w) > 1 and measuring & {s.name for s in w}]
        assert not shared, f"a stage that measures against the previous release shares its wave: {shared}"
        per_run, island = selected_stages(ns, table), selected_stages(parse_args([*argv, "--island"]), table)
        assert {s.name for s in per_run} | {s.name for s in island} == {s.name for s in table}, "every stage runs in the gate or the island"
        assert not {s.name for s in per_run} & {s.name for s in island} and {s.name for s in island} == measuring, \
            "the island is exactly the measured stages and the per-run gate runs none of them"
        assert island_functions(table) >= {s.run.__name__ for s in island} and all(
            f.startswith("verify_") for f in island_functions(table)), island_functions(table)
        full_gate = Ledger(colour=False)
        full_gate.close_matrix_rows({"preflights": [{"id": "seeded_platform_rows", "status": "test"}]},
                                    owned=lambda fn: fn not in island_functions(table))
        assert not full_gate.cells, "the island runs the seeded platform rows inline, so the full gate does not owe them"
        assert table[-1].name == "live modules" and [s.name for s in cut[-1]] == ["live modules"], \
            "live modules runs last and alone: it runs what no stage before it ran"
        assert "release hygiene" in {s.name for s in table}, "cargo deny check and docgen --check are gate stages"
        first = next(s for s in table if s.name == "release build path")
        assert not [s for s in table[:table.index(first)] if CARGO in s.needs | s.uses and s.name != "clean tree"], \
            "the release build path reads the committed lock before any other cargo stage"
    overlapping = [" + ".join(s.name for s in w) for w in waves(build_stages(parse_args([]), {}) + gate_stages(parse_args([])))
                   if len(w) > 1]
    print(f"self-test ok: the stage table keeps every stage in order, measurement stages run alone; overlapping: {overlapping}")


def _halves_self_test() -> None:
    """Every per-run stage and every recall seed runs in exactly one half and the two halves with the island re-form the table; the placement check names a stage in no half, in a non-half, a seed lost or doubled."""
    from dev.seeded import recall as seeded

    from .halves import STAGE_HALF, problems, seed_homes

    seeds = sorted({r.seed for r in seeded.parse_manifest(read_yaml(seeded.MANIFEST))})
    assert seeds, "the seeded-recall manifest names no seed"
    total = len(OWN_RUNNERS) + 1
    for argv in ([], ["--no-cloud"], ["--no-clean"]):
        ns = parse_args(argv)
        table = gate_stages(ns)
        per_run = [st.name for st in selected_stages(ns, table)]
        cuts = {h: [st.name for st in selected_stages(parse_args([*argv, "--half", h]), table)] for h in HALVES}
        both = set(cuts[HOSTED]) & set(cuts[DEVBOX])
        assert not both, f"a stage runs in both halves: {sorted(both)}"
        assert sorted(cuts[HOSTED] + cuts[DEVBOX]) == sorted(per_run), \
            f"the halves drop a stage: {sorted(set(per_run) - set(cuts[HOSTED]) - set(cuts[DEVBOX]))}"
        assert all(cuts[h] == [n for n in per_run if n in cuts[h]] for h in HALVES), "a half does not keep the table's order"
        slices = [[st.name for st in selected_stages(parse_args([*argv, "--half", HOSTED, "--live-shard", f"{i}/{total}"]), table)] for i in range(total + 1)]
        live = live_slices(total)
        assert all((LIVE_HOSTED_STAGE in sl) is (1 <= i <= live) for i, sl in enumerate(slices)), "a live slice runs no live modules, or another slice runs them"
        assert [sorted(sl) for sl in slices[live + 1:]] == [sorted(own) for _, own in OWN_RUNNERS.values()], "an own runner does not run its stages and only them"
        assert sorted([LIVE_HOSTED_STAGE, *(n for sl in slices for n in sl if n != LIVE_HOSTED_STAGE)]) == sorted(cuts[HOSTED]), \
            "the slices do not re-form the hosted half, each stage but the live modules in exactly one"
        full = [n for n in cuts[HOSTED] if n.startswith(FULL_TIER)]
        assert full == [FULL_TIER + e for e in property_no_silent_null.STAND], f"the full no-silent-null tier lost an engine: {full}"
        owned = {n for _, own in OWN_RUNNERS.values() for n in own}
        assert slices[0] == [n for n in cuts[HOSTED] if n != LIVE_HOSTED_STAGE and n not in full and n not in owned], \
            "slice 0 is not every hosted stage but the live modules, the full no-silent-null tier and the own runners' stages"
        if not argv:
            assert stage_names() == per_run and stage_names(["--half", HOSTED]) == cuts[HOSTED] and stage_names(["--half", DEVBOX]) == cuts[DEVBOX], \
                "stage_names, which the two-halves tag reads, is not the cut a run makes"
            assert [stage_names(["--half", HOSTED, "--live-shard", f"{i}/{total}"]) for i in range(total + 1)] == slices, "stage_names does not cut a slice as a run does"
        island = [st.name for st in selected_stages(parse_args([*argv, "--island"]), table)]
        assert sorted(cuts[HOSTED] + cuts[DEVBOX] + island) == sorted(st.name for st in table), "the halves and the island are not the whole table"
    names = [st.name for st in selected_stages(parse_args([]), gate_stages(parse_args([])))]
    assert not problems(names, seeds), problems(names, seeds)
    assert REPLICA_STAGE in names and REPLICA_STAGE in OWN_RUNNERS[REPLICAS][1], "the stage that reads replica topologies runs where the replicas are"
    dropped = {k: v for k, v in STAGE_HALF.items() if k != names[0]}
    assert LIVE_DEVBOX_STAGE in names and STAGE_HALF[LIVE_DEVBOX_STAGE] == DEVBOX and STAGE_HALF[LIVE_HOSTED_STAGE] == HOSTED, "the live modules have a part in each half"
    for bad in (f"{total + 1}/{total}", f"-1/{total}", "0/0", f"1/{len(OWN_RUNNERS)}", "x", "1/"):
        try:
            parse_live_shard(bad)
        except ValueError:
            continue
        raise AssertionError(f"--live-shard accepted {bad!r}")
    assert any("neither half" in p for p in problems(names, seeds, dropped)), "a stage dropped from the table goes unnoticed"
    assert any("no gate stage" in p for p in problems(names, seeds, {**STAGE_HALF, "ghost": HOSTED})), "a row naming no stage goes unnoticed"
    assert any("no half" in p for p in problems(names, seeds, {**STAGE_HALF, names[0]: "both"})), "a stage placed in a non-half goes unnoticed"
    homes = seed_homes()
    assert set(homes.values()) == set(HALVES), "the ledger places seeds in both halves"
    assert any("no half" in p for p in problems(names, seeds, homes={**homes, seeds[0]: "both"})), "a seed placed in a non-half goes unnoticed"
    assert any("in no half" in p for p in problems(names, seeds, homes={k: v for k, v in homes.items() if k != seeds[0]})), "a seed placed nowhere goes unnoticed"
    assert any("does not have" in p for p in problems(names, seeds, homes={**homes, "ghost-seed": HOSTED})), "a placement naming no seed goes unnoticed"
    assert sorted(half_seeds(HOSTED, homes) + half_seeds(DEVBOX, homes)) == seeds, "the halves do not re-form the ledger"
    print(f"self-test ok: {len(names)} per-run stages and {len(seeds)} seeds each run in exactly one half; the halves and the island re-form the table")


def _matrix_exit_code_self_test() -> None:
    """Every property matrix CLI exits 1 on a red cell and 2 when it graded none, and a new `property_*.py` entry point must be added to the table here."""
    import ast
    import contextlib
    import io
    from unittest import mock

    from ..pytools import property_refusal_names_true_cause as refusal

    nsn = property_no_silent_null
    ok, red, ng = (nsn.Result("c", nsn.DELIVERED), nsn.Result("c", nsn.DELIVERED, nsn.NULLED, "x"), nsn.Result("c", nsn.REFUSED, nsn.NOT_GRADED, "x"))
    tmp = tempfile.mkdtemp()
    table = {
        "property_no_silent_null": (nsn, "run_engine", lambda r: ([r], []), lambda m: m.main()),
        "property_no_silent_null_cdc": (property_no_silent_null_cdc, "run_engine", lambda r: [r], lambda m: m.main()),
        "property_no_silent_null_load": (property_no_silent_null_load, "run_engine", lambda r: ([r], []), lambda m: m.main()),
        "property_no_silent_null_grants": (property_no_silent_null_grants, "run_grants", lambda r: [r], lambda m: m.main()),
        "property_no_silent_null_matrix_only": (
            property_no_silent_null_matrix_only, "run_engines",
            lambda r: [property_no_silent_null_matrix_only.label([r])], lambda m: m.main()),
        "property_refusal_names_true_cause": (
            refusal, "run_offline",
            lambda r: [f"{refusal.MATRIX} cause/X/- {'PASS' if not r.klass else 'RED' if r.klass != nsn.NOT_GRADED else 'NOT_GRADED'} x"],
            lambda m: m.main(["x", "offline"])),
    }
    exempt = {
        "property_no_debris_after_stop": "a JSON verb tool, it prints no matrix and the Rust test grades the verdict",
    }
    swept = {f.stem for d in (HERE, ROOT / "dev" / "pytools") for f in d.glob("property_*.py")
             if any(isinstance(n, ast.FunctionDef) and n.name == "main" for n in ast.parse(f.read_text()).body)}
    ledger_cli = {"property_no_secret_in_output"}
    known = set(table) | set(exempt) | ledger_cli
    assert swept == known, f"a property matrix CLI is not in the exit-code table: {sorted(swept ^ known)}"
    for name, (mod, runner, stub, call) in table.items():
        for cell, want in ((ok, 0), (red, 1), (ng, 2)):
            with mock.patch.object(mod, runner, lambda *a, _c=cell, _s=stub, **k: _s(_c)), \
                    mock.patch.object(nsn, "binary_line", lambda: "binary: stub"), \
                    mock.patch.object(sys, "argv", ["x", "--work", tmp]), contextlib.redirect_stdout(io.StringIO()):
                got = call(mod)
            assert got == want, f"{name} exits {got} for a {cell.klass or 'passing'} cell, want {want}"
    shutil.rmtree(tmp, ignore_errors=True)
    nso = property_no_secret_in_output
    for statuses, want in (((), 2), ((Status.SKIP,), 2), ((Status.INFRA, Status.NA), 2), ((Status.PASS,), 0),
                           ((Status.KNOWN,), 0), ((Status.PASS, Status.SKIP), 0), ((Status.PASS, Status.FAIL), 1)):
        led = Ledger()
        for st in statuses:
            led.add("e", "-", "s", "-", st, "x", **({"cause": SkipCause.ENV} if st is Status.SKIP else {}))
        assert nso.exit_code(led) == want, f"property_no_secret_in_output exits {nso.exit_code(led)} for {[s.value for s in statuses]}, want {want}"
    print("self-test ok: every property matrix CLI exits 1 on a red cell and 2 when it graded none")


def _stages_self_test() -> None:
    """Stage recording counts the rows a stage adds; the end-of-run matrix check fails on a stage that never ran or graded nothing; the real matrix resolves to recorded stages."""
    import types

    from .core import STAGES_DEFINED, STAGES_RUN, matrix_test_stages

    m = types.ModuleType("probe_stage_module")
    m.verify_a = lambda led: led.passed("-", "-", "a", "-", "a ran")
    m.sc_b = lambda led, engine: None
    m.helper = lambda led: led.passed("-", "-", "h", "-", "not a stage")
    record_stage_runs([m])
    assert {"verify_a", "sc_b"} <= STAGES_DEFINED and "helper" not in STAGES_DEFINED
    probe = Ledger(colour=False)
    probe._buf = []
    m.verify_a(probe)
    m.sc_b(probe, "postgres")
    m.sc_b(probe, "mysql")
    assert STAGES_RUN["verify_a"] == 1 and STAGES_RUN["sc_b"] == 0, STAGES_RUN
    record_stage_runs([m])
    m.verify_a(probe)
    assert STAGES_RUN["verify_a"] == 2, "re-recording must not wrap the wrapper"
    _raising_stage_self_test()
    _verdict_scope_self_test()
    _skip_cause_self_test()
    _skip_site_guard_self_test()
    _first_red_self_test()
    _tree_identity_self_test()
    _gate_kind_self_test()
    _warehouse_lines_self_test()
    _cloud_entries_self_test()
    _halves_self_test()
    _nightly_gate_stages_self_test()
    _nightly_island_parts_self_test()
    prebuilt.self_test()
    release_path.hygiene_self_test()
    property_no_silent_null.self_test()
    property_no_silent_null_grants.self_test()
    property_no_silent_null_cdc.self_test()
    property_no_silent_null_load.self_test()
    type_legs.self_test()
    property_no_silent_null_matrix_only.self_test()
    cloud_legs.self_test()
    bigquery.self_test()
    gifs.self_test()
    _matrix_exit_code_self_test()
    doc = {
        "preflights": [{"id": "a", "status": "test"}, {"id": "off", "status": "gap"}],
        "infra": [{"id": "undriven", "status": "test"}],
        "scenarios": [{"id": "b", "what": "w", "postgres": "test", "mysql": {"na": "r"}},
                      {"id": "c", "what": "w", "postgres": {"gap": "r"}},
                      {"id": "never", "what": "w", "postgres": "test"}],
    }
    assert matrix_test_stages(doc, {"verify_a", "sc_b"}) == {
        "verify_a": "preflight `a`", "sc_b": "scenario `b`", "sc_never": "scenario `never`"}, \
        matrix_test_stages(doc, {"verify_a", "sc_b"})
    probe.close_matrix_rows(doc)
    fails = [c.detail for c in probe.cells if c.status is Status.FAIL]
    assert len(fails) == 2 and "sc_b() and it recorded no ledger row" in fails[0] and "sc_never() never ran" in fails[1], fails
    owned = Ledger(colour=False)
    owned.close_matrix_rows(doc, owned=lambda fn: fn == "sc_never")
    assert [c.detail for c in owned.cells if c.status is Status.FAIL] == [fails[1]], "a run grades only the stages it owns"
    import ast

    real = read_yaml(ROOT / "docs/release-gate-matrix.yaml")
    # Read by `ast`, not imported: the self-test runs on a bare python3 without duckdb.
    defined = {n.name for f in HERE.glob("*.py") for n in ast.parse(f.read_text()).body
               if isinstance(n, ast.FunctionDef) and n.name.startswith(("sc_", "verify_"))}
    want = matrix_test_stages(real, defined)
    assert len(want) > 40, f"the real matrix resolves to only {len(want)} stages"
    missing = sorted(set(want) - defined)
    assert not missing, f"`test` rows whose stage the gate cannot record: {missing}"
    print(f"self-test ok: {len(want)} matrix `test` rows resolve to recorded stages; a stage that never ran or graded nothing fails the run")


def _imports_shadowed_by_a_local() -> list[str]:
    """`fn:name` where a function re-imports, or binds and also calls, a module-level import (#625 broke `main` so)."""
    import ast

    tree = ast.parse(Path(__file__).read_text())
    imported = {a.asname or a.name.split(".")[0] for n in tree.body if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
    out = []
    for fn in (n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))):
        nodes = list(ast.walk(fn))
        reimported = {a.asname or a.name.split(".")[0] for n in nodes if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
        stored = {n.id for n in nodes if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
        called = {n.func.id for n in nodes if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)}
        out += [f"{fn.name}:{v}" for v in sorted(imported & (reimported | (stored & called)))]
    return out


def _oracle_restart_self_test() -> None:
    """The ready probe waits for the image's init to finish, and that init raises `processes` before its restart."""
    import subprocess

    import re

    def raised_before_restart(init: str) -> bool:
        """True when the live (not commented) statements of `init` set processes to 1000 in the spfile before SHUTDOWN IMMEDIATE."""
        live = re.sub(r"/\*.*?\*/", "", re.sub(r"(?im)^\s*(--|#|rem\b).*$|\s--.*$", "", init), flags=re.S)
        raised = re.search(r"(?i)alter\s+system\s+set\s+processes\s*=\s*1000\s+scope\s*=\s*spfile\s*;", live)
        restart = re.search(r"(?i)^\s*shutdown\s+immediate", live, re.M)
        return bool(raised and restart and raised.start() < restart.start())

    init = (ROOT / "dev" / "oracle" / "init" / "02-logminer.sh").read_text()
    assert raised_before_restart(init), "the Oracle init does not raise processes to 1000 before its restart: a 16-cell connect burst is refused (ORA-12516) at the default 200"
    line = "ALTER SYSTEM SET processes = 1000 SCOPE = SPFILE;\n"
    for text, want in ((f"{line}SHUTDOWN IMMEDIATE\n", True), (f"-- {line}SHUTDOWN IMMEDIATE\n", False), (f"# {line}SHUTDOWN IMMEDIATE\n", False),
                       (f"/* {line} */\nSHUTDOWN IMMEDIATE\n", False), (f"SHUTDOWN IMMEDIATE\n{line}", False), ("SHUTDOWN IMMEDIATE\n", False)):
        assert raised_before_restart(text) is want, f"the processes guard misreads {text!r}"
    with tempfile.TemporaryDirectory() as d:
        for name, body in (("healthcheck.sh", "exit $HC_RC"), ("sqlplus", "echo rivet-ready")):
            (Path(d) / name).write_text(f"#!/bin/sh\n{body}\n")
            (Path(d) / name).chmod(0o755)
        for hc_rc, answers in (("4", False), ("0", True)):
            env = {**os.environ, "PATH": f"{d}:{os.environ['PATH']}", "HC_RC": hc_rc}
            got = subprocess.run(["bash", "-c", ORACLE_READY_PROBE], env=env, capture_output=True).returncode == 0
            assert got is answers, f"healthcheck.sh exit {hc_rc} with the app user answering: the ready probe says {got}, want {answers}"


def _stand_down_self_test() -> None:
    """A stand outage is one verdict for every stage: a live test that ran against a dead stand is INFRA, a store that answered earlier and went away is an incident, a store is proven by retries, and a never-ready engine writes one FAIL row."""
    import contextlib
    import io
    from unittest import mock

    from .core import Proc

    def led_of() -> Ledger:
        led = Ledger(colour=False)
        led._buf = []
        return led

    book = stand_health.Book()
    with mock.patch.object(stand_health, "BOOK", book):
        since = book.mark()
        led = led_of()
        with contextlib.redirect_stdout(io.StringIO()):
            scenarios._module_red(led, "s", "leg", "t_dead", "RIVET-STAND-DOWN postgres-state: live test requires Postgres reachable on 127.0.0.1:5433.", Path("x.log"), since)
            scenarios._module_red(led, "s", "leg", "t_panic", "assertion failed: rows == 3", Path("x.log"), since)
            scenarios._module_red(led, "s", "leg", "t_oracle", "oracle error: dev/release_oracle/rig_oracle.py grade exited exit status: 1", Path("x.log"), since)
        assert [c.status for c in led.cells] == [Status.INFRA, Status.FAIL, Status.INFRA], \
            "a panic that names the stand or the oracle's own crash is INFRA, a product panic stays FAIL"
        book.note(stand_health.WATCH + "containers", stand_health.down("stand container rivet-postgres-1 died"))
        led = led_of()
        with contextlib.redirect_stdout(io.StringIO()):
            scenarios._module_red(led, "s", "leg", "t_any", "assertion failed: rows == 3", Path("x.log"), since)
        assert [c.status for c in led.cells] == [Status.INFRA], "a test that ran while the watchdog saw the stand down is INFRA whatever it printed"

    book = stand_health.Book()
    calls: list[int] = []

    def flaky(url: str) -> Callable[[], str]:
        def probe() -> str:
            calls.append(1)
            return "" if len(calls) > 1 else "refused"
        return probe

    with mock.patch.object(stand_health, "BOOK", book), mock.patch.object(readiness, "http_probe", flaky), mock.patch.object(readiness.time, "sleep", lambda s: None):
        assert scenarios.store_up("s3", 5.0) and len(calls) == 2, "one refused request is retried inside the deadline"
        assert not scenarios.store_up("nope"), "an unknown store is not up"

    book = stand_health.Book()
    with mock.patch.object(stand_health, "BOOK", book), mock.patch.object(scenarios, "store_up", lambda store: False):
        book.note(readiness.store_target("s3"), stand_health.ALIVE)
        led = led_of()
        with contextlib.redirect_stdout(io.StringIO()):
            scenarios.sc_load(led, "mongo", "5", "mongodb://x", "s3")
            scenarios.sc_load(led, "mongo", "5", "mongodb://x", "gcs")
        assert [c.status for c in led.cells] == [Status.INFRA, Status.SKIP], "a store that answered and went away is INFRA, one that never answered is an ENV skip"
        assert led.cells[1].cause is SkipCause.ENV

    led = led_of()
    with mock.patch.object(sys.modules[__name__], "bring_up", side_effect=stand_health.BringUpError("never became ready: not ready after 90s: refused")), contextlib.redirect_stdout(io.StringIO()):
        _run_one_version(led, argparse.Namespace(keep=True), "mysql", "8.0 img 3306")
    rows = [(c.engine, c.status) for c in led.cells if c.engine == "mysql"]
    assert rows == [("mysql", Status.FAIL)] and "refused" in led.cells[0].detail, f"a never-ready engine writes exactly one FAIL row naming the probe: {led.cells}"
    with mock.patch.object(sys.modules[__name__], "docker", lambda *a, **k: Proc(list(a), 1, "", "no space left on device")):
        try:
            bring_up(led_of(), "mysql", "8.0", "img", 3306)
        except stand_health.BringUpError as e:
            assert "no space left" in str(e)
        else:
            raise AssertionError("an engine that cannot start raises, it does not return None")


def _known_red_lanes_follow_the_measured_stages() -> None:
    """A message a measured stage prints is owed by the island and by no per-run run, whatever the ledger holds today; no message is claimed by two stages."""
    import re
    from unittest import mock

    from . import known_red as kr

    table = gate_stages(parse_args([]))
    island, measured_names = island_keys(table), {st.name for st in island_stages(table)}
    per_run = {st.name for st in selected_stages(parse_args([]), table)}
    assert measured_names and not measured_names & per_run, "the island is the measured stages and the per-run gate runs none of them"
    for owed in ("ab-diff[x]: DIFFERS", "ab-diff: 8 scenarios compared", "perf[postgres/batch]: x", "perf A/A[x]: y", "harm[mysql] regression: x",
                 "field replay: x", "release regression: x", "scale[mysql]: x"):
        assert kr.lane_of(owed, island) == kr.ISLAND, f"a measured stage's red is owed by the island, never the per-run gate: {owed}"
    assert kr.lane_of("flat-rss[mysql/cdc]: x", island) == kr.GATE, "a peak of memory is graded by the per-run gate"
    for k in kr.KNOWN_RED:
        for key in k.keys():
            claims, lane = [st.name for st in island_stages(table) if re.search(st.keys, key)], kr.lane_of(key, island)
            assert len(claims) <= 1, f"{key}: claimed by two stages {claims}"
            assert lane == kr.NIGHTLY or (lane == kr.ISLAND) == bool(claims), f"{key}: the stages {claims} claim it but its lane is {lane}"
    for engine in memory_within_budget.ENGINES:
        for leg in memory_within_budget.LEGS:
            line = memory_within_budget.message(engine, leg.name, memory_within_budget.OVER)
            assert not [st.name for st in island_stages(table) if re.search(st.keys, line)], line
            entry = kr.KnownRed(kr.RedKey.parse(line), kr.Cause.PRODUCT, "2026-12-08: self-test", "2099-01-01", kr._dt.date(2026, 12, 8))
            assert kr.owed_by(entry, kr.GATE, island) and not kr.owed_by(entry, kr.ISLAND, island), f"{line}: a per-run stage's entry is owed by the gate only"
            for lane, fails in ((kr.GATE, 1), (kr.ISLAND, 0)):
                led = Ledger(colour=False)
                led._buf = []
                with mock.patch.object(kr, "KNOWN_RED", (entry,)):
                    led.passed(engine, "-", memory_within_budget.SCEN, leg.name, memory_within_budget.message(engine, leg.name, "within the bound"))
                    led.close_known_red(lane, island)
                assert len([c for c in led.cells if c.status is Status.FAIL]) == fails, f"{line}: a full {lane} run that never saw it owes it {bool(fails)}"
    print(f"self-test ok: known_red lanes — {len(measured_names)} measured stages own their keys, every ledger entry sits in the lane of its stage, a full gate run owes no island red")


#: Seconds the self-test's sections may take together before the ones still running are stopped and named; the slowest green CI run took 381 s and nextest stops the whole test at 1,200 s without a word.
SECTIONS_DEADLINE_S = 900.0


def _forked_sections(sections: Sequence[Callable[[], int | None]]) -> list[tuple[str, int, object]]:
    """Start each section in a forked child, leader of its own process group, that writes its output to a file of its own; a child exits 1 when its section raises or returns non-zero, and prints every thread's stack on SIGUSR1."""
    import faulthandler
    import signal

    sys.stdout.flush()
    sys.stderr.flush()
    started = []
    for section in sections:
        out = tempfile.TemporaryFile()
        faulthandler.register(signal.SIGUSR1, file=out, all_threads=True)
        pid = os.fork()
        if pid == 0:
            os.setpgid(0, 0)
            os.dup2(out.fileno(), 1)
            os.dup2(out.fileno(), 2)
            try:
                rc = section()
            except BaseException:
                import traceback
                traceback.print_exc()
                rc = 1
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(1 if rc else 0)
        started.append((f"{section.__module__}.{section.__qualname__}", pid, out))
    faulthandler.unregister(signal.SIGUSR1)
    return started


def _reaped(pid: int, until: float) -> int | None:
    """The wait status of child `pid`, or None when it still runs at monotonic time `until`."""
    while True:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            return status
        if time.monotonic() >= until:
            return None
        time.sleep(0.05)


def _stopped(pid: int) -> str:
    """Make a hung section write its stacks to its output, kill its process group, and return the processes that were running in it."""
    import signal

    os.kill(pid, signal.SIGUSR1)
    time.sleep(1.0)
    running = run(["ps", "-A", "-o", "pgid=,pid=,etime=,args="], timeout=30).out
    os.killpg(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    return "\n".join(line[:300] for line in running.splitlines() if line.split()[:1] == [str(pid)])


def _joined_sections(started: list[tuple[str, int, object]], deadline: float = SECTIONS_DEADLINE_S) -> int:
    """Wait for every section `_forked_sections` started and print its output in start order; 1 when any failed or still ran after `deadline` seconds, which is stopped and named with its stacks and processes."""
    failed = []
    until = time.monotonic() + deadline
    for name, pid, out in started:
        status = _reaped(pid, until)
        held = _stopped(pid) if status is None else ""
        out.seek(0)
        print(f"\n── {name} ──\n{out.read().decode(errors='replace')}", end="")
        out.close()
        if status is None:
            print(f"FAIL: self-test section {name} HUNG: still running after {deadline:.0f}s; its stacks are above, its processes were:\n{held}")
        if status is None or os.waitstatus_to_exitcode(status) != 0:
            failed.append(name)
    if failed:
        print(f"FAIL: self-test section(s) failed: {', '.join(failed)}")
    return 1 if failed else 0


def _a_section_that_hangs() -> None:
    """A section that waits on a child process for a minute."""
    import subprocess

    subprocess.run(["sleep", "61"], check=False)


def _hung_section_self_test() -> None:
    """A section still running at the deadline fails the run, is named with the line and the process it waits on, and leaves no process behind; one that ends is not touched."""
    import contextlib
    import io

    started = _forked_sections((_a_section_that_hangs, lambda: print("ended")))
    said = io.StringIO()
    with contextlib.redirect_stdout(said):
        rc = _joined_sections(started, deadline=2.0)
    text = said.getvalue()
    assert rc == 1 and "_a_section_that_hangs HUNG" in text and "in _a_section_that_hangs" in text and "sleep 61" in text, text
    assert "ended" in text and text.count("HUNG") == 1, text
    pid = next(line.split()[1] for line in text.splitlines() if line.endswith("sleep 61"))
    assert not run(["ps", "-o", "stat=", "-p", pid], timeout=30).out.strip().rstrip("+").startswith(("S", "R", "D")), f"the hung section's child {pid} outlived it"


def _all_self_tests() -> int:
    """Every section of the self-test, which share no state, in forked children at once; 1 when any fails or hangs."""
    from dev.seeded import recall as seeded

    from . import split_timers
    live_modules.live_test_table()
    return _joined_sections(_forked_sections((
        _self_test, seeded.self_test, _stages_self_test, scenarios.store_probe_self_test, regression._self_test,
        live_modules.self_test, readiness.self_test, seed_charset.self_test, split_timers._self_test,
        _lanes_self_test, guarantees.self_test, _stand_down_self_test, _hung_section_self_test)))


def _self_test() -> int:
    """Grade this module's env-flag grammar against `regression`'s.

    RED-provable: restore `default=bool(os.environ.get(...))` in `parse_args`
    and the `--without-prev-release-comparison` case below fails on `"0"`.
    """
    shadowed = _imports_shadowed_by_a_local()
    if shadowed:
        print(f"FAIL: a function binds a module import as a local, so its other paths raise UnboundLocalError: {shadowed}")
        return 1
    for raw, expect in _ENV_FLAG_TABLE.items():
        os.environ["RIVET_ORACLE_SELFTEST_FLAG"] = raw
        got = env_flag("RIVET_ORACLE_SELFTEST_FLAG")
        assert got is expect, f"env_flag({raw!r}) = {got}, expected {expect}"
    os.environ.pop("RIVET_ORACLE_SELFTEST_FLAG", None)
    # A stage that moves the Rig off Postgres must blank BOTH knobs: the tests read RIVET_GATE_STATE_URL.
    old, gate = "RIVET_" + "STATE_URL", "RIVET_GATE_" + "STATE_URL"
    shapes = ('"{}": ""', '"-u", "{}"', '.pop("{}", None)')
    for path in sorted(Path(__file__).parent.glob("*.py")):
        src = path.read_text()
        for shape in shapes:
            assert src.count(shape.format(old)) == src.count(shape.format(gate)), (path.name, shape)
    memory_within_budget.self_test()
    _known_red_lanes_follow_the_measured_stages()
    from . import open_defects
    with cleared_rivet_env():
        assert known_red.self_test() == 0, "known_red --self-test fails"
    open_defects._self_test()
    properties.self_test()
    _oracle_restart_self_test()
    cdc.self_test()
    cdc_versions.self_test()
    import contextlib
    import io

    from . import stand_sweep
    stand_sweep.self_test()
    from .partner_shape import init_slot
    assert init_slot("    cdc:\n      slot: rivet_rivet_public_cdc  # logical slot\n") == "rivet_rivet_public_cdc"
    assert init_slot("mode: cdc\n") is None, "a config naming no slot names none"
    from . import stand_disk, stand_memory, stand_stacks
    failure.self_test()
    stand_disk.self_test()
    stand_health.self_test()
    stand_needs.self_test()
    stand_images.self_test()
    stand_memory.self_test()
    stand_stacks.self_test()
    import inspect
    assert "stand_disk.start_refusal(stand_disk.free_gib(), island=ns.island, hosted=ns.hosted)" in inspect.getsource(main), \
        "the start floor follows the run's mode"
    assert "verify_oracle_verdict_census(led, kept, may_be_empty=not runs_live_modules(ns))" in inspect.getsource(main), \
        "only a run with no live modules may log no rig oracle verdict"
    assert "led.close_known_red(known_red.ISLAND if ns.island else known_red.GATE, island_keys(table))" in inspect.getsource(main), \
        "a full run closes the known reds its own lane owes, the island its own tier included"
    steps = [inspect.getsource(main).find(step) for step in ("readiness.preflight(halves=run_halves(ns), stack=run_stack(ns))", "stand = ask_stand(ns)", "led = Ledger()")]
    assert -1 < steps[0] < steps[1] < steps[2], \
        "the gate must bring up the profiles of the run's halves, then ask the servers the run needs, before any cell"
    started = {mode: set(readiness.profiles_for(run_halves(parse_args(argv)))) for mode, argv in
               {"hosted": ["--half", HOSTED], "devbox": ["--half", DEVBOX], "whole": [], "island": ["--island"]}.items()}
    assert "pg18-batch" not in started["devbox"] and "pg18-batch" not in started["island"] and all("pg18-batch" in started[m] for m in ("hosted", "whole")), \
        f"a profile the registry places in the hosted half is started only where that half runs: {started}"
    sliced = {i: set(readiness.profiles_for({HOSTED}, run_stack(parse_args(["--half", HOSTED, "--live-shard", f"{i}/{len(OWN_RUNNERS) + 7}"])))) for i in (0, 1, 8)}
    assert sliced[0] == sliced[1] == started["hosted"] - {"pg18-batch"} and {"minio", "mongo-rs", "pg18-batch"} <= sliced[8] and "governor" not in sliced[8], \
        f"a slice's runner starts the profiles of its own stack and no other: {sliced}"
    assert inspect.getsource(main).count("stand_images.record_to_target()") == 2 and "stand_images.record_to_target()" in inspect.getsource(bring_up), \
        "the gate must record the stand's images at the start, after every bring-up and at the end"
    sunk = Ledger(colour=False)
    sunk._buf = []
    sunk.failed("mysql", "8.0", "seed", "-", "seed had errors")
    sunk.stand_invalid = "docker VM under 20 GiB free"
    said = io.StringIO()
    with contextlib.redirect_stdout(said):
        rc = sunk.report()
    assert rc == 1 and sunk.verdict() == "STAND-INVALID" and "STAND-INVALID" in said.getvalue() \
        and "NOT RELEASABLE" not in said.getvalue(), "a run whose disk filled reports the stand, not product reds"
    import inspect
    assert "readiness.watchdog(state_url, needed=stand.containers)" in inspect.getsource(main), \
        "the gate runs the stand watchdog with the run's state URL and needed containers"
    for answer, expect in (("57P03 recovery", "STAND-INVALID"), ("", "NOT RELEASABLE")):
        led = Ledger(colour=False)
        led._buf = []
        led.failed("postgres", "16", "bq-load", "-", "state(pg): connect failed: the database system is in recovery mode")
        down = readiness.Watchdog([readiness.Probe(stand_health.WATCH + "state DB", lambda: readiness.reason_verdict(
            readiness.state_reason("postgresql://u@127.0.0.1:1/s", lambda *a: answer, lambda s: None)), 1.0)], book=stand_health.Book())
        with contextlib.redirect_stdout(io.StringIO()):
            led.stand_invalid = down.stop()
            led.report()
        assert led.verdict() == expect, (answer, led.verdict())
    off = Ledger(colour=False)
    off._buf = []
    verify_seeded_recall(off, False)
    assert [c.status for c in off.cells] == [Status.SKIP], "a disabled recall stage must say so, not vanish"

    # The escape is the one that costs a release: argparse's default, the
    # authoritative reader in regression.py, and this table must agree on EVERY
    # spelling — that disagreement is what let `=0` give up the baseline.
    saved = os.environ.pop(regression._ESCAPE_ENV, None)
    try:
        for raw, expect in _ENV_FLAG_TABLE.items():
            os.environ[regression._ESCAPE_ENV] = raw
            assert regression.without_prev_release_comparison() is expect, raw
            ns = parse_args([])
            assert ns.without_prev_release_comparison is expect, (
                f"{regression._ESCAPE_ENV}={raw!r} parses as "
                f"{ns.without_prev_release_comparison}, but regression.py reads it as {expect}"
            )
            assert parse_args(["--without-prev-release-comparison"]).without_prev_release_comparison
            os.environ["RIVET_ORACLE_LATEST_ONLY"] = raw
            assert parse_args([]).latest_only is expect, raw
            # The replica escape shares the grammar: a `=0` that gave the stand up would be the
            # same defect, one stage over.
            os.environ[scenarios._REPLICA_ESCAPE_ENV] = raw
            assert scenarios.without_replica_topologies() is expect, raw
            assert parse_args([]).without_replica_topologies is expect, raw
            assert parse_args(["--without-replica-topologies"]).without_replica_topologies
    finally:
        os.environ.pop(regression._ESCAPE_ENV, None)
        os.environ.pop("RIVET_ORACLE_LATEST_ONLY", None)
        os.environ.pop(scenarios._REPLICA_ESCAPE_ENV, None)
        if saved is not None:
            os.environ[regression._ESCAPE_ENV] = saved
    # A down replica stand is a FAIL row unless the escape names the give-up.
    saved_replica = os.environ.pop(scenarios._REPLICA_ESCAPE_ENV, None)
    try:
        strict = Ledger(colour=False)
        scenarios._replica_down(strict, "probe", ":1 closed", "start it")
        assert strict.red and strict.cells[-1].status is Status.FAIL, "a down replica stand must FAIL the row"
        scenarios.set_without_replica_topologies(True)
        lenient = Ledger(colour=False)
        scenarios._replica_down(lenient, "probe", ":1 closed", "start it")
        assert not lenient.red and lenient.cells[-1].status is Status.SKIP, "the escape must turn it into a SKIP"
        assert scenarios._REPLICA_ESCAPE_FLAG in lenient.cells[-1].detail, "the SKIP row must name the escape"
        # The replica stages register their tests whatever the ports say, so the derived
        # live-modules cell never runs them again (a stand that is down, probed as closed).
        if have("cargo"):
            from .core import RAN_LIVE_TESTS
            real_probe, real_ran = readiness.reach_tcp, set(RAN_LIVE_TESTS)
            readiness.reach_tcp = lambda *a, **k: False
            try:
                probe_led = Ledger(colour=False)
                scenarios.verify_replica_read(probe_led)
                scenarios.verify_cdc_standby(probe_led)
                expected = {scenarios.REPLICA_READ_TEST, scenarios.CDC_STANDBY_TEST,
                            *(t for _, _, t, _ in scenarios.REPLICA_CELLS)}
                assert expected <= RAN_LIVE_TESTS, f"replica tests not registered as run: {expected - RAN_LIVE_TESTS}"
                assert all(c.status is Status.SKIP for c in probe_led.cells), probe_led.cells
            finally:
                readiness.reach_tcp = real_probe
                RAN_LIVE_TESTS.clear()
                RAN_LIVE_TESTS.update(real_ran)
    finally:
        scenarios.set_without_replica_topologies(False)
        if saved_replica is not None:
            os.environ[scenarios._REPLICA_ESCAPE_ENV] = saved_replica

    print(f"self-test ok: {len(_ENV_FLAG_TABLE)} spellings — argparse, env_flag and "
          "regression.without_prev_release_comparison() agree on every one")

    # Two versions of the gate's matrix must never mint one name: every cell's dirs,
    # prefixes and names come from `scenarios.Scope`, keyed on engine AND version.
    grid = [(e, line.split()[0]) for e in scenarios.cfg("engines").split()
            for line in scenarios.cfg("versions", e).splitlines() if line.split()]
    scopes = [scenarios.Scope(e, t) for e, t in grid]
    for mint in (lambda s: s.name("x", "t"), lambda s: str(s.dir("x", "t")),
                 lambda s: s.prefix("x", "t")):
        minted = [mint(s) for s in scopes]
        assert len(set(minted)) == len(minted), f"two versions share a name: {minted}"
    print(f"self-test ok: {len(scopes)} engine versions mint {len(scopes)} distinct names each way")

    # …and the regression module's own decisions about a child harness it cannot
    # run here: the SIGINT-first timeout, the grace period's grammar and where
    # its default comes from, the stand row when the container will not answer,
    # and the banner/footer that describe whether anything was compared at all.
    # One entry point, so CI and the offline suite get both halves.
    # A failed test that also leaked prints `FAIL + LEAK [`: it must never read as green.
    from .core import nextest_grading_error
    why = nextest_grading_error()
    assert why is None, why
    print("self-test ok: a FAIL + LEAK line is a failure, a LEAK line a pass, SLOW is not final")
    from .core import nextest_filter, test_passed
    assert test_passed("t", {"m::t"}) and not test_passed("t", {"m::at", "m::t_x"}), "suffix match"
    assert nextest_filter(["t"]) == "test(/(^|::)t$/)"
    print("self-test ok: a test is matched by its whole name, never by a suffix of another")
    # A run-integrity warning in ANY command's output fails the gate; a clean run passes.
    from . import core as _core
    saved = list(_core.INVARIANT_HITS)
    _core.INVARIANT_HITS.clear()
    _core.Proc(["rivet", "run"], 0, "", "[WARN] export 't': run-integrity invariant violated — x")
    probe = Ledger(colour=False)
    _core.verify_no_invariant_violations(probe)
    assert [c.status for c in probe.cells] == [Status.FAIL], probe.cells
    _core.INVARIANT_HITS.clear()
    probe = Ledger(colour=False)
    _core.verify_no_invariant_violations(probe)
    assert [c.status for c in probe.cells] == [Status.PASS], probe.cells
    _core.INVARIANT_HITS.extend(saved)
    print("self-test ok: a run-integrity warning in any command's output fails the gate")
    # Without cargo-llvm-cov the offline battery still runs and is graded on its own row.
    from . import scenarios as _sc
    real_run, real_have = _sc.run, _sc.have
    try:
        _sc.have = lambda _tool: True
        for battery_rc, want in ((1, Status.FAIL), (0, Status.PASS)):
            _sc.run = lambda argv, **_k: _core.Proc(
                list(argv), 1 if "llvm-cov" in argv else battery_rc, "", "")
            probe = Ledger(colour=False)
            _sc.verify_live_only_coverage(probe)
            rows = {c.scenario: c.status for c in probe.cells}
            assert rows.get("battery") == want, probe.cells
        # A self-skip in the battery fails its row unless another stage grades that test.
        for skipped, want in (("other::t — X unset", Status.FAIL),
                              ("state::row::tests::pg_accessor_reads_every_integer_width_and_refuses_other_types"
                               " — RIVET_TEST_STATE_URL unset", Status.PASS),
                              ("load_tests::orchestrate::load_ledger_tests::pg_a_mixed_split_generation_is_journaled_refused_and_refuses_again"
                               " — RIVET_TEST_STATE_URL unset", Status.PASS)):
            def _skipping_run(argv, env=None, _line=skipped, **_k):
                if "llvm-cov" in argv:
                    return _core.Proc(list(argv), 1, "", "")
                Path(env["RIVET_SKIP_LOG"]).write_text(f"RIVET-SKIP {_line}\n")
                return _core.Proc(list(argv), 0, "", "")
            _sc.run = _skipping_run
            probe = Ledger(colour=False)
            _sc.verify_live_only_coverage(probe)
            rows = {c.scenario: c.status for c in probe.cells}
            assert rows.get("battery") == want, (skipped, probe.cells)
        # A self-skip naming the env var the stage can set is run again under it, and only that leg is its verdict.
        real_live, _legs = _sc.nextest_live, []

        def _two_legs(_log, expr, env=None, _threads=None):
            _legs.append(expr)
            if len(_legs) % 2:
                return ({f"m::{t}": "PASS" for t in "abcde"}, 5, {**{f"m::{t}": "set RIVET_GATE_STATE_URL" for t in "abe"}, "m::d": "X unset"}, {})
            here = (env or {}).get("RIVET_GATE_STATE_URL", "").startswith("postgres")
            return {"m::a": "PASS", "m::b": "PASS"}, 2, {"m::b": "still"} if here else {"m::a": "still", "m::b": "still"}, {}
        _sc.nextest_live = _two_legs
        try:
            for again, want in ((("RIVET_GATE_STATE_URL", {"RIVET_GATE_STATE_URL": "postgresql://s"}), "PFPFF"), (None, "FFPFF")):
                probe = Ledger(colour=False)
                _sc._run_live_modules(probe, "probe", "probe", "probe", ["m"], again=again)
                got = "".join("P" if c.status == Status.PASS else "F" for c in probe.cells)
                assert got == want, (again, probe.cells)
            assert _legs[1] == "test(=m::a) | test(=m::b) | test(=m::e)" and len(_legs) == 3, _legs
        finally:
            _sc.nextest_live = real_live
    finally:
        _sc.run, _sc.have = real_run, real_have
    print("self-test ok: a live test that self-skips for an env var the stage can set is graded by its second leg")
    # Leftovers of killed runs (2087 Mongo databases, 2026-10-09) held the open files the gate's cells needed.
    import re as _re
    assert _re.search(r"^release-oracle-full:[^#\n]*\bsweep-test-db\b", (ROOT / "Makefile").read_text(), _re.M), \
        "`make release-oracle-full` must depend on sweep-test-db: the gate starts on a swept stand"
    print("self-test ok: the full gate sweeps the stand's leftovers before it starts")
    from . import state_lib as _sl
    assert set(_sl.filters()) >= {"state::row::", "load_tests::orchestrate::"}, _sl.filters()
    assert _sl.selected("load_tests::orchestrate::load_ledger_tests::pg_a_mixed_split_generation_is_journaled_refused_and_refuses_again")
    assert _sl.selected("pipeline::cli::tests::a_reset_on_a_postgres_state"), "a module reading the URL through postgres_for_test is selected"
    assert not _sl.selected("pipeline::chunked::tests::x"), "the selection is the modules that read the state URL, not the lib"
    assert _sl.vacuous("running 0 tests\ntest result: ok. 0 passed; 0 failed", {}), "a zero-match filter graded nothing"
    assert _sl.vacuous("test result: ok. 9 passed; 0 failed", {"state::x::t": "RIVET_TEST_STATE_URL unset"})
    assert _sl.vacuous("test result: ok. 9 passed; 0 failed", {}) == []
    import subprocess
    _a = _sl.argv()
    _seen = subprocess.run(_a[:_a.index("cargo")] + ["printenv"], capture_output=True, text=True,
                           env={**os.environ, "RIVET_STATE_URL": "postgresql://x", "RIVET_GATE_STATE_URL": "postgresql://x",
                                "RIVET_TEST_STATE_URL": "postgresql://t"}).stdout
    assert "RIVET_TEST_STATE_URL=postgresql://t" in _seen and "RIVET_STATE_URL=" not in _seen.replace(
        "RIVET_TEST_STATE_URL=", "") and "RIVET_GATE_STATE_URL" not in _seen, "the state lib tests see only RIVET_TEST_STATE_URL"
    print("self-test ok: without cargo-llvm-cov the offline battery is still graded, its self-skips too")
    # A graded harm counter past prev × tol + slack fails; noise within it passes; a counter
    # only one binary records is not compared.
    hv = regression.harm_verdict
    assert hv("postgres", {"pg_tup_returned": 1000}, {"pg_tup_returned": 1400}, 1.25, 200) == (
        [], ["pg_tup_returned"])
    worse, _ = hv("postgres", {"pg_tup_returned": 1000}, {"pg_tup_returned": 1500}, 1.25, 200)
    assert worse == ["pg_tup_returned 1500 > 1000×1.25+200"], worse
    assert hv("mssql", {}, {"mssql_page_lookups": 9}, 1.25, 200) == ([], [])
    assert hv("postgres", {"pg_blks_hit": 1}, {"pg_blks_hit": 999999}, 1.25, 200) == ([], []), \
        "cache counters are recorded, not graded"
    print("self-test ok: a source-harm counter past the previous release fails the gate")
    # The derived live-module run: an exclusion names a module that exists, and the filter
    # drops what a dedicated cell already ran.
    mods = live_modules.live_suite_modules()
    stale = [m for m in live_modules.EXCLUDED if m not in mods]
    assert not stale, f"live_modules.EXCLUDED names modules live_suite no longer has: {stale}"
    left, expr = live_modules.derived_filter(["a", "b", "common"], {"b"}, {"t_1"})
    assert left == ["a"] and expr == "(test(/^(a)::/)) - test(/::(t_1)$/)", (left, expr)
    _live_stage_takes_the_selector_self_test()
    # perf: a regression past the tolerance fails, noise under the absolute slack does not.
    from .perf import Sample, perf_verdict
    base = Sample(True, 1.0, 0.02, 50 * 1024 * 1024, {})
    assert perf_verdict("postgres", base, Sample(True, 1.05, 0.05, 50 * 1024 * 1024, {})) == []
    assert perf_verdict("postgres", base, Sample(True, 2.0, 0.02, 50 * 1024 * 1024, {}))
    assert perf_verdict("postgres", base, Sample(True, 1.0, 0.02, 200 * 1024 * 1024, {}))
    # A `/usr/bin/time` report that cannot be read is a failed sample, never 0 seconds.
    from .perf import sample_of
    bsd = "        0.20 real         0.05 user         0.02 sys\n             1048576  maximum resident set size\n"
    gnu = ("\tUser time (seconds): 0.05\n\tSystem time (seconds): 0.02\n"
           "\tElapsed (wall clock) time (h:mm:ss or m:ss): 0:00.20\n\tMaximum resident set size (kbytes): 1024\n")
    for report in (bsd, gnu):
        got = sample_of(report, "", {})
        assert got.ok and (got.wall, round(got.cpu, 2), got.rss) == (0.2, 0.07, 1024 * 1024), got
        assert sample_of(report.replace("0.", "0,"), "", {}).why.startswith("no wall, CPU in the report"), report
        assert sample_of(report.replace("aximum", ""), "", {}).why.startswith("no RSS in the report"), report
        assert sample_of(report, "exit 3", {}).why == "exit 3"
    # A path under a second is measured more often: three runs of a two-mode wall can all be the slow mode.
    from .perf import REPS, SHORT_REPS, SHORT_WALL, measured_reps
    assert (measured_reps(SHORT_WALL - 0.01), measured_reps(SHORT_WALL)) == (SHORT_REPS, REPS) and SHORT_REPS >= 3 * REPS
    # A best run no slower than the previous release's median run is the slow mode of the same wall, not a regression.
    from .perf import _best
    runs = [Sample(True, w, 0.02, 50 * 1024 * 1024, {}) for w in (0.14, 0.44, 0.38, 0.40, 0.14)]
    two_modes = _best(runs)
    assert (two_modes.wall, two_modes.typical) == (0.14, 0.38), two_modes
    assert perf_verdict("postgres", two_modes, Sample(True, 0.38, 0.02, 50 * 1024 * 1024, {})) == []
    assert perf_verdict("postgres", two_modes, Sample(True, 0.42, 0.02, 50 * 1024 * 1024, {})) == [
        "wall 0.42s > 0.14s×1.5 and its median 0.38s"]
    assert perf_verdict("postgres", _best(runs[:1] + runs[-1:] + runs[1:2]), Sample(True, 0.38, 0.02, 50 * 1024 * 1024, {}))
    # A plan evicted between the two SQL Server readings takes nothing away from the run's
    # own reads; an unanswered reading is not a measurement; rivet's report yields to it.
    from .perf import Probe, measured_harm
    mssql_p, pg_p, ora_p = Probe("mssql", "mssql://h"), Probe("postgres", "postgresql://h"), Probe("oracle", "oracle://h")
    assert measured_harm(mssql_p, {"old": 9000, "kept": 100}, {"kept": 130, "new": 20},
                         {"mssql_logical_reads": 0, "mssql_worktables_created": 1}) == {
        "mssql_logical_reads": 50, "mssql_worktables_created": 1}
    assert measured_harm(mssql_p, {}, {"new": 7}, {}) == {"mssql_logical_reads": 7}
    assert measured_harm(mssql_p, {"again": 900, "kept": 100}, {"again": 120, "kept": 130}, {}) == {
        "mssql_logical_reads": 150}, "a statement compiled again between the readings counts by its new total"
    _recompiled_plan_self_test(mssql_p)
    assert measured_harm(mssql_p, None, {"new": 7}, {"mssql_logical_reads": 7}) is None
    mssql = lambda *reads: [Sample(True, 0.2, 0.02, 50 * 1024 * 1024, {"mssql_logical_reads": r, "pg_tup_returned": r}) for r in reads]
    prev_reps, cur_reps = _best(mssql(617, 1083, 1080)), _best(mssql(1150, 1153, 1160))
    assert prev_reps.harm == {"mssql_logical_reads": 1080, "pg_tup_returned": 617}, "plan-cache reads take the median, server-wide counters the minimum"
    assert perf_verdict("mssql", prev_reps, cur_reps) == [], "one lossy-low rep of the previous release does not fail the same work"
    assert perf_verdict("mssql", _best(mssql(1083, 617, 1080)), _best(mssql(1150, 2074, 1160))) == [], "a compile spike on one rep does not fail it either"
    assert perf_verdict("mssql", _best(mssql(1083, 1080, 1081)), _best(mssql(4000, 4100, 3900))) == [
        "mssql_logical_reads 4000 > 1081×1.25+200"], "reads that grew on every rep still fail"
    assert measured_harm(pg_p, {"pg_tup_returned": 5}, {"pg_tup_returned": 9}, {}) == {
        "pg_tup_returned": 4}
    ora = lambda lr, rp: {f"{m}@{i}/0": v for i, (a, b) in {"a": (lr, rp), "b": (0, 0)}.items() for m, v in
                          (("oracle_logical_reads", a), ("oracle_disk_reads", 0), ("oracle_rows_processed", b))}
    assert measured_harm(ora_p, ora(10, 100), ora(40, 700), {"junk": 1}) == {
        "oracle_logical_reads": 30, "oracle_disk_reads": 0, "oracle_rows_processed": 600}, "a cursor's growth, nothing of rivet's own report"
    assert measured_harm(ora_p, ora(500, 5), ora(40, 700), {}) == {
        "oracle_logical_reads": 40, "oracle_disk_reads": 0, "oracle_rows_processed": 695}, "a cursor aged out and recompiled counts by its total"
    assert measured_harm(ora_p, {}, {}, {"oracle_logical_reads": 9}) is None, "a V$SQL that holds no cursor of the probe is no measurement"
    assert measured_harm(ora_p, None, ora(1, 1), {}) is None
    assert measured_harm(ora_p, ora(5, 5), ora(5, 5), {}) is None, "cursors that did not grow are no measurement"
    assert measured_harm(ora_p, ora(5, 5), ora(9, 5), {}) is None and measured_harm(ora_p, ora(5, 5), ora(5, 9), {}) is None, "one worked metric at zero is none either"
    assert measured_harm(mssql_p, {"k": 5}, {"k": 5}, {}) is None, "a plan cache that read nothing is no measurement"
    assert measured_harm(pg_p, {"pg_tup_returned": 5}, {"pg_tup_returned": 5}, {}) == {"pg_tup_returned": 0}, "a server-wide counter may read zero"
    from .perf import unmeasured
    carried = Sample(True, 0.2, 0.02, 50 * 1024 * 1024, {"oracle_logical_reads": 1, "oracle_rows_processed": 1})
    assert unmeasured("oracle", carried, carried) == [] and len(unmeasured("oracle", carried, Sample(True, 0.2, 0.02, 0, {}))) == 2
    assert len(unmeasured("mongo", Sample(True, 0.2, 0.02, 0, {"mongo_docs_scanned": 1, "mongo_keys_scanned": 1}), Sample(True, 0.2, 0.02, 0, {}))) == 2
    whole = Sample(True, 0.2, 0.02, 0, {"oracle_logical_reads": 484, "oracle_disk_reads": 0, "oracle_rows_processed": 23183})
    purged = Sample(True, 0.2, 0.02, 0, {"oracle_logical_reads": 368, "oracle_disk_reads": 0, "oracle_rows_processed": 7})
    halved = Sample(True, 0.2, 0.02, 0, {"oracle_logical_reads": 250, "oracle_disk_reads": 0, "oracle_rows_processed": 11000})
    evicted = Sample(True, 0.2, 0.02, 0, {"oracle_logical_reads": 268, "oracle_disk_reads": 0, "oracle_rows_processed": 2657})
    live_prev = Sample(True, 0.2, 0.02, 0, {"oracle_logical_reads": 455, "oracle_disk_reads": 0, "oracle_rows_processed": 25832})
    assert unmeasured("oracle", whole, whole) == [] and unmeasured("oracle", whole, halved) == [], "a halved read is an improvement"
    assert len(unmeasured("oracle", whole, purged)) == 1 and "oracle_rows_processed 7" in unmeasured("oracle", whole, purged)[0], "cursors purged between the readings"
    assert len(unmeasured("oracle", live_prev, evicted)) == 1, "the LogMiner contents cursors purged on one side only: a 9.7x row loss"
    assert unmeasured("oracle", purged, whole) == [], "a previous release that lost cursors reads as a regression, not as a green"
    assert regression.harm_verdict("oracle", whole.harm, purged.harm, 1.25, 200)[0], "the harm stage grades the same floor"
    from contextlib import nullcontext

    from . import value_diff as _vd
    from .perf import COUNTERS, _grade, _login, _oracle_reads
    lost = Ledger(colour=False)
    lost._buf = []
    _grade(lost, "oracle", "cdc", whole, purged)
    assert lost.red and "lost the run's cursors" in lost._buf[-1], lost._buf
    from .perf import implausibly_low
    better = implausibly_low("oracle", {"oracle_logical_reads": 436}, {"oracle_logical_reads": 100})
    assert len(better) == 1 and "improved more than 4x" in better[0] and "RIVET_LOSS_RATIO" in better[0], better
    os.environ["RIVET_LOSS_RATIO"] = "5"
    try:
        assert implausibly_low("oracle", {"oracle_logical_reads": 436}, {"oracle_logical_reads": 100}) == [], "the knob widens the ratio"
    finally:
        del os.environ["RIVET_LOSS_RATIO"]
    from .perf import LOSS_RATIO_CELL
    from .perf_matrix import PERF_MATRIX
    assert all(e in PERF_MATRIX[stage] and ratio > 4 and "2026-" in why for (e, stage), (ratio, why) in LOSS_RATIO_CELL.items()), "a wider ratio names a cell and carries a dated reason"
    wide_prev = Sample(True, 0.2, 0.02, 0, {"mssql_logical_reads": 165})
    wide_cur = Sample(True, 0.2, 0.02, 0, {"mssql_logical_reads": 34})
    spread = Ledger(colour=False)
    spread._buf = []
    _grade(spread, "mssql", "cdc-snapshot", wide_prev, wide_cur)
    assert not spread.red, f"the measured spread passes on its own cell: {spread._buf}"
    gone = Ledger(colour=False)
    gone._buf = []
    _grade(gone, "mssql", "cdc-snapshot", wide_prev, Sample(True, 0.2, 0.02, 0, {"mssql_logical_reads": 1}))
    assert gone.red and "lost the run's cursors" in gone._buf[-1] and "/10:" in gone._buf[-1], f"a counter that lost the run is red on the wide cell too: {gone._buf}"
    os.environ["RIVET_LOSS_RATIO"] = "abc"
    try:
        junk = implausibly_low("oracle", {"oracle_logical_reads": 436}, {"oracle_logical_reads": 436})
        assert len(junk) == 1 and "does not parse" in junk[0] and "0x" not in junk[0], junk
    finally:
        del os.environ["RIVET_LOSS_RATIO"]
    other = Ledger(colour=False)
    other._buf = []
    _grade(other, "mssql", "cdc", wide_prev, wide_cur)
    assert other.red and "lost the run's cursors" in other._buf[-1], "every other mssql cell keeps the loss rule"
    assert _login("oracle://c%23%23rivetcdc:rivet@h:1521/FREEPDB1") == "C##RIVETCDC" and COUNTERS["oracle"].user("oracle://rivet:x@h/F") == "RIVET"
    asked: list = []
    loads = [2]

    class _Cur:
        def execute(self, text, **binds):
            asked.append((text, binds))

        def fetchall(self):
            return [(3, "abc", 0, loads[0], f"t{loads[0]}", 10, 2, 7)]

    real_cursor = _vd._oracle_cursor
    _vd._oracle_cursor = lambda url: nullcontext(_Cur())
    try:
        assert _oracle_reads("oracle://system@h/F", "C##RIVETCDC") == {
            "oracle_logical_reads@3/abc/0/2/t2": 10, "oracle_disk_reads@3/abc/0/2/t2": 2,
            "oracle_rows_processed@3/abc/0/2/t2": 7}
        assert _oracle_reads("oracle://system@h/F", "") is None, "no login is no scope"
        first = _oracle_reads("oracle://system@h/F", "C##RIVETCDC")
        assert measured_harm(ora_p, first, first, {}) is None, "the same load with the same totals read nothing"
        loads[0] = 3
        assert measured_harm(ora_p, first, _oracle_reads("oracle://system@h/F", "C##RIVETCDC"), {}) == {
            "oracle_logical_reads": 10, "oracle_disk_reads": 2, "oracle_rows_processed": 7}, "a cursor reloaded to the same totals is a run's reads"
    finally:
        _vd._oracle_cursor = real_cursor
    assert asked[-1][1] == {"u": "C##RIVETCDC"} and "like" not in asked[-1][0].lower(), asked[-1]
    assert measured_harm(None, None, None, {"clickhouse_rows": 3}) == {"clickhouse_rows": 3}, "an engine with no counter keeps rivet's report"
    mongo_p = Probe("mongo", "mongodb://h")
    assert measured_harm(mongo_p, {"mongo_docs_scanned": 5, "mongo_keys_scanned": 1}, {"mongo_docs_scanned": 9, "mongo_keys_scanned": 1},
                         {"mongo_docs_scanned": 99}) == {"mongo_docs_scanned": 4, "mongo_keys_scanned": 0}, "the server's counters, never rivet's report"
    from types import SimpleNamespace

    from . import cdc as _cdc_mod
    from .perf import _mongo_counters, _mysql_counters
    real_mysql, real_mongosh = _cdc_mod._mysql, _cdc_mod._mongosh
    try:
        _cdc_mod._mysql = lambda url, sql: SimpleNamespace(ok=True, stdout="Created_tmp_disk_tables\t0\nHandler_read_rnd_next\t77\nInnodb_rows_read\t1234\n")
        assert _mysql_counters("u") == {"mysql_innodb_rows_read": 1234, "mysql_handler_read_rnd_next": 77, "mysql_created_tmp_disk_tables": 0}
        _cdc_mod._mysql = lambda url, sql: SimpleNamespace(ok=True, stdout="Innodb_rows_read\t5\n")
        assert _mysql_counters("u") is None, "a status that lacks a counter is not a measurement"
        _cdc_mod._mongosh = lambda url, script: SimpleNamespace(ok=True, stdout="connecting\n~812~34\n")
        assert _mongo_counters("u") == {"mongo_docs_scanned": 812, "mongo_keys_scanned": 34}
        _cdc_mod._mongosh = lambda url, script: SimpleNamespace(ok=True, stdout="~NaN~3\n")
        assert _mongo_counters("u") is None
    finally:
        _cdc_mod._mysql, _cdc_mod._mongosh = real_mysql, real_mongosh
    # A probe the harness reads itself that answered nothing is not a measurement, and never
    # rivet's own report: the @50ms cells graded the self-report through the proxy container.
    assert measured_harm(pg_p, None, {"pg_tup_returned": 9}, {"pg_tup_returned": 9}) is None
    assert measured_harm(pg_p, {"pg_tup_returned": 5}, None, {"pg_tup_returned": 9}) is None
    from .perf import _best, _grade, harness_read
    unread = Sample(False, 1.0, 0.02, 50 * 1024 * 1024, {}, why="harm not measured: no counters from 127.0.0.1:15432/rivet")
    assert _best([base, unread]) is unread, "a failed sample travels with its why"
    not_measured = Ledger(colour=False)
    _grade(not_measured, "postgres", "full@50ms", base, _best([base, unread]))
    assert not_measured.red and unread.why in not_measured.cells[-1].detail, not_measured.cells[-1]
    # The counters of a cell behind toxiproxy are read on the database, never on the proxy container.
    from .failure import PG_TOXI_URL
    assert harness_read("postgres", PG_TOXI_URL) == Probe("postgres", "postgresql://rivet:rivet@127.0.0.1:5432/rivet")
    plain = "postgresql://rivet:rivet@127.0.0.1:5432/rivet"
    assert harness_read("postgres", plain) == Probe("postgres", plain) and harness_read("mysql", plain) == Probe("mysql", plain) and harness_read("clickhouse", plain) is None
    # cdc-conns: the ceiling holds even when the previous release was worse, and one
    # connection more than the previous release is a regression under the ceiling too.
    from .perf import conns_verdict
    assert conns_verdict("postgres", 5, 2) == [] and conns_verdict("postgres", 2, 3)
    assert conns_verdict("mongo", 3, 4) and conns_verdict("mongo", 6, 6) == []
    # cdc-conns-tables: a kept extra connection passes, one per table does not, whatever the previous total.
    from .perf_conns import growth_verdict
    assert growth_verdict((2, 2), (3, 3)) == [] and growth_verdict((2, 11), (3, 12)) == []
    assert growth_verdict((2, 2), (3, 6)) and growth_verdict((9, 9), (3, 6))
    # reference: one more connection, one held longer or one more request is red; reads and memory have their tolerance; a metric only one side has is red.
    held = {"connections": 1, "at_once": 1, "requests": 55, "pg_tup_returned": 200_000, "peak_rss_mb": 90}
    assert perf_reference.verdict("postgres", "full", held, held) == [] and perf_reference.verdict("postgres", "full", held, held | {"pg_tup_returned": 240_000, "peak_rss_mb": 120}) == []
    for worse in ({"connections": 2}, {"at_once": 2}, {"requests": 56}, {"pg_tup_returned": 400_000}, {"peak_rss_mb": 180}):
        assert len(perf_reference.verdict("postgres", "full", held, held | worse)) == 1, worse
    assert perf_reference.verdict("mongo", "full", held, held | {"requests": 60}) == [] and perf_reference.verdict("mongo", "full", held, held | {"requests": 61}), "MongoDB's own server checks are allowed for, one request a table is not"
    assert perf_reference.verdict("oracle", "cdc", held, held | {"requests": 60}) == [] and perf_reference.verdict("oracle", "cdc", held, held | {"requests": 61}) and perf_reference.verdict("oracle", "full", held, held | {"requests": 56})
    lost, cold, whole = (perf.Sample(True, 1.0, 1.0, perf.MIB, {"oracle_logical_reads": lr, "oracle_rows_processed": rp})
                         for lr, rp in ((400, 22_348), (9_446, 40_361), (761, 40_360)))
    turn = {"connections": 1, "at_once": 1, "requests": 9}
    got = perf_reference._costs("oracle", [lost, cold, whole], [turn] * 3)
    assert (got["oracle_logical_reads"], got["oracle_rows_processed"]) == (761, 40_360), "neither a run that lost a cursor nor a cold one is the cost"
    assert len(perf_reference.verdict("postgres", "full", {}, held)) == len(held) and len(perf_reference.verdict("postgres", "full", held, {})) == len(held)
    from unittest import mock

    from . import perf_matrix, skip_allow
    from .live_owners import SOURCE_ENGINES
    from .perf import SCEN, _cells
    assert perf_matrix.problems() == [], perf_matrix.problems()
    without_mongo = {st: {e: c for e, c in row.items() if e != "mongo"} for st, row in perf_matrix.PERF_MATRIX.items()}
    assert ("mongo", "cdc", "no cell in PERF_MATRIX") in perf_matrix.problems(without_mongo), "a source engine dropped from the matrix is a problem"
    assert perf_matrix.problems({**perf_matrix.PERF_MATRIX, "cdc-extra": {}}) and perf_matrix.problems({"cdc": {}}), "a row no loop runs, or a stage without a row, is a problem"
    assert perf_matrix.problems(perf_matrix.PERF_MATRIX, SOURCE_ENGINES[:-1]), "an engine the gate does not name is a problem"
    seen = Ledger(colour=False)
    seen._buf = []
    with mock.patch.dict(os.environ, {perf_matrix.url_var("batch", "postgres"): "postgresql://h"}):
        assert list(_cells(seen, "batch")) == [("postgres", "postgresql://h")]
    skipped = {c.engine: c for c in seen.cells if c.status is Status.SKIP}
    assert set(SOURCE_ENGINES) - {"postgres", "mssql"} <= set(skipped) and all(c.cause == SkipCause.ENV for c in skipped.values()), skipped
    gap = perf_matrix.Gap("why", "it runs")
    assert perf_matrix.excuses({"harm": {"oracle": gap, "mongo": None}}) == [("harm_regression", "oracle", "local", gap.text())], "a gap carries a dated excuse, a measured cell none"
    assert not any(skip_allow.excused(*c) for c in (("harm_regression", "oracle", "local"), (SCEN, "mongo", "batch"), (SCEN, "mysql", "batch"))), "an unset URL is not excused"
    assert perf_matrix.key("harm") == ("harm_regression", "local") and perf_matrix.key("cdc") == (SCEN, "cdc")
    assert [c.engine for c in seen.cells if c.status is Status.NA] == [], "batch has no declared N/A"
    dropped = Ledger(colour=False)
    dropped._buf = []
    assert list(_cells(dropped, "cdc-spill", without_mongo)) == [] and any(c.status is Status.NA for c in dropped.cells)
    absent = Ledger(colour=False)
    absent._buf = []
    list(_cells(absent, "harm", without_mongo))
    assert absent.red and [(c.engine, c.detail) for c in absent.cells if c.status is Status.FAIL] == [("mongo", perf_matrix.MISSING)], "an engine a row lacks fails its own stage"
    # A path graded without its wall still fails on CPU, and passes a slower wall alone.
    from .perf import _grade
    slow_wall = Ledger(colour=False)
    scans = {"mongo_docs_scanned": 5, "mongo_keys_scanned": 5}
    _grade(slow_wall, "mongo", "p", Sample(True, 1.0, 0.02, 50 * 1024 * 1024, scans), Sample(True, 9.0, 0.02, 50 * 1024 * 1024, scans), wall=False)
    assert not slow_wall.red, "wall=False must not grade the wall"
    hot_cpu = Ledger(colour=False)
    _grade(hot_cpu, "mongo", "p", Sample(True, 1.0, 0.02, 50 * 1024 * 1024, scans), Sample(True, 1.0, 5.0, 50 * 1024 * 1024, scans), wall=False)
    assert hot_cpu.red, "wall=False must still grade CPU"
    # "Declared" is one rule: a failed run's manifest delivers nothing, an uncommitted part neither.
    import json as _json
    import tempfile as _tf
    from .upgrade import _declared_names
    with _tf.TemporaryDirectory() as d:
        root = Path(d)
        for name in ("ok.parquet", "failed.parquet", "pending.parquet"):
            (root / name).write_bytes(b"x")
        (root / "manifest-ok.json").write_text(_json.dumps({"status": "success", "parts": [
            {"path": "ok.parquet", "status": "committed"}, {"path": "pending.parquet", "status": "pending"}]}))
        (root / "manifest-bad.json").write_text(_json.dumps({"status": "failed", "parts": [
            {"path": "failed.parquet", "status": "committed"}]}))
        assert _declared_names(root) == {"ok.parquet"}, _declared_names(root)
    # An INTERNAL error anywhere in a gated command's output is a gate failure.
    from . import core as _core
    _core.note_invariant_violations(["rivet", "run"], "Error: [RIVET_INTERNAL_SPILL] cdc spill: sealed twice")
    _core.note_invariant_violations(["rivet", "run"], 'a row mentions RIVET_INTERNAL_ in its data')
    assert len(_core.INTERNAL_HITS) == 1, _core.INTERNAL_HITS
    _core.INTERNAL_HITS.clear()
    real_sub = _core.subprocess.run
    _core.subprocess.run = lambda a, **_k: _core.subprocess.CompletedProcess(a, 1, "", "Error: [RIVET_INTERNAL_TYPE_BUILDER] no value converter")
    try:
        _core.run(["cargo", "nextest"], env={"RIVET_BIN_OVERRIDE": "/previous/rivet"})
        assert not _core.INTERNAL_HITS, "a leg driven by a binary other than the gated one is not graded"
        _core.run(["cargo", "nextest"], env=_core.release_bin_env())
        assert len(_core.INTERNAL_HITS) == 1, "a leg driven by the gated binary is graded"
    finally:
        _core.subprocess.run = real_sub
        _core.INTERNAL_HITS.clear()
    # Known reds: an in-date entry downgrades its failure, an expired one does not, and an
    # entry nothing matched in a full run is reported as fixed.
    import datetime as _dt
    from . import known_red as kr
    # A synthetic registry, so the check does not depend on how many real reds are open.
    real_reds = kr.KNOWN_RED
    kr.KNOWN_RED = (kr.KnownRed(kr.RedKey(kr.Stage.AB_DIFF, None, None, "probe-red-a"), kr.Cause.PRODUCT, "self-test", "2099-01-01", kr._dt.date(2026, 1, 1)),
                    kr.KnownRed(kr.RedKey(kr.Stage.AB_DIFF, None, "probe", "probe-red-b"), kr.Cause.PRODUCT, "self-test", "2099-01-01", kr._dt.date(2026, 1, 1)))
    k = kr.KNOWN_RED[0]
    assert kr.match(k.match, _dt.date(2026, 1, 1)) == (k, True)
    assert kr.match(k.match, _dt.date(2099, 1, 2)) == (k, False)
    assert kr.match(f"a FAILED \u00b7 {k.match} (see /tmp/x.log)", _dt.date(2026, 1, 1)) == (k, True), "a live-cell frame is unwrapped"
    assert kr.match("an unrelated failure", _dt.date(2026, 1, 1)) == (None, False)
    for near in (f"x {k.match} y", f"{k.match} and more", k.match[:-1], k.match + "x", k.match.upper(), "ab-diff[other]: probe-red-a",
                 "ab-diff: probe-red-a /tmp/x (2.5s)", "ab-diff: 3 scenarios, probe-red-a at /tmp/x (2.5s)"):
        assert kr.match(near, _dt.date(2026, 1, 1)) == (None, False), f"a known red matches its own cell and whole pin only: {near!r}"
    probe = Ledger(colour=False)
    probe.failed("-", "-", "s", "-", k.match)
    assert probe.cells[-1].status is Status.KNOWN and not probe.red
    from .scenarios import _failed
    from .scenarios import _passed
    seen = Ledger(colour=False)
    _passed(seen, "-", "-", "s", "-", "ab-diff: 8 scenarios compared, no observable difference")
    assert k.match in seen.known_passed, "a scenario PASS must reach the known-red registry"
    via = Ledger(colour=False)
    _failed(via, "-", "-", "s", "-", k.match, "detail")
    assert via.cells[-1].status is Status.KNOWN, "a scenario failure must meet the known-red registry"
    probe.passed("-", "-", "s", "-", "ab-diff[probe]: identical to the previous release")
    probe.close_known_red(kr.GATE, kr.NO_ISLAND)
    assert probe.red, "an entry whose cell ran and that matched nothing in a full run must fail"
    other = kr.KNOWN_RED[-1]
    shown = Ledger(colour=False)
    shown.passed("-", "-", "s", "-", "ab-diff[probe]: identical to the previous release")
    shown.close_known_red(kr.GATE, kr.NO_ISLAND)
    said = [(c.status, c.detail) for c in shown.cells if c.scenario == "known_red"]
    assert any(st is Status.FAIL and other.match in d and "PASSED" in d and "remove it from dev/release_oracle/known_red.py" in d for st, d in said), said
    assert any(st is Status.FAIL and k.match in d and "no cell" in d and "run that leg again" in d and "remove it from" not in d for st, d in said), said
    assert sum(c.status is Status.FAIL for c in shown.cells) == 2, "an entry whose cell did not run is FAIL as one whose cell passed"
    kr.KNOWN_RED = real_reds
    full_red = property_no_silent_null.failure_message("mysql", "WRONG_VALUE", [], tier="full")
    smoke_red = property_no_silent_null.failure_message("mysql", "WRONG_VALUE", [], tier="smoke")
    offline_red = cloud_legs.ledger_message("check_equals_run_cloud", "offline", "CHECK_RUN_SPLIT", [])
    cloud_red = cloud_legs.ledger_message("check_equals_run_cloud", "cloud", "CHECK_RUN_SPLIT", [])
    island = island_keys(gate_stages(parse_args([])))
    assert [kr.lane_of(m, island) for m in (smoke_red, full_red, offline_red, cloud_red, "no_silent_null_cdc[mysql]: X")] == \
        [kr.GATE, kr.GATE, kr.OFFLINE, kr.GATE, kr.GATE], "a tier tag names the run that grades it"
    kr.KNOWN_RED = (kr.KnownRed(kr.RedKey.parse(full_red), kr.Cause.PRODUCT, "self-test", "2099-01-01", kr._dt.date(2026, 1, 1)), kr.KnownRed(kr.RedKey.parse(smoke_red), kr.Cause.PRODUCT, "self-test", "2099-01-01", kr._dt.date(2026, 1, 1)),
                    kr.KnownRed(kr.RedKey.parse(offline_red), kr.Cause.PRODUCT, "self-test", "2099-01-01", kr._dt.date(2026, 1, 1), alt=(kr.RedKey.parse(cloud_red),)))
    gate_run, island_run = Ledger(colour=False), Ledger(colour=False)
    gate_run.failed("-", "-", "s", "-", cloud_red)
    gate_run.failed("-", "-", "s", "-", smoke_red)
    gate_run.passed("mysql", "-", "no_silent_null", "-", property_no_silent_null.label("mysql", "full", "no_silent_null") + ": 9 cells graded")
    gate_run.close_known_red(kr.GATE, island)
    assert gate_run.cells[0].status is Status.KNOWN, "the gate owes smoke and cloud"
    island_run.close_known_red(kr.ISLAND, island)
    assert not [c for c in island_run.cells if c.scenario == "known_red"], "the island owes no tier of the property"
    assert [c.detail for c in gate_run.cells if c.scenario == "known_red" and c.status is Status.FAIL] == [
        f"known-red entry `{full_red}` matched no failure: its cell PASSED this run — it is fixed; remove it from dev/release_oracle/known_red.py"], "the gate owes the full tier, never offline"
    kr.KNOWN_RED = real_reds
    from . import core as _c
    saved_env, saved_bless = dict(os.environ), dict(_c._BLESSING)
    try:
        for k in _c.unlisted_env():
            del os.environ[k]
        os.environ.update(RIVET_BIN="/foreign/rivet", RIVET_BIN_OVERRIDE="/foreign/rivet", BLESS_CDC="1", BLESS_VERDICTS="1", BLESS_DUCKDB="1")
        assert rivet_bin() == target_dir() / "release" / "rivet", "the binary is located from the tree, never from the shell"
        refused = apply_run_policy(parse_args([]))
        assert {"RIVET_BIN", "RIVET_BIN_OVERRIDE", "BLESS_CDC", "BLESS_VERDICTS", "BLESS_DUCKDB"} <= set(refused), refused
        for k in ("RIVET_BIN", "RIVET_BIN_OVERRIDE", "BLESS_CDC", "BLESS_VERDICTS", "BLESS_DUCKDB"):
            del os.environ[k]
        assert apply_run_policy(parse_args([])) == []
        assert {k: os.environ[k] for k in release_bin_env()} == release_bin_env(), "the binary is the tree's"
        assert apply_run_policy(parse_args([])) == [], "the gate's own export is not a refusal"
        assert not any(_c.blessing(k) for k in _c._BLESSING), "a shell BLESS_* blesses nothing"
        os.environ["RIVET_PERF_WALL_TOL"] = "10"
        assert apply_run_policy(parse_args([])) == [], "a tolerance knob is recorded by gate_config, not refused"
        assert gate_config(parse_args([]))["knobs"] == {"RIVET_PERF_WALL_TOL": "10"}
        os.environ["RIVET_STATE_URL"] = "sqlite://x"
        assert apply_run_policy(parse_args([])) == ["RIVET_STATE_URL"], "a product variable in the shell refuses the run"
        del os.environ["RIVET_STATE_URL"]
        os.environ["RIVET_BIN_OVERRIDE"] = "/foreign/rivet"
        assert apply_run_policy(parse_args([])) == ["RIVET_BIN_OVERRIDE"]
        del os.environ["RIVET_BIN_OVERRIDE"]
        del os.environ["RIVET_PERF_WALL_TOL"]
        apply_run_policy(parse_args(["--bless-cdc"]))
        assert [_c.blessing(k) for k in _c._BLESSING] == [False, False, True]
        apply_run_policy(parse_args(["--bless-local"]))
        assert [_c.blessing(k) for k in _c._BLESSING] == [True, True, False]
    finally:
        os.environ.clear()
        os.environ.update(saved_env)
        _c._BLESSING.update(saved_bless)
    assert _c.binary_stamp.__doc__ and binary_is_tree("0123456789", "0123456789abcdef") and not binary_is_tree("", "0123456789abcdef")
    assert not binary_is_tree("fedcba987", "0123456789abcdef") and not binary_is_tree(None, "0123456789abcdef")
    with tempfile.TemporaryDirectory() as td:
        for body in ("", "{", "[]", "{}", '{"postgres": '):
            g = Path(td, "golden.json")
            g.write_text(body)
            try:
                scenarios.read_golden(g)
            except scenarios.GoldenUnreadable:
                pass
            else:
                raise AssertionError(f"golden {body!r} must be unreadable")
        assert scenarios.read_golden(Path(td, "none.json"), bless=True) == {}, "blessing may start from no file"
        try:
            scenarios.read_golden(Path(td, "none.json"))
        except scenarios.GoldenUnreadable:
            pass
        else:
            raise AssertionError("a missing golden must be unreadable outside blessing")
        g.write_text("{")
        try:
            scenarios.read_golden(g, bless=True)
        except scenarios.GoldenUnreadable:
            pass
        else:
            raise AssertionError("blessing never overwrites a corrupt golden")
    from .core import SKIP_ALLOWED
    from .live_modules import exclusive_tests
    live_src = "\n".join(f.read_text() for f in (ROOT / "tests" / "live").glob("*.rs"))
    for key in SKIP_ALLOWED:
        assert f"fn {key.split('::')[-1]}(" in live_src, f"SKIP_ALLOWED names no live test: {key}"
    # A replica row whose test was renamed would grade an empty nextest run as PASS.
    for name in (scenarios.REPLICA_READ_TEST, scenarios.CDC_STANDBY_TEST, *(t for _, _, t, _ in scenarios.REPLICA_CELLS)):
        assert f"fn {name}(" in live_src, f"a replica cell names no live test: {name}"
    assert exclusive_tests(), "no live+exclusive test found — the exclusive pass would grade nothing"
    print("self-test ok: live modules are derived; perf tolerances grade regressions, not noise")
    import json as _json
    import tempfile as _tf

    from . import core
    from .core import record_timings

    with _tf.TemporaryDirectory() as d:
        hist = Path(d) / "t.jsonl"
        first = record_timings(hist, [("A", 60.0), ("B", 120.0)], [("s", 30.0)], "RELEASE-READY", 3, 0,
                               {"A — detail": (1.26, 30.04)}, config=CANONICAL_CONFIG)
        assert first["phases_load1"] == {"A": [1.3, 30.0]} and first["cores"], first
        assert _json.loads(hist.read_text().splitlines()[0])["config"] == CANONICAL_CONFIG, "the record carries its configuration"
        stand_in = Path(d) / "rivet"
        stand_in.write_text('#!/usr/bin/env python3\nprint("rivet 0.0.0 (abcdef123)")\n')
        stand_in.chmod(0o755)
        kept_bin, core.rivet_bin = core.rivet_bin, lambda: stand_in
        try:
            stamped = record_timings(Path(d) / "stamped.jsonl", [("A", 60.0)], [], "RELEASE-READY", 1, 0)
        finally:
            core.rivet_bin = kept_bin
        assert stamped["binary"] == "abcdef123" and stamped["binary_sha256"] == core.file_sha256(stand_in) != "", "the record carries the SHA-256 of the binary it graded"
        assert core.file_sha256(Path(d) / "absent") == "", "an absent binary has no hash"
        import platform as _platform
        with_stages = record_timings(Path(d) / "stages.jsonl", [("A", 60.0)], [], "RELEASE-READY", 1, 0, stages=["x", "y"])
        assert with_stages["stages"] == ["x", "y"] and with_stages["host"] == {"system": _platform.system(), "machine": _platform.machine()}, "the record names the stages it ran and the host it ran on"
        assert stamped["stages"] == [], "a run that names no stages records an empty list, never a missing key"
        timed = Ledger(colour=False)
        timed._buf = []
        timed.phase("one")
        timed.phase("two")
        lo, hi = timed._phase_load["one"]
        assert lo > 0 and hi > 0, "a phase must record the load average it opened and closed under"
        second = record_timings(hist, [("A", 180.0), ("B", 120.0)], [], "NOT RELEASABLE", 2, 1)
        lines = hist.read_text().splitlines()
        assert len(lines) == 2, lines
        assert _json.loads(lines[0])["total_min"] == 3.0 and second["total_min"] == 5.0, lines
        assert second["phases_min"] == {"A": 3.0, "B": 2.0} and second["failed"] == 1, second
    print("self-test ok: gate timings append one history line per run, with each phase's load average")
    _stage_table_self_test()
    from . import sentinels

    sentinels._self_test()
    print("self-test ok: sentinel verdicts (exact, or a loud non-panic refusal on a risky value)")
    from . import state_parity_duckdb

    state_parity_duckdb._self_test()
    print("self-test ok: state parity excludes surrogate keys by rule and compares a reference by content")
    upgrade_matrix._self_test()
    upgrade._self_test()
    skip_census._self_test()
    fix_cells._self_test()
    scenarios.matrix_reader_self_test()
    scenarios.manifest_scoped_ids_self_test()
    field_state._self_test()
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(prog="release-oracle", add_help=True)
    ap.add_argument("--engines", default="", help="comma-separated subset, e.g. postgres,mysql; narrows the engine matrix and the live modules (engine-less modules still run)")
    ap.add_argument(
        "--versions",
        default=os.environ.get("RIVET_ORACLE_VERSIONS", ""),
        help="narrow THIS RUN to the named versions, as `engine=tag,tag` joined by "
        "`;` (e.g. postgres=14,16,18). Engines not named run their whole grid. "
        "This is deliberately a RUN filter, not a matrix edit: deleting versions "
        "from matrix.yaml forces them into `gaps` in docs/release-gate-matrix.yaml, "
        "whose guard asserts EQUALITY against a shrink-only ratchet — so the edit "
        "would trade wall-clock for a false coverage claim. A tag the matrix does "
        "not list FAILS that engine loudly; running zero versions green is the one "
        "outcome this must never produce.",
    )
    ap.add_argument(
        "--version-parallel", type=int, default=8,
        help="how many VERSIONS of one engine family to run concurrently "
        "(default 8 = every version the matrix lists; 1 = serial). Serial, mongo's "
        "five versions were the whole matrix wall (13.6 min). Each version owns its "
        "own container name, port, work dirs and export names (`scenarios.Scope`), so the "
        "ceiling is MEMORY: measured 2026-09-24 in the full gate, every family at once "
        "peaked near 31 of 40 GiB in the Docker VM and the matrix took 5.9 min. Lower "
        "it if Docker memory is tight.",
    )
    ap.add_argument(
        "--latest-only",
        action="store_true",
        default=env_flag("RIVET_ORACLE_LATEST_ONLY"),
        help="run only the LAST version of each engine family (fast dev loop). "
        "The full version matrix is for release tags; a single-version pass "
        "still covers every scenario × store × state-backend cell.",
    )
    ap.add_argument(
        "--without-prev-release-comparison",
        action="store_true",
        # The AUTHORITATIVE reader, not a second parse of the same variable:
        # `bool(os.environ.get(...))` made `RIVET_ORACLE_WITHOUT_PREV_RELEASE=0`
        # — and `false`, `no`, `off` — turn the escape ON, silently downgrading
        # every previous-release stage to SKIP. regression.py owns the grammar
        # (it is what the stages themselves consult); argparse now asks it.
        default=regression.without_prev_release_comparison(),
        help="GIVE UP every comparison against the previously released binary — the "
        "regression (format+perf), the observable-surface differential, and the field "
        "symptom replay all become SKIP instead of FAIL when RIVET_PREV_RELEASE_BIN is "
        "absent. Named after what it costs, and never a default: a release run without "
        "a baseline is exactly how 0.24.4 shipped a +1h48m governor regression through a "
        "green gate — the one leg that would have caught it reported a non-failure "
        "because it never ran. Use it for local partial runs; a run carrying this flag "
        "cannot support a tag.",
    )
    ap.add_argument(
        "--without-replica-topologies",
        action="store_true",
        default=scenarios.without_replica_topologies(),
        help="GIVE UP every replica/standby topology row (mysql replicas, the PostgreSQL "
        "standby pair, the SQL Server availability group, the second mongo replica set): a "
        "stand that is down then records SKIP instead of FAIL. The release gate is the ONLY "
        "runner of those tests (CI skips them by name), so without this flag a down stand is "
        "an ungraded release and fails. Use it for local partial runs; a run carrying this "
        "flag cannot support a tag.",
    )
    ap.add_argument(
        "--with-seeded-recall", action="store_true", default=env_flag("RIVET_ORACLE_SEEDED_RECALL"),
        help="also run the seeded-defect recall stage (dev/seeded): re-introduce each known bug class "
             "as a source patch in a scratch tree, build it, and require its catching cells to go red. "
             "On in `make release-oracle-full` (a run without it is a reduced gate); `make seeded-recall` runs it alone.")
    ap.add_argument(
        "--island", action="store_true",
        help="run ONLY the measured stages (the ones holding the whole machine: release regression, perf, source harm, "
             "previous-release differential, field symptom replay, scale memory, flat RSS) and record a `release-oracle-island` "
             "verdict line; every other run leaves them out. A tag needs this record green for the same commit "
             "(`make release-oracle-island`).")
    ap.add_argument(
        "--island-share", choices=ISLAND_SHARES, default="",
        help="with `--island`: run ONE share of the island, the measured stages or the seeded platform rows (nightly-gate parts "
             "prev-release-compat and seeded-recall); no share is the whole island. A share is a reduced record, never a tag's.")
    ap.add_argument(
        "--half", choices=HALVES, default="",
        help="run ONE half of the full gate (the stages and the seeded-recall shards dev/release_oracle/halves.py places "
             "there) and record a `release-oracle-full-<half>` verdict line; no --half is the whole gate and its `release-oracle-full` line.")
    ap.add_argument(
        "--live-shard", default="", metavar="i/n",
        help="with `--half hosted`: the last slices are the runners of halves.OWN_RUNNERS, 1<=i before them a slice of the live modules and of the full no-silent-null tier, i=0 every other hosted stage; "
             "each slice writes a `release-oracle-full-hosted-shard` line, never the half's own")
    ap.add_argument("--list-stages", action="store_true", help="print the stages and seeded-recall seeds this run would execute, then exit")
    ap.add_argument("--images-file", default="",
                    help="JSON file the gate records every running container's image and RepoDigest into "
                         "(default: release-oracle-images.json in the cargo target directory)")
    ap.add_argument("--hosted", action="store_true", help="a hosted CI runner: the start floor is the hosted one (40 GiB), the watchdog floor is unchanged")
    ap.add_argument("--no-cloud", action="store_true", help="local stage only (skip BigQuery)")
    ap.add_argument("--keep", action="store_true", help="leave engine containers up (debug)")
    ap.add_argument(
        "--cell-parallel", type=int, default=16,
        help="global cap on concurrent MATRIX CELLS (blessed_flow/blessed_path) across "
             "ALL engines. The matrix is I/O-bound (~62%% CPU idle at 4-way), so running "
             "its independent cells concurrently fills the idle cores; this bounds the "
             "total so the shared state DB / source containers are not stampeded.")
    ap.add_argument(
        "--engine-parallel", type=int, default=5,
        help="how many engines to run CONCURRENTLY in the engine loop (default 5 — every engine, so the longest never queues). Each engine "
             "owns its own containers/ports, and the scenarios race on the SHARED state backend "
             "— which doubles as a real concurrent-writer test. The dominant serial cost is CDC "
             "capture-job waits (sleep-for-the-agent), which overlap under parallelism, so the "
             "engine-loop wall drops from sum(engines) toward max(engine). Set 1 for the old "
             "serial behaviour, or lower if Docker memory is tight (MSSQL and Oracle are capped at 3 GiB each).")
    ap.add_argument("--no-clean", action="store_true",
                    help="skip the clean rebuild (iteration only — a release must be gated on a "
                         "tree built from nothing)")
    ap.add_argument("--fast-clean", action="store_true",
                    help="rebuild removing ONLY target/package (the documented `cargo package` "
                         "fingerprint poison), not the whole target/ — keeps the binary=HEAD "
                         "guarantee via cargo's own honest fingerprints while skipping the full "
                         "dependency recompile. NOT a cache: no external keying heuristic can "
                         "return a stale artifact. The tag verdict should still use the full "
                         "clean (default); this is for fast pre-tag hunt passes.")
    ap.add_argument("--prebuilt", default="", metavar="FILE",
                    help="grade the binary another job of this workflow built from this commit with `prebuilt build` instead of building it "
                         "(hosted runs only; alone it is no record a tag reads, except in a slice of the hosted half)")
    ap.add_argument("--prebuilt-sha256", default="", metavar="HEX", help="the SHA-256 that job reported for --prebuilt; another file is refused")
    ap.add_argument("--state-url", default="",
                    help="state backend for EVERY cell (default: SQLite beside each config). "
                         "A gate pass grades ONE backend; run it twice to grade both.")
    ap.add_argument("--bless-local", action="store_true", help="re-capture verdict + duckdb-type goldens (implies --no-cloud)")
    ap.add_argument("--bless-cdc", action="store_true", help="re-capture the cdc state-snapshot golden")
    ap.add_argument("--bless-gifs", action="store_true",
                    help="re-capture docs/gifs/surface.lock.json AFTER re-rendering the GIFs")
    ns = ap.parse_args(argv)
    if ns.half and ns.island:
        ap.error("--half and --island are two ways to split the gate: the island is its own record")
    if ns.island_share and not ns.island:
        ap.error("--island-share cuts the island: it needs --island")
    if ns.live_shard:
        try:
            parse_live_shard(ns.live_shard)
        except ValueError as e:
            ap.error(str(e))
        if ns.half != HOSTED:
            ap.error("--live-shard slices the hosted half: it needs --half hosted")
    if (ns.prebuilt or ns.prebuilt_sha256) and not (ns.prebuilt and ns.prebuilt_sha256 and ns.hosted):
        ap.error("--prebuilt FILE, --prebuilt-sha256 HEX and --hosted go together")
    if ns.prebuilt and (ns.no_clean or ns.fast_clean):
        ap.error("--prebuilt builds nothing: --no-clean and --fast-clean do not apply")
    if ns.bless_local:
        ns.no_cloud = True
    return ns


def clean_tree_and_build(led: Ledger, *, fast: bool = False, handed: tuple[str, str] | None = None) -> bool:
    """Step ZERO: gate a binary built from nothing.

    A release must be graded on a tree with no history in it. `cargo package`
    alone can make every later build LIE about being fresh — it copies the crate
    to `target/package/<name>-<version>/` and builds THAT, leaving fingerprints
    that record the sources at frozen paths, so the next `cargo build` compares
    against a snapshot, finds nothing newer, prints `Fresh`, and produces a binary
    without your edits. Every signal you would use to check it is lied to too:
    `cargo test` passes, a deliberate type error compiles clean. Stale artifacts
    from an interrupted run are the same class with a smaller blast radius.

    So the gate starts by deleting `target/package`, the release profile and its own
    scratch, then builds `--release` itself: one release compile buys the guarantee
    that the binary every cell below exercises is the code in the tree.

    `fast=True` removes ONLY `target/package` — the exact directory the poison
    lives in — and keeps the release profile. Cargo's own fingerprints are honest
    once that snapshot is gone (every freshness-lie this repo has hit was
    package-related), so the binary=HEAD guarantee holds while the dependency
    recompile is skipped. This is NOT a compilation cache: there is no external
    hash-keying heuristic (sccache's build-script / env / include! edge cases) that
    can hand back a stale object — it is cargo's normal, sound incremental build
    with the one known liar deleted. The full clean stays the default for the tag
    verdict; `fast` is for the fast pre-tag hunt passes.

    `handed=(FILE, SHA256)` takes the binary another job built with this same function
    from the same commit (`prebuilt.build`), by its hash and its commit stamp.
    """
    led.phase("Clean tree — the gate builds the binary it grades")
    for stale in ("/tmp/rivet_conc", "/tmp/rivet_iso", "/tmp/rivet_sweep", "/tmp/rivet_cdc_sweep"):
        shutil.rmtree(stale, ignore_errors=True)
    for lock in Path("/tmp").glob(".rivet_cdc_sweep*.lock"):
        lock.unlink(missing_ok=True)
    # `target/package` is the one known liar either way. Full mode also rebuilds the
    # RELEASE profile — the binary this gate grades — from nothing; the test and
    # coverage profiles keep their caches (cargo's fingerprints grade them honestly,
    # and wiping them cost every later cargo stage a cold build).
    shutil.rmtree(target_dir() / "package", ignore_errors=True)
    if handed:
        if why := prebuilt.adopt(Path(handed[0]), handed[1]):
            led.failed("-", "-", "clean_tree", "-", f"clean tree: the prebuilt binary is refused: {why}")
            return False
        led.passed("-", "-", "clean_tree", "-",
                   f"clean tree: release profile + target/package removed and the binary the build job built from nothing at this commit taken by its SHA-256 {handed[1]} ({rivet_bin()})")
        return True
    if not fast and not run(["cargo", "clean", "--release"], cwd=ROOT, timeout=600).ok:
        led.failed("-", "-", "clean_tree", "-",
                   "clean tree: `cargo clean --release` failed — the gate cannot vouch for "
                   "the binary it is about to grade")
        return False
    build = run(["cargo", "build", "--release"], cwd=ROOT, timeout=3600)
    if not build.ok or not rivet_bin().is_file():
        led.failed(
            "-", "-", "clean_tree", "-",
            f"clean tree: the release build FAILED on a clean tree — nothing below can mean "
            f"anything: {(build.stderr or build.stdout)[-300:]}",
        )
        return False
    how = ("target/package removed (fast: cargo fingerprints trusted, binary=HEAD)"
           if fast else "release profile + target/package removed and the release binary "
           "rebuilt from nothing")
    led.passed(
        "-", "-", "clean_tree", "-",
        f"clean tree: {how} ({rivet_bin()})",
    )
    return True


#: Held by a stage that MEASURES (timings, RSS, server counters against the previous release): nothing else runs beside it. These stages are the island.
ALONE = "the whole machine"
#: The long-lived stand's source servers, driven by ONE runner at a time: a nextest run's test groups and the
#: upgrade lanes each serialise their own flock users and server-global settings, and neither sees the other's.
STAND = "the stand's source servers"
#: The test-profile build directory and the cores a compile takes.
CARGO = "cargo"
SERIAL = frozenset({STAND, CARGO})


@dataclass(frozen=True)
class Stage:
    """One gate stage: what it runs, what it holds exclusively (`needs`) and what it shares with other users (`uses`)."""

    name: str
    run: Callable[[Ledger], None]
    needs: frozenset[str]
    uses: frozenset[str] = frozenset()
    keys: str = ""
    #: The stand services the stage's own Python opens; what its cells open they declare themselves.
    servers: tuple[str, ...] = ()

    def conflicts(self, other: "Stage") -> bool:
        """Whether the two may not overlap: one measures, or one holds what the other holds or uses."""
        return bool(ALONE in self.needs | other.needs or self.needs & (other.needs | other.uses) or other.needs & self.uses)


def waves(stages: Sequence[Stage]) -> list[list[Stage]]:
    """The table cut into consecutive runs of stages that conflict with none of their wave: order is kept, a wave overlaps."""
    out: list[list[Stage]] = []
    for st in stages:
        if out and not any(st.conflicts(o) for o in out[-1]):
            out[-1].append(st)
        else:
            out.append([st])
    return out


def run_stages(led: Ledger, stages: Sequence[Stage]) -> None:
    """Run the table: a wave of one prints live, a wave of several runs side by side and prints in table order."""
    for wave in waves(stages):
        if len(wave) == 1:
            wave[0].run(led)
        else:
            run_concurrently(led, " + ".join(st.name for st in wave), [(st.name, st.run) for st in wave])


def island_stages(table: Sequence[Stage]) -> list[Stage]:
    """The measured island: every stage that holds the whole machine."""
    return [st for st in table if ALONE in st.needs]


def island_keys(table: Sequence[Stage]) -> re.Pattern[str]:
    """The failure messages the island grades: what the keys of the measured stages of `table` match."""
    import re

    keys = [st.keys for st in island_stages(table) if st.keys]
    return re.compile("|".join(keys)) if keys else known_red.NO_ISLAND


#: The two shares of the island: the stages that measure, and the seeded recall of the rows that declare a platform.
MEASURED_SHARE, SEEDED_SHARE = "measured", "seeded-recall"
ISLAND_SHARES = (MEASURED_SHARE, SEEDED_SHARE)
#: The name the seeded platform rows carry in a plan and a record.
SEEDED_RECALL_STAGE = "seeded recall"


def island_runs(ns: argparse.Namespace, share: str) -> bool:
    """Whether this run executes `share` of the island: an island run with no `--island-share` runs both."""
    return ns.island and ns.island_share in ("", share)


def run_plan(ns: argparse.Namespace) -> list[str]:
    """The names this run executes: its selected stages in table order, then the seeded platform rows when it runs them."""
    return [*(st.name for st in selected_stages(ns, gate_stages(ns))), *([SEEDED_RECALL_STAGE] if island_runs(ns, SEEDED_SHARE) else [])]


def island_plan(argv: Sequence[str] = ()) -> list[str]:
    """The names an island run started with `argv` executes."""
    return run_plan(parse_args(["--island", *argv]))


def selected_stages(ns: argparse.Namespace, table: Sequence[Stage]) -> list[Stage]:
    """What this run executes of the table: only the island's measured stages under `--island`, else everything, of one half under `--half`; under `--live-shard i/n` the live slices share the live modules and the full no-silent-null tier, the last slices are `halves.OWN_RUNNERS`, and slice 0 is every other stage."""
    shard = live_shard(ns)
    dealt = stage_slices([st.name for st in table], shard[1]) if shard else {}
    if ns.island and not island_runs(ns, MEASURED_SHARE):
        return []
    return [st for st in table if (ALONE in st.needs) is ns.island and (not ns.half or stage_half(st.name) == ns.half)
            and (shard is None or (1 <= shard[0] <= live_slices(shard[1]) if st.name == LIVE_HOSTED_STAGE else dealt.get(st.name, 0) == shard[0]))]


def stage_names(argv: Sequence[str] = ()) -> list[str]:
    """The names of the stages a run started with `argv` executes, in table order: `[]` is the whole per-run gate, `--half H` and `--live-shard i/n` cut it exactly as the run does."""
    ns = parse_args(list(argv))
    return [st.name for st in selected_stages(ns, gate_stages(ns))]


def run_halves(ns: argparse.Namespace) -> set[str]:
    """The halves the per-run stages of this run sit in: none for the island, one for a half, both for the whole gate."""
    return {stage_half(st.name) for st in selected_stages(ns, gate_stages(ns)) if ALONE not in st.needs}


#: The stage that reads the replica topologies: the stand's replica check is a start condition only where it runs.
REPLICA_STAGE = "replica read"


def stage_listing(ns: argparse.Namespace) -> list[str]:
    """What this run would execute: one `stage <name>` line per selected stage in table order, then its `seeds <n>` line."""
    from dev.seeded import recall as seeded

    names = sorted({r.seed for r in seeded.parse_manifest(read_yaml(seeded.MANIFEST))})
    seeds = (0 if ns.half == HOSTED else len(half_seeds(ns.half))) if ns.half else len(names)
    if ns.island:
        return [f"stage {name}" for name in run_plan(ns)]
    return [*(f"stage {st.name}" for st in selected_stages(ns, gate_stages(ns))), f"seeds {seeds}"]


def island_functions(table: Sequence[Stage]) -> frozenset[str]:
    """The functions the island runs, by name: the measured stages and the inline seeded platform rows; the per-run gate does not owe them."""
    return frozenset(st.run.__name__ for st in island_stages(table)) | {verify_seeded_platform_rows.__name__}


def build_stages(ns: argparse.Namespace, built: dict) -> list[Stage]:
    """The clean build and what only waits beside it."""
    build = [Stage("clean tree", lambda led: built.update(ok=clean_tree_and_build(
        led, fast=ns.fast_clean, handed=(ns.prebuilt, ns.prebuilt_sha256) if ns.prebuilt else None)),
                   frozenset({CARGO}))] if not ns.no_clean else []
    return [*build, Stage("object stores", start_stores, frozenset({"the object-store fakes"}), servers=("minio", "fake-gcs", "azurite"))]


def gate_stages(ns: argparse.Namespace) -> list[Stage]:
    """Every stage after the build, in ledger order, with what it holds. Stages are resolved at call time (they are wrapped after import)."""
    state = dict(
        state_url=os.environ.get("RIVET_CDC_STATE_URL") or os.environ.get("RIVET_CONC_STATE_URL"),
        state_container=os.environ.get("RIVET_SWEEP_STATE_CONTAINER", "rivet-postgres-state-1"),
        src_container=os.environ.get("RIVET_CONC_SRC_CONTAINER", "rivet-postgres-1"),
        src_url=os.environ.get("RIVET_CONC_SRC_URL", "postgresql://rivet:rivet@localhost:5432/rivet"),
    )

    def serial(name: str, run: Callable[[Ledger], None], *servers: str) -> Stage:
        return Stage(name, run, SERIAL, servers=servers)

    def measured(name: str, run: Callable[[Ledger], None], keys: str, *servers: str) -> Stage:
        return Stage(name, run, frozenset({ALONE}), keys=keys, servers=servers)

    def warehouse(name: str, run: Callable[[Ledger], None]) -> Stage:
        # Four nextest runs side by side since 2026-09: each waits on its own BigQuery dataset.
        return Stage(name, run, frozenset({f"the BigQuery dataset of {name}"}), SERIAL)

    at = stand_needs.entries_at
    nsn = at(*property_no_silent_null.STAND.values(), *property_no_silent_null.SPATIAL_STANDS)
    state_and_source = ("postgres", "postgres-state")

    table = [
        # FIRST: it reads the committed lock, which any later cargo command reconciles.
        Stage("release build path", lambda led: release_path.verify_release_build_path(led), frozenset({CARGO})),
        Stage("release hygiene", lambda led: release_path.verify_release_hygiene(led), frozenset({CARGO})),
        serial("state migrations", lambda led: scenarios.verify_state_migrations(led), "postgres"),
        serial("network faults", lambda led: scenarios.verify_network_faults(led)),
        serial("tls required", lambda led: scenarios.verify_tls_required(led)),
        serial("tls downgrade", lambda led: tls_downgrade.verify_tls_downgrade_refused(led), *sorted({case[1] for case in tls_downgrade.CASES})),
        serial("no_secret_in_output", lambda led: property_no_secret_in_output.verify_credential_never_reaches_a_sink(led),
               *property_no_secret_in_output.SCHEME, "fake-gcs", "minio"),
        serial("auth", lambda led: scenarios.verify_auth(led)),
        serial("cdc standby", lambda led: scenarios.verify_cdc_standby(led)),
        serial("coverage matrices", lambda led: scenarios.verify_coverage_matrices(led)),
        serial("property matrices", lambda led: properties.verify_property_matrices(led)),
        serial("flag surface", lambda led: blessed_flow.verify_flag_surface(led)),
        serial("run strict", lambda led: blessed_flow.verify_run_strict(led)),
        serial("gif currency", lambda led: gifs.verify_gif_currency(led, bless=ns.bless_gifs)),
        serial(REPLICA_STAGE, lambda led: scenarios.verify_replica_read(led)),
        serial("pool e2e", lambda led: scenarios.verify_pool_e2e(led)),
        serial("pool split", lambda led: scenarios.verify_pool_split(led)),
        serial("failed-run tail", lambda led: failure.verify_failed_run_tail(led), "postgres", "mongo"),
        serial("transient retry", lambda led: failure.verify_transient_retry_exact(led), "postgres", "toxiproxy"),
        serial("batch resume", lambda led: scenarios.verify_batch_resume(led)),
        serial("partition footer", lambda led: scenarios.verify_partition_footer(led)),
        serial("audit suspects", lambda led: scenarios.verify_audit_suspects(led)),
        serial("cdc harm", lambda led: scenarios.verify_cdc_harm(led)),
        serial("session state", lambda led: scenarios.verify_session_state(led)),
        serial("no silent null", lambda led: property_no_silent_null.verify_no_silent_null(led), *nsn),
        serial("no silent null grants", lambda led: property_no_silent_null_grants.verify_no_silent_null_grants(led),
               *at(property_no_silent_null_grants.CDC_URL)),
        serial("no silent null cdc", lambda led: property_no_silent_null_cdc.verify_no_silent_null_cdc(led),
               *at(*property_no_silent_null_cdc.CDC_STAND.values())),
        serial("no silent null load", lambda led: property_no_silent_null_load.verify_no_silent_null_load(led),
               *nsn, *at(property_no_silent_null_load.CH_URL, property_no_silent_null_load.GCS)),
        *(serial(FULL_TIER + e, lambda led, e=e: property_no_silent_null.verify_no_silent_null_full(led, e),
                 *at(url, *(property_no_silent_null.SPATIAL_STANDS if e == "mysql" else ()))) for e, url in property_no_silent_null.STAND.items()),
        serial("cdc e2e", lambda led: cdc.verify_cdc_e2e(led)),
        *(serial(f"{cdc_versions.STAGE}{s.engine} {tag}", lambda led, s=s, tag=tag: cdc_versions.verify_cdc_versions(led, s, tag), s.service)
          for s in cdc_versions.declared() for tag in s.tags),
        serial("cdc differential", lambda led: cdc.verify_cdc_differential(led),
               *at(*(property_no_silent_null_cdc.CDC_STAND[e] for e in cdc.DIFFERENTIAL_ENGINES))),
        measured("release regression", regression.verify_release_regression, r"^release regression"),
        # The offline battery under llvm-cov compiles and reads no server; the upgrade cells wait on servers and BigQuery.
        Stage("live-only coverage", lambda led: scenarios.verify_live_only_coverage(led), frozenset({CARGO})),
        Stage("upgrade continuity", lambda led: upgrade.verify_upgrade_continuity(led), frozenset({STAND})),
        Stage("upgrade continuity cloud", lambda led: upgrade.verify_upgrade_continuity_cloud(led), frozenset({STAND}), servers=at(upgrade_matrix.CH_URL)),
        Stage("upgrade from a field state", lambda led: field_state.verify_upgrade_from_field_state(led), frozenset({STAND}),
              servers=at(upgrade_matrix.CH_URL, field_state.GCS)),
        Stage("upgrade from a field state cloud", lambda led: field_state.verify_upgrade_from_field_state(led, cloud=True), frozenset({STAND}),
              servers=at(upgrade_matrix.CH_URL, field_state.GCS)),
        measured("perf regression", perf.verify_perf_regression, r"^perf(?:\[| A/A)", *at(perf.CH_URL)),
        measured("source harm regression", regression.verify_harm_regression, r"^harm\["),
        measured("previous-release differential", regression.verify_previous_release_differential, r"^ab-diff[\[:]", *SOURCES),
        measured("field symptom replay", regression.verify_field_symptom_replay, r"^field replay", "mysql"),
        measured("scale memory", regression.verify_scale_memory, r"^scale\["),
        serial("flat rss", lambda led: guarantees.verify_flat_rss(led)),
        serial("memory within budget", lambda led: memory_within_budget.verify_memory_within_budget(led)),
        serial("perf reference", lambda led: perf_reference.verify_perf_reference(led)),
        serial("operator walk", lambda led: operator_walk.verify_operator_walk(led), *operator_walk.SERVERS),
        serial("same-content parts", lambda led: guarantees.verify_same_content_parts(led)),
        serial("state backend parity", lambda led: state_parity.verify_state_backend_parity(led, **state), *state_and_source),
        serial("concurrent writers", lambda led: concurrency.verify_concurrent_writers_share_a_prefix(
            led, **state, bucket=os.environ.get("BQ_ORACLE_BUCKET", "")), *state_and_source),
        warehouse("shared state", lambda led: shared_state.verify_shared_state_same_name(led)),
        warehouse("warehouse layout", lambda led: warehouse_layout.verify_warehouse_layout(led)),
        warehouse("init delta", lambda led: init_delta.verify_init_delta(led)),
        warehouse("partner shape", lambda led: partner_shape.verify_partner_shape(led)),
        # Alone on the stand: its CDC cells would queue on the engine locks init delta holds.
        serial("clickhouse load", lambda led: clickhouse_load.verify_clickhouse_load(led), "clickhouse", "minio"),
        serial("cdc schema drift", lambda led: cdc_schema_drift.verify_cdc_schema_drift(led)),
        # Its own containers and ports; its CDC cells read the stand's CDC servers (blessed_flow).
        Stage("engine matrix", lambda led: engine_loop(led, ns), frozenset({"the gate's engine containers"}), SERIAL,
              servers=("postgres-cdc", "mysql-cdc", "mssql-cdc", "mongo-rs")),
    ]
    cloud = warehouse("cloud legs", lambda led: cloud_legs.verify_cloud_legs(led))
    table.append(replace(cloud, servers=("postgres",)))
    table.append(replace(warehouse("no silent null load cloud", lambda led: property_no_silent_null_load.verify_no_silent_null_load_cloud(led, ns.engine_parallel)), servers=nsn))
    if not ns.no_cloud:
        table.append(Stage("engine matrix cloud", lambda led: engine_loop(led, ns, cloud=True), frozenset({"the gate's engine containers"}), SERIAL))
        # Its own `bq`-tagged containers; handed this module's bring_up/seed_engine so readiness has one definition.
        table.append(Stage("bigquery golden", lambda led: bigquery.run_bigquery_golden(
            led, keep=ns.keep, parallel=ns.engine_parallel, bring_up=bring_up, seed_engine=seed_engine),
            frozenset({"the BigQuery golden's containers"})))
    # The cells a fix added or edited since the baseline, through the baseline: each must fail there.
    for stage, place in FIX_STAGES.items():
        table.append(serial(stage, lambda led, part=place: fix_cells.verify_fix_cells(led, part=part)))
    shard = live_cut(ns)
    table.append(serial(LIVE_DEVBOX_STAGE, lambda led: live_modules.verify_live_modules(led, live_modules.engines_arg(ns.engines), DEVBOX)))
    table.append(serial(LIVE_REPLICAS_STAGE, lambda led: live_modules.verify_live_modules(led, live_modules.engines_arg(ns.engines), REPLICAS)))
    table.append(serial(LIVE_HOSTED_STAGE, lambda led: live_modules.verify_live_modules(led, live_modules.engines_arg(ns.engines), HOSTED, shard)))
    return table


def _usable_port(port: int) -> int:
    """The pinned host port when it is bindable, else a free ephemeral one (a leaked OrbStack forward holds it)."""
    import socket

    for want in (port, 0):
        with socket.socket() as s:
            try:
                s.bind(("0.0.0.0", want))
                return s.getsockname()[1]
            except OSError:
                continue
    return port


#: Seconds a slow image gets to answer after its first start (300 for any other): emulated amd64 beside five other servers took SQL Server over 90 s and Oracle over 300 s on 2026-12-27, and MySQL 8.0 over 90 s on 2026-12-30.
READY_SECONDS = {"mssql": 600.0, "oracle": 900.0}
#: The image's own init-finished marker (healthcheck.sh exits non-zero while its user scripts run), then the app user's session.
ORACLE_READY_PROBE = ("healthcheck.sh && echo \"select 'rivet-ready' from dual;\" | sqlplus -s -L "
                      "rivet/rivet@localhost/FREEPDB1 | grep -q rivet-ready")


def bring_up(led: Ledger, engine: str, tag: str, image: str, port: int) -> str:
    """Start one engine×version and wait for it to answer. Returns its URL, or
    raises `stand_health.BringUpError` with the last probe's reason (the caller records the one FAIL row).

    The container name is a plain function of (engine, tag) — see
    `core.engine_container`. The bash equivalent had to keep that expansion on
    its own line, because a same-line `${eng}` read the ENCLOSING scope and so
    named the BigQuery stage's container after whichever engine the main loop had
    visited last."""
    name = engine_container(engine, tag)
    port = _usable_port(port)
    # `-v`, not a bare `-f`. Every engine image here declares a VOLUME for its
    # data directory, and `docker run` with no `-v` of our own answers that by
    # creating an ANONYMOUS volume. `docker rm -f` deletes the container and
    # ORPHANS that volume — so each gate run leaked one per engine×version
    # (~15), invisibly, because nothing ever lists them. Measured on this
    # machine before the fix: 814 anonymous volumes holding 370 GB, against 30
    # named ones, on a disk at 89%. The engines are seeded from scratch every
    # run, so there is nothing in them worth keeping past teardown.
    docker("rm", "-fv", name)
    # Engines get their own network, not `bridge`: a killed run can leave a phantom endpoint
    # for this name in `bridge` that no disconnect clears, and every later run then fails to
    # start the container. They are reached through published ports, so nothing else changes.
    docker("network", "create", "rivet-gate-engines")

    # Every engine ran with NO memory limit, and each then sized itself off the
    # WHOLE Docker VM rather than off what a 150k-row fixture needs. Measured on
    # this stand: SQL Server held 4,226 MiB with `max server memory` unbounded
    # (SQLOS target 9,954 MiB and climbing), and MongoDB's WiredTiger ceiling came
    # out at 19,544 MiB — exactly its documented default of 50% of (RAM − 1 GiB),
    # so the engine was obeying its own rule applied to a 39 GiB VM. PostgreSQL is
    # the counter-case and the reason this is about POLICY, not weight: 7 MiB of
    # its own plus reclaimable page cache, because `shared_buffers` is a fixed
    # 128 MB and does not scale with RAM.
    #
    # So the ceiling goes on the CONTAINER (kernel-enforced) and, where the engine
    # has its own knob, on the engine too — below the container limit, which is
    # Microsoft's own guidance, so the OS keeps headroom. 2 GB is the documented
    # minimum to START SQL Server on Linux.
    #
    # Tightened 2026-09-20 against what the engines ACTUALLY take under this
    # gate's 150k-row fixture, measured live during the matrix and cross-checked
    # against the long-lived stand containers (two independent samples each):
    #
    #   postgres  145-176 MiB (gate) / 146 MiB (stand)  -> 512m, ~3x headroom
    #   mongo     901 MiB (7) / 977 MiB (8) on a hosted runner, 2026-12-27
    #             -> 2g, ~2x; under 1g MongoDB 6 was OOM-killed there
    #   mssql     1.67 GiB   (gate) / 2.91 GiB uncapped -> 3g/2048, still over
    #                                                      the documented floor
    #   mysql     509 MiB (8.0) / 644 MiB (8.4), measured in the 2026-09-21
    #             matrix — the "real number" the previous note said 2g was
    #             waiting for. 1g keeps ~1.5x over the larger sample, the same
    #             multiple the other three carry.
    #
    # Multiples, not tight fits: those samples are moments during the matrix, not
    # proven peaks, and a cap that OOM-kills a container mid-run surfaces as a
    # product failure rather than as a resource decision.
    args: list[str] = ["run", "-d", "--name", name, "--network", "rivet-gate-engines"]
    cmd: list[str] = []
    if engine == "postgres":
        args += ["--memory", "512m",
                 "-e", "POSTGRES_USER=rivet", "-e", "POSTGRES_PASSWORD=rivet",
                 "-e", "POSTGRES_DB=rivet", *loopback_publish(port, 5432)]
    elif engine == "mysql":
        args += ["--memory", "2g",
                 "-e", "MYSQL_ROOT_PASSWORD=rivet", "-e", "MYSQL_DATABASE=rivet",
                 "-e", "MYSQL_USER=rivet", "-e", "MYSQL_PASSWORD=rivet", *loopback_publish(port, 3306)]
    elif engine == "mssql":
        from . import stand_memory
        args += ["--memory", stand_memory.MSSQL_MEM_LIMIT, "-e", f"MSSQL_MEMORY_LIMIT_MB={stand_memory.MSSQL_LIMIT_MB}",
                 "-e", "ACCEPT_EULA=Y", "-e", "MSSQL_SA_PASSWORD=Rivet_Passw0rd!", *loopback_publish(port, 1433)]
    elif engine == "mongo":
        args += ["--memory", "2g", *loopback_publish(port, 27017)]
        cmd = ["--wiredTigerCacheSizeGB", "0.5"]
    elif engine == "oracle":
        # The compose `oracle` service's settings, grants script included (harm counters).
        args += ["--memory", "3g", "-e", "ORACLE_PASSWORD=rivet", "-e", "APP_USER=rivet",
                 "-e", "APP_USER_PASSWORD=rivet",
                 "-v", f"{ROOT / 'dev' / 'oracle' / 'init'}:/container-entrypoint-initdb.d:ro",
                 *loopback_publish(port, 1521)]
    else:
        raise stand_health.BringUpError(f"unknown engine kind {engine!r}")

    started = docker(*args, image, *cmd)
    if not started.ok:
        raise stand_health.BringUpError(f"could not start ({image}): {started.stderr.strip()[-200:]}")
    stand_images.record_to_target()

    # One engine may need SEVERAL probe spellings across the versions this gate
    # pins. Mongo is the case: `mongosh` exists from 5.0 on, while 4.4 ships only
    # the legacy `mongo` shell — so a mongosh-only probe reports 4.4 as never
    # ready, which turns a perfectly healthy server into a FAIL. The compose healthcheck makes the same fallback.
    # The probe must query the TARGET DATABASE, not merely the server.
    #
    # `pg_isready` reports whether the server ANSWERS, and a server that answers
    # `FATAL: database "rivet" does not exist` is answering — so it exits 0 while
    # the database the seed needs is still being created by the entrypoint. The
    # two-successes-a-second-apart rule below does not help: both land inside the
    # same window. Measured on postgres:14 — `pg_isready -U rivet` went true 3
    # polls before `rivet` was usable, and `pg_isready -U rivet -d rivet` (the
    # obvious fix, and wrong) still went true 14 polls early. That is what failed
    # this gate run: `postgres 14 seed FAIL … database "rivet" does not exist`,
    # a false NOT RELEASABLE with nothing wrong with the product.
    #
    # A real `select 1` against `rivet` is true exactly when the seed can connect,
    # and it subsumes the vanishing-temporary-server case the comment below
    # describes. Same reasoning for MySQL, whose `mysqladmin ping` answers before
    # the entrypoint has created `MYSQL_DATABASE`.
    probes: list[list[str]] = {
        "postgres": [["psql", "-U", "rivet", "-d", "rivet", "-tAc", "select 1"]],
        "mysql": [mysql_client("rivet", "-e", "select 1")],
        # tools18 is the 2022 image's path; the 2019 image ships plain
        # `mssql-tools`. A hardcoded path made the older version unrunnable and
        # the matrix recorded that as a coverage GAP — so the fix is one
        # fallback, not a permanent hole.
        #
        # The path is resolved LAZILY, below: this dict literal is built in
        # full before `[engine]` selects an arm, so calling `sqlcmd(name)`
        # here ran it against the POSTGRES container and killed the run on the
        # first postgres version with "no sqlcmd at tools18 or tools". A helper
        # that is correct for its own engine and fatal for the others is the
        # same shape as a feature wired into one runner of four.
        "mssql": [["__SQLCMD__", "-S", "localhost", "-U", "sa",
                   "-P", "Rivet_Passw0rd!", "-Q", "SELECT 1"]],
        "mongo": [["mongosh", "--quiet", "--eval", "db.runCommand({ping:1})"],
                  ["mongo", "--quiet", "--eval", "db.runCommand({ping:1})"]],
        "oracle": [["bash", "-c", ORACLE_READY_PROBE]],
    }[engine]
    if engine == "mssql":
        probes = [[x for a in p for x in (sqlcmd(name) if a == "__SQLCMD__" else (a,))]
                  for p in probes]
    from .core import docker_exec

    # TWO consecutive successes, a second apart — not one.
    #
    # The official Postgres/MySQL entrypoints start a TEMPORARY server to run
    # initdb and the init scripts, shut it down, and only then start the real
    # one. A single `pg_isready` can land on that temporary server, so the probe
    # says "ready" and the socket vanishes moments later; the seed then dies with
    # `connection to server on socket "…/.s.PGSQL.5432" failed: No such file or
    # directory`. Observed exactly that on postgres:14 in a full gate run.
    def answers() -> str:
        if not readiness.port_up(port):
            return f"127.0.0.1:{port} refuses a TCP connect"
        for probe in probes:
            if not docker_exec(name, *probe, timeout=20).ok:
                continue  # this spelling is absent on this version — try the next
            time.sleep(1.0)
            if docker_exec(name, *probe, timeout=20).ok:
                return ""
        return f"no probe of {[p[0] for p in probes]} passed twice"

    # …and the RESULT is honoured. Ignoring it meant proceeding to seed a server
    # that never came up, which surfaced as a seed error blaming the SQL rather
    # than the bring-up — the same "ignored boolean" shape this gate exists to
    # catch elsewhere.
    why = readiness.ready(f"{engine}:{tag}", answers, READY_SECONDS.get(engine, 300.0), every=2.0)
    if why:
        state = docker("inspect", "-f", "{{.State.Status}}, exit {{.State.ExitCode}}, OOM-killed {{.State.OOMKilled}}", name).stdout.strip()
        last = " / ".join(docker("logs", "--tail", "5", name).out.splitlines())
        raise stand_health.BringUpError(f"never became ready: {why}; the container is {state}; its last lines: {last[-1500:]}")

    if engine == "mssql":
        docker("cp", str(ROOT / "dev/mssql/stand-init.sql"), f"{name}:/tmp/stand-init.sql")
        docker_exec(name, *sqlcmd(name), "-S", "localhost", "-U", "sa",
                    "-P", "Rivet_Passw0rd!", "-b", "-i", "/tmp/stand-init.sql")

    return scenarios.cfg("url", engine).replace("%PORT%", str(port))


def seed_engine(engine: str, tag: str, url: str) -> str:
    """Seed one engine through its own client inside the container; returns an error summary ("" when clean)."""
    from .core import docker_exec

    name = engine_container(engine, tag)
    seed = ROOT / scenarios.cfg("seed", engine)
    body = seed.read_text(encoding="utf-8")
    if engine in typed_seed.ENGINES:
        body += "".join("\n" + p.read_text() for p in typed_seed.probe_files(engine))
        body += "\n" + typed_seed.out_path(engine).read_text() + typed_seed.batch_end(engine)
    wide = ROOT / "seeds" / "wide_rows" / f"{engine}{seed.suffix}"
    body += "\n" + wide.read_text(encoding="utf-8") if wide.is_file() else ""
    lits = seed_charset.literals(body) if engine != "mongo" else []
    body += seed_charset.statements(engine, lits) if lits else ""

    if engine == "postgres":
        p = docker_exec(name, "psql", "-U", "rivet", "-d", "rivet", "-q",
                        "-v", "ON_ERROR_STOP=1", stdin=body, timeout=900)
    elif engine == "mysql":
        p = docker_exec(name, *mysql_client("rivet"), stdin=body, timeout=900)
    elif engine == "oracle":
        p = docker_exec(name, "sqlplus", "-s", "-L", "rivet/rivet@localhost/FREEPDB1",
                        stdin=body, timeout=900)
    elif engine == "mssql":
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "s.sql").write_text(body, encoding="utf-8")
            docker("cp", str(Path(tmp) / "s.sql"), f"{name}:/tmp/s.sql")
        p = docker_exec(name, *sqlcmd(name), "-S", "localhost", "-U", "sa", "-w", "2000",
                        "-P", "Rivet_Passw0rd!", "-d", "rivet", "-i", "/tmp/s.sql", timeout=900)
    else:
        p = docker_exec(name, "sh", "-c", 'cli=$(command -v mongosh || command -v mongo) && exec "$cli" --quiet', stdin=body, timeout=1800)

    hay = p.out.lower()
    hits = [ln for ln in p.out.splitlines() if "error" in ln.lower() or "msg " in ln.lower()][:3]
    if p.ok and not hits:
        return seed_charset.verify(engine, lits, p.out) if lits else ""
    return "; ".join(hits) or f"exit {p.returncode}"


def _wanted_versions(spec: str, engine: str) -> set[str] | None:
    """Tags this run wants for `engine`, or None when the whole grid runs."""
    for part in (p.strip() for p in spec.split(";") if p.strip()):
        name, _, tags = part.partition("=")
        if name.strip() == engine:
            return {t.strip() for t in tags.split(",") if t.strip()} or None
    return None


def _run_one_engine(led: Ledger, ns: argparse.Namespace, engine: str, cloud: bool = False) -> None:
    """One engine's whole leg: every gridded version brought up, seeded, and run
    through the scenarios, then torn down. Takes `led` so a parallel caller can
    hand it a BUFFERED sub-ledger (its output is flushed as one block afterwards)."""
    version_lines = [
        l for l in scenarios.cfg("versions", engine).splitlines() if len(l.split()) >= 3
    ]
    # --versions: narrow this RUN, never the declared grid (see the flag's help).
    want = _wanted_versions(getattr(ns, "versions", ""), engine)
    if want is not None:
        have = {l.split()[0] for l in version_lines}
        missing = sorted(want - have)
        if missing:
            # Loud, not a SKIP: a typo'd tag that silently ran nothing would be a
            # green leg over zero versions — the exact vacuous pass this gate exists
            # to refuse.
            led.failed(engine, "-", "versions", "-",
                       f"--versions named {', '.join(missing)} for {engine}, which the "
                       f"matrix does not list (it has: {', '.join(sorted(have))})")
            return
        dropped = len(version_lines) - len(want)
        version_lines = [l for l in version_lines if l.split()[0] in want]
        if dropped:
            led.add(engine, "-", "other-versions", "-", Status.SKIP,
                    f"--versions: {dropped} other {engine} version(s) not run this pass", cause=SkipCause.REDUCED)
    # --latest-only: keep just the last version of the family (the newest,
    # matrix.yaml lists them ascending). Cuts the dev-loop wall roughly in
    # proportion to the version count (postgres 4→1, mongo 5→1) while every
    # scenario × store × state cell still runs once.
    if ns.latest_only and version_lines:
        skipped = len(version_lines) - 1
        version_lines = version_lines[-1:]
        if skipped:
            led.add(engine, "-", "older-versions", "-", Status.SKIP,
                    f"--latest-only: {skipped} older {engine} version(s) not run", cause=SkipCause.REDUCED)
    cap = max(1, getattr(ns, "version_parallel", 1))
    if cap == 1 or len(version_lines) <= 1:
        for line in version_lines:
            _run_one_version(led, ns, engine, line, cloud)
        return
    # Versions of one family in parallel: each owns its own container name
    # (engine×tag) and its own port from matrix.yaml, so nothing is shared but the
    # state backend — which the gate races on DELIBERATELY. Output would interleave,
    # so each version runs into a BUFFERED sub-ledger, flushed in MATRIX order (not
    # completion order) after the join, exactly as `engine_loop` does for engines.
    workers = min(cap, len(version_lines))
    # Say the setting OUT LOUD, the way the engine matrix phase does. Without it
    # the only way to answer "is --version-parallel actually in force?" mid-run is
    # to read the driver's argv out of the process table — which cost three failed
    # attempts through three different broken readers on 2026-09-20. A run must be
    # able to explain its own concurrency from its own log.
    led.ok(
        f"{engine}: {len(version_lines)} versions, up to {workers} concurrent "
        f"(--version-parallel {cap})"
    )
    run_lanes(led, [(line, _timed(f"{engine} {line.split()[0]}: version-total",
                                  lambda sub, line=line: _run_one_version(sub, ns, engine, line, cloud)))
                    for line in version_lines], workers=workers)


def _run_one_version(led: Ledger, ns: argparse.Namespace, engine: str, line: str, cloud: bool = False) -> None:
    """One engine×version: brought up, seeded, run through the scenarios, torn down."""
    parts = line.split()
    tag, image, port = parts[0], parts[1], int(parts[2])
    led.phase(f"{engine} {tag} ({image})")
    from . import stand_memory
    url = ""
    with led.split(f"{engine} {tag}: bring-up"), stand_memory.admitted(engine, led.ok):
        try:
            url = bring_up(led, engine, tag, image, port)
        except stand_health.BringUpError as e:
            led.failed(engine, tag, "all", "-", f"{engine}:{tag} bring-up failed: {e}", f"not ready: {e}")
    if not url:
        return
    # The seed is idempotent (DROP TABLE IF EXISTS …), so a transient
    # failure is retried: a fresh container under load can drop the seed
    # connection mid-stream, and crying wolf on that is worse than a retry.
    err = ""
    with led.split(f"{engine} {tag}: seed"):
      for attempt in range(3):
        err = seed_engine(engine, tag, url)
        if not err:
            break
        # Back off between attempts. Without this the three retries fire
        # back-to-back and all land inside the SAME startup window, so a
        # race the retry exists to absorb is retried three times in the
        # few hundred ms during which it cannot possibly succeed — which
        # is how a transient became a FAIL.
        time.sleep(2.0 * (attempt + 1))
    if err:
        led.failed(engine, tag, "seed", "-", f"{engine}:{tag} seed had errors", err)
        return
    led.ok("seeded")
    (scenarios.run_cloud_scenarios if cloud else scenarios.run_scenarios)(led, engine, tag, url)
    if not ns.keep:
        docker("rm", "-fv", engine_container(engine, tag))


def _timed(span: str, fn: Callable[[Ledger], None]) -> Callable[[Ledger], None]:
    """`fn` with its wall-clock recorded as `span` on the ledger it runs into."""
    def run_timed(sub: Ledger) -> None:
        with sub.span(span):
            fn(sub)
    return run_timed


def run_concurrently(led: Ledger, title: str, stages: list[tuple[str, Callable[[Ledger], None]]]) -> None:
    """Run independent gate stages at once, each into a buffered sub-ledger flushed in list order."""
    led.phase(title)
    run_lanes(led, [(name, _timed(f"{name}: stage-total", fn)) for name, fn in stages])


def engine_loop(led: Ledger, ns: argparse.Namespace, cloud: bool = False) -> None:
    """Every engine×version of the grid through its scenarios, or through the ones that read BigQuery when `cloud`."""
    wanted = live_modules.engines_arg(ns.engines)
    engines = [e for e in scenarios.cfg("engines").split() if not wanted or e in wanted]
    cap = max(1, ns.engine_parallel)

    # Serial (unchanged behaviour) when asked or with nothing to overlap.
    if cap == 1 or len(engines) <= 1:
        for engine in engines:
            _run_one_engine(led, ns, engine, cloud)
        return

    # Parallel: each engine owns its own containers/ports; the scenarios race on
    # the shared state backend (a real concurrent-writer test). The big serial
    # cost — CDC capture-job waits — overlaps, so the wall drops toward the
    # slowest single engine. Output would interleave, so each engine runs into a
    # BUFFERED sub-ledger and its block is flushed IN ENGINE ORDER after the join.
    workers = min(cap, len(engines))
    led.phase(
        f"Engine matrix{' cloud' if cloud else ''} — {len(engines)} engines, up to {workers} concurrent "
        f"(wall ≈ slowest engine; scenarios race on the shared state backend)"
    )
    run_lanes(led, [(e, _timed(f"{e}: engine-total", lambda sub, e=e: _run_one_engine(sub, ns, e, cloud)))
                    for e in engines], workers=workers)


def _hold_gate_lock():
    """An exclusive lock on this tree's target dir for the whole run, or None if held."""
    import fcntl

    target_dir().mkdir(parents=True, exist_ok=True)
    fh = open(target_dir() / ".gate.lock", "w")
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        fh.close()
        return None
    return fh


def _warehouse_lines(ns: argparse.Namespace) -> list[str]:
    """Fill the BigQuery/GCS and Snowflake env (dev/pytools/warehouse_env.py): both on a release gate, else only a warehouse RIVET_WAREHOUSE_LIVE names; the lines saying which."""
    from .core import TAG_GATES
    from ..pytools import warehouse_env

    return warehouse_env.env_lines(gate_kind(ns) in TAG_GATES)


def apply_run_policy(ns: argparse.Namespace) -> list[str]:
    """What the run is decided by, from argv and the tree only: point every child at the tree's binary and set the bless modes; return the inherited names that refuse the run (set, none of them done)."""
    from .core import set_blessing, unlisted_env
    own = release_bin_env()
    refused = [k for k in unlisted_env() if os.environ[k] != own.get(k)]
    if os.environ.get("RIVET_BIN_OVERRIDE", own["RIVET_BIN_OVERRIDE"]) != own["RIVET_BIN_OVERRIDE"]:
        refused.append("RIVET_BIN_OVERRIDE")
    if refused:
        return sorted(refused)
    os.environ.update(own)
    set_blessing(local=ns.bless_local, cdc=ns.bless_cdc)
    return []


def main(argv: list[str] | None = None) -> int:
    if (argv if argv is not None else sys.argv[1:]) == ["--self-test"]:
        from ..pytools import evidence
        with tempfile.TemporaryDirectory() as d:
            evidence.LEDGER = Path(d, "last-green.yaml")  # fixture cells never reach the real ledger
            with cleared_rivet_env():
                return _all_self_tests()
    ns = parse_args(argv)
    if ns.list_stages:
        print("\n".join(stage_listing(ns)))
        return 0
    try:
        live_modules.engines_arg(ns.engines)
    except ValueError as e:
        print(e, file=sys.stderr)
        return 2
    refused = apply_run_policy(ns)
    if refused:
        print(f"RIVET_GATE_ENV_UNLISTED: {' '.join(refused)} in the shell. The gate takes its binary from the tree and its bless modes "
              "from argv, reads only the RIVET_* names in core.HARNESS_ENV and core.GRADING_KNOBS and refuses the NEXTEST_* names in core.NEXTEST_ENV "
              "(the gate runs nextest with retries 0 on the default profile); unset them and run again.",
              file=sys.stderr)
        return 2
    config = gate_config(ns)
    from . import stand_disk
    refused = stand_disk.start_refusal(stand_disk.free_gib(), island=ns.island, hosted=ns.hosted)
    if refused:
        print(refused, file=sys.stderr)
        return 3
    lock = _hold_gate_lock()
    if lock is None:
        print(f"another gate run holds {target_dir() / '.gate.lock'} — two runs in one tree clean "
              "and rebuild each other's binary; wait for it or stop it", file=sys.stderr)
        return 2
    from .core import set_cell_parallel
    set_cell_parallel(ns.cell_parallel)
    from . import stand_sweep
    for line in stand_sweep.sweep():
        print(f"  {line}")
    refused = readiness.preflight(halves=run_halves(ns), stack=run_stack(ns))
    if refused:
        print(refused, file=sys.stderr)
        return 3

    # A clean-tree run builds the binary itself; only --no-clean needs one up front.
    if ns.no_clean and (not rivet_bin().is_file() or not os.access(rivet_bin(), os.X_OK)):
        print(f"rivet binary not found at {rivet_bin()} (build --release, or point CARGO_TARGET_DIR at the tree's build)", file=sys.stderr)
        return 2
    if not have("duckdb"):
        print("the pinned duckdb package is not importable — run the gate through `uv run` (make does)", file=sys.stderr)
        return 2
    engines_wanted = live_modules.engines_arg(ns.engines)
    if (not engines_wanted or "postgres" in engines_wanted) and "psql" in find_keg_tools():
        print("the postgres cells shell to `psql` and none is on PATH or in a Homebrew keg (libpq) — install libpq "
              "and add its bin to PATH.",
              file=sys.stderr)
        return 2
    if (not engines_wanted or "mongo" in engines_wanted) and not run(["python3", "-c", "import pymongo"]).ok:
        exe = shutil.which("python3") or "python3"
        print(f"the mongo cells need pymongo but `{exe}` can't import it — `pip install pymongo`, "
              "or fix PATH (a login shell may shadow a pyenv shim with /usr/local/bin/python3).",
              file=sys.stderr)
        return 2

    for line in _warehouse_lines(ns):
        print(f"  {line}")

    stand = ask_stand(ns)
    if stand.refusal:
        print(stand.refusal, file=sys.stderr)
        return 3
    print(f"  {stand.line}")

    record_stage_runs(_gate_modules())
    from .core import tree_identity
    tree = tree_identity()
    led = Ledger()
    work = Path(tempfile.mkdtemp(prefix="rivet-oracle-"))
    os.environ["WORK"] = str(work)
    # Every live test this gate starts appends its rig oracle verdict here; verify_oracle_verdict_census grades it.
    os.environ["RIVET_ORACLE_LOG"] = str(work / "rivet-oracle.log")
    images_file = Path(ns.images_file) if ns.images_file else target_dir() / "release-oracle-images.json"
    images_file.unlink(missing_ok=True)
    stand_images.set_target(images_file)
    stand_images.record_to_target()
    try:
        from datetime import datetime, timezone

        led.phase(f"Rivet Release Oracle — {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}")

        # WHICH STATE BACKEND IS BEING GRADED, said out loud.
        #
        # `run()` merges os.environ into every cell's env, so one variable decides
        # the backend for the WHOLE gate — and until it was printed, nothing in a
        # green report told you which one. That matters: a SQLite pass does not
        # cover Postgres, and the two have diverged before (shape tracking never
        # worked on Postgres at all). Grading both is two passes, deliberately,
        # rather than a subset of cells quietly touching the other backend.
        state_url = ns.state_url or os.environ.get("RIVET_GATE_STATE_URL", "")
        # One state DB per gate run (RIVET_GATE_SHARED_STATE=1 keeps the shared one): a build
        # that bumps the state schema must not migrate the stand DB other branches still open.
        if state_url and os.environ.get("RIVET_GATE_SHARED_STATE") != "1":
            from .core import isolate_state_db
            own = isolate_state_db(state_url, f"{os.getpid()}")
            if own is None:
                led.failed("-", "-", "state-isolation", "-",
                           f"could not create a per-run state DB beside {state_url.split('@')[-1]}")
            else:
                state_url = own
                for var in ("RIVET_GATE_STATE_URL", "RIVET_CDC_STATE_URL",
                            "RIVET_CONC_STATE_URL", "RIVET_TEST_STATE_URL"):
                    os.environ[var] = own
                import urllib.parse as _up
                t = _up.urlsplit(own)
                os.environ["RIVET_TEST_STATE_TOXI_URL"] = _up.urlunsplit(
                    (t.scheme, f"{t.username}:{t.password}@127.0.0.1:15433", t.path, "", ""))
                print(f"  per-run state DB: {t.path.lstrip('/')} (dropped at exit)")
        # RIVET_STATE_URL reaches the cells the gate spawns itself; RIVET_GATE_STATE_URL is
        # how the Rust harness learns the backend under test and re-adds it to every rivet
        # it spawns (it strips the shell's RIVET_* first). Both say the same thing.
        if state_url:
            os.environ["RIVET_STATE_URL"] = state_url
            os.environ["RIVET_GATE_STATE_URL"] = state_url
            backend = f"POSTGRES ({state_url.split('@')[-1]})"
        else:
            os.environ.pop("RIVET_STATE_URL", None)
            os.environ.pop("RIVET_GATE_STATE_URL", None)
            backend = "SQLITE (a .rivet_state.db beside each config — the default)"
        print(f"  state backend under test: {backend}")
        print("  a pass grades ONE backend; --state-url runs the same cells against the other")
        # The Rig cells are graded by parsing nextest; a parser that reads `FAIL + LEAK`
        # as a pass turns red tests green, so it is checked before anything is graded.
        verify_nextest_grading(led)

        # WHETHER THE RELEASE IS BEING GRADED AGAINST THE PREVIOUS ONE, said out
        # loud — for the same reason the state backend is. The stages read this
        # from the environment (that is how every gate-wide knob reaches them and
        # how `run()` passes it to children), so argv and env are one switch.
        #
        # Both this banner and the closing line come from ONE pure function keyed
        # on the BASELINE, never on the flag alone: the flag does not decide (see
        # `regression.prev_release_banner`).
        regression.set_without_prev_release_comparison(ns.without_prev_release_comparison)
        scenarios.set_without_replica_topologies(ns.without_replica_topologies)
        if ns.without_replica_topologies:
            print("  replica topologies: GIVEN UP by --without-replica-topologies — a down stand "
                  "records SKIP; this run cannot support a tag")
        banner, footer = regression.prev_release_banner(
            regression.prev_binary(), ns.without_prev_release_comparison)
        for line in banner:
            print(line)

        dog = readiness.watchdog(state_url, needed=stand.containers).start()
        built: dict = {}
        run_stages(led, build_stages(ns, built))
        if not ns.no_clean and not built.get("ok"):
            return 1
        version = rivet("--version").stdout.splitlines()
        print(f"  rivet: {rivet_bin()} ({version[0] if version else 'unknown'})")
        if not binary_is_tree(binary_stamp(), tree[0]):
            led.failed("-", "-", "binary_identity", "-",
                       f"binary identity: {rivet_bin()} reports {version[0] if version else 'no version'}, "
                       f"not the tree's commit {tree[0][:9]} — the gate would grade another binary")
            return 1
        table = gate_stages(ns)
        ran = selected_stages(ns, table)
        run_stages(led, ran)
        kept = GATE_FAILURES / f"rivet-oracle-{os.getpid()}.log"
        if (work / "rivet-oracle.log").is_file():
            keep_failure_log(work / "rivet-oracle.log", kept.name)
        if not ns.island:
            skip_census.verify_oracle_verdict_census(led, kept, may_be_empty=not runs_live_modules(ns))
            live_modules.verify_registry_covered(led)
            verify_seeded_recall(led, ns.with_seeded_recall, ns.half)
        elif island_runs(ns, SEEDED_SHARE):
            verify_seeded_platform_rows(led)
        verify_no_invariant_violations(led)
        # Only a FULL run can say a known red no longer fires, and only one writes a verdict line.
        full = not (ns.engines or ns.versions or ns.no_cloud or ns.latest_only)
        island = island_functions(table)
        if full and (ns.half or ns.island_share):
            led.skipped("-", "harness", "known_red_and_matrix_close", "-",
                        f"known-red and matrix-row closing: the {ns.half or ns.island_share} {'half' if ns.half else 'share of the island'} cannot see the rest's cells; graded on a whole run",
                        cause=SkipCause.DESIGN)
        elif full:
            led.close_known_red(known_red.ISLAND if ns.island else known_red.GATE, island_keys(table))
            # A bless run returns before most stages on purpose (run_scenarios), so it cannot grade the matrix.
            if not (ns.bless_local or ns.bless_cdc):
                led.close_matrix_rows(owned=(lambda fn: fn in island) if ns.island else (lambda fn: fn not in island))
        led.stand_invalid = dog.stop()
        gate = gate_kind(ns, config)
        rc = led.report(full=full and not (ns.bless_local or ns.bless_cdc), gate=gate, tree=tree, config=config, shard=ns.live_shard, stages=run_plan(ns))
        if gate == ISLAND_GATE:
            print("  island record only: a tag also needs a green `make release-oracle-full` of this commit.")
        elif not ns.island:
            print("  the measured island is not part of this gate: a tag also needs a green `make release-oracle-island` of this commit.")
        # A run that graded nothing against the previous release has to say so
        # AFTER the verdict, where the reader's eye lands: `RELEASE-READY` is
        # derived from the rows and is literally true ("every non-skipped cell is
        # green"), which is exactly the sentence 0.24.4 shipped under. The
        # condition is the BASELINE, not the flag — a run that carried a baseline
        # compared against it and must not be told it did not.
        if footer:
            print(footer)
        return rc
    finally:
        stand_images.record_to_target()
        if not ns.keep:
            remove_engine_containers()
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
