"""The journeys through trouble: an interrupted chunked run, reconcile and repair, damaged files, a state moved to PostgreSQL, and a state another release or process holds."""

from __future__ import annotations

import collections
import io
import itertools
import json
import os
import random
import re
import shutil
import signal
import sqlite3
import subprocess
import time
from contextlib import closing
from pathlib import Path

from dev.pytools import registry
from dev.release_oracle.core import docker_exec

from .stand import GCS, Postgres, parquet_rows
from .walk import UNPRIVILEGED, Walk

UNFINISHED = "RIVET_STATE_CHUNK_RUN_UNFINISHED"


def interrupted(w: Walk) -> None:
    """A chunked run killed in the middle: the refusals around it, `--resume`, reconcile and repair, and each way to break what it wrote."""
    t = w.table("t", 2000)
    name = w.engine.export(t)
    of = f"-c rivet.yaml --export {name}"
    w.init(t, "--mode chunked")
    w.edit(r"^( +)chunk_by_key: \w+.*$", rf"\1chunk_column: {'ID' if w.engine.upper else 'id'}")
    w.edit(r"chunk_size: \d+", "chunk_size: 200")
    if "chunk_checkpoint: true" not in re.sub(r"#.*", "", w.config()):
        w.edit(r"^( +)chunk_size: 200", r"\1chunk_size: 200\n\1chunk_checkpoint: true")
    good = w.config()
    w.slow(400, 100)
    w.part = "breakage"
    w.cli(f"repair {of}", want=(1, 5), why="nothing was exported yet")
    w.kill_mid("run -c slow.yaml", 2)
    for verb in (f"state chunks {of}", "state files -c rivet.yaml", "state progression -c rivet.yaml", "state runs -c rivet.yaml --running"):
        w.cli(verb)
    w.check("the killed run shows as running", name in w.out, w.out[-300:])
    w.cli(f"repair {of}", want=5, code=UNFINISHED, why="the export is not finished")
    w.cli("validate -c rivet.yaml", want=(1, 3), why="the run was cut off")
    w.edit(r"chunk_size: 200", "chunk_size: 300")
    for why in ("another chunk_size", "the refusal repeats"):
        w.cli(f"run {of} --resume", want=5, code="RIVET_STATE_CHUNK_PLAN_CHANGED", why=why)
    w.write(good)
    w.edit(r"chunk_checkpoint: true", "chunk_checkpoint: false")
    w.cli("run -c rivet.yaml", want=5, code="RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH", why="the checkpoint was switched off")
    w.write(good)
    beside = w.start("run -c slow.yaml --resume")
    time.sleep(1.5)
    w.cli("--lock-wait 0 run -c rivet.yaml", want=2, code="RIVET_STATE_RUN_IN_PROGRESS", why="a run is under way")
    w.check("the other run was alive at the refusal", beside.poll() is None)
    beside.kill()
    beside.wait()
    w.part = "happy path"
    w.cli(f"run {of} --resume", why="the rest of it")
    w.same("after --resume the files hold the source once", w.files(w.parts()), w.source(t))
    w.cli(f"validate {of}")
    w.cli("state runs -c rivet.yaml --running")
    w.check("no run shows as running", name not in w.out, w.out[-300:])
    w.cli(f"reconcile {of}")
    w.part = "repeat"
    w.cli(f"run {of} --resume", want=5, code="RIVET_DEST_ALREADY_COMPLETE", why="the export is complete")
    reconcile_and_repair(w, t, of)
    damaged_files(w, t, of)
    stuck(w, t, of)


def reconcile_and_repair(w: Walk, t: str, of: str) -> None:
    """Rows deleted at the source: reconcile reports them, a repair that dies is repeated, and all agree again."""
    w.part = "reconcile and repair"
    w.engine.sql(f"DELETE FROM {t} WHERE id BETWEEN 411 AND 420;")
    w.cli(f"reconcile {of}", want=3, why="10 rows were deleted at the source")
    w.cli(f"reconcile {of} --format json --output reconcile.json", want=3)
    before, repair = set(w.all_parts()), f"repair {of} --report reconcile.json"
    w.cli(repair)
    w.check("a repair without --execute writes nothing", set(w.all_parts()) == before)
    w.cli(f"repair {of}", why="without a report")
    w.cli(f"{repair} --execute", want=None, env={"RIVET_TEST_PANIC_AT": "after_file_write"}, why="the repair dies after it wrote a file")
    w.check("the repair died", w.rc != 0, w.rc)
    w.cli(f"validate {of}", want=None, why="right after the death")
    w.cli(f"{repair} --execute", why="again")
    w.same("after the repair the files hold the source", w.files(w.latest()), w.source(t))
    w.cli(f"reconcile {of}", why="after the repair")
    w.cli(f"validate {of}", why="after the repair")
    w.cli("state progression -c rivet.yaml")


def damaged_files(w: Walk, t: str, of: str) -> None:
    """Each way a delivered file goes bad: cut short, one byte changed, replaced, removed; then the manifest."""
    w.part = "breakage: files"
    parts = w.latest()
    part, other = Path(parts[1]), Path(parts[2])
    whole = part.read_bytes()
    flipped = bytearray(whole)
    flipped[len(whole) // 3] ^= 0xFF
    for body, why in ((whole[: len(whole) // 2], "a file is cut short"), (bytes(flipped), "one byte changed, the size did not"), (other.read_bytes(), "a file is replaced by its neighbour")):
        part.write_bytes(body)
        w.cli(f"validate {of}", want=3, code="RIVET_VERIFY_", why=why)
    part.unlink()
    w.cli(f"validate {of}", want=3, code="RIVET_VERIFY_", why="a file is gone")
    w.cli(f"run {of} --resume", why="a finished file is gone: its rows are read again")
    w.same("after the gone file was read again the files hold the source", w.files(w.latest()), w.source(t))
    w.cli(f"validate {of}", why="the rows are back")
    manifest = part.parent / "manifest.json"
    text = manifest.read_text(encoding="utf-8")
    manifest.write_text(text[: len(text) // 2], encoding="utf-8")
    w.cli(f"validate {of}", want=3, why="the manifest is cut short")
    manifest.unlink()
    w.cli(f"repair {of} --report reconcile.json --execute", want=1, code="RIVET_DEST_MANIFEST_MISSING", why="the manifest is gone")
    w.cli(f"validate {of}", want=(1, 3), why="the manifest is gone")
    w.cli("run -c rivet.yaml --validate", why="the way out: a new run")
    w.cli(f"validate {of}", why="after the new run")
    w.same("the new run holds the source", w.files(w.latest()), w.source(t))


def stuck(w: Walk, t: str, of: str) -> None:
    """An unreadable folder, a run row nobody finishes, SIGTERM, and a folder another export filled."""
    run_it = "run -c rivet.yaml --validate"
    w.part = "breakage: the folder"
    folder = Path(w.latest()[0]).parent
    shutil.rmtree(w.dir / "output")
    w.cli(f"state reset {of}")
    w.kill_mid("run -c slow.yaml", 2)
    os.chmod(folder, 0o333)
    w.cli(f"run {of} --resume", want=(1, 2), code="RIVET_DEST_PREFIX_UNLISTABLE", under=UNPRIVILEGED, why="the folder cannot be read")
    os.chmod(folder, 0o755)
    w.cli("state reset-chunks -c rivet.yaml --stuck-checkpoints", why="the way out: drop the chunks")
    w.cli(run_it, why="after reset-chunks")
    w.same("the run after reset-chunks holds the source", w.files(w.latest()), w.source(t))
    w.cli(f"validate {of}")
    w.part = "breakage: a run nobody finishes"
    w.kill_mid("run -c slow.yaml", 2)
    w.cli(f"state reset-chunks {of}")
    w.cli("state runs -c rivet.yaml --running --json")
    ids = [r["run_id"] for r in json.loads(w.out)] if w.rc == 0 else []
    w.check("the run row is there", ids, w.out[:300])
    for i in ids:
        w.cli(f"state finish-run -c rivet.yaml --run-id {i}", label="state finish-run -c rivet.yaml --run-id ID")
    w.cli("state runs -c rivet.yaml --running --json", why="after finish-run")
    w.check("no run row is left", w.out.strip() == "[]", w.out[:300])
    w.cli(run_it, why="after finish-run")
    w.same("the run after finish-run holds the source", w.files(w.latest()), w.source(t))
    w.part = "breakage: SIGTERM"
    w.check("SIGTERM leaves no exit 0", w.kill_mid("run -c slow.yaml", 2, signal.SIGTERM) != 0)
    w.cli(run_it, why="after SIGTERM")
    w.same("the run after SIGTERM holds the source", w.files(w.latest()), w.source(t))
    w.part = "breakage: another export's folder"
    w.edit(rf"name: {w.engine.export(t)}\b", "name: another_export")
    w.cli("run -c rivet.yaml --resume", want=5, why="another export finished in the folder")
    (folder / "_SUCCESS").unlink()
    w.cli("run -c rivet.yaml --resume", want=5, code="RIVET_DEST_PREFIX_FOREIGN_EXPORT", why="another export's folder without _SUCCESS")


def interrupted_keyset(w: Walk) -> None:
    """The chunked config as `init` writes it, killed in the middle and simply run again."""
    t = w.table("t", 2000)
    w.init(t, "--mode chunked")
    w.edit(r"chunk_size: \d+", "chunk_size: 200")
    w.slow(400, 100)
    w.kill_mid("run -c slow.yaml", 3)
    w.cli("run -c rivet.yaml --validate", why="simply again")
    w.same("the files hold the source once", w.files(w.parts()), w.source(t))
    w.cli("validate -c rivet.yaml")
    w.cli(f"reconcile -c rivet.yaml --export {w.engine.export(t)}", want=None, why="reconcile on a keyset export")


def interrupted_collection(w: Walk) -> None:
    """A MongoDB run killed in the middle and simply run again."""
    t = w.table("t", 2000)
    w.init(t)
    w.slow(400, 200)
    w.edit(r"(  type: mongo\n)", r"\1  mongo: { page_size: 200 }\n", "slow.yaml", "page_size: 200")
    w.kill_mid("run -c slow.yaml", 1)
    w.cli("run -c rivet.yaml --validate", why="simply again")
    w.same("manifest.json holds the source", w.files(w.latest()), w.source(t))
    w.cli("validate -c rivet.yaml")


def column_ranges(body: bytes) -> list[tuple[int, int, str]]:
    """(first byte, end, column) of each column chunk of a parquet file of one row group."""
    import pyarrow.parquet as pq

    g = pq.ParquetFile(io.BytesIO(body)).metadata.row_group(0)
    chunks = [g.column(i) for i in range(g.num_columns)]
    return [(start := c.dictionary_page_offset or c.data_page_offset, start + c.total_compressed_size, c.path_in_schema) for c in chunks]


def one_byte(w: Walk) -> None:
    """One bit changed in a delivered file, at many places: `validate` must see every change that alters the data, and never crash."""
    t = w.table("t", 200)
    w.init(t)
    w.cli("run -c rivet.yaml --validate")
    w.part = "breakage: one byte"
    part = Path(w.latest()[0])
    whole, good = part.read_bytes(), parquet_rows([str(part)], w.documents)
    where, seen, crash = column_ranges(whole), collections.Counter(), ""
    for at in [*sorted(random.Random(1).sample(range(4, len(whole) - 8), 60)), *range(len(whole) - 700, len(whole) - 8, 35)]:
        body = bytearray(whole)
        body[at] ^= 1
        part.write_bytes(bytes(body))
        p = subprocess.run([str(w.rivet), "validate", "-c", "rivet.yaml"], cwd=w.dir, env=w.env, capture_output=True, text=True, check=False, timeout=60)
        try:
            effect = "" if parquet_rows([str(part)], w.documents) == good else "other data"
        except Exception:  # noqa: BLE001
            effect = "unreadable"
        if p.returncode == 0 and effect:
            seen[f"{next((n for a, z, n in where if a <= at < z), 'metadata')}: {effect}"] += 1
        if p.returncode == 101:
            crash = p.stderr[-300:]
    part.write_bytes(whole)
    w.check("validate sees every change of the data", not seen, dict(seen))
    w.check("validate does not crash on a damaged file", not crash, crash)
    w.cli("validate -c rivet.yaml", why="the file is back")


def one_byte_in_the_bucket(w: Walk) -> None:
    """The same in the bucket, where the store itself gives the checksum."""
    t = w.table("t", 200)
    w.init(t, "--gcs-bucket operator-walk")
    w.fake_bucket()
    w.cli("run -c rivet.yaml --validate")
    w.part = "breakage: one byte"
    part = next(o for o in GCS.names(w.prefix) if o.endswith(".parquet"))
    whole = GCS.get(part)
    end = next(z for _, z, n in column_ranges(whole) if n == "_rivet_row_hash")
    body = bytearray(whole)
    body[end - 40] ^= 1
    GCS.put(part, bytes(body))
    w.cli("validate -c rivet.yaml", want=3, code="RIVET_VERIFY_", why="one byte of _rivet_row_hash changed")
    GCS.put(part, whole)
    w.cli("validate -c rivet.yaml", why="the file is back")


def state_copy(w: Walk) -> None:
    """The SQLite state copied to PostgreSQL, the next run from there, and a second copy refused."""
    entry, db = registry.stand_entries()["postgres-state"], f"{w.short}_{w.engine.name}"

    def on_server(sql: str) -> None:
        """One statement on the state server."""
        p = docker_exec(registry.stand_source("postgres-state")["container"], "psql", "-U", "rivet", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-qc", sql)
        if not p.ok:
            raise RuntimeError(p.why)

    t, more = w.table("t", 500), 550 if w.documents else 50
    w.init(t, "" if w.documents else "--mode incremental")
    w.cli("run -c rivet.yaml --validate")
    w.cli("state vacuum -c rivet.yaml")
    on_server(Postgres().statement("drop state database", db=db))
    on_server(Postgres().statement("state database", db=db))
    try:
        url = registry.url_of(entry).rsplit("/", 1)[0] + f"/{db}"
        before, moved = w.state_dump(), {"RIVET_STATE_URL": url}
        w.cli(f"state copy -c rivet.yaml --to {url}")
        w.check("the SQLite state did not change", w.state_dump() == before)
        w.cli("state show -c rivet.yaml", env=moved)
        files = set(w.all_parts())
        w.engine.insert(t, 501, 550)
        w.cli("run -c rivet.yaml --validate", env=moved)
        new = w.files([p for p in w.all_parts() if p not in files])
        w.check("the run on PostgreSQL goes on from the cursor" if not w.documents else "the run on PostgreSQL takes the whole collection", len(new) == more, len(new))
        w.part = "breakage"
        for why in ("the target holds a state", "the refusal repeats"):
            w.cli(f"state copy -c rivet.yaml --to {url}", want=5, code="RIVET_STATE_COPY_TARGET_NOT_EMPTY", why=why)
        w.cli("run -c rivet.yaml --validate", want=(1, 2), env={"RIVET_STATE_URL": re.sub(r"127\.0\.0\.1:\d+", "127.0.0.1:1", url)}, why="the state server does not answer")
        w.cli("run -c rivet.yaml --validate", env=moved)
        if not w.documents:
            w.same("all files hold the source", w.files(w.all_parts()), w.source(t))
    finally:
        on_server(Postgres().statement("drop state database", db=db))


def state_refusals(w: Walk) -> None:
    """A state from a newer release, a damaged one, and a reset that waits for a run."""
    t, state = w.table("t", 300), w.state
    name, run_it = w.engine.export(t), "run -c rivet.yaml --validate"
    w.init(t, "" if w.documents else "--mode incremental")
    w.cli(run_it)
    w.part = "breakage"
    good = state.read_bytes()
    with closing(sqlite3.connect(state)) as c:
        c.execute("UPDATE schema_version SET version=version+1 WHERE version=(SELECT max(version) FROM schema_version)")
        c.commit()
    files = set(w.all_parts())
    for verb, why in (("run", "the state is newer than rivet"), ("run", "the refusal repeats"), ("state show", "the state is newer than rivet")):
        w.cli(f"{verb} -c rivet.yaml", want=5, code="RIVET_STATE_SCHEMA_NEWER", why=why)
    w.check("nothing was exported", set(w.all_parts()) == files)
    state.write_bytes(good)
    w.cli(run_it, why="the state is back")
    good = state.read_bytes()
    state.write_bytes(b"garbage" * 1000)
    w.cli("run -c rivet.yaml", want=(1, 3, 5), why="the state file is damaged")
    w.check("the damaged file is not overwritten", state.read_bytes()[:7] == b"garbage")
    state.write_bytes(good)
    w.cli(run_it, why="the state file is back")
    w.engine.insert(t, 301, 340)
    w.slow(1500, 25 if w.documents else 5)
    if w.documents:
        w.edit(r"(  type: mongo\n)", r"\1  mongo: { page_size: 25 }\n", "slow.yaml", "page_size: 25")
    beside = w.start("run -c slow.yaml")
    time.sleep(2.5)
    w.cli(f"--lock-wait 1 state reset -c rivet.yaml --export {name}", want=2, code="RIVET_STATE_LOCK_TIMEOUT", why="1 s was not enough")
    w.check("the other run was alive", beside.poll() is None)
    w.cli(f"--lock-wait 240 state reset -c rivet.yaml --export {name}", why="a longer wait")
    beside.wait(120)
    w.cli(run_it, why="after the reset")


def state_upgrade(w: Walk) -> None:
    """A state an older release wrote: no right to migrate, no room for the copy, another process inside, and the cursor after it all."""
    if w.older is None:
        raise RuntimeError("no older release: `make release-oracle-prev-bin` downloads it as RIVET_LEASE_CARRIER_BIN")
    t, state = w.table("t", 300), w.state
    init = ["init", "--source-env", "DATABASE_URL", "--table", t, *([] if w.documents else ["--mode", "incremental"]), "-o", "rivet.yaml"]
    for args in (init, ["run", "-c", "rivet.yaml", "--validate"]):
        p = subprocess.run([str(w.older), *args], cwd=w.dir, env=w.env, capture_output=True, text=True, check=False, timeout=300)
        w.check(f"the older release: {args[0]}", p.returncode == 0, p.stderr[-300:])
    old = state.read_bytes()
    w.part = "breakage"
    os.chmod(w.dir, 0o555)
    w.cli("run -c rivet.yaml", want=(1, 2), under=UNPRIVILEGED, why="the state's folder is read-only")
    os.chmod(w.dir, 0o755)
    w.check("the state is as it was", state.read_bytes() == old)
    limited = ["bash", "-c", f"trap '' XFSZ; ulimit -f {len(old) // 2048}; exec \"$0\" \"$@\""]
    w.cli("run -c rivet.yaml", want=(1, 2), code="RIVET_STATE_BACKUP_FAILED", under=limited, why="no room for the copy before the migration")
    w.check("the state is as it was, without room", state.read_bytes() == old)
    with closing(sqlite3.connect(state, isolation_level=None)) as c:
        c.execute("BEGIN IMMEDIATE")
        w.cli("run -c rivet.yaml", want=2, code="RIVET_STATE_MIGRATION_LOCKED", why="another process holds the migration")
        c.execute("ROLLBACK")
    w.part = "happy path"
    w.engine.insert(t, 301, 310)
    files = set(w.all_parts())
    w.cli("run -c rivet.yaml --validate", why="the way out: again")
    if not w.documents:
        new = w.files([p for p in w.all_parts() if p not in files])
        w.check("the cursor came through the migration: the 10 new rows", len(new) == 10, len(new))


def unloaded_runs(w: Walk) -> None:
    """The runs a release left unloaded before the upgrade: this binary loads them at once or after a run of its own, and goes on. An older release that could not load the shape is passed over."""
    releases = {"an older release": w.older, "the previous release": w.previous}
    if None in releases.values():
        raise RuntimeError("`make release-oracle-prev-bin` downloads both releases: RIVET_LEASE_CARRIER_BIN and RIVET_PREV_RELEASE_BIN")
    shapes = {"full": "--mode full", "incremental": "--mode incremental", "keyset_incremental": "--mode chunked"}
    if w.cdc or w.mongo:
        shapes = {"cdc": "--mode cdc"} if w.cdc else {"full": "--mode full"}
    db, home = w.database(), w.dir
    for i, (shape, (whose, release), own_run) in enumerate(itertools.product(shapes, releases.items(), (False, True))):
        w.part = f"{shape}, {whose}, {'a run' if own_run else 'the load'} first"
        t, w.dir = w.table(f"t{i}", 60), home / str(i)
        w.dir.mkdir()
        with w.on(release):
            w.init_load(t, db, shapes[shape])
            if release == w.older and not re.search("^load:", w.config(), re.MULTILINE):
                continue
            if shape == "keyset_incremental":
                w.edit(r"^( +)mode: chunked$", r"\1mode: chunked\n\1keyset_incremental: true")
            for k in (1001, 1011):
                w.cli("run -c rivet.yaml", why=f"before batch {k}, not loaded")
                w.engine.insert(t, k, k + 9, w.cdc)
                if w.cdc:
                    w.engine.settle()
            if not own_run:
                w.cli("run -c rivet.yaml", why="the last one before the upgrade")
        loaded = w.loaded if not w.cdc else lambda d, n: w.loaded(d, w.engine.loaded(n))
        for why in ("the upgrade", "the cycle after it"):
            if own_run or why != "the upgrade":
                w.cli("run -c rivet.yaml", why=why)
            w.cli("load -c rivet.yaml", why=why)
            if w.rc == 0:
                w.same(f"{why}: ClickHouse holds the source", loaded(db, w.engine.export(t)), w.source(t))
            if why == "the upgrade":
                w.engine.insert(t, 1021, 1030, w.cdc)
                if w.cdc:
                    w.engine.settle()


def state_locked(w: Walk) -> None:
    """A state of this very version whose write lock another process holds past the wait."""
    t = w.table("t", 60)
    w.init(t)
    w.cli("run -c rivet.yaml --validate")
    w.part = "breakage"
    with closing(sqlite3.connect(w.state, isolation_level=None)) as c:
        c.execute("BEGIN IMMEDIATE")
        w.cli("run -c rivet.yaml", want=2, why="another process holds the state file")
        c.execute("ROLLBACK")
    w.cli("run -c rivet.yaml --validate", why="the way out: again")
    w.same("the files of the last run hold the source", w.files(w.latest()), w.source(t))
