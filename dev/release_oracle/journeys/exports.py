"""The journeys of a batch export: quickstart, readiness, observing, incremental runs, plan and apply, reading the files, a scheduler, types, the binary's own help."""

from __future__ import annotations

import datetime
import json
import os
import re
import shutil
import sys
import time
from urllib.parse import urlsplit

from dev.release_oracle.core import ROOT, run

from .stand import Rows
from .walk import UNPRIVILEGED, Walk

CLOSED = re.compile(r"127\.0\.0\.1:\d+")


def parses(text: str) -> bool:
    """Whether `text` is one JSON value."""
    try:
        json.loads(text)
    except ValueError:
        return False
    return True


def quickstart(w: Walk) -> None:
    """init, run, run again, and an `init` over an existing config."""
    t = w.table("t", 1000)
    w.init(t)
    w.cli("run -c rivet.yaml --validate")
    w.same("the files hold the source", w.files(w.parts()), w.source(t))
    w.part = "repeat"
    w.cli("run -c rivet.yaml --validate", why="a second full run")
    w.same("the newest manifest holds the source once", w.files(w.latest()), w.source(t))
    w.part = "breakage"
    before = w.config()
    again = f"init --source-env DATABASE_URL --table {t} -o rivet.yaml"
    w.cli(again, want=5, code="RIVET_INIT_CONFIG_EXISTS")
    w.cli(again, want=5, code="RIVET_INIT_CONFIG_EXISTS", why="the refusal repeats")
    w.check("the config that exists is untouched", w.config() == before)
    w.init(t, config="other.yaml")
    w.cli("run -c other.yaml --validate", why="the way out: another path")


def readiness(w: Walk) -> None:
    """doctor, check, a reconciled run, then a missing table, a dead host, a closed port, a wrong password and a missing bucket."""
    t = w.table("t", 1000)
    w.init(t)
    w.cli("doctor -c rivet.yaml")
    w.cli("check -c rivet.yaml")
    w.cli("run -c rivet.yaml --validate --reconcile")
    w.check("the summary says MATCH", "MATCH" in w.said, w.error)
    w.same("the files hold the source", w.files(w.parts()), w.source(t))
    w.part = "breakage"
    good, name = w.config(), w.engine.export(t)
    w.write(good.replace(name, "ow_absent").replace(t, "ow_absent"), "missing.yaml")
    code = "RIVET_SOURCE_COLLECTION_NOT_FOUND" if w.mongo else "RIVET_SOURCE_TABLE_NOT_FOUND"
    for verb in ("check", "run"):
        w.cli(f"{verb} -c missing.yaml", want=1, code=code, why="no such table")
    url = w.env["DATABASE_URL"]
    w.write(re.sub(r"^(  url_env: .*)$", r"\1\n  tls: { mode: require }", good, flags=re.MULTILINE), "tls.yaml")
    w.cli("run -c tls.yaml", want=2, code="RIVET_SOURCE_CONNECT_FAILED", env={"DATABASE_URL": url.replace("127.0.0.1", "no-such-host.invalid")}, why="the host does not resolve")
    for verb in ("doctor", "check", "run"):
        w.cli(f"{verb} -c rivet.yaml", want=2 if verb == "run" else (1, 2), env={"DATABASE_URL": CLOSED.sub("127.0.0.1:1", url)}, why="the port is closed")
    if password := w.engine.password:
        w.cli("run -c rivet.yaml", want=1, env={"DATABASE_URL": url.replace(f":{password}@", ":wrong@")}, why="a wrong password")
    w.init(t, "--gcs-bucket ow-no-such-bucket", "gcs.yaml")
    w.fake_bucket("gcs.yaml")
    w.cli("run -c gcs.yaml", want=1, code="RIVET_DEST_CONTAINER_NOT_FOUND", why="no such bucket")
    w.cli("doctor -c gcs.yaml", want=1, why="no such bucket")
    w.cli("run -c rivet.yaml --validate --reconcile", why="all repaired")


def observe(w: Walk) -> None:
    """The commands that only read the state: they name the run and its files and change nothing."""
    t = w.table("t", 500)
    name = w.engine.export(t)
    w.init(t)
    w.cli("run -c rivet.yaml --validate")
    before, files = w.state_dump(), {os.path.basename(p) for p in w.parts()}
    w.cli("state show -c rivet.yaml")
    w.cli("metrics -c rivet.yaml --last 10")
    w.check("metrics shows the run and its 500 rows", name in w.out and "500" in w.out, w.out[-300:])
    w.cli("state files -c rivet.yaml")
    w.check("state files names the real files", files and all(f in w.out for f in files), w.out[-300:])
    w.cli("state files -c rivet.yaml --json")
    w.check("state files --json lists them", parses(w.out) and len(json.loads(w.out)) == len(files), w.out[-300:])
    w.cli(f"journal -c rivet.yaml --export {name}")
    w.check("the journal names the export", name in w.out, w.out[:200])
    w.cli("state progression -c rivet.yaml")
    w.cli("state runs -c rivet.yaml")
    w.check("reading changed no state", w.state_dump() == before)
    w.part = "breakage"
    w.cli("journal -c rivet.yaml --export absent", want=None, why="no such export")
    w.cli("run -c rivet.yaml -e absent", want=1, why="no such export")
    w.cli("state show -c absent.yaml", want=1, why="no such config")


def fresh(w: Walk, before: set[str]) -> list[str]:
    """The files written since `before`."""
    return [p for p in w.all_parts() if p not in before]


def incremental(w: Walk) -> None:
    """Incremental runs through an edited query, a changed cursor, a read-only state, a crash, a reset beside a run and a drifted schema."""
    t = w.table("t", 1000)
    name, run_it = w.engine.export(t), "run -c rivet.yaml --validate"
    w.init(t, "--mode incremental")
    w.cli("run -c rivet.yaml --validate --reconcile")
    w.same("the first run holds the source", w.files(w.all_parts()), w.source(t))
    before = set(w.all_parts())
    w.engine.insert(t, 1001, 1100)
    w.cli(run_it)
    w.check("the second run took the 100 new rows", len(w.files(fresh(w, before))) == 100, len(w.files(fresh(w, before))))
    w.same("all files hold the source", w.files(w.all_parts()), w.source(t))
    w.part = "repeat"
    w.cli(run_it, why="nothing is new")
    w.same("an empty run adds nothing", w.files(w.all_parts()), w.source(t))
    w.part = "happy path"
    w.edit(r"^(\s+FROM .*)$", r"\1 WHERE 1=1")
    w.cli(run_it, want=5, code="RIVET_STATE_CURSOR_STREAM_MISMATCH", why="the query was edited")
    w.cli(run_it, want=5, code="RIVET_STATE_CURSOR_STREAM_MISMATCH", why="the refusal repeats")
    w.cli(f"state accept -c rivet.yaml --export {name}")
    w.engine.insert(t, 1101, 1150)
    w.cli(run_it)
    w.same("after accept the files hold the source", w.files(w.all_parts()), w.source(t))
    w.cli("state show -c rivet.yaml")
    w.check("state show names the cursor", name in w.out, w.out[-300:])
    before = set(w.all_parts())
    w.cli(f"state reset -c rivet.yaml --export {name}")
    w.cli("run -c rivet.yaml --validate --reconcile")
    w.same("after reset the new run holds the whole table", w.files(fresh(w, before)), w.source(t))
    w.part = "breakage"
    good = w.config()
    w.edit(r"cursor_column: \w+", f"cursor_column: {'ID' if w.engine.upper else 'id'}")
    w.cli("run -c rivet.yaml", want=5, code="RIVET_STATE_CURSOR_OWNER_MISMATCH", why="another cursor column")
    w.write(good)
    w.edit(r"\./output/", "./elsewhere/")
    w.cli("run -c rivet.yaml", want=5, code="RIVET_STATE_CURSOR_DESTINATION_MISMATCH", why="another folder")
    w.write(good)
    w.cli(run_it, why="the settings are back")
    before = set(w.all_parts())
    w.engine.insert(t, 1151, 1160)
    os.chmod(w.state, 0o444)
    os.chmod(w.dir, 0o555)
    try:
        refused = w.cli(run_it, want=1, code="RIVET_STATE_NOT_WRITABLE", under=UNPRIVILEGED, why="the state is read-only")
    finally:
        os.chmod(w.dir, 0o755)
        os.chmod(w.state, 0o644)
    w.check("nothing was exported", set(w.all_parts()) == before, refused[-200:])
    w.cli(run_it, why="the rights are back")
    w.check("exactly the 10 new rows came", len(w.files(fresh(w, before))) == 10, len(w.files(fresh(w, before))))
    before = set(w.parts())
    w.engine.insert(t, 1161, 1170)
    w.cli(run_it, want=None, env={"RIVET_TEST_PANIC_AT": "after_file_write"}, why="the process dies after it wrote a file")
    w.check("the run died", w.rc not in (0, 1), w.rc)
    w.cli(run_it)
    source = w.source(t)
    w.check("no row is lost", source.by_id.keys() <= w.files(w.all_parts()).by_id.keys())
    w.same("the declared files hold what was owed after the crash", w.files([p for p in w.parts() if p not in before]), Rows({k: v for k, v in source.by_id.items() if k > 1160}))
    w.slow(1500, 2)
    w.engine.insert(t, 1171, 1180)
    beside = w.start("run -c slow.yaml")
    time.sleep(2.5)
    w.cli(f"--lock-wait 0 state reset -c rivet.yaml --export {name}", want=2, code="RIVET_STATE_RUN_IN_PROGRESS", why="a run is under way")
    w.check("the other run was alive at the refusal", beside.poll() is None)
    beside.wait(120)
    w.cli(run_it)
    w.edit(r"^(\s+)mode: incremental$", r"\1mode: incremental\n\1on_schema_drift: fail")
    w.cli(run_it)
    w.edit(r"FROM", "  , 1 AS extra_c FROM", count=1)
    w.cli(f"state accept -c rivet.yaml --export {name}", want=None)
    w.engine.insert(t, 1181, 1185)
    w.cli(run_it, want=4, why="a new column under on_schema_drift: fail")


def mongo_resume(w: Walk) -> None:
    """MongoDB has no incremental mode: `init` refuses it, and `resume` by `_id` takes its place."""
    t = w.table("t", 1000)
    w.cli(f"init --source-env DATABASE_URL --table {t} --mode incremental -o rivet.yaml", want=(1, 5), why="no such mode here")
    w.init(t, config="full.yaml")
    w.cli("run -c full.yaml --validate")
    text = re.sub(r"(  type: mongo\n)", r"\1  mongo: { resume: true, page_size: 200 }\n", w.config("full.yaml"))
    w.write(text.replace("./output/", "./resumed/"), "resume.yaml")
    w.cli("check -c resume.yaml")
    w.cli("run -c resume.yaml --validate")
    w.engine.insert(t, 1001, 1100)
    w.cli("run -c resume.yaml --validate")
    w.same("the resumed files hold the source", w.files(w.all_parts("resumed")), w.source(t))
    w.cli("run -c resume.yaml --validate", why="nothing is new")
    w.same("an empty run adds nothing", w.files(w.all_parts("resumed")), w.source(t))


def tables(w: Walk, rows: int) -> list[str]:
    """Three tables of `rows`, twice and three times `rows` rows."""
    return [w.table(c, rows * (i + 1)) for i, c in enumerate("abc")]


def of_export(paths: list[str], export: str) -> list[str]:
    """The files under the folder of one export."""
    return [p for p in paths if f"/{export}/" in p]


def age(path: os.PathLike, hours: int) -> None:
    """Move the clock marks of a plan file `hours` back; its checksum covers the resolved plan alone."""
    with open(path, encoding="utf-8") as f:
        plan = json.load(f)
    for mark in ("created_at", "expires_at"):
        at = datetime.datetime.fromisoformat(plan[mark][:19]) - datetime.timedelta(hours=hours)
        plan[mark] = f"{at.isoformat()}Z"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(plan, f)


def plan_apply(w: Walk) -> None:
    """Waves, every parallel way to apply, a table gone in the middle, a plan file, a stale plan and a moved cursor."""
    ts = tables(w, 400)
    names = [w.engine.export(t) for t in ts]
    w.cli(f"init --source-env DATABASE_URL --include {' '.join(names)} -o rivet.yaml")
    text = w.config()
    w.cli("plan -c rivet.yaml")
    w.check("plan leaves the config alone", w.config() == text)
    w.cli("plan -c rivet.yaml --annotate-waves")
    w.check("every export has its wave", w.config().count("wave:") >= 3, w.config().count("wave:"))

    def each(what: str) -> None:
        """Every table arrived."""
        for t, n in zip(ts, names):
            w.same(f"{what}: {n} holds the source", w.files(of_export(w.parts(), n)), w.source(t))

    w.cli("apply rivet.yaml")
    each("apply")
    w.part = "repeat"
    w.cli("apply rivet.yaml --resume", why="all is done")
    each("apply --resume")
    for flags in ("--parallel-export-processes", "--pool 2", "--pool 2 --split"):
        w.part = f"apply {flags}"
        shutil.rmtree(w.dir / "output")
        w.cli(f"apply rivet.yaml {flags}")
        each(f"apply {flags}")
    w.part = "breakage: the delivered files were taken away, then a table is gone"
    shutil.rmtree(w.dir / "output")
    gone, kept = ts[1], {names[0], names[2]}
    w.engine.rename(gone, f"{gone}_away")
    try:
        absent = "RIVET_SOURCE_COLLECTION_NOT_FOUND" if w.mongo else "RIVET_SOURCE_TABLE_NOT_FOUND"
        w.cli("plan -c rivet.yaml --format json -o bad.json", want=1, code=absent, why="one table is gone")
        w.cli("plan -c rivet.yaml --format json -o bad.json", want=(1, 2), env={"DATABASE_URL": CLOSED.sub("127.0.0.1:1", w.env["DATABASE_URL"])}, why="the source does not answer")
        w.check("no plan was written", not (w.dir / "bad.json").exists())
        w.cli("apply rivet.yaml", want=(1, 2, 3), why="one table is gone")
        arrived = {n for n in names if of_export(w.parts(), n)}
        w.check("the other two arrived", arrived == kept, arrived)
    finally:
        w.engine.rename(f"{gone}_away", gone)
    before = set(w.parts())
    said = w.cli("apply rivet.yaml --resume", want=5, code="RIVET_DEST_COMMITTED_PART_GONE", why="the files it delivered earlier were taken away")
    w.check("the refusal claims no _SUCCESS the folder does not hold", "_SUCCESS" not in said, w.error)
    w.cli(f"state reset -c rivet.yaml --export {names[1]}", why="the way out")
    w.cli(f"run -c rivet.yaml --export {names[1]}", why="the way out")
    each("after the way out")
    w.check("the finished tables were not exported again", before < set(w.parts()))
    w.part = "a plan file"
    shutil.rmtree(w.dir / "output")
    first, n = ts[0], names[0]
    w.cli(f"plan -c rivet.yaml -e {n} --format json -o plan.json")
    w.cli("apply plan.json")
    w.same("apply plan.json holds the source", w.files(w.parts()), w.source(first))
    w.cli("apply plan.json", want=None, why="the same plan again")
    w.same("nothing came twice", w.files(w.parts()), w.source(first))
    shutil.rmtree(w.dir / "output")
    w.cli(f"plan -c rivet.yaml -e {n} --format json -o old.json")
    age(w.dir / "old.json", 25)
    w.cli("apply old.json", want=5, code="RIVET_PLAN_ARTIFACT_STALE", why="the plan is 25 hours old")
    w.cli("apply old.json", want=5, code="RIVET_PLAN_ARTIFACT_STALE", why="the refusal repeats")
    w.cli("apply old.json --force", why="the way out")
    w.same("--force exported all of it", w.files(w.parts()), w.source(first))


def plan_split(w: Walk) -> None:
    """`--split` leaves a long table whole and names `parallel_safe: true`; with it the table runs as range units, and every row arrives once."""
    ts = [w.table("long", 300_000), w.table("short", 400)]
    long, short = (w.engine.export(t) for t in ts)

    def split(units: bool) -> None:
        """`--split` runs the long table as `units` or whole; both tables arrive."""
        shutil.rmtree(w.dir / "output")
        w.cli("apply rivet.yaml --pool 2 --split")
        w.check(f"the long table ran {'as units' if units else 'whole'}", (f"{long}#1" in w.said) == units, w.said[-300:])
        for t, n in zip(ts, (long, short)):
            w.same(f"{n} holds the source", w.files(of_export(w.parts(), n)), w.source(t))

    w.cli(f"init --source-env DATABASE_URL --include {long} {short} -o rivet.yaml")
    w.cli("apply rivet.yaml --pool 2", why="its times are what the split is decided by")
    split(units=False)
    w.check("the way to a split is named", "parallel_safe: true" in w.said, w.said[-300:])
    w.part = "the long table marked parallel_safe"
    w.edit(r"^( +)(mode: chunked)$", r"\1\2\n\1parallel_safe: true", label="parallel_safe: true")
    split(units=True)
    w.part = "the units again"
    split(units=True)


def plan_cursor(w: Walk) -> None:
    """A plan of an incremental export is refused once another run moved the cursor."""
    t = w.table("t", 400)
    w.init(t, "--mode incremental")
    w.cli("run -c rivet.yaml --validate")
    w.engine.insert(t, 401, 410)
    w.cli("plan -c rivet.yaml --format json -o plan.json")
    w.cli("run -c rivet.yaml", why="another run moves the cursor")
    w.cli("apply plan.json", want=5, code="RIVET_PLAN_ARTIFACT_STALE", why="the cursor moved")
    w.cli("apply plan.json", want=5, code="RIVET_PLAN_ARTIFACT_STALE", why="the refusal repeats")
    w.engine.insert(t, 411, 420)
    w.cli("plan -c rivet.yaml --format json -o next.json", why="the way out: a new plan")
    w.cli("apply next.json")
    w.same("after the new plan the files hold the source", w.files(w.all_parts()), w.source(t))


def resume_over_damage(w: Walk) -> None:
    """`apply --resume` over a finished export: intact, with a part gone, and over a folder another export finished."""
    t = w.table("t", 300)
    w.init(t)
    w.cli("run -c rivet.yaml --validate")
    w.cli("apply rivet.yaml --resume", why="all is in place")
    source = w.source(t)
    w.same("the files hold the source", w.files(w.parts()), source)
    w.part = "breakage"
    part = w.parts()[0]
    os.rename(part, w.dir / "gone.parquet")
    w.cli("apply rivet.yaml --resume", want=5, code="RIVET_DEST_COMMITTED_PART_GONE", why="a declared part was removed")
    w.check("exit 0 never stands over an incomplete folder", w.rc != 0 or w.files(w.all_parts()).by_id == source.by_id, w.rc)
    w.cli("validate -c rivet.yaml", want=(1, 3, 5), why="a declared part was removed")
    os.rename(w.dir / "gone.parquet", part)
    other = w.table("u", 170)
    w.init(other, config="other.yaml")
    folder = re.search(r"^ +(path: .*)$", w.config(), re.MULTILINE)
    assert folder, "init writes a `path:`"
    w.edit(r"path: .*$", folder.group(1), "other.yaml", "the folder of the first export")
    w.cli("apply other.yaml --resume", want=5, code="RIVET_DEST_PREFIX_FOREIGN_EXPORT", why="another export finished in the folder")
    w.check("exit 0 never stands for a table that did not arrive", w.rc != 0 or len(w.all_parts()) > 1, w.rc)


def read_back(w: Walk) -> None:
    """The files read back value by value, and the documented verifier on the engines it knows."""
    t = w.table("t", 3000)
    w.init(t)
    w.cli("run -c rivet.yaml")
    w.cli("validate -c rivet.yaml")
    w.same("the files hold the source", w.files(w.parts()), w.source(t))
    if w.engine.name not in ("postgres", "mysql"):
        return
    u = urlsplit(w.env["DATABASE_URL"])
    base = "dbname" if w.engine.name == "postgres" else "database"
    verifier = [sys.executable, str(ROOT / "dev/correctness/verify_export.py"), "--source-type", w.engine.name,
                "--dsn", f"host={u.hostname} port={u.port} user={u.username} password={u.password} {base}={u.path.lstrip('/')}",
                "--query", f"SELECT id, customer_id, name, amount, updated_at, note FROM {t}", "--parquet", f"{w.dir}/output/{t}/*.parquet", "--key", "id"]
    p = run(verifier)
    w.check("the documented verifier agrees", p.ok, p.out[-300:])
    w.engine.sql(f"UPDATE {t} SET amount=amount+1 WHERE id=7;")
    w.check("the verifier sees one changed row", not run(verifier).ok)


def waves(plan: object) -> dict[str, int]:
    """export -> wave, wherever the plan's JSON names both."""
    if isinstance(plan, list):
        return {k: v for x in plan for k, v in waves(x).items()}
    if not isinstance(plan, dict):
        return {}
    name, wave = plan.get("export_name") or plan.get("name"), plan.get("wave") or plan.get("recommended_wave")
    return ({name: wave} if name and wave is not None else {}) | {k: v for x in plan.values() for k, v in waves(x).items()}


def scheduler(w: Walk) -> None:
    """The scheduler recipe: a JSON plan on stdout, one `run --export` per task, and a task that dies and is retried."""
    ts = tables(w, 300)
    names = [w.engine.export(t) for t in ts]
    w.cli(f"init --source-env DATABASE_URL --include {' '.join(names)} -o rivet.yaml")
    w.cli("plan -c rivet.yaml --format json")
    w.check("stdout is one JSON plan", parses(w.out), w.out[:200])
    of = waves(json.loads(w.out)) if parses(w.out) else {}
    w.check("the plan names the wave of every table", of.keys() >= set(names), of)
    for i, n in enumerate(names):
        if i == 1:
            w.cli(f"run -c rivet.yaml --export {n} --validate", want=None, env={"RIVET_TEST_PANIC_AT": "after_file_write"}, why="the worker dies")
            w.check("the task died", w.rc != 0, w.rc)
        w.cli(f"run -c rivet.yaml --export {n} --validate", why="the retry" if i == 1 else "")
    for t, n in zip(ts, names):
        w.same(f"{n} holds the source", w.files(of_export(w.parts(), n)), w.source(t))


def types(w: Walk) -> None:
    """The type report for every target, and `--strict` over inexact and wrongly declared columns."""
    t = w.table("t", 50)
    w.init(t)
    w.cli("check -c rivet.yaml --type-report")
    w.check("the report names the columns", w.mongo or "updated_at" in w.said.lower(), w.said[-300:])
    w.cli("check -c rivet.yaml --type-report --strict")
    for target in ("clickhouse", "bigquery", "snowflake", "duckdb"):
        w.cli(f"check -c rivet.yaml --type-report --target {target}")
    w.cli("check -c rivet.yaml --json")
    w.check("check --json is JSON", parses(w.out), w.out[:200])
    if w.mongo:
        return
    w.part = "breakage"
    inexact, wide = f"{w.short}_u", f"{w.short}_b"
    w.tables += [inexact, wide]
    for table, name in ((inexact, "inexact column"), (wide, "wide decimal")):
        w.engine.drop(table)
        w.engine.sql(w.engine.statement(name, t=table))
    w.init(inexact, config="inexact.yaml")
    w.cli("check -c inexact.yaml --type-report", want=None)
    w.cli("check -c inexact.yaml --type-report --strict", want=None, why="a column without an exact type")
    checked = w.rc
    w.cli("run -c inexact.yaml --strict --validate", want=None)
    w.check("check --strict and run --strict agree", (checked == 0) == (w.rc == 0), f"check {checked}, run {w.rc}")
    w.init(wide, config="wide.yaml")
    w.edit(r"\b([vV]): decimal\(30,10\)", r"\1: float64", "wide.yaml", "v declared float64")
    w.cli("run -c wide.yaml --strict --validate", want=1, why="the value does not fit a float64")
    w.edit(r"\b(amount|AMOUNT): decimal\(12,2\)", r"\1: float64", label="amount declared float64")
    if w.engine.decimal_as_float:
        w.cli("run -c rivet.yaml --strict --validate", why="a decimal(12,2) as float64 is exact on this engine")
        w.same("the float64 values equal the source", w.files(of_export(w.latest(), w.engine.export(t))), w.source(t))
        return
    w.cli("check -c rivet.yaml --type-report --strict", want=1, code="RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", why="amount declared float64")
    w.cli("run -c rivet.yaml --strict", want=1, code="RIVET_", why="amount declared float64")
    w.edit(r"float64", "decimal(12,2)")
    w.cli("run -c rivet.yaml --strict --validate", why="the way out: a decimal")


def binary_help(w: Walk) -> None:
    """Completions, the schemas the binary prints, and two wrong words; no server is asked."""
    for shell in ("bash", "zsh", "fish", "powershell", "elvish"):
        w.cli(f"completions {shell}")
        w.check(f"{shell} completes the commands", all(c in w.out for c in ("compact", "finish-run", "reconcile")))
        if shell == "bash":
            w.check("bash reads the script", run(["bash", "-n"], stdin=w.out).ok)
    w.cli("schema config")
    committed = json.loads((ROOT / "schemas/rivet.schema.json").read_text(encoding="utf-8"))
    w.check("schema config is the committed schema", parses(w.out) and json.loads(w.out) == committed)
    w.cli("schema cli")
    w.check("schema cli names the subcommands", "finish-run" in w.out)
    w.cli("schema errors")
    w.check("schema errors lists the codes", w.out.count("RIVET_") > 150, w.out.count("RIVET_"))
    w.part = "breakage"
    w.cli("completions tcsh", want=2, why="an unknown shell")
    w.cli("frobnicate", want=2, why="an unknown command")
