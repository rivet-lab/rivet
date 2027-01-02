#!/usr/bin/env python3
"""Differential A/B: does the new binary still behave like the released one, on every engine?

    python3 -m dev.pytools.ab_regression <old-binary> <new-binary> [engine ...]
    python3 -m dev.pytools.ab_regression --self-test

Both binaries run over one source table and everything a user can observe is compared: exit
code, files, the manifest's accounting, and what DuckDB reads from the Parquet parts (schema,
storage, every row and its place). A Parquet part is compared by what a reader gets, not by its
bytes, which also follow where pages are cut. A difference is reported for judgement.

The engines are the stand's own (`journeys.stand.ENGINES`), the shapes are `SHAPES`; the cells
are their product less the modes an engine refuses (`perf_matrix.MODES_NA`). A shape with a
`walk` runs again after each change of the source, both binaries before the next change, and a
last time over a silent source: the run in which a position moved past an undelivered change shows.

As a release-gate step:
  * the preflight names what is missing before a row is seeded;
  * every fixture carries the run's tag, so two runs can share the stand, and is dropped on every way out;
  * a cell that compared nothing FAILS, one that compared part of itself says so;
  * `RIVET_STATE_URL` is cleared for every child: two versions must not share a state database.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

import yaml

from .shell import Fail, have, main as shell_main, run, tcp_open, usage
from dev.release_oracle.journeys.stand import CLIENT_TIMEOUT, ENGINES, Engine
from dev.release_oracle.parquet_content import content_differs, parts_under
from dev.release_oracle.perf_matrix import MODES_NA
from dev.release_oracle.property_no_silent_null_cdc import Stream

SEED_ROWS = 50_000
PAGE = 5_000
CHANGED = 6

_TAG = re.sub(r"[^A-Za-z0-9_]", "_", os.environ.get("RIVET_AB_TAG") or str(os.getpid()))
TABLE = f"ab_src_{_TAG}"
ROOT = Path(os.environ.get("RIVET_AB_WORKDIR") or f"/tmp/rivet-ab-regression/{_TAG}")
# A timeout surfaces as returncode 124, a DIFFERENCE, never a quiet pass.
CASE_TIMEOUT = float(os.environ.get("RIVET_AB_TIMEOUT") or 900)
CRASH_RESUME_RUNS = 2
SURFACE_RUNS = 2
#: The statements that drop one engine's fixtures, each with the client's own timeout.
TEARDOWN_STATEMENTS = 4
TEARDOWN_WORST_CASE = float(TEARDOWN_STATEMENTS * CLIENT_TIMEOUT)

CHILD_ENV = {"RUST_LOG": "warn", "PATH": "/usr/bin:/bin:/usr/local/bin", "RIVET_STATE_URL": ""}


def sh(cmd, **kw):
    """A process with a timeout."""
    kw.setdefault("timeout", CASE_TIMEOUT)
    return run(cmd, **kw)


def duckdb_rows(d: Path) -> int:
    """Rows an independent reader sees under `d`; -1 when there are parts it cannot read."""
    parts = parts_under(d)
    if not parts:
        return 0
    import duckdb

    try:
        with duckdb.connect() as con:
            return con.execute("SELECT count(*) FROM read_parquet(?, union_by_name=true)", [parts]).fetchone()[0]
    except duckdb.Error:
        return -1


def whole(e: Engine, table: str) -> dict:
    """The whole table in one read."""
    return {"table": table, "mode": "full"}


def ranged(e: Engine, table: str) -> dict:
    """Ranges of the key, read side by side."""
    return {"table": table, "mode": "chunked", "chunk_column": e.column("id"), "chunk_size": PAGE, "parallel": 4}


def checkpointed(e: Engine, table: str) -> dict:
    """The ranges again, each one a task in the state."""
    return ranged(e, table) | {"chunk_checkpoint": True}


def keyset(e: Engine, table: str) -> dict:
    """Pages of the key, read side by side."""
    return e.keyset(table, PAGE)


def incremental(e: Engine, table: str) -> dict:
    """What is new since the last run."""
    return e.incremental(table, PAGE)


def csv_format(e: Engine, table: str) -> dict:
    """The whole table as CSV."""
    return whole(e, table) | {"format": "csv"}


def stream(e: Engine, table: str) -> dict:
    """A snapshot, then the change stream to where it ends now."""
    return {"table": e.cdc_table(table), "mode": "cdc"}


@dataclass(frozen=True)
class Shape:
    """One way to export: its config, the changes between its runs, and how many rows DuckDB must find (`None`: no Parquet)."""

    export: Callable[[Engine, str], dict]
    rows: int | None = SEED_ROWS
    walk: tuple[int, ...] = ()
    cdc: bool = False
    paged: bool = False

    @property
    def runs(self) -> int:
        """The first run, one after each change, one over a silent source."""
        return len(self.walk) + 2 if self.walk else 1

    def compared(self, e: Engine, run: int) -> dict:
        """What of the rows two runs owe each other: a snapshot's `__pos` is the server's position at its own start, a sampled page cut moves rows between files."""
        select = "*" if not self.cdc else "COLUMNS(c -> c <> '__pos')" if run == 1 else e.streamed
        return {"select": select, "placed": e.even_pages or not self.paged}

    def table(self) -> str:
        """A walked shape changes its source, so it reads a table of its own."""
        return f"{TABLE}_{'c' if self.cdc else 'i'}" if self.walk else TABLE


WALK = (SEED_ROWS + 1, SEED_ROWS + 11)
SHAPES = {
    "full": Shape(whole),
    "chunked_parallel": Shape(ranged),
    "keyset_parallel": Shape(keyset, paged=True),
    "chunk_checkpoint": Shape(checkpointed),
    "incremental": Shape(incremental, SEED_ROWS + 3 * len(WALK), WALK),
    "csv_format": Shape(csv_format, None),
    "cdc": Shape(stream, SEED_ROWS + CHANGED * len(WALK), WALK, cdc=True),
}


def shapes(e: Engine) -> dict[str, Shape]:
    """The shapes `e` has: every one but those whose mode it refuses."""
    return {n: s for n, s in SHAPES.items() if (e.name, s.export(e, TABLE)["mode"]) not in MODES_NA}


def cells(e: Engine) -> list[str]:
    """Every cell one comparison of `e` grades."""
    extra = ["crash_resume"] if "chunk_checkpoint" in shapes(e) else []
    return [f"{e.name}/{n}" for n in [*shapes(e), *extra, "surfaces"]]


def runs_total(e: Engine) -> int:
    """How many rivet invocations one comparison of `e` makes; the gate sizes its timeout from it and `_self_test` counts them."""
    crash = CRASH_RESUME_RUNS if "chunk_checkpoint" in shapes(e) else 0
    return 2 * (sum(s.runs for s in shapes(e).values()) + crash + SURFACE_RUNS)


def _case_dir(e: Engine, name: str, side: str) -> Path:
    """A fresh directory per engine, case and side."""
    work = ROOT / e.name / name / side
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    return work


@dataclass
class Side:
    """One binary's own place in a case, and what its runs left there."""

    e: Engine
    binary: Path
    work: Path
    cdc: bool = False
    exits: list[int] = field(default_factory=list)
    rows: list[int] = field(default_factory=list)
    files: list[int] = field(default_factory=list)
    manifests: list[dict | None] = field(default_factory=list)
    stderr_tail: list[str] = field(default_factory=list)
    parts: list[list[str]] = field(default_factory=list)
    seen: dict[Path, bytes] = field(default_factory=dict)

    @property
    def out(self) -> Path:
        """Where its parts go."""
        return self.work / "out"

    def write(self, exports: list[dict], name: str = "cfg.yaml") -> Path:
        """Write a config holding `exports`; the source settings an export needs travel under its `source` key."""
        source = {"type": self.e.name, "url_env": "DATABASE_URL"}
        for x in exports:
            source |= x.pop("source", {})
            x.setdefault("format", "parquet")
            x.setdefault("destination", {"type": "local", "path": str(self.out)})
        path = self.work / name
        path.write_text(yaml.safe_dump({"source": source, "exports": exports}, sort_keys=False, allow_unicode=True))
        return path

    def rivet(self, *args: str, **env: str):
        """Run the binary with its state beside the config."""
        return sh([str(self.binary), *args], env={**CHILD_ENV, "DATABASE_URL": self.e.url(self.cdc), **env}, cwd=self.work)

    def step(self, cfg: Path) -> None:
        """One run, and the facts a user sees after it."""
        before = set(parts_under(self.out))
        r = self.rivet("run", "-c", str(cfg))
        self.parts.append([p for p in parts_under(self.out) if p not in before])
        self.exits.append(r.returncode)
        if r.returncode:
            self.stderr_tail = r.stderr.strip().splitlines()[-3:]
        self.rows.append(duckdb_rows(self.out))
        self.files.append(len(list(self.out.rglob("*.parquet"))) or len(list(self.out.rglob("*.csv"))))
        now = {m: m.read_bytes() for m in sorted(self.out.rglob("*manifest*.json"))}
        new = [b for m, b in now.items() if self.seen.get(m) != b]
        self.manifests.append(accounting(new[0], bool(parts_under(self.out))) if new else None)
        self.seen = now


def accounting(body: bytes, parquet: bool) -> dict:
    """What a manifest says of its run, without the fields that differ from run to run."""
    try:
        j = json.loads(body)
        parts = j.get("parts", [])
        return {
            "status": j["status"],
            "row_count": j["row_count"],
            "part_count": j["part_count"],
            "parts_rows": sum(p["rows"] for p in parts),
            **({} if parquet else {"fingerprints": sorted(p["content_fingerprint"] for p in parts)}),
            "column_checksums": j.get("column_checksums"),
            "schema_fingerprint": j["schema_fingerprint"],
            "keys": sorted(j.keys()),
        }
    except (ValueError, KeyError, TypeError) as err:
        return {"parse_error": repr(err)}


def walk(e: Engine, name: str, shape: Shape, sides: list[Side]) -> None:
    """Run both sides over the same source, before and after each of its changes."""
    table = shape.table()
    cfgs = []
    for n, side in enumerate(sides):
        export = {"name": "ab"} | shape.export(e, table)
        if shape.cdc:
            export["cdc"] = Stream.of(e.name).cdc_keys(side.work, table, slot(table, n), 7800 + n)
        cfgs.append(side.write([export]))
    for k in [None, *shape.walk, *([None] if shape.walk else [])]:
        if k is not None:
            e.change(table, k, shape.cdc)
            if shape.cdc:
                e.settle()
        for side, cfg in zip(sides, cfgs, strict=True):
            side.step(cfg)


def slot(table: str, n: int) -> str:
    """The replication slot of one side."""
    return f"{table}_{n}"


def _brief(v, limit: int = 46) -> str:
    s = v if isinstance(v, str) else json.dumps(v, sort_keys=True, default=str)
    return s if len(s) <= limit else s[: limit - 1] + "…"


def manifest_diff(a, b) -> list[tuple[str, str, str]]:
    """Per-KEY differences as (key, old, new).

    The whole point is that a failure NAMES the field. Comparing the two dicts
    and printing them is what this replaced: a future manifest that gains one
    field produced two unreadable blobs and left the reader to spot the addition
    by eye. Lists and nested dicts are summarised by WHAT differs (how many
    entries, which index, which column) rather than dumped.
    """
    if a == b:
        return []
    if a is None or b is None:
        return [("<manifest>", "absent" if a is None else "present",
                 "absent" if b is None else "present")]
    out: list[tuple[str, str, str]] = []
    for k in sorted(set(a) | set(b)):
        va, vb = a.get(k, "<key absent>"), b.get(k, "<key absent>")
        if va == vb:
            continue
        if k == "keys" and isinstance(va, list) and isinstance(vb, list):
            # The "a future manifest gains a field" case, said in one line.
            out.append((k, f"-{sorted(set(va) - set(vb))}", f"+{sorted(set(vb) - set(va))}"))
        elif isinstance(va, list) and isinstance(vb, list):
            if len(va) != len(vb):
                out.append((f"{k}[len]", str(len(va)), str(len(vb))))
            for i, (x, y) in enumerate(zip(va, vb)):
                if x != y:
                    out.append((f"{k}[{i}]", _brief(x), _brief(y)))
                    break  # the first differing entry is the actionable one
        elif isinstance(va, dict) and isinstance(vb, dict):
            for ck in sorted(set(va) | set(vb)):
                if va.get(ck, "<absent>") != vb.get(ck, "<absent>"):
                    out.append((f"{k}.{ck}", _brief(va.get(ck, "<absent>")),
                                _brief(vb.get(ck, "<absent>"))))
        else:
            out.append((k, _brief(va), _brief(vb)))
    return out or [("<manifest>", _brief(a), _brief(b))]


def crash_resume_case(e: Engine, binary: Path, side: str) -> dict:
    """Kill the checkpointed run after its third file, resume it, and see what was recovered: the manifest's claim, every file left, and the state's own tasks."""
    s = Side(e, binary, _case_dir(e, "crash_resume", side))
    cfg = s.write([{"name": "ab"} | checkpointed(e, TABLE)])
    crash = s.rivet("run", "-c", str(cfg), RIVET_TEST_PANIC_AT="after_chunk_file:3")
    mid_files = len(parts_under(s.out))
    res = s.rivet("run", "-c", str(cfg), "--resume")
    delivered = None
    for m in sorted(s.out.rglob("manifest.json"))[:1]:
        j = json.loads(m.read_text())
        delivered = (j["status"], j["row_count"], j["part_count"])
    return {
        "crash_exit": crash.returncode,
        "files_after_crash": mid_files,
        "resume_exit": res.returncode,
        "manifest_delivered": delivered,
        "raw_parquet_rows": duckdb_rows(s.out),
        "chunk_task_states": _chunk_task_states(s.work / ".rivet_state.db"),
    }


def _chunk_task_states(state_db: Path) -> str:
    """The state DB's own account of the chunk tasks.

    Returns an `unreadable:` string rather than "" when the DB is missing or the
    table is not there: "" compares equal to "" and passed as `same`, so a
    binary that stopped writing chunk_task rows entirely — or a caller whose
    RIVET_STATE_URL sent the state to Postgres instead — graded nothing here and
    said so to nobody. (CHILD_ENV clears RIVET_STATE_URL for exactly that
    reason; this is the check that would notice if it ever stopped working.)
    """
    if not state_db.exists():
        return f"unreadable: no state DB at {state_db.name}"
    try:
        import sqlite3

        from contextlib import closing

        with closing(sqlite3.connect(state_db)) as db:
            return str(sorted((s, n) for s, n in db.execute(
                "SELECT status, count(*) FROM chunk_task GROUP BY status")))
    except Exception as e:  # noqa: BLE001
        return f"unreadable: {e}"


def failure_and_plan_cases(e: Engine, binary: Path, side: str) -> dict:
    """The exit code of a run that cannot write, and `plan --format json`, which must print one parseable document."""
    s = Side(e, binary, _case_dir(e, "surfaces", side))
    blocker = s.work / "blocker"
    blocker.write_text("not a directory")
    bad = s.write([{"name": "ab", "destination": {"type": "local", "path": str(blocker / "sub")}} | whole(e, TABLE)], "bad.yaml")
    fail = s.rivet("run", "-c", str(bad), RUST_LOG="error")
    multi = s.write([{"name": n, "destination": {"type": "local", "path": str(s.work / n)}} | whole(e, TABLE) for n in ("ab_one", "ab_two")], "multi.yaml")
    plan = s.rivet("plan", "--config", str(multi), "--format", "json", RUST_LOG="error")
    try:
        doc = json.loads(plan.stdout)
        plan_shape = f"valid json, {type(doc).__name__}[{len(doc)}]"
    except ValueError as err:
        plan_shape = f"UNPARSEABLE: {err}"
    return {"fail_exit": fail.returncode, "plan_exit": plan.returncode, "plan_stdout": plan_shape}


def _binary(label: str, raw: str, problems: list[str]) -> Path:
    p = Path(raw).expanduser().resolve()
    if not p.is_file():
        problems.append(f"{label} binary {p} is not a file")
        return p
    if not os.access(p, os.X_OK):
        problems.append(f"{label} binary {p} is not executable")
        return p
    v = run([str(p), "--version"], timeout=60)
    if not v.ok:
        problems.append(f"{label} binary {p} does not run: {(v.stderr or v.stdout).strip()[:120]}")
    else:
        print(f"   {label}: {p} ({v.stdout.strip()})")
    return p


def preflight(old_raw: str, new_raw: str, engines: list[Engine]) -> tuple[Path, Path]:
    """Everything this harness needs, checked before it seeds or runs anything: docker, DuckDB, both binaries, and each engine's two servers answering at the address rivet will use."""
    print("== preflight")
    problems: list[str] = []
    if not have("docker"):
        problems.append("`docker` is not on PATH (the dev stand runs in docker)")
    if not have("duckdb"):
        problems.append("the pinned duckdb package is not importable (run through `uv run`): it is the independent readback")
    old, new = _binary("old", old_raw, problems), _binary("new", new_raw, problems)
    if old == new:
        print("   ! old and new are the SAME binary: this is the harness self-test (expect zero differences), not a release comparison")
    for e in engines:
        for cdc in (False, True):
            at = urlsplit(e.url(cdc))
            try:
                e.drop(f"ab_absent_{_TAG}", cdc)
            except (RuntimeError, OSError, subprocess.SubprocessError) as err:
                problems.append(f"{e.service(cdc)} does not answer its own client: {str(err)[:160]}")
            if not tcp_open(at.hostname, at.port):
                problems.append(f"nothing is listening on {at.hostname}:{at.port}, where rivet reaches {e.service(cdc)}")
    if problems:
        raise Fail("preflight failed — " + str(len(problems)) + " missing prerequisite(s):\n"
                   + "\n".join(f"      - {p}" for p in problems),
                   hint="nothing was seeded and no binary was run")
    print("   docker + duckdb present, every server answers, both binaries answer --version")
    return old, new


def fixtures(e: Engine) -> list[tuple[bool, str]]:
    """The tables `e` needs, each with whether it is on the CDC server."""
    return sorted({(s.cdc, s.table()) for s in shapes(e).values()})


def seed(e: Engine) -> None:
    """One table for the shapes that only read, and one for each shape that changes its source."""
    for cdc, table in fixtures(e):
        e.create(table, SEED_ROWS, cdc)
        if cdc:
            e.stream_ready(table)
        got = len(e.rows(table, cdc))
        if got != SEED_ROWS:
            raise Fail(f"fixture seed wrote {got} rows into {table} on {e.service(cdc)}, expected {SEED_ROWS}")
    print(f"== {e.name}: fixtures {TABLE}* seeded ({SEED_ROWS} rows each); workdir {ROOT}")


def unseed(e: Engine) -> None:
    """Drop every fixture; a failure is told and hides no verdict."""
    for cdc, table in fixtures(e):
        try:
            e.forget(table) if cdc else e.drop(table)
        except (RuntimeError, OSError, subprocess.SubprocessError) as err:
            print(f"   ! could not drop the fixture {table} on {e.service(cdc)}: {str(err)[:160]}: drop it by hand")


@contextlib.contextmanager
def fixture(e: Engine):
    """Seed the fixtures and drop them on every way out, an interrupt inside `seed` included."""
    try:
        seed(e)
        yield
    finally:
        unseed(e)


def _usage() -> str:
    return ("usage: python3 -m dev.pytools.ab_regression <old-binary> <new-binary> [engine ...]\n"
            "         python3 -m dev.pytools.ab_regression --self-test\n"
            "  env: RIVET_AB_WORKDIR / RIVET_AB_TAG (fixture namespace) / RIVET_AB_TIMEOUT")


class _Silent(Engine):
    """An engine without a server: every statement is kept, none is run."""

    name = "postgres"

    def __init__(self, interrupt: bool = False) -> None:
        self.said: list[str] = []
        self.interrupt = interrupt

    def url(self, cdc: bool) -> str:
        """An address nobody reads."""
        return "postgresql://u:p@127.0.0.1:1/none"

    def sql(self, text: str, cdc: bool = False) -> str:
        """Keep the statement; an interrupted seed dies at its first INSERT, after the CREATE."""
        self.said.append(text)
        if self.interrupt and text.startswith("INSERT"):
            raise KeyboardInterrupt
        return ""


def _self_test() -> int:
    """What a green live run cannot show: the fixtures are dropped after an interrupt inside the seed, `runs_total` and `cells` are what `compare` makes and grades, and every engine has every shape its modes allow."""
    import io
    import tempfile

    global sh, ROOT
    failures: list[str] = []

    def want(name: str, cond: bool, detail: str = "") -> None:
        """One graded fact."""
        print(f"  [{'PASS' if cond else 'FAIL'}] {name}{('  ' + detail) if detail else ''}")
        if not cond:
            failures.append(name)

    class _P:
        returncode, stdout, stderr, ok = 0, "", "", True

    torn = _Silent(interrupt=True)
    try:
        with fixture(torn):
            want("unreachable: an interrupted seed must not yield", False)
    except KeyboardInterrupt:
        pass
    owed = {s.table() for s in shapes(torn).values()}
    want("a Ctrl-C inside seed() still drops every fixture table",
         all(f"DROP TABLE IF EXISTS {t};" in torn.said[-2 * len(owed):] for t in owed), f"last statements: {torn.said[-4:]}")

    for e in ENGINES.values():
        said: list[str] = []
        unseed(type("_Idle", (type(e),), {"sql": lambda _s, text, cdc=False, _said=said: _said.append(text) or ""})())
        want(f"{e.name}'s fixtures are dropped in at most TEARDOWN_STATEMENTS", 0 < len(said) <= TEARDOWN_STATEMENTS, f"{len(said)} statements")

    old, new = Path("/nonexistent/old-rivet"), Path("/nonexistent/new-rivet")
    real = sh, ROOT
    try:
        for e in (_Silent(), ENGINES["mongo"]):
            calls: list[str] = []
            changed: list[int] = []
            fake = type("_Fake", (type(e),), {"change": lambda _s, _t, k, _c=False: changed.append(k), "settle": lambda _s: None})()

            def counting(cmd, _calls=calls, **_kw):
                """Count a rivet invocation."""
                _calls.append(str(cmd[0]))
                return _P()

            told = io.StringIO()
            with tempfile.TemporaryDirectory() as td:
                sh, ROOT = counting, Path(td)
                with contextlib.redirect_stdout(told):
                    compare(fake, old, new)
            want(f"runs_total({e.name}) is the number of rivet invocations compare() makes",
                 len(calls) == runs_total(e), f"counted {len(calls)}, declared {runs_total(e)}")
            want("...and both binaries are run the same number of times", calls.count(str(old)) == calls.count(str(new)))
            want("...both over each change of the source once", changed == [k for s in shapes(e).values() for k in s.walk], str(changed))
            graded = list(dict.fromkeys(line.split()[0] for line in told.getvalue().splitlines() if line.startswith(f"{e.name}/")))
            want(f"cells({e.name}) is what compare() grades", graded == cells(e), f"graded {graded}")
    finally:
        sh, ROOT = real
    for e in ENGINES.values():
        missing = {n for n, s in SHAPES.items() if n not in shapes(e)}
        want(f"{e.name} lacks only the shapes whose mode it refuses",
             all((e.name, SHAPES[n].export(e, TABLE)["mode"]) in MODES_NA for n in missing) and "cdc" in shapes(e), f"without {sorted(missing)}")
        cursor = incremental(e, TABLE).get("cursor_column")
        want(f"{e.name}'s cursor column is NOT NULL", not cursor or bool(re.search(rf"\b{cursor} [^,]* not null", e.statement("table", t=TABLE), re.IGNORECASE)), str(cursor))

    print(f"\nself-test: {len(failures)} failed" if failures else "\nself-test ok")
    return 1 if failures else 0


def main() -> int:
    """Compare the two binaries on every engine named, all of them by default."""
    sys.stdout.reconfigure(line_buffering=True)
    argv = sys.argv[1:]
    if any(a in ("-h", "--help") for a in argv):
        print(__doc__)
        print(_usage())
        return 0
    if argv == ["--self-test"]:
        return _self_test()
    if len(argv) < 2 or not set(argv[2:]) <= set(ENGINES):
        raise Fail(f"two binaries are required, then engines out of {', '.join(ENGINES)}", hint=_usage())
    engines = [ENGINES[n] for n in argv[2:] or ENGINES]
    old, new = preflight(argv[0], argv[1], engines)
    ROOT.mkdir(parents=True, exist_ok=True)
    worst = 0
    for e in engines:
        with fixture(e):
            worst = max(worst, compare(e, old, new))
    return worst


def compare(e: Engine, old: Path, new: Path) -> int:
    """Grade every cell of `e` and print the table, the cells that graded nothing or less, and the differences."""
    print(f"{'scenario':28} {'field':16} {'old':>22} {'new':>22}  verdict")
    print("=" * 104)
    regressions: list[tuple] = []
    dead: list[str] = []
    partial: list[str] = []

    def row(cell: str, what: str, a: object, b: object, same: bool) -> None:
        """One compared field."""
        print(f"{cell:28} {what[:16]:16} {str(a)[:22]:>22} {str(b)[:22]:>22}  {'same' if same else 'DIFFERS'}")
        if not same:
            regressions.append((cell, what, a, b))

    for name, shape in shapes(e).items():
        cell = f"{e.name}/{name}"
        a, b = (Side(e, binary, _case_dir(e, name, side), shape.cdc) for side, binary in (("old", old), ("new", new)))
        walk(e, name, shape, [a, b])
        for what, was, now in (("exit", a.exits, b.exits), ("rows_readback", a.rows, b.rows), ("files", a.files, b.files)):
            row(cell, what, was if shape.walk else was[0], now if shape.walk else now[0], was == now)
        for n, (ma, mb) in enumerate(zip(a.manifests, b.manifests, strict=True), 1):
            at = f"manifest{n}" if shape.walk else "manifest"
            for key, va, vb in manifest_diff(ma, mb):
                row(cell, f"{at}.{key}", va, vb, False)
            if ma == mb:
                told = f"rows={ma['row_count']} parts={ma['part_count']}" if ma and "row_count" in ma else "none"
                row(cell, at, told, told, True)
        for n, (was, now) in enumerate(zip(a.parts, b.parts, strict=True), 1):
            if was and now and -1 not in (a.rows[n - 1], b.rows[n - 1]):
                why = content_differs(was, now, **shape.compared(e, n))
                row(cell, f"content{n}" if shape.walk else "content", "previous", why or "equal by DuckDB", why is None)
        if shape.rows is not None and b.rows[-1] != shape.rows:
            regressions.append((cell, "expected_rows", shape.rows, b.rows[-1]))
        if a.files[-1] == 0 and b.files[-1] == 0:
            dead.append(f"{cell}: NEITHER binary produced an output file (exit old={a.exits} new={b.exits}) — two empty runs compared equal. old stderr: {a.stderr_tail}")
        if a.rows[-1] == -1 and b.rows[-1] == -1:
            partial.append(f"{cell}: DuckDB could not read either side's parquet — the independent readback graded nothing")
        if a.manifests[0] is None and b.manifests[0] is None and (a.files[-1] or b.files[-1]):
            partial.append(f"{cell}: no manifest on either side — its accounting was NOT compared")
        partial += [f"{cell}: {side} manifest did not parse ({m['parse_error']}) — its accounting was not compared"
                    for side, s in (("old", a), ("new", b)) for m in s.manifests if m and "parse_error" in m]

    if "chunk_checkpoint" in shapes(e):
        cell = f"{e.name}/crash_resume"
        was, now = crash_resume_case(e, old, "old"), crash_resume_case(e, new, "new")
        for k in was:
            row(cell, k, was[k], now[k], was[k] == now[k])
        if was["crash_exit"] == 0 and now["crash_exit"] == 0:
            dead.append(f"{cell}: the injected crash (after_chunk_file:3) did not fire on EITHER binary, so nothing about crash recovery was graded")
        if all(str(r["chunk_task_states"]).startswith("unreadable") for r in (was, now)):
            partial.append(f"{cell}: chunk_task states unreadable on both sides ({was['chunk_task_states']})")
    cell = f"{e.name}/surfaces"
    was, now = failure_and_plan_cases(e, old, "old"), failure_and_plan_cases(e, new, "new")
    for k in was:
        row(cell, k, was[k], now[k], was[k] == now[k])
    if was["fail_exit"] == 0 and now["fail_exit"] == 0:
        dead.append(f"{cell}: the config that cannot write exited 0 on BOTH binaries — the error path was never exercised")
    if all(r["plan_stdout"].startswith("UNPARSEABLE") for r in (was, now)):
        partial.append(f"{cell}: `plan --format json` was unparseable on both sides ({was['plan_stdout']})")
    print("=" * 104)

    for title, mark, found in (("CELL(S) GRADED LESS THAN THEY CLAIM (not fatal, but read them)", "!", partial),
                               ("CELL(S) GRADED NOTHING — a gate step that grades nothing must FAIL, not pass quietly", "✗", dead),
                               ("DIFFERENCE(S) — each needs a verdict", "", regressions)):
        if found:
            print(f"\n{len(found)} {title}:")
            for f in found:
                print(f"  {mark}" if mark else " ", f)
    if regressions or dead:
        return 1
    print(f"\nno observable difference across {len(cells(e))} cells of {e.name}")
    return 0


if __name__ == "__main__":
    usage(__doc__)
    shell_main(main)
