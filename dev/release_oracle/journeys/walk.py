"""One journey on one engine in a directory of its own: every command and every check is a recorded step."""

from __future__ import annotations

import glob
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import time
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Self

from dev.pytools.engines import Engine as Source
from dev.release_oracle.core import first_error, note_invariant_violations

from .stand import CLICKHOUSE, ENGINES, GCS, Engine, Rows, parquet_rows

CODE = re.compile(r"RIVET_[A-Z]+(?:_[A-Z]+)+")
#: The step a journey whose script raised ends with; the steps after it were never walked.
STOPPED = "the walk stopped"
#: Root reads and writes past every mode bit, so a walk run as root gives the rights up for the steps that need a refusal.
UNPRIVILEGED = [] if os.geteuid() else ["capsh", "--drop=cap_dac_override,cap_dac_read_search,cap_fowner", "--", "-c", 'exec "$0" "$@"']


@dataclass(frozen=True)
class Step:
    """One command or check of a walk and its verdict."""

    part: str
    what: str
    why: str
    ok: bool
    detail: str = ""

    @property
    def name(self) -> str:
        """The step as a ledger line shows it."""
        return f"[{self.part}] {self.what}{f' ({self.why})' if self.why else ''}"


def keyed(steps: Sequence[Step]) -> dict[tuple, Step]:
    """The steps by what they are, the n-th repeat of one apart."""
    seen: Counter[tuple] = Counter()
    out = {}
    for s in steps:
        key = (s.part, s.what, s.why)
        seen[key] += 1
        out[(*key, seen[key])] = s
    return out


@dataclass
class Walk:
    """The operator at one engine: runs the graded binary, edits configs, breaks things, and reads what arrived without it."""

    journey: str
    engine: Engine
    rivet: Path
    older: Path | None
    dir: Path
    previous: Path | None = None
    cdc: bool = False
    graded: bool = True
    part: str = "happy path"
    steps: list[Step] = field(default_factory=list)
    said: str = ""
    out: str = ""
    rc: int | str = 0
    prefix: str = ""
    tables: list[str] = field(default_factory=list)
    databases: list[str] = field(default_factory=list)
    children: list[subprocess.Popen] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.env = {**{k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}, "NO_COLOR": "1", "CLICKHOUSE_PASSWORD": "rivet",
                    "DATABASE_URL": self.engine.url(self.cdc)}

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        """Leave the stand as it was: no process, table, slot or database of the walk stays."""
        for p in self.children:
            if p.poll() is None:
                p.kill()
            p.wait()
        for path in glob.glob(f"{self.dir}/**/", recursive=True):
            os.chmod(path, 0o755)
        for name in self.databases:
            CLICKHOUSE.drop_database(name)
        if self.cdc:
            self.engine.drop_slots(f"%{self.short}%")
        for t in self.tables:
            self.engine.drop(t, self.cdc)

    @contextmanager
    def on(self, rivet: Path) -> Iterator[None]:
        """The commands inside run `rivet`, the release the operator has not upgraded from yet."""
        kept = self.rivet, self.graded
        self.rivet, self.graded = rivet, False
        try:
            yield
        finally:
            self.rivet, self.graded = kept

    @property
    def facts(self) -> Source:
        """What the dev tools know of the engine."""
        return Source.of(self.engine.name)

    @property
    def documents(self) -> bool:
        """Whether the source holds documents rather than SQL tables."""
        return self.facts.documents

    @property
    def short(self) -> str:
        """The journey as a name of tables and databases."""
        return "ow_" + self.journey.lower().replace("-", "_")

    def table(self, name: str, rows: int) -> str:
        """A fresh source table of this walk with `rows` rows."""
        t = f"{self.short}_{name}"
        self.tables.append(t)
        self.engine.create(t, rows, self.cdc)
        if self.cdc:
            self.engine.stream_ready(t)
        return t

    def database(self) -> str:
        """An empty ClickHouse database of this walk."""
        name = f"{self.short}_{self.engine.name}"
        self.databases.append(name)
        return CLICKHOUSE.fresh_database(name)

    def record(self, what: str, ok: bool, detail: object = "", why: str = "") -> bool:
        """Keep one step."""
        self.steps.append(Step(self.part, what, why, bool(ok), re.sub(r"\s+", " ", str(detail))[:600]))
        return bool(ok)

    def cli(self, args: str, want: int | Sequence[int] | None = 0, code: str = "", env: dict[str, str] | None = None, timeout: float = 300,
            under: Sequence[str] = (), why: str = "", label: str = "") -> str:
        """Run one rivet command; it holds when the exit is `want` (None takes any) and the output names `code`."""
        argv = [*under, str(self.rivet), *args.split()]
        try:
            p = subprocess.run(argv, cwd=self.dir, env={**self.env, **(env or {})}, capture_output=True, text=True, check=False, timeout=timeout)
            self.rc, self.out, self.said = p.returncode, p.stdout, f"{p.stderr}\n{p.stdout}"
        except subprocess.TimeoutExpired as e:
            self.rc, self.out, self.said = "timeout", "", str(e)
        with open(f"{self.dir}.log", "a", encoding="utf-8") as log:
            log.write(f"\n$ rivet {args}\n[exit {self.rc}]\n{self.said}\n")
        if self.graded and "RIVET_TEST_PANIC_AT" not in (env or {}):
            note_invariant_violations(argv, self.said)
        wants = [want] if isinstance(want, int) else want
        ok = (wants is None or self.rc in wants) and code in self.said
        asked = "any exit" if wants is None else f"exit {' or '.join(map(str, wants))}{f' {code}' if code else ''}"
        self.record(f"rivet {label or args}", ok, "" if ok else f"exit {self.rc}, expected {asked}: {self.error}", why)
        return self.said

    @property
    def error(self) -> str:
        """The first error line of the last command."""
        return first_error(self.said)

    def check(self, what: str, ok: object, detail: object = "") -> bool:
        """One check that is no command."""
        return self.record(what, bool(ok), detail)

    def same(self, what: str, got: Rows, source: Rows) -> bool:
        """The rows that arrived are the source's, each once."""
        missing = sorted(source.by_id.keys() - got.by_id.keys())
        extra = sorted(got.by_id.keys() - source.by_id.keys())
        differ = [k for k, v in source.by_id.items() if k in got.by_id and got.by_id[k] != v]
        detail = f"source {len(source)}, arrived {len(got)}, twice {got.duplicates}, missing {len(missing)} {missing[:5]}, extra {len(extra)} {extra[:5]}, differ {len(differ)}"
        if differ:
            detail += f", e.g. {source.by_id[differ[0]]} / {got.by_id[differ[0]]}"
        return self.check(what, len(source) and not (missing or extra or differ or got.duplicates), detail)

    def source(self, table: str) -> Rows:
        """The table as the engine's own client reads it."""
        return self.engine.rows(table, self.cdc)

    def files(self, paths: Sequence[str]) -> Rows:
        """The rows of delivered files."""
        return parquet_rows(paths, self.documents)

    def loaded(self, database: str, table: str) -> Rows:
        """The rows ClickHouse serves for `table`, a CDC stream without its deleted keys."""
        return CLICKHOUSE.rows(database, CLICKHOUSE.table(database, table), self.documents, live=self.cdc)

    def init(self, table: str, more: str = "", config: str = "rivet.yaml") -> None:
        """`rivet init` for one table."""
        self.cli(f"init --source-env DATABASE_URL --table {self.engine.cdc_table(table) if self.cdc else table} {more + ' ' if more else ''}-o {config}")

    def init_load(self, table: str, database: str, more: str = "", config: str = "rivet.yaml") -> None:
        """`rivet init` for one table staged in the bucket and loaded into ClickHouse."""
        self.init(table, f"{more + ' ' if more else ''}--gcs-bucket operator-walk --clickhouse-url {CLICKHOUSE.url} --clickhouse-user rivet --clickhouse-database {database}", config)
        self.fake_bucket(config)

    def fake_bucket(self, config: str = "rivet.yaml") -> None:
        """Point the exports of `config` at the stand's bucket, under a prefix no other walk uses."""
        self.prefix = f"{self.short}_{self.engine.name}_{os.getpid()}_{time.time_ns()}"
        self.edit(r"^( +)prefix: (\S+)$", rf"\1prefix: {self.prefix}/\2\n\1endpoint: {GCS.endpoint}\n\1allow_anonymous: true", config, "the bucket of the stand")

    def config(self, name: str = "rivet.yaml") -> str:
        """The text of a config."""
        return (self.dir / name).read_text(encoding="utf-8")

    def write(self, text: str, name: str = "rivet.yaml") -> None:
        """Write a config."""
        (self.dir / name).write_text(text, encoding="utf-8")

    def edit(self, pattern: str, to: str, config: str = "rivet.yaml", label: str = "", count: int = 0) -> None:
        """The operator edits `config`; an edit that changes nothing is a failed step."""
        text, n = re.subn(pattern, to, self.config(config), count=count, flags=re.MULTILINE)
        self.write(text, config)
        self.record(f"edit {config}: {label or to}".replace("\n", " "), n > 0, "" if n else f"`{pattern}` matches nothing")

    def slow(self, wait_ms: int, batch: int, config: str = "slow.yaml") -> None:
        """A copy of the config whose run lasts: small batches with a pause between them."""
        self.write(self.config(), config)
        self.edit(r"^(  url_env: .*)$", rf"\1\n  tuning: {{ batch_size: {batch}, throttle_ms: {wait_ms} }}", config)

    def start(self, args: str, env: dict[str, str] | None = None) -> subprocess.Popen:
        """Start a rivet command beside the walk; its output goes to background.txt."""
        with open(self.dir / "background.txt", "w", encoding="utf-8") as said:
            p = subprocess.Popen([str(self.rivet), *args.split()], cwd=self.dir, env={**self.env, **(env or {})}, stdout=said, stderr=subprocess.STDOUT)
        self.children.append(p)
        return p

    def background(self) -> str:
        """What the command started last has printed so far."""
        return (self.dir / "background.txt").read_text(encoding="utf-8", errors="replace")

    def kill_mid(self, args: str, files: int, sig: signal.Signals = signal.SIGKILL) -> int:
        """Start a run and send `sig` once `files` new files are out; its exit code."""
        before, p = len(self.all_parts()), self.start(args)
        wait_for(lambda: p.poll() is not None or len(self.all_parts()) - before >= files, 60)
        alive = p.poll() is None
        if alive:
            p.send_signal(sig)
        rc = p.wait(60)
        self.check(f"{sig.name} lands while the run writes", alive, f"exit {rc}, {len(self.all_parts()) - before} files out")
        return rc

    def parts(self, under: str = "output") -> list[str]:
        """The committed parts every manifest under `under` declares."""
        return sorted({p for m in glob.glob(f"{self.dir}/{under}/**/manifest*.json", recursive=True) for p in declared(m)})

    def latest(self, under: str = "output") -> list[str]:
        """The committed parts of the newest run: those `manifest.json` declares."""
        return [p for m in sorted(glob.glob(f"{self.dir}/{under}/**/manifest.json", recursive=True)) for p in declared(m)]

    def all_parts(self, under: str = "output") -> list[str]:
        """Every parquet file under `under`, declared or not, outside a quarantine."""
        return sorted(f for f in glob.glob(f"{self.dir}/{under}/**/*.parquet", recursive=True) if "_quarantine" not in f)

    @property
    def state(self) -> Path:
        """The SQLite state beside the config."""
        return self.dir / ".rivet_state.db"

    def state_dump(self) -> list[str]:
        """The whole SQLite state as SQL text."""
        with closing(sqlite3.connect(f"file:{self.state}?mode=ro", uri=True)) as c:
            return list(c.iterdump())


def declared(manifest: str) -> list[str]:
    """The committed parts one manifest declares."""
    base = os.path.dirname(manifest)
    return [os.path.join(base, p["path"]) for p in json.loads(Path(manifest).read_text(encoding="utf-8")).get("parts", []) if p.get("status", "committed") == "committed"]


def wait_for(ready: Callable[[], bool], seconds: float) -> bool:
    """Poll `ready` for at most `seconds`; whether it came true."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if ready():
            return True
        time.sleep(0.05)
    return False


@dataclass(frozen=True)
class Journey:
    """One journey: its script, the engines that walk it, and whether it reads the CDC server."""

    script: Callable[[Walk], None]
    engines: Sequence[str] = tuple(ENGINES)
    cdc: bool = False


SQL = tuple(name for name in ENGINES if not Source.of(name).documents)


def walk(name: str, journey: Journey, engine: str, rivet: Path, older: Path | None, root: Path, graded: bool, previous: Path | None = None) -> list[Step]:
    """Every step of the journey `name` on `engine` with the binary `rivet`, the one the gate grades or the release before it; `root` keeps the logs."""
    where = root / f"{name}_{engine}"
    shutil.rmtree(where, ignore_errors=True)
    where.mkdir(parents=True)
    Path(f"{where}.log").unlink(missing_ok=True)
    with Walk(name, ENGINES[engine], rivet, older, where, previous, journey.cdc, graded) as w:
        try:
            journey.script(w)
        except Exception as e:  # noqa: BLE001
            w.record(STOPPED, False, f"{type(e).__name__}: {e}")
        return w.steps
