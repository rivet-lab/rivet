"""Batch scenarios of the release oracle — the Python port of
`dev/release-oracle/lib/scenarios.sh`.

One function per scenario, each taking the `Ledger` plus (engine, tag, url) and
recording PASS/FAIL/SKIP. The discipline the bash encoded is preserved verbatim:

* every check is PASS only when it RAN and MATCHED — a down emulator, an absent
  client or a missing credential is SKIP, never a silent pass;
* the completeness oracle is INDEPENDENT of rivet. `store_readback` counts what
  the object store actually holds using the STORE's own client plus DuckDB, so a
  rivet read bug cannot rubber-stamp a rivet write bug. `rivet validate` is
  deliberately not used for that job;
* the type/fidelity matrices are compared to a checked-in GOLDEN, so a
  regression fails against a fixed truth rather than a hand-picked assertion.

Not ported here, because they live in a sibling shell file and belong to that
file's port: `start_stores` (run.sh — it owns the compose bring-up and `WORK`)
and `verify_scale_memory` (lib/regression.sh). `run_bigquery_golden`,
`verify_cdc_e2e`, `verify_release_build_path` and `verify_release_regression`
are likewise separate modules; the bash `source`d them from the bottom of
scenarios.sh purely as a loader, which a Python driver does with imports.

A note on the bug class this rewrite retires. The bash needed comments like
"# own line — bash 3.2 same-line ${eng} gotcha" on five separate declarations:
`local store=$1 ... dl="…${store}…"` on ONE line makes macOS bash 3.2 expand
`${store}` against the ENCLOSING scope, so it silently took the CALLER's value
where one existed (the batch load path has a `store` local) and, under `set -u`,
ABORTED the function where none did (the CDC path) — which is how the CDC layer
of the gate reported `independent-readback[!=5]` for every engine and could
never pass. In Python a parameter is bound before the body runs and cannot be
read from an enclosing frame, so the class is structurally impossible and the
per-site reminders are gone.
"""

from __future__ import annotations

import abc
import json
import os
import random
import re
import threading
import time
import shutil
import sys
import tempfile
from pathlib import Path
from tempfile import mkdtemp
from typing import ClassVar

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools.engines import Engine
from dev.pytools.per_engine import PerEngine

try:  # importable both as a package module and as a plain sibling file
    from .core import (GREEN_CELLS, HERE, blessing, RAN_LIVE_MODULES, RAN_LIVE_TESTS, ROOT, SKIP_ALLOWED, self_skipped, Ledger, SkipCause, Proc, Status, container_for_port, docker, docker_exec, first_error, have,
                       keep_failure_log, mysql_client, nextest_filter, nextest_outcomes, nextest_panics, nextest_passed, nextest_started, port_of, release_bin_env,
                       rivet, rivet_bin, run, sqlcmd, test_passed)
    from ..pytools.duckcli import ARGV as DUCKDB
    from . import readiness, stand_health, state_lib
except ImportError:  # pragma: no cover - depends on how the driver is invoked
    from core import (  # type: ignore
        HERE,
        blessing,
        RAN_LIVE_MODULES,
        RAN_LIVE_TESTS,
        SKIP_ALLOWED,
        self_skipped,
        ROOT,
        Ledger, SkipCause,
        Proc,
        Status,
        container_for_port,
        docker,
        docker_exec,
        first_error,
        have,
        keep_failure_log,
        mysql_client,
        nextest_filter,
        nextest_outcomes,
        nextest_panics,
        nextest_started,
        nextest_passed,
        port_of,
        release_bin_env,
        rivet,
        rivet_bin,
        run,
        sqlcmd,
        test_passed,
    )
    DUCKDB = [sys.executable, str(Path(__file__).resolve().parents[1] / "pytools" / "duckcli.py")]
    import readiness  # type: ignore
    import stand_health  # type: ignore
    import state_lib  # type: ignore

__all__ = [
    "run_scenarios",
    "store_dest",
    "store_readback",
    "store_up",
    "verify_coverage_matrices",
    "verify_pool_e2e",
    "verify_pool_split",
    "verify_replica_read",
    "verify_state_migrations",
    "verify_network_faults",
    "verify_tls_required",
    "verify_auth",
    "verify_cdc_standby",
    "verify_live_only_coverage",
]

# The helper scripts and blessed goldens are DATA, shared with the bash gate: the
# goldens are the checked-in truth both implementations must assert against, and
# lib/*.py are dependency-free scripts this port keeps shelling out to rather than
# reimplementing (a second copy of a parser is a second thing to drift). Prefer a
# copy next to this file if the assets ever move here.
_BASH_ORACLE = ROOT / "dev" / "release-oracle"


def _asset(rel: str) -> Path:
    local = HERE / rel
    return local if local.exists() else _BASH_ORACLE / rel


MATRIX = _asset("matrix.yaml")
GOLDEN_VERDICTS = _asset("golden/verdicts.json")
GOLDEN_DUCKDB = _asset("golden/duckdb_type_matrix.json")

# Store credentials the generated configs reference by *_env name, so the rivet
# child process must see them in its environment. AZURITE_CONN is the az CLI's
# own form; run.sh keeps it as a shell global (never exported), hence a constant
# here rather than a lookup with no default.
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"

# The httpfs session every s3 read here opens, as ONE definition. It was written
# out three times, and a readback that differs from its neighbour by a forgotten
# `SET s3_url_style` fails in a way that reads like a delivery defect.
S3_HTTPFS_PREAMBLE = (
    "INSTALL httpfs; LOAD httpfs; SET s3_endpoint='127.0.0.1:9000'; "
    "SET s3_use_ssl=false; SET s3_url_style='path'; "
    f"SET s3_access_key_id='{MINIO_ACCESS_KEY}'; "
    f"SET s3_secret_access_key='{MINIO_SECRET_KEY}'; "
)
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
AZURITE_CONN = os.environ.get(
    "AZURITE_CONN",
    "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
    f"AccountKey={AZURITE_KEY};"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;",
)

# The interpreter that runs the lib/*.py helpers. The bash said `python3`; using
# the one already running the gate avoids a PATH surprise (run.sh has a preflight
# for exactly that class), and the helpers are stdlib-only so either works.
PY = sys.executable or "python3"

# cargo builds + full-table exports are unbounded in the bash (no `timeout`), and
# a gate that kills its own 5-minute cargo build reports a phantom FAIL. Keep
# them unbounded; the short probes keep `run`'s default.
NO_TIMEOUT: float | None = None


# ── this run's scratch dir ────────────────────────────────────────────────────
# `$WORK` in the bash — a mktemp dir owned by the driver. Kept as module state so
# the scenario signatures stay (led, engine, tag, url); the driver may hand its
# own in, and the basename is load-bearing (it is the run-unique token in every
# destination prefix).
_WORK: Path | None = None

def work_dir() -> Path:
    global _WORK
    if _WORK is None:
        _WORK = Path(os.environ.get("RIVET_ORACLE_WORK") or mkdtemp())
        _WORK.mkdir(parents=True, exist_ok=True)
    return _WORK


def cell_export(path: Path) -> str:
    """A gate cell's export name, unique per cell and per run: the cell's path (config suffix dropped) and its parent's name."""
    path = path.with_suffix("") if path.suffix in (".yaml", ".yml") else path
    return f"{path.name}_{path.parent.name}"


class Scope:
    """One engine version's namespace: every dir, prefix and name a cell mints carries both."""

    def __init__(self, engine: str, tag: str) -> None:
        self.engine, self.tag = engine, tag
        # `-` too: the key names BigQuery datasets, which allow only [A-Za-z0-9_] (oracle `23-free`).
        self.key = f"{engine}_{tag.replace('.', '_').replace('-', '_')}"

    def name(self, kind: str, *parts: str) -> str:
        """An identifier-safe name: `<kind>_<engine>_<tag>_<parts…>`."""
        return "_".join((kind, self.key, *(p.replace(".", "_") for p in parts)))

    def dir(self, kind: str, *parts: str) -> Path:
        """This run's scratch dir for one cell."""
        return work_dir() / self.name(kind, *parts)

    def prefix(self, kind: str, *parts: str) -> str:
        """An object-store prefix, unique per run as well as per version."""
        return "/".join((kind, work_dir().name, self.key, *(p.replace(".", "_") for p in parts)))


# ── ledger rows ──────────────────────────────────────────────────────────────
# Print AND record in one call (the property `Ledger.passed/failed/skipped`
# exists for — a ✓ without a row, or a row without a ✓, is how the bash's printed
# table and exit code could disagree). These wrappers differ from the Ledger's
# combined helpers in ONE respect: `detail` is used exactly as given, including
# empty, because several bash rows carry no detail and the final table must stay
# byte-identical between the two implementations.
def _passed(led: Ledger, eng: str, ver: str, scenario: str, store: str, msg: str, detail: str = "") -> None:
    led.passed(eng, ver, scenario, store, msg, detail)


def _failed(led: Ledger, eng: str, ver: str, scenario: str, store: str, msg: str, detail: str = "") -> None:
    led.failed(eng, ver, scenario, store, msg, detail)


def _skipped(led: Ledger, eng: str, ver: str, scenario: str, store: str, msg: str, detail: str = "", *,
             cause: SkipCause, target: str = "") -> None:
    """`Ledger.skipped`, for the stages that pass the ledger first."""
    led.skipped(eng, ver, scenario, store, msg, detail, cause=cause, target=target)


# ── small shared helpers ─────────────────────────────────────────────────────
def cfg(*query: str) -> str:
    """Query matrix.yaml through lib/cfg.py, the one reader; a refused query stops the run."""
    p = run([PY, str(_asset("lib/cfg.py")), str(MATRIX), *query])
    if p.returncode != 0:
        raise SystemExit(f"matrix.yaml {' '.join(query)}: {p.stderr.strip() or 'cfg.py exited ' + str(p.returncode)}")
    return p.stdout.strip()


def matrix_reader_self_test() -> None:
    """lib/cfg.py reads a versions row in any key order, and a row it cannot read stops the run."""
    global MATRIX
    real = MATRIX
    head = "engines:\n  x:\n    versions:\n"
    try:
        with tempfile.TemporaryDirectory() as d:
            MATRIX = Path(d) / "m.yaml"
            MATRIX.write_text(head + '      - { tag: "1", image: "a:1", port: 5 }\n      - { port: 6, image: "a:2", tag: "2" }  # c\n')
            assert cfg("versions", "x") == "1 a:1 5\n2 a:2 6", cfg("versions", "x")
            for bad in ['      - tag: "1"\n        image: "a:1"\n        port: 5\n',
                        '      - { tag: "1", image: "a:1" }\n',
                        '      - { tag: "1", image: "a:1", port: x }\n',
                        '      - { tag: "1", image: "a:1", port: 5 }\n      - { tag: "2" image: "a:2" port: 6 }\n',
                        ""]:
                MATRIX.write_text(head + bad)
                try:
                    cfg("versions", "x")
                except SystemExit:
                    continue
                raise AssertionError(f"an unreadable versions block must stop the run: {bad!r}")
            MATRIX = real
        for e in cfg("engines").split():
            rows = [r.split() for r in cfg("versions", e).splitlines()]
            assert rows and all(len(r) == 3 and r[2].isdigit() for r in rows), (e, rows)
    finally:
        MATRIX = real
    print("self-test ok: matrix.yaml versions rows are read in any key order and an unreadable row stops the run")


def _first_match(text: str, pattern: str) -> str:
    """`grep -aiE <pattern> | head -1` — the first matching LINE, or ""."""
    rx = re.compile(pattern, re.IGNORECASE)
    for line in text.splitlines():
        if rx.search(line):
            return line
    return ""


def _first_red(out: str) -> str:
    """The first test nextest ended red as `STATUS name: its panic line`, else the first panic or error line."""
    panics = nextest_panics(out)
    for name, status in nextest_outcomes(out).items():
        if status not in ("PASS", "LEAK"):
            return f"{status} {name}" + (f": {panics[name]}" if panics.get(name) else "")
    return _first_match(out, r"panicked|^error")


def _duckdb_list(sql: str) -> str:
    """`duckdb -noheader -list -c SQL`, stdout only.

    An absent duckdb (exit 127) or a query error leaves stdout empty, which every
    caller already treats as "no answer" — the same way the bash did with
    `2>/dev/null`. The exit status is deliberately not consulted so the two
    implementations classify identically.
    """
    return run([*DUCKDB, "-noheader", "-list", "-c", sql]).stdout.strip()


def duckdb_allnull_columns(path_glob: str) -> tuple[int, int]:
    """Independent per-column null profile via DuckDB (never rivet's own summary).

    Takes a GLOB, and stays one on purpose while `store_readback` and the loss/dup
    cells are manifest-scoped. The distinction is what the number MEANS: an
    all-null column is a property of the DECODE path, and every part a run wrote
    went through the same decode — an undeclared orphan is a copy of the same
    fault, so including it cannot turn a null column non-null or the reverse. A
    completeness count is the opposite: there the undeclared part is exactly the
    difference between what was held and what was delivered.

    Returns (n_all_null, n_cols): how many columns are 100% NULL while rows > 0, and
    the total column count. That is the documented silent-loss class — a decode
    regression (e.g. the FixedSizeBinary uuid path) nulling a WHOLE column while the
    row count stays green and every count/sum check passes. `count(COLUMNS(*))` yields
    one non-null count per column generically, so this needs no per-engine schema
    knowledge and no column names. (-1, -1) = unreadable/empty (the row-count oracle
    already SKIPs those); a genuinely present all-null column returns n_all_null > 0.
    """
    return _allnull_parse(
        _duckdb_list(f"SELECT count(*), count(COLUMNS(*)) FROM read_parquet('{path_glob}')")
    )


def _allnull_parse(out: str) -> tuple[int, int]:
    """Parse `count(*), count(COLUMNS(*))` (one `|`-joined row) into (n_all_null, n_cols)."""
    if not out:
        return (-1, -1)
    vals = out.splitlines()[0].split("|")
    try:
        nums = [int(v) for v in vals]
    except ValueError:
        return (-1, -1)
    rows, cols = nums[0], nums[1:]
    if rows <= 0 or not cols:
        return (-1, -1)
    return (sum(1 for c in cols if c == 0), len(cols))


def duckdb_allnull_cloud(store: str, bucket: str, prefix: str, work: Path) -> tuple[int, int]:
    """Per-column null profile of a CLOUD prefix, read the SAME store-native way as
    `store_readback` (s3 over httpfs, gcs via the JSON-API pull) — an INDEPENDENT DuckDB
    oracle for the object-store path, where the documented uuid→FixedSizeBinary silent
    loss actually happened. Returns (n_all_null, n_cols); (-1,-1) if unreadable/empty or
    a store not profiled here (azure). Mirrors store_readback so the two agree on reads."""
    cols = "count(*), count(COLUMNS(*))"
    if store == "s3":
        return _allnull_parse(_duckdb_list(
            S3_HTTPFS_PREAMBLE
            + f"SELECT {cols} FROM read_parquet('s3://{bucket}/{prefix}/**/*.parquet')"
        ))
    if store == "gcs":
        dl = work / f"nullprof_gcs_{random.randint(0, 32767)}"
        dl.mkdir(parents=True, exist_ok=True)
        if gcs_pull(bucket, prefix, dl) <= 0:
            return (-1, -1)
        return _allnull_parse(_duckdb_list(f"SELECT {cols} FROM read_parquet('{dl}/**/*.parquet')"))
    return (-1, -1)


def success_part_names(doc: dict) -> list[str]:
    """The committed part names a manifest delivers — none unless its `status` is `success` (the loader's rule; a failed/interrupted run's parts are gc candidates)."""
    if str(doc.get("status") or "success").lower() != "success":
        return []
    out = []
    for f in doc.get("parts") or []:
        if isinstance(f, dict) and f.get("status") not in (None, "committed"):
            continue
        name = (f.get("path") or f.get("name")) if isinstance(f, dict) else f
        if name:
            out.append(str(name))
    return out


def _manifest_declared_parts(root: Path) -> list[str]:
    """Absolute paths of the parts the manifest(s) under `root` DECLARE as committed — the
    union across immutable manifest-*.json copies (plus the canonical manifest.json), i.e.
    exactly what a consumer (`rivet load`) reads. Mirrors blessed_flow._manifest_files;
    lives here so cdc.py can share it without a circular import."""
    copies = sorted(root.rglob("manifest-*.json"))
    docs = copies or ([root / "manifest.json"] if (root / "manifest.json").is_file() else [])
    out: list[str] = []
    for d in docs:
        try:
            art = json.loads(d.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        for name in success_part_names(art):
            cand = Path(name)
            if not cand.is_absolute():
                cand = d.parent / cand
            if cand.is_file():
                out.append(str(cand))
    return sorted(set(out))


def _declared_read(root: Path, suffix: str) -> str | None:
    """A DuckDB source LIST over only the parts the manifest DECLARES, or None.

    The difference from a `**/*<suffix>` glob is the whole point of this oracle:
    a glob reads what the destination HOLDS, and a consumer (`rivet load`,
    `validate`, `reconcile`) reads what the run DECLARED. When those two
    disagree, a glob-based compare against the source agrees with the source and
    reports delivery that no consumer will ever see.

    Measured 2026-08-23 on a real 5-part keyset export of `users` (1000 rows):
    with one part removed from the manifests and its FILE left on disk, the glob
    still read 1000/1000 and passed, while this list read 800 and diverged from
    the source. That is the manifest-clobber / harvest-gap class, and it is the
    one this file's own history says every "repeated run" test missed by
    re-reading the parquet — the artifact that survives — instead of the
    manifest.

    None means the manifest declares nothing readable, which is itself an
    outcome ("nothing was delivered"), never a reason to fall back to the glob:
    a fallback would restore exactly the blindness this exists to remove.
    """
    parts = [f for f in _manifest_declared_parts(root) if f.endswith(suffix)]
    if not parts:
        return None
    return "[" + ", ".join(f"'{f}'" for f in parts) + "]"


def manifest_scoped_ids(store: str, bucket: str, prefix: str, work: Path, idc: str) -> str:
    """Distinct `idc` values (comma-joined) of the parts the s3 store's manifests DECLARE; '' when the store is not s3 or declares nothing.

    The CDC crash oracle reads what a consumer reads: a part flushed before the ack and never
    manifested is invisible here, so a recovery that re-anchored past the change reads back without it."""
    if store != "s3":
        return ""
    parts = store_parts(store, bucket, prefix, work)
    if parts is None:
        return ""
    preamble, rel = parts
    return _duckdb_list(f"{preamble}SELECT string_agg(DISTINCT CAST({idc} AS VARCHAR), ',') FROM {rel}")


def _duckdb_json_normalized(sql: str) -> str:
    """`duckdb -json -c SQL | lib/normalize_bq.py` — the canonical golden form.

    normalize_bq.py sorts rows by `id` and sorts keys, so a golden diff means a
    real change in rivet's type export, never row/key-order noise.
    """
    raw = run([*DUCKDB, "-json", "-c", sql]).stdout
    if not raw.strip():
        return ""
    return run([PY, str(_asset("lib/normalize_bq.py"))], stdin=raw).stdout.strip()


def _json_canon(text: str) -> str:
    try:
        return json.dumps(json.loads(text), sort_keys=True)
    except (ValueError, TypeError):
        return ""


class GoldenUnreadable(Exception):
    """A golden file that cannot be compared against: missing, truncated, empty or not an object of engines."""


def read_golden(path: Path, *, bless: bool = False) -> dict:
    """The golden at `path` as a non-empty JSON object; anything else raises GoldenUnreadable (a missing or empty file is `{}` only when `bless`)."""
    try:
        data = json.loads(path.read_text())
    except FileNotFoundError:
        data = {}
    except (OSError, ValueError) as e:
        raise GoldenUnreadable(f"{path.name} is unreadable ({type(e).__name__}: {str(e)[:80]})") from e
    if not isinstance(data, dict) or (not data and not bless):
        raise GoldenUnreadable(f"{path.name} holds no engines")
    return data


def _golden_get(path: Path, engine: str, key: str) -> str:
    """The blessed value as canonical JSON, or "" when that key was never blessed; an unreadable golden raises."""
    val = read_golden(path).get(engine, {}).get(key)
    return "" if val is None else json.dumps(val, sort_keys=True)


def _golden_put(path: Path, engine: str, key: str, got: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    golden = read_golden(path, bless=True)
    golden.setdefault(engine, {})[key] = json.loads(got)
    path.write_text(json.dumps(golden, indent=2, sort_keys=True, ensure_ascii=False) + "\n")


# ── object stores ────────────────────────────────────────────────────────────
def store_probe_self_test() -> None:
    """A slow fake-gcs list is retried; a failed list or download raises instead of reading as 0 rows."""
    import importlib.util
    import json as _json
    import socket
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    spec = importlib.util.spec_from_file_location("gcs_pull_under_test", _asset("lib/gcs_pull.py"))
    gp = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gp)
    assert gp.TIMEOUT >= 30, "the list timeout must outlast the 13 s fake-gcs latency measured on the gate"

    class Fake:
        """A server answering each path from a script of (delay, status, body); the last step repeats."""

        def __init__(self, script):
            self.script, self.seen = script, {}
            fake = self

            class H(BaseHTTPRequestHandler):
                def do_GET(self):
                    path = self.path.split("?")[0]
                    steps = fake.script.get(path, [(0, 404, b"")])
                    i = fake.seen.get(path, 0)
                    fake.seen[path] = i + 1
                    delay, status, body = steps[min(i, len(steps) - 1)]
                    time.sleep(delay)
                    try:
                        self.send_response(status)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                    except OSError:
                        pass

                def log_message(self, *a):
                    pass

            self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
            self.url = f"http://127.0.0.1:{self.srv.server_port}"
            threading.Thread(target=self.srv.serve_forever, daemon=True).start()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            self.srv.shutdown()
            self.srv.server_close()

    listing = "/storage/v1/b/b/o"
    media = "/download/storage/v1/b/b/o/p%2Fa.parquet"
    one = _json.dumps({"items": [{"name": "p/a.parquet"}]}).encode()
    kw = {"timeout": 0.5, "attempts": 3, "pause": 0.0}
    with tempfile.TemporaryDirectory() as d, socket.socket() as silent:
        silent.bind(("127.0.0.1", 0))
        with Fake({listing: [(1.2, 200, one), (0, 200, one)], media: [(0, 500, b""), (0, 200, b"PAR1")]}) as f:
            assert gp.pull(f.url, "b", "p/", d, **kw) == 1, "a list slower than the timeout is retried and delivers"
            assert (Path(d) / "part_0.parquet").read_bytes() == b"PAR1", "a download that failed once is retried"
        with Fake({listing: [(2.0, 200, one)]}) as f:
            try:
                gp.pull(f.url, "b", "p/", d, timeout=0.3, attempts=2, pause=0.0)
            except gp.PullError:
                pass
            else:
                raise AssertionError("a list that never answers must raise, not read as 0 objects")
        with Fake({listing: [(0, 404, b"")]}) as f:
            assert gp.pull(f.url, "b", "p/", d, **kw) == 0, "a missing bucket holds nothing"
        with Fake({listing: [(0, 200, one)], media: [(0, 500, b"")]}) as f:
            try:
                gp.pull(f.url, "b", "p/", d, **kw)
            except gp.PullError:
                pass
            else:
                raise AssertionError("an object that cannot be downloaded must raise, not shorten the count")
        pages = {listing: [(0, 200, _json.dumps({"items": [{"name": "p/a.parquet"}], "nextPageToken": "t"}).encode()),
                           (0, 200, _json.dumps({"items": [{"name": "p/b.parquet"}]}).encode())],
                 media: [(0, 200, b"x")], "/download/storage/v1/b/b/o/p%2Fb.parquet": [(0, 200, b"y")]}
        with Fake(pages) as f:
            assert gp.pull(f.url, "b", "p/", d, **kw) == 2, "every page of the list is read"
        try:
            gcs_pull("b", "p/", Path(d), endpoint=f"http://127.0.0.1:{silent.getsockname()[1]}")
        except StoreReadError:
            pass
        else:
            raise AssertionError("a pull that failed must raise StoreReadError through the wrapper")
    from unittest import mock

    def sc_load_rows(pulled: Proc) -> list:
        led = Ledger(colour=False)
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(sys.modules[__name__], "_WORK", Path(d)), \
                mock.patch.object(sys.modules[__name__], "store_up", lambda *_a, **_k: True), \
                mock.patch.object(sys.modules[__name__], "cfg", lambda *_a: "bkt"), \
                mock.patch.object(sys.modules[__name__], "rivet", lambda *_a, **_k: Proc([], 0, "", "")), \
                mock.patch.object(sys.modules[__name__], "_source_count_distinct", lambda *_a: "150000"), \
                mock.patch.object(sys.modules[__name__], "run", lambda *_a, **_k: pulled):
            sc_load(led, "mysql", "8.4", "mysql://u@h/db", "gcs")
        return led.cells

    cells = sc_load_rows(Proc([], 1, "", "urlopen error timed out"))
    assert [c.status for c in cells] == [Status.INFRA] and "timed out" in cells[0].detail, \
        f"a destination that could not be read is not a destination that holds 0 rows: {cells}"
    cells = sc_load_rows(Proc([], 0, "0\n", ""))
    assert [(c.status, c.detail) for c in cells] == [(Status.FAIL, "empty-destination")], cells
    print("self-test ok: a slow fake-gcs list is retried; a failed list or download raises, never reads as 0 rows")


def manifest_scoped_ids_self_test() -> None:
    """The CDC crash oracle reads the s3 store through DuckDB alone, never `mc`, and only the parts its manifests declare committed."""
    g = globals()
    real = {k: g[k] for k in ("_duckdb_list", "run", "have")}
    asked: list[str] = []

    def fake_duckdb(sql: str) -> str:
        """The manifest read answers one committed and one pending part; the id read answers a fixed set."""
        asked.append(sql)
        if "manifest-" in sql:
            return json.dumps({"status": "success", "parts": [
                {"path": "a.parquet", "status": "committed"}, {"path": "orphan.parquet", "status": "pending"}]})
        return "1,2,4"

    def no_client(*_a, **_k):
        """Any subprocess call is a dependency on a client the hosted runner does not carry."""
        raise AssertionError("manifest_scoped_ids must not shell out to a store client")

    try:
        g.update(_duckdb_list=fake_duckdb, run=no_client, have=lambda _t: False)
        with tempfile.TemporaryDirectory() as d:
            ids = manifest_scoped_ids("s3", "b", "p", Path(d), "id")
            assert manifest_scoped_ids("gcs", "b", "p", Path(d), "id") == ""
    finally:
        g.update(real)
    assert ids == "1,2,4", ids
    read = asked[-1]
    assert "s3://b/p/a.parquet" in read and "orphan" not in read, read
    print("self-test ok: the CDC crash oracle reads manifest-declared s3 parts through DuckDB, with no store client")


STORE_HEALTH = {
    "s3": "http://127.0.0.1:9000/minio/health/live",
    "gcs": "http://127.0.0.1:4443/storage/v1/b",
    "azure": "http://127.0.0.1:10000/devstoreaccount1?comp=list",
}


def store_up(store: str, deadline: float = readiness.HTTP_DEADLINE) -> bool:
    """Is the object store's emulator ready within `deadline`; an unknown store is not up."""
    url = STORE_HEALTH.get(store)
    return url is not None and readiness.reach_http(store, url, deadline)


def store_readback(store: str, bucket: str, prefix: str, work: Path) -> str:
    """Count the rows the store ACTUALLY holds, via the store's OWN client plus
    DuckDB — never through rivet.

    That separation is the whole point of the load gate: `rivet validate` re-reads
    the parts with the same code that wrote them, so a symmetric read/write bug
    passes its own inspection. MinIO is read straight over S3 by DuckDB's httpfs,
    fake-gcs is pulled through its JSON API by lib/gcs_pull.py, Azurite through
    the `az` CLI. An empty return means the client is absent — the caller records
    SKIP ("no readback tool"), not a pass and not a failure.

    (The bash form of this function is where the `local store=$1 … dl="${store}"`
    same-line gotcha lived: bash 3.2 resolved `${store}` in the enclosing scope,
    so it silently used the caller's value in the batch path and aborted under
    `set -u` in the CDC path. A Python parameter cannot be shadowed that way.)
    """
    parts = store_parts(store, bucket, prefix, work)
    if parts is None:
        return ""
    preamble, rel = parts
    return _duckdb_list(f"{preamble}SELECT count(*) FROM {rel}")


def store_parts(store: str, bucket: str, prefix: str, work: Path) -> tuple[str, str] | None:
    """(DuckDB preamble, relation) over the parts the store's manifests DECLARE, or None when the store holds none or its client is absent."""
    dl = Path(mkdtemp(prefix=f"dl_{store}_", dir=work))
    if store == "s3":
        # DECLARED, not globbed. The prefix is read twice: once for the manifests
        # (DuckDB reads JSON over httpfs, so this needs no `mc` and no pull), then
        # for exactly the parts they name. A glob answers "what does the bucket
        # HOLD", and every caller of this helper compares the answer to the SOURCE
        # — so a run that under-declares its own delivery agreed with the source
        # while `rivet load` read short.
        docs = _duckdb_list(
            S3_HTTPFS_PREAMBLE
            + f"SELECT to_json(m) FROM read_json_auto('s3://{bucket}/{prefix}/manifest-*.json', "
            "union_by_name = true) AS m"
        )
        names = sorted({n for ln in docs.splitlines() if ln.strip()
                        for n in success_part_names(json.loads(ln))})
        if not names:
            return None
        lst = ", ".join(f"'s3://{bucket}/{prefix}/{n}'" for n in names)
        return S3_HTTPFS_PREAMBLE, f"read_parquet([{lst}])"
    if store in ("gcs", "azure") and pull_prefix(store, bucket, prefix, dl):
        src = _declared_read(dl, ".parquet")
        return ("", f"read_parquet({src})") if src else None
    return None


class StoreReadError(RuntimeError):
    """A store's list or download kept failing; the destination was not read, which is not an empty one."""


def gcs_pull(bucket: str, prefix: str, dest: Path, *flags: str, endpoint: str = "http://127.0.0.1:4443") -> int:
    """Objects lib/gcs_pull.py brought down from fake-gcs; a pull that failed raises, never reads as 0."""
    p = run([PY, str(_asset("lib/gcs_pull.py")), endpoint, bucket, prefix, str(dest), *flags])
    if p.returncode != 0 or not p.stdout.strip().isdigit():
        raise StoreReadError(f"fake-gcs {bucket}/{prefix} unreadable: {(p.stderr or p.stdout).strip()[-300:]}")
    return int(p.stdout.strip())


def s3_pull(bucket: str, prefix: str, dest: Path) -> int:
    """Objects DuckDB brought down whole from MinIO; the runner needs no S3 client."""
    import duckdb

    root = f"s3://{bucket}/{prefix}/"
    with duckdb.connect() as con:
        got = con.execute(f"{S3_HTTPFS_PREAMBLE}SELECT filename, content FROM read_blob('{root}**')").fetchall()
    for name, content in got:
        path = dest / name.removeprefix(root)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return len(got)


def pull_prefix(store: str, bucket: str, prefix: str, dest: Path) -> bool:
    """Download a store prefix WHOLE into `dest` (manifests included) through the store's own protocol; False when a client is absent or nothing came down."""
    dest.mkdir(parents=True, exist_ok=True)
    if store == "s3":
        return s3_pull(bucket, prefix, dest) > 0
    if store == "gcs":
        return gcs_pull(bucket, prefix, dest, "--all") > 0
    if store == "azure":
        if not have("az"):
            return False
        run(["az", "storage", "blob", "download-batch", "--connection-string", AZURITE_CONN,
             "-s", bucket, "--pattern", f"{prefix}/*", "-d", str(dest)])
        return any(dest.iterdir())
    return False


def store_dest(store: str, bucket: str, prefix: str) -> str | None:
    """The `destination:` YAML block for one store (already indented under it).

    None for an unknown store — the caller records SKIP "no dest config". No
    trailing newline, matching the `$(…)` the bash interpolated into a heredoc.
    """
    if store == "s3":
        return (
            "      type: s3\n"
            f"      bucket: {bucket}\n"
            f"      prefix: {prefix}/\n"
            "      region: us-east-1\n"
            "      endpoint: http://127.0.0.1:9000\n"
            "      access_key_env: MINIO_ACCESS_KEY\n"
            "      secret_key_env: MINIO_SECRET_KEY"
        )
    if store == "gcs":
        return (
            "      type: gcs\n"
            f"      bucket: {bucket}\n"
            f"      prefix: {prefix}/\n"
            "      endpoint: http://127.0.0.1:4443\n"
            "      allow_anonymous: true"
        )
    if store == "azure":
        return (
            "      type: azure\n"
            f"      bucket: {bucket}\n"
            f"      prefix: {prefix}/\n"
            "      account_name: devstoreaccount1\n"
            "      account_key_env: AZURITE_KEY\n"
            "      endpoint: http://127.0.0.1:10000/devstoreaccount1"
        )
    return None


def _store_env(url: str) -> dict[str, str]:
    """What a store-bound `rivet run` needs in its environment: the source URL
    plus the credentials the config references by *_env name."""
    return {
        "ORACLE_URL": url,
        "MINIO_ACCESS_KEY": MINIO_ACCESS_KEY,
        "MINIO_SECRET_KEY": MINIO_SECRET_KEY,
        "AZURITE_KEY": AZURITE_KEY,
    }


# ── source-side oracles ──────────────────────────────────────────────────────
def mongo_shell(container: str) -> str:
    """`mongosh`, or the legacy `mongo` on an image that predates it.

    Mongo 4.4 ships only the old shell — `mongosh` became standard in 5.0. A
    caller that assumes the new name gets "executable not found" and, if it
    parses the empty output as a count, a silent -1 that reads as "the source is
    unreachable". That is what happened to `blessed_path._source_rows`: every
    mongo 4.4 oracle cell SKIPped with `source=-1 duckdb=150000` while 5, 6, 7
    and 8 passed, so the one version most likely to expose an old-shell
    incompatibility was the one version not being compared.

    Extracted here because the knowledge already existed in this file and a
    second caller had gone without it; a third would too.
    """
    if docker_exec(container, "sh", "-c", "command -v mongosh >/dev/null 2>&1").ok:
        return "mongosh"
    return "mongo"


class Batch(PerEngine):
    """What one engine changes in the gate's batch scenarios: its own client for the source-side count, and the cells its source cannot carry."""

    init_schemas: ClassVar[tuple[str, ...]] = ("",)  # the seeds' schema first, then the garbage tables'
    sequential_keyset_only: ClassVar[str] = ""
    no_row_hash: ClassVar[str] = ""
    no_cdc_corruption: ClassVar[str] = ""

    @abc.abstractmethod
    def argv(self, container: str, query: str) -> list[str]:
        """The client's command line inside `container` that prints what `query` reads."""

    def printed(self, url: str, query: str) -> str:
        """What the engine's own client prints for `query`, run in the container publishing `url`'s port; "" when none does."""
        port = port_of(url)
        container = container_for_port(port) if port else None
        return docker_exec(container, *self.argv(container, query)).stdout if container else ""

    def distinct_query(self, table: str, id_col: str) -> str:
        """The query that reads `"<count> <distinct>"`."""
        return f"SELECT CONCAT(CONCAT(count(*),' '),count(DISTINCT {id_col})) FROM {table}"

    def unreadable(self) -> tuple[str, str]:
        """The reason and its short form when this machine has no reader for the source; both empty when it has."""
        return "", ""

    def key_block(self, chunk_size: int, parallel: int = 0) -> str:
        """The export's mode lines of a keyset export; `parallel` fans it out into that many row-percentile ranges."""
        fan = f"\n    parallel: {parallel}" if parallel else ""
        return f"    mode: chunked\n    chunk_by_key: {Engine.of(self.engine).stored('id')}\n    chunk_size: {chunk_size}{fan}"

    def own_keyset(self, led: Ledger, tag: str, url: str) -> None:
        """A keyset cell of this engine alone."""

    def own_loads(self, led: Ledger, tag: str, url: str) -> None:
        """The load cells of this engine alone."""


class PostgresBatch(Batch):
    """The garbage tables are in schema `ext`, a separate init."""

    engine = "postgres"
    init_schemas = ("public", "ext")

    def argv(self, container: str, query: str) -> list[str]:
        """psql."""
        return ["psql", "-U", "rivet", "-d", "rivet", "-tA", "-c", query]

    def own_loads(self, led: Ledger, tag: str, url: str) -> None:
        """The garbage collection and pool cells."""
        with led.span(f"{self.engine}: gc_survival"):
            sc_gc_survival(led, self.engine, tag, url)
        sc_load_pool(led, self.engine, tag, url)


class MysqlBatch(Batch):
    """The database comes from the URL."""

    engine = "mysql"

    def argv(self, container: str, query: str) -> list[str]:
        """The mysql client."""
        return mysql_client("rivet", "-N", "-e", query)


class MssqlBatch(Batch):
    """The garbage tables are in schema `ext`, a separate init."""

    engine = "mssql"
    init_schemas = ("dbo", "ext")

    def argv(self, container: str, query: str) -> list[str]:
        """sqlcmd."""
        return [*sqlcmd(container), "-S", "localhost", "-U", "sa",
                "-P", "Rivet_Passw0rd!", "-d", "rivet", "-h", "-1", "-W",
                "-Q", f"SET NOCOUNT ON; {query}"]


class OracleBatch(Batch):
    """Read by python-oracledb, from the host: the independent reader (no DuckDB scanner exists)."""

    engine = "oracle"
    no_row_hash = ("the probe's rows 3 and 4 are one row on Oracle ('' is NULL), "
                   "so its injectivity pair cannot be expressed")
    no_cdc_corruption = "n/a — `mode: cdc` is refused for Oracle (batch-only source)"

    def argv(self, container: str, query: str) -> list[str]:
        """No client in the container is used."""
        raise NotImplementedError(query)

    def printed(self, url: str, query: str) -> str:
        """The first value of the first row."""
        from .value_diff import oracle_available, oracle_rows

        rows = oracle_rows(url, query) if container_for_port(port_of(url) or 0) and oracle_available() else []
        return str(next(iter(rows[0].values()))) if rows else ""

    def unreadable(self) -> tuple[str, str]:
        """The driver is not importable."""
        from .value_diff import oracle_available

        return ("", "") if oracle_available() else (
            "python-oracledb (the source oracle) is not importable — run through `uv run`", "no python-oracledb")


class MongoBatch(Batch):
    """Keyset is `source.mongo.page_size` (+ `parallel`), not `chunk_by_key`: see mongo_keyset.py."""

    engine = "mongo"
    sequential_keyset_only = "graded by the mongo_keyset cell (page_size + parallel)"

    def argv(self, container: str, query: str) -> list[str]:
        """A shell expression, printed."""
        return [mongo_shell(container), "mongodb://127.0.0.1:27017/rivet", "--quiet",
                "--eval", f"print({query})"]

    def distinct_query(self, table: str, id_col: str) -> str:
        """`countDocuments({})`, not `countDocuments()`: the legacy 4.4 shell rejects the no-arg form."""
        return f"db.{table}.countDocuments({{}})+' '+db.{table}.distinct('_id').length"

    def key_block(self, chunk_size: int, parallel: int = 0) -> str:
        """A full scan only."""
        return "    mode: full"

    def own_keyset(self, led: Ledger, tag: str, url: str) -> None:
        """The paged export."""
        from . import mongo_keyset

        mongo_keyset.sc_mongo_keyset(led, self.engine, tag, url)


def source_query(engine: str, url: str, query: str) -> str:
    """First line `query` prints through the engine's own client (a shell expression on mongo); "" when it printed none."""
    out = Batch.of(engine).printed(url, query).replace("\r", "").strip()
    return out.splitlines()[0].strip() if out else ""


def _source_count_distinct(engine: str, url: str, table: str, id_col: str) -> str:
    """`"<count> <distinct>"` from the source engine's own client; empty when no container serves `url`."""
    return source_query(engine, url, Batch.of(engine).distinct_query(table, id_col))


def _fidelity_check(engine: str, key: str, got: str) -> bool:
    """Bless-or-compare ONE golden argument against the DuckDB golden.

    Bless mode records and succeeds. Compare mode is true only when it EQUALS the
    blessed value — a missing golden is a failure (bless first), never a pass on
    an absent expectation.
    """
    if blessing("duckdb"):
        _golden_put(GOLDEN_DUCKDB, engine, key, got)
        return True
    want = _golden_get(GOLDEN_DUCKDB, engine, key)
    return bool(want) and _json_canon(got) == want


def key_column(engine: str, col: str = "id") -> str:
    """A strategy column as the catalog spells it: Oracle matches the upper-case name exactly."""
    return Engine.of(engine).stored(col)


# ── config generation ────────────────────────────────────────────────────────
_INIT_CFG_LOCK = threading.Lock()


def _init_cfg(engine: str, url: str, schema: str) -> Path | None:
    """`rivet init` a config ONCE per engine FAMILY, reused by every version.

    One file per (engine, schema): the first version that asks generates it, the
    rest are handed the same path. That is coverage, not just fewer init calls —
    the config born on the OLDEST version is what runs against the NEWEST, so the
    run tests config PORTABILITY across a server upgrade, which nothing here did
    before. `url_env: ORACLE_URL` is what makes it safe: the generated file
    carries no host and no port, only the variable name.

    Measured 2026-09-20: init emits BYTE-IDENTICAL configs across postgres 12-17,
    and across mongo 4.4/8 bar collection order — so generating one PER VERSION
    bought no present coverage, only a guard against future divergence.

    Reuse is also what fixes the original defect rather than working around it:
    `rivet init` REFUSES to overwrite, so a shared name used to let the first
    version of each family create the file and every LATER version fail init,
    silently skipping its verdict cell — 4 of 15 cells graded, 11 skipped
    (postgres 13-18, mongo 5-8, mysql 8.4), measured on two full-matrix runs.
    Asking init only when the file is absent means that refusal never fires.

    The URL goes in as ORACLE_URL on the child's environment — the generated
    configs carry `url_env: ORACLE_URL`. Passing it per call is what the bash
    could not do: its `export` ran inside a `$()` subshell, so the value never
    reached the shell running `rivet check`, which then connected to whatever
    stale URL a previous engine had left behind (a 0-table verdict map for the
    first version of every engine).

    `rivet init` has NO tls flag — it connects to SQL Server with cert validation
    disabled by default (emitting a warn), so a flag here is neither needed nor
    accepted; passing one aborts init with a usage error and yields an empty
    (0-table) verdict map.
    """
    out = work_dir() / f"{engine}_{schema or 'all'}.yaml"
    # Serialised because versions of one family can run CONCURRENTLY: without the
    # lock several would see the file absent at the same instant, all call init on
    # the same path, and all but one hit the no-overwrite refusal — the original
    # defect back in a new costume. Check-and-generate has to be one step.
    with _INIT_CFG_LOCK:
        # Generated by an earlier version of this family: hand it over rather than
        # re-running init, which would hit that same refusal.
        if out.is_file():
            return out
        argv = ["init", "--source-env", "ORACLE_URL"]
        if schema:
            argv += ["--schema", schema]
        argv += ["-o", str(out)]
        ok = rivet(*argv, env={"ORACLE_URL": url}, timeout=NO_TIMEOUT).ok
    return out if ok else None


def _export_config(dest_dir: Path, table: str, fmt: str) -> Path:
    """The config `_export_local` writes for one export."""
    return work_dir() / f"ex_{os.getpid()}_{dest_dir.parent.name}_{dest_dir.name}_{table.replace('.', '_')}_{fmt}.yaml"


def _export_local(
    engine: str,
    url: str,
    table: str,
    dest_dir: Path,
    mode: str,
    fmt: str = "parquet",
    parallel: int | None = None,
    chunk_size: int = 50000,
    log: bool = False,
) -> Proc:
    """Export one table to a LOCAL dir. mode: chunked|full, fmt: parquet|csv.

    Returns the Proc (not a bool) so a caller can tell an intended REFUSAL (rivet exits
    non-zero with a specific message, e.g. CSV cannot serialize an array column) from a
    real export FAILURE — conflating the two let a broken CSV export read as the golden
    refusal. Callers that only need success use `.ok`."""
    # PARENT + name, not name alone. Every caller passes a SUBDIRECTORY of its
    # version-keyed out dir — `out/"users"`, `out/tmt`, `out/f"{tmt}_csv"` — so
    # `dest_dir.name` is a constant ("users", the table) and the version lives one
    # level up (`it_<engine>_<tag>`, `kp_<engine>_<tag>`). A first cut used `.name`
    # alone and claimed it "carries engine+version at every caller"; it carries it
    # at NONE of them, and gate11 caught the survivor as
    # `users-nothing-declared` (pg14) + `users src[150000]!=declared[300000]`
    # (pg18) — two versions on one config, one overwriting the other.
    yaml_path = _export_config(dest_dir, table, fmt)
    shutil.rmtree(dest_dir, ignore_errors=True)
    key_block = Batch.of(engine).key_block(chunk_size, parallel) if mode == "chunked" else "    mode: full"
    tls_block = Engine.of(engine).tls_yaml
    yaml_path.write_text(
        f"source:\n"
        f"  type: {engine}\n"
        f"  url_env: ORACLE_URL{tls_block}\n"
        f"exports:\n"
        f"  - name: {cell_export(yaml_path)}\n"
        f"    table: {table}\n"
        f"{key_block}\n"
        f"    format: {fmt}\n"
        f"    destination: {{type: local, path: {dest_dir}/}}\n"
    )
    env = {"ORACLE_URL": url, **({"RUST_LOG": "info"} if log else {})}
    return rivet("run", "-c", str(yaml_path), env=env, timeout=NO_TIMEOUT)


# ── verdicts: init+check → {table: {strategy, verdict}} == GOLDEN ────────────
def sc_verdicts(led: Ledger, engine: str, tag: str, url: str) -> None:
    """The golden fixes the strategy AND verdict of EVERY seed and garbage table
    per engine, so a divergence (keyset→full regression, a decimal that stops
    bailing, a name-trap that starts keyset'ing) fails the release against a
    checked-in truth. Re-bless on purpose with --bless-verdicts-golden."""
    verdict_map = "{}"
    phantom = 0
    checks: list[Path] = []
    # init WITHOUT --schema on PG scaffolds nothing usable → an empty check.
    for schema in Batch.of(engine).init_schemas:
        scaffolded = _init_cfg(engine, url, schema)
        if scaffolded is not None:
            checks.append(scaffolded)
        elif not checks:
            _failed(led, engine, tag, "verdicts", "-", f"{engine} init failed", "init")
            return

    for cfg_path in checks:
        # `rivet check` writes to stderr — capture both streams.
        out = rivet("check", "-c", str(cfg_path), env={"ORACLE_URL": url}, timeout=NO_TIMEOUT).out
        phantom += sum(1 for line in out.splitlines() if "Heavy chunk" in line)
        verdict_map = run(
            [PY, str(_asset("lib/parse_verdicts.py")), verdict_map], stdin=out
        ).stdout.strip()

    if blessing("verdicts"):
        # Never bless an EMPTY map — a failed connect must fail LOUD, not quietly
        # write a 0-table golden that asserts nothing on the next release.
        if verdict_map in ("", "{}"):
            _failed(
                led, engine, tag, "verdicts", "-",
                f"verdicts[{engine}]: empty map — refusing to bless (check could not connect?)",
                "empty map",
            )
            return
        GOLDEN_VERDICTS.parent.mkdir(parents=True, exist_ok=True)
        golden = read_golden(GOLDEN_VERDICTS, bless=True)
        golden[engine] = json.loads(verdict_map)
        GOLDEN_VERDICTS.write_text(json.dumps(golden, indent=2, sort_keys=True) + "\n")
        _passed(led, engine, tag, "verdicts", "-", f"blessed verdicts[{engine}]", "blessed")
        return

    # Zero phantom heavy-chunk warnings — a cross-check the strategy/verdict
    # golden cannot hold.
    if phantom != 0:
        _failed(
            led, engine, tag, "verdicts", "-",
            f"verdicts: {phantom} phantom heavy-chunk warning(s)",
            f"phantom-heavy-chunk={phantom}",
        )
        return
    try:
        golden = read_golden(GOLDEN_VERDICTS)
    except GoldenUnreadable as e:
        _failed(led, engine, tag, "verdicts", "-", f"verdicts[{engine}]: {e}", "golden unreadable")
        return
    want = json.dumps(golden.get(engine, {}), sort_keys=True)
    got = _json_canon(verdict_map)
    if want in ("", "{}"):
        _failed(led, engine, tag, "verdicts", "-", f"verdicts[{engine}]: {GOLDEN_VERDICTS.name} holds no table for {engine} (bless first)", "no golden")
        return
    if want == got:
        _passed(led, engine, tag, "verdicts", "-", "verdicts match golden (0 phantom)")
    else:
        diff = run([PY, str(_asset("lib/verdict_diff.py")), want, got]).stdout.strip()
        _failed(led, engine, tag, "verdicts", "-", f"verdicts DIVERGED: {diff}", diff)


def typed_seed_faults(engine: str, url: str, table: str, out: Path, fmt: str) -> str:
    """Every cell of a generated type table exported whole as `fmt`, graded against the literal that seeded it ("" when each value arrived)."""
    from . import property_no_silent_null as psn
    from . import typed_seed

    cols, n_rows = [c for c in typed_seed.all_columns(engine) if c.table == table], typed_seed.tables(engine)[table]
    p = _export_local(engine, url, table, out, "full", fmt)
    if not p.ok:
        return f"{table}-{fmt}-export[exit={p.returncode} {first_error(p.stderr)[:200]}] "
    try:
        got = psn.read_parts(out, fmt)
        report = rivet("check", "-c", str(_export_config(out, table, fmt)), "--type-report", "--json", env={"ORACLE_URL": url}, timeout=NO_TIMEOUT)
        bad = []
        for col in cols:
            text = psn.cell_text_graded(engine, col, "none")
            expect = psn.server_text_of(url, table, col.name, n_rows) if text else None
            if text and expect is None:
                bad.append(f"`{col.name}` the source's own text could not be read")
                continue
            res = psn.grade_run(engine, col.name, p, p, psn.fidelity_of(report.stdout, col.name), out, fmt, col, n_rows, "none", list(col.lits),
                                reader=lambda *_: got, expect=expect)
            if res.klass:
                bad.append(f"`{col.name}` {res.klass} {res.detail}")
    except Exception as e:  # noqa: BLE001  (an oracle that cannot read is a FAIL)
        return f"{table}-{fmt}-oracle-error({type(e).__name__}: {str(e)[:200]}) "
    return f"{table}-{fmt}-VALUES-DIFFER({len(bad)} of {len(cols)} columns: {bad[:3]}) " if bad else ""


# ── integrity + types + fidelity ─────────────────────────────────────────────
def sc_integrity_types(led: Ledger, engine: str, tag: str, url: str) -> None:
    """Two independent oracles.

    (1) 150K `users` loss/dup — the source's own count+distinct against DuckDB's
        read of the exported parts.
    (2) The type matrix: every generated column (docs/type-capability-matrix.yaml) exported
        whole to Parquet and to CSV, each cell graded against the literal that seeded it by the
        reader and grader of `no silent null`. Oracle's time-zone probe, which has no literals,
        is compared value by value with the source, its CSV with a golden.
    """
    fails = ""
    out = Scope(engine, tag).dir("it")
    out.mkdir(parents=True, exist_ok=True)

    # (1) users loss/dup — all engines.
    if _export_local(engine, url, "users", out / "users", "chunked").ok:
        scnt = _source_count_distinct(engine, url, "users", "id")
        id_col = Engine.of(engine).row_key
        src = _declared_read(out / "users", ".parquet")
        if src is None:
            fails += "users-nothing-declared "
        else:
            dcnt = _duckdb_list(
                f"SELECT count(*)||' '||count(DISTINCT {id_col}) "
                f"FROM read_parquet({src})"
            )
            if scnt != dcnt:
                fails += f"users src[{scnt}]!=declared[{dcnt}] "
    else:
        fails += "users-export-failed "

    from . import typed_seed

    if engine in typed_seed.ENGINES:
        for tmt in typed_seed.tables(engine):
            fails += "".join(typed_seed_faults(engine, url, tmt, out / f"{tmt}_{fmt}", fmt) for fmt in ("parquet", "csv"))
        for tmt in (t for t in typed_seed.export_tables(engine) if t not in typed_seed.tables(engine)):
            if _export_local(engine, url, tmt, out / tmt, "full").ok:
                psrc = _declared_read(out / tmt, ".parquet")
                if not psrc:
                    fails += f"{tmt}-readback "
                else:
                    # The source is the expected value — a golden rendered by one DuckDB version graded the reader, not rivet.
                    from .value_diff import compare_rows_to_parquet

                    try:
                        n, diffs = compare_rows_to_parquet(engine, url, tmt, f"read_parquet({psrc})")
                    except Exception as e:  # noqa: BLE001 — an oracle that cannot read is a FAIL
                        fails += f"{tmt}-oracle-error({str(e)[:160]}) "
                    else:
                        if not n or diffs:
                            fails += f"{tmt}-VALUES-DIFFER(rows={n} {diffs[:2]}) "
            else:
                fails += f"{tmt}-export "

            # CSV fidelity. rivet REFUSES a nested/array column in CSV (PG text[]
            # → "CSV cannot serialize"), and that refusal is itself a fidelity
            # guarantee: no silent lossy array→CSV. So record the serialized text
            # when it serializes and a refusal SENTINEL when it does not — either
            # way a fixed truth the compare asserts, and a regression that starts
            # emitting a corrupted array flips it.
            csv_dir = out / f"{tmt}_csv"
            pc = _export_local(engine, url, tmt, csv_dir, "full", "csv")
            # bash 3.2 has no globstar, so its `**/*.csv` was really one level
            # deep — mirrored here rather than an unbounded rglob.
            has_csv = bool(list(csv_dir.glob("*/*.csv")) or list(csv_dir.glob("*.csv")))
            refused = (not pc.ok) and re.search(r"cannot serialize|unrepresentable", pc.out, re.IGNORECASE)
            if pc.ok and has_csv:
                # `has_csv` still asks the DISK, because it distinguishes the
                # intended refusal (no csv written at all) from a real failure;
                # the READ is manifest-scoped like every other one here, so a
                # csv part on disk that no manifest declares reads as undelivered
                # rather than as fidelity evidence.
                csrc = _declared_read(csv_dir, ".csv")
                gotc = (
                    _duckdb_json_normalized(
                        f"SELECT * FROM read_csv({csrc}, all_varchar=true, header=true) "
                        f"ORDER BY id"
                    )
                    if csrc
                    else ""
                )
                if not gotc:
                    fails += f"{tmt}-csv-readback "
                elif not _fidelity_check(engine, f"{tmt}__csv", gotc):
                    fails += f"{tmt}-CSV-DIVERGED "
            elif refused:
                if not _fidelity_check(
                    engine, f"{tmt}__csv", '{"csv_writer":"refused-unrepresentable-column"}'
                ):
                    fails += f"{tmt}-CSV-REFUSAL-CHANGED "
            else:
                # not the intended refusal, yet no readable csv: a real export failure
                # (or an empty write) — a bug, not the golden refusal.
                fails += f"{tmt}-CSV-EXPORT-FAILED[exit={pc.returncode}] "

    if blessing("duckdb"):
        _passed(led, engine, tag, "integrity_types", "-", f"blessed duckdb-types[{engine}]", "blessed")
        return
    if not fails:
        _passed(
            led, engine, tag, "integrity_types", "-",
            "integrity+types (loss/dup 0, every type-matrix value equals its seed literal in Parquet and CSV)",
        )
    else:
        _failed(led, engine, tag, "integrity_types", "-", f"integrity+types: {fails}", fails)


# ── keyset_parallel: the parallel-keyset fan-out, end-to-end per engine ──────
def sc_keyset_parallel(led: Ledger, engine: str, tag: str, url: str) -> None:
    """The sequential keyset path is already exercised by integrity_types/load;
    this proves the PARALLEL variant on the same 150K users table.

    Two assertions, because either alone is passable by a broken run:
      (1) the same independent DuckDB loss/dup oracle — no row lost or duplicated
          across the N ranges;
      (2) the run actually FANNED OUT — `parallel: 4` must produce >=2 distinct
          `_pk_w{ridx}_` worker parts, else it silently degraded to sequential
          and the headline feature never engaged while every count still matched.
    """
    elsewhere = Batch.of(engine).sequential_keyset_only
    if elsewhere:
        _skipped(
            led, engine, tag, "keyset_parallel", "-",
            f"keyset_parallel[{engine}]: {elsewhere}",
            f"{engine} na",
            cause=SkipCause.DESIGN,
        )
        return
    out = Scope(engine, tag).dir("kp")
    out.mkdir(parents=True, exist_ok=True)
    if not _export_local(engine, url, "users", out / "users", "chunked", "parquet", 4).ok:
        _failed(led, engine, tag, "keyset_parallel", "-", f"keyset_parallel[{engine}]: export failed", "export")
        return

    fails = ""
    # (1) loss/dup — the SAME independent oracle integrity_types uses, and it stays
    #     the same only if it is manifest-scoped here too: a glob here with a
    #     declared-parts read there would make the shared claim false on the
    #     runner that fans out the most parts.
    scnt = _source_count_distinct(engine, url, "users", "id")
    src = _declared_read(out / "users", ".parquet")
    if src is None:
        fails += "loss/dup-nothing-declared "
    else:
        dcnt = _duckdb_list(
            f"SELECT count(*)||' '||count(DISTINCT id) FROM read_parquet({src})"
        )
        if scnt != dcnt:
            fails += f"loss/dup src[{scnt}]!=declared[{dcnt}] "
    # (2) fan-out — distinct `_pk_w{ridx}_` stamps across the part names.
    workers = len(
        {m for p in (out / "users").rglob("*.parquet") for m in re.findall(r"_pk_w[0-9]+_", str(p))}
    )
    if workers < 2:
        fails += f"fan-out workers={workers} (parallel:4 degraded to sequential) "

    if not fails:
        _passed(
            led, engine, tag, "keyset_parallel", "-",
            f"keyset_parallel (loss/dup 0, fan-out {workers} workers)",
            f"{workers} workers",
        )
    else:
        _failed(led, engine, tag, "keyset_parallel", "-", f"keyset_parallel: {fails}", fails)


# ── load: export TO the object store, then read it back INDEPENDENTLY ────────
def sc_load(led: Ledger, engine: str, tag: str, url: str, store: str) -> None:
    if not store_up(store):
        _skipped(led, engine, tag, "load", store, f"{store} emulator down", "emulator down", cause=SkipCause.ENV,
                 target=readiness.store_target(store))
        return
    # A run-UNIQUE prefix (this run's mktemp token). Part names are run-unique by
    # design, so they never clobber a prior run's — which means a STABLE prefix
    # would make the readback count EVERY past run's parts (N×150k). A fresh
    # prefix per run isolates this run so the count gate compares 150k to 150k,
    # not an accumulation.
    bucket = cfg("store", store, "bucket")
    prefix = Scope(engine, tag).prefix("oracle", store)
    dest = store_dest(store, bucket, prefix)
    if dest is None:
        _skipped(led, engine, tag, "load", store, f"{store}: no dest config", "no dest", cause=SkipCause.ENV)
        return
    yaml_path = Scope(engine, tag).dir("load", store).with_suffix(".yaml")
    tls_block = Engine.of(engine).tls_yaml
    mode_block = Batch.of(engine).key_block(50000)
    yaml_path.write_text(
        f"source:\n"
        f"  type: {engine}\n"
        f"  url_env: ORACLE_URL{tls_block}\n"
        f"exports:\n"
        f"  - name: {cell_export(yaml_path)}\n"
        f"    table: users\n"
        f"{mode_block}\n"
        f"    format: parquet\n"
        f"    destination:\n"
        f"{dest}\n"
    )
    out = rivet("run", "-c", str(yaml_path), env=_store_env(url), timeout=NO_TIMEOUT).out
    # Kept as the bash had it — a transcript grep, not the exit status — so the two
    # implementations classify the same run identically. It is the weaker signal
    # (a data row containing the word "error" trips it); the readback count below
    # is the real oracle.
    if re.search(r"error|failed", out, re.IGNORECASE):
        _failed(
            led, engine, tag, "load", store, f"load→{store} export failed",
            _first_match(out, r"error|fail"),
        )
        return
    try:
        parts = store_parts(store, bucket, prefix, work_dir())
    except StoreReadError as e:
        led.ungraded(engine, tag, "load", store, f"load→{store} readback failed: {e}")
        return
    n = _duckdb_list(f"{parts[0]}SELECT count(*) FROM {parts[1]}") if parts else ""
    scnt = _source_count_distinct(engine, url, "users", "id").split(" ")[0]
    if n and n == scnt:
        from .value_diff import compare_to_parquet

        try:
            bad, one_sided = compare_to_parquet(engine, url, "users", *parts)
        except Exception as e:  # noqa: BLE001 — an oracle that cannot read is a FAIL, never a pass
            _failed(led, engine, tag, "load", store, f"load→{store} value oracle failed: {e}", "oracle-error")
            return
        if bad or one_sided:
            _failed(
                led, engine, tag, "load", store,
                f"load→{store} {n} rows but values differ from the SOURCE: {bad} row(s) each way, "
                f"columns on one side {one_sided}", f"values:{bad}",
            )
        else:
            _passed(led, engine, tag, "load", store,
                    f"load→{store} {n} rows, every value equal to the source (DuckDB)", n)
    elif not n:
        # An EMPTY readback is a delivery failure, not an absent tool, on the stores that
        # need no extra CLI: s3 (DuckDB httpfs) and gcs (the JSON-API pull) are always
        # available, so "" there means the destination holds ZERO parts after a run that
        # exited 0 — the exact "success but delivered nothing → release-ready" shape
        # blessed_path already FAILs. Only azure WITHOUT `az` keeps the SKIP.
        if store in ("s3", "gcs") or (store == "azure" and have("az")):
            _failed(led, engine, tag, "load", store,
                    f"load→{store} delivered 0 rows (source {scnt}) — empty destination after a "
                    f"0-exit run", "empty-destination")
        else:
            _skipped(led, engine, tag, "load", store, f"{store} readback tool unavailable", "no readback tool", cause=SkipCause.ENV)
    else:
        _failed(
            led, engine, tag, "load", store,
            f"load->{store} readback {n} != source {scnt}", f"{n}!={scnt}",
        )


# ── gc_survival (store-level) ────────────────────────────────────────────────
def sc_gc_survival(led: Ledger, engine: str, tag: str, url: str) -> None:
    """Spare an in-flight part while a run is active, delete a true orphan.

    Invoking `gc_orphans` needs a warehouse load target, which the BigQuery stage
    has (real load + gc). Recorded here so the ledger is EXPLICIT about where the
    coverage lives rather than silently missing a row.
    """
    del url
    _skipped(
        led, engine, tag, "gc_survival", "-",
        "gc_survival runs in the BigQuery stage (needs a warehouse load target)",
        "covered in BQ stage",
        cause=SkipCause.DESIGN,
    )


def sc_load_pool(led: Ledger, engine: str, tag: str, url: str) -> None:
    """`rivet load --pool N` at full width — implemented in the BigQuery stage.

    Same shape as `sc_gc_survival` and for the same reason: the pool is graded by
    loading real tables into a real warehouse, so the check needs a load TARGET
    that only the BigQuery stage has. The row is recorded here rather than left
    out, so the ledger says WHERE the coverage lives instead of going quiet about
    a scenario it lists.
    """
    del url
    _skipped(
        led, engine, tag, "load_pool", "-",
        "load_pool runs in the BigQuery stage (needs a warehouse load target)",
        "covered in BQ stage",
        cause=SkipCause.DESIGN,
    )


def run_cloud_scenarios(led: Ledger, engine: str, tag: str, url: str) -> None:
    """The scenarios of one engine×version that read a real bucket from BigQuery; one table each, the cost is the round-trip."""
    from . import blessed_flow, blessed_path

    state_url = os.environ.get("RIVET_GATE_STATE_URL", "") or os.environ.get("RIVET_CDC_STATE_URL", "")
    with led.span(f"{engine}: bigquery cycle"):
        blessed_path.sc_bq_cycle(led, engine, tag, url, blessed_path.GOLDEN_TABLES[0])
    with led.span(f"{engine}: blessed flow load"):
        blessed_flow.sc_blessed_flow_load(led, engine, tag, url, state_url)


def run_scenarios(led: Ledger, engine: str, tag: str, url: str) -> None:
    """Every batch scenario for one engine×version, in the gate's order."""
    batch = Batch.of(engine)
    why, short = batch.unreadable()
    if why:
        _skipped(led, engine, tag, "all", "-", f"{engine}: {why}", short, cause=SkipCause.ENV)
        return
    with led.split(f"{engine} {tag}: golden"):
        sc_verdicts(led, engine, tag, url)
        sc_integrity_types(led, engine, tag, url)
    from .sentinels import sc_sentinels

    with led.span(f"{engine}: sentinels"):
        sc_sentinels(led, engine, tag, url)
    # When blessing the local goldens (verdicts + duckdb-type) the store loads add
    # nothing — skip them.
    if blessing("verdicts") or blessing("duckdb"):
        return
    with led.span(f"{engine}: keyset_parallel"):
        sc_keyset_parallel(led, engine, tag, url)
    from .keyset_skew import sc_keyset_skew

    with led.span(f"{engine}: keyset_skew"):
        sc_keyset_skew(led, engine, tag, url)
    batch.own_keyset(led, tag, url)
    # The one integrity column a reader is asked to trust, checked by something
    # that is not rivet — see rowhash.py for why the in-tree auditor cannot.
    from . import corruption, rowhash

    if batch.no_row_hash:
        _skipped(led, engine, tag, "row_hash", "-", f"row_hash[{engine}]: {batch.no_row_hash}", "fixture", cause=SkipCause.DESIGN)
    else:
        rowhash.verify_row_hash(led, engine, tag, url)
    # The NEGATIVE half: does verification fail when the data is wrong?
    corruption.verify_corruption_is_detected(led, engine, tag, url)
    # The CDC sink has its OWN accumulator and manifests — proving the batch leg
    # detects corruption says nothing about this one.
    if batch.no_cdc_corruption:
        _skipped(led, engine, tag, "cdc_corruption_is_detected", "-",
                 f"cdc-corruption[{engine}]: {batch.no_cdc_corruption}", "na", cause=SkipCause.DESIGN)
    else:
        corruption.verify_cdc_corruption_is_detected(led, engine, tag, url)
    # reconcile and validate check DIFFERENT sides; the pair is the claim.
    corruption.verify_reconcile_and_validate_cover_both_sides(led, engine, tag, url)
    # Is the schema fingerprint sensitive to a real schema change at all?
    from . import schema_drift

    schema_drift.verify_schema_fingerprint_moves_with_the_schema(led, engine, tag, url)
    with led.span(f"{engine}: load (all stores)"):
        for store in cfg("stores").split():
            sc_load(led, engine, tag, url, store)
    batch.own_loads(led, tag, url)
    # The COMMAND CHAIN, end to end. Both of these were registered in
    # docs/release-gate-matrix.yaml as `test` while `verify_blessed_path` had no
    # caller anywhere in the tree — the matrix guard checks that a gate function
    # has a ROW, not that anything calls it, so a dead check reads as coverage.
    # `every_test_cell_has_a_call_site` now closes that.
    from . import blessed_flow, blessed_path

    state_url = os.environ.get("RIVET_GATE_STATE_URL", "") or os.environ.get(
        "RIVET_CDC_STATE_URL", ""
    )
    # The halves share no destructive state — path READS the golden tables and issues
    # no DDL, flow owns its exports and its `orc_cdc_probe` behind a per-engine lock —
    # and every cell already takes `cell_gate()`, so running them together cannot exceed
    # the global cap. Sequential, they were a barrier that held the matrix at ~6x
    # concurrency against a cap of 16. Own buffered child each, or the lines interleave.
    from concurrent.futures import ThreadPoolExecutor

    def _half(name, run):
        child = led.buffered_child()
        err = None
        with child.span(f"{engine}: {name}"):
            try:
                run(child)
            except BaseException as e:  # noqa: BLE001 — re-raised after the flush
                err = e
        return child, err

    with ThreadPoolExecutor(max_workers=2) as ex:
        halves = list(ex.map(lambda a: _half(*a), (
            ("blessed_path",
             lambda l: blessed_path.verify_blessed_path(l, engine, tag, url, state_url=state_url)),
            ("blessed_flow",
             lambda l: blessed_flow.sc_blessed_flow(l, engine, tag, url, state_url=state_url)),
        )))
    for child, _ in halves:
        child.flush_into(led)
    for _, err in halves:
        if err is not None:
            raise err
    # Does the chain above have working oracles at all? Breaks each artifact
    # class and requires the matching stage to go RED — a green stage that was
    # never red is unverified, and this module's own first draft had one.
    blessed_flow.sc_not_inert(led, engine, url, state_url, tag)


# ── state-migration parity PREFLIGHT (source-agnostic, runs once) ────────────
def battery_skips(skip_log: Path) -> list[str]:
    """The offline battery's self-skips no gate stage grades (`<test> — <why>`): each is a green test that ran nothing."""
    return [f"{k} — {v}" for k, v in self_skipped(skip_log).items()
            if k not in SKIP_ALLOWED and not state_lib.selected(k)]


def verify_state_migrations(led: Ledger) -> None:
    """The state layer has TWO migration arrays — MIGRATIONS (SQLite) and
    PG_MIGRATIONS (Postgres) — behind a dialect seam that ASSUMES they stay
    type-compatible, and nothing verified it: a Postgres-only schema drift (the
    int4 keyset_range bug) was invisible to every SQLite unit test.

    This INITs (migrates) and RUNs the state-exercising golden fixtures on BOTH
    backends and compares, driving the RED-proven live parity tests through the
    RELEASE binary so the gate blesses what actually ships. A schema drift aborts
    the Postgres run → the parity assert fails → NOT RELEASABLE.

    Needs a Postgres STATE db (RIVET_TEST_STATE_URL), the source Postgres on
    :5432, and cargo; SKIP with no state URL or cargo, refused before the first cell
    when a server is down.
    """
    state_url = os.environ.get("RIVET_TEST_STATE_URL", "")
    if not state_url:
        _skipped(
            led, "state", "migrations", "parity", "-",
            "state-migration parity: no Postgres STATE url (set RIVET_TEST_STATE_URL)",
            "no state url",
            cause=SkipCause.ENV,
        )
        return
    # The url MUST be postgres. The underlying tests self-skip (plain `return`) on
    # any other scheme, which libtest counts as PASSED — so RIVET_TEST_STATE_URL=
    # sqlite://… would print a green "SQLite == Postgres" having verified NOTHING.
    if not Engine.of("postgres").serves(state_url):
        _skipped(
            led, "state", "migrations", "parity", "-",
            "state-migration parity: RIVET_TEST_STATE_URL is not a postgres url",
            "non-postgres url",
            cause=SkipCause.ENV,
        )
        return
    if not have("cargo"):
        _skipped(led, "state", "migrations", "parity", "-", "state-migration parity: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    led.phase("State-migration parity (SQLite vs Postgres state, RED-proven, release binary)")
    # The test binary itself is debug (fast to build) and only ORCHESTRATES — the
    # rivet process it spawns is the RELEASE binary via RIVET_BIN, so the gate
    # blesses what ships. Two legs: the parity fixtures on a FRESH db (live_suite)
    # and the state lib tests with the URL (state_lib.py, the selection CI runs too),
    # among them the in-place UPGRADE path from a populated v18 db.
    log_path = work_dir() / "state_parity.log"
    fresh = run(
        # nextest (process-per-test). `state_parity_` is a PREFIX: the SUBSTRING
        # form matches its 3 tests, while the `$`-anchored form matches NONE —
        # which would leave this leg green over zero tests (measured, not argued).
        ["cargo", "nextest", "run", "--manifest-path", str(ROOT / "Cargo.toml"),
         "--test", "live_suite", "--run-ignored", "all", "--no-fail-fast",
         "-E", "test(state_parity_) or test(/pg_keyset_range_round_trips_and_commits$/)"],
        env={**release_bin_env(), "RIVET_TEST_STATE_URL": state_url},
        timeout=NO_TIMEOUT,
    )
    transcript = fresh.out
    upgrade = None
    if fresh.ok:
        upgrade_skips = work_dir() / "state_parity.skips"
        upgrade_skips.write_text("")
        upgrade = run(
            state_lib.argv(),
            env={"RIVET_TEST_STATE_URL": state_url, "RIVET_SKIP_LOG": str(upgrade_skips)},
            timeout=NO_TIMEOUT,
        )
        transcript += upgrade.out
        vacuous = state_lib.vacuous(upgrade.out, self_skipped(upgrade_skips))
        if vacuous:
            transcript += "\nGATE: named upgrade test(s) did not run or SELF-SKIPPED: " + "; ".join(vacuous) + "\n"
            upgrade = Proc(upgrade.argv, 1, upgrade.stdout, upgrade.stderr)
    log_path.write_text(transcript)
    if fresh.ok and upgrade is not None and upgrade.ok:
        _passed(
            led, "state", "migrations", "parity", "-",
            "state-migration parity: SQLite == Postgres (fresh + upgrade + shared-state concurrency)",
        )
    else:
        _failed(
            led, "state", "migrations", "parity", "-",
            "state-migration parity FAILED — a schema drift between MIGRATIONS and "
            f"PG_MIGRATIONS (see {log_path})",
            _first_match(transcript, r"GATE: named|must succeed|cannot convert|FAILED"),
        )



def _drive_live_tests(
    led: Ledger, area: str, a: str, b: str, phase: str, tests: list[str],
    log_name: str, fail_msg: str,
) -> None:
    """Run named live_suite tests through the RELEASE binary (RIVET_BIN).

    EXACT names under nextest, for two reasons a critic RED-proved on the first
    version (2026-08-29):

    1. libtest's positional filters are SUBSTRINGS, and the old guard compared
       the SUM of `test result: ok. N passed` against the COUNT of names. The
       three network-fault names expand to six tests (engine siblings), so
       renaming the one CDC test away still passed with five siblings covering
       the count — the single binlog-cut test silently left the gate while the
       docstring claimed "a renamed test cannot un-gate this row". Now every
       NAMED test must appear as its own `PASS` line.
    2. `tests/live_suite.rs` states in its own header that running the
       consolidated suite WITHOUT nextest loses the per-test process isolation
       these fault-injection tests depend on. The first version did exactly
       what that header forbids.

    A test that SELF-SKIPS (skip_live) is a vacuous pass — libtest and nextest
    both count it green. `RIVET_SKIP_LOG` is the harness's own mechanism for
    that; it was never wired to anything, so this drives it for every leg.
    """
    led.phase(phase)
    log_path = work_dir() / log_name
    skip_log = work_dir() / f"{log_name}.skips"
    skip_log.write_text("")
    # `test(=X)` matches the FULL nextest name (`<module>::<fn>`), so the bare
    # fn name never matches; anchor the regex form at the end instead.
    expr = nextest_filter(tests)
    RAN_LIVE_TESTS.update(tests)
    res = run(
        ["cargo", "nextest", "run", "--manifest-path", str(ROOT / "Cargo.toml"),
         "--test", "live_suite", "--run-ignored", "all", "--no-fail-fast", "-E", expr],
        env={**release_bin_env(), "RIVET_SKIP_LOG": str(skip_log)},
        timeout=3600,
    )
    log_path.write_text(res.out)
    # Each NAMED test must have its own PASS line — not a count that siblings
    # can satisfy. nextest prints `PASS [   1.234s] (1/6) <binary> <module>::<name>`.
    # LEAK counts as passed: nextest labels a test LEAK when it PASSED but left a
    # handle or child process open past its end, and its own summary says so
    # ("6 tests run: 6 passed (2 leaky)"). Matching only `PASS` read a green run
    # as "this named test never passed" and failed the row (gate #9, the gremlin
    # binlog-cut cell, green in gate #8 and green in its own log here).
    passed = nextest_passed(res.out)
    missing = [t for t in tests if not test_passed(t, passed)]
    skipped = [f"{k} — {v}" for k, v in self_skipped(skip_log).items() if k not in SKIP_ALLOWED]
    if missing:
        _failed(
            led, area, a, b, "-",
            f"{fail_msg}: named test(s) never passed: {', '.join(missing)} — a "
            f"renamed or filtered-out test silently un-gates this row (see {log_path})",
            "named test missing",
        )
    elif skipped:
        _failed(
            led, area, a, b, "-",
            f"{fail_msg}: {len(skipped)} test(s) SELF-SKIPPED, which libtest counts "
            f"as green: {'; '.join(skipped[:3])} — bring the infrastructure up or "
            f"the row grades nothing",
            "vacuous self-skip",
        )
    elif res.ok:
        _passed(led, area, a, b, "-",
                f"{fail_msg}: {len(tests)} named test(s) green through the release binary")
    else:
        _failed(led, area, a, b, "-", f"{fail_msg} FAILED (see {log_path})",
                _first_match(res.out, r"FAIL |panicked|error"))


def verify_network_faults(led: Ledger) -> None:
    """Release-gate leg for the `network_faults` infra row: a slow link is tolerated, a
    dead proxy is refused by the recorded cause, a Postgres connection reset mid-stream is
    retried to an exact result, a MongoDB scan cut before its first part is retried to an
    exact result, and the CDC binlog cut fails loud then recovers without a gap, end-to-end
    through the release binary. MySQL mid-stream retry is not in this row."""
    if not have("cargo"):
        _skipped(led, "infra", "network", "faults", "-", "network-faults: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    _drive_live_tests(
        led, "infra", "network", "faults",
        "Network faults (toxiproxy: latency, dead proxy, mid-stream reset retry, mid-row cut retry, CDC mid-stream cut)",
        # Every engine sibling by its own whole name: the filter matches whole names since
        # 2026-09-26, so the MySQL and Mongo variants the old suffix match pulled in are listed.
        [
            "export_survives_transient_latency_added_via_toxiproxy",
            "mysql_export_survives_transient_latency_added_via_toxiproxy",
            "mongo_export_survives_transient_latency_added_via_toxiproxy",
            "export_fails_cleanly_when_toxiproxy_is_disabled_before_run",
            "mysql_export_fails_cleanly_when_toxiproxy_is_disabled_before_run",
            "export_recovers_after_mid_stream_connection_reset_with_retries",
            "chunked_export_recovers_after_mid_stream_connection_reset",
            "mongo_export_recovers_after_mid_stream_connection_cut_with_retries",
            "gremlin_cdc_binlog_cut_mid_drain_fails_loud_then_recovers",
            "postgres_export_retries_a_connection_cut_in_the_middle_of_a_row_and_delivers_exactly_once",
            "mysql_export_retries_a_connection_cut_in_the_middle_of_a_row_and_delivers_exactly_once",
        ],
        "network_faults.log",
        "network faults under toxiproxy",
    )


def verify_tls_required(led: Ledger) -> None:
    """Release-gate leg for the `tls_required` infra row's POLICY half: a remote
    plaintext DSN is refused loudly, loopback plaintext is allowed, and an
    enforced-TLS config is not silently overridden by `sslmode=disable` in the
    URL. The residual (a real TLS handshake against a verified cert) still
    needs a TLS-provisioned service and stays named in the matrix row."""
    if not have("cargo"):
        _skipped(led, "infra", "tls", "policy", "-", "tls-policy: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    _drive_live_tests(
        led, "infra", "tls", "policy",
        "TLS policy (remote plaintext loud, loopback allowed, enforced not overridden)",
        [
            "sec_remote_plaintext_pg_is_loud",
            "sec_loopback_plaintext_pg_is_allowed",
            "sec_enforced_tls_is_not_overridden_by_url_sslmode_disable",
        ],
        "tls_policy.log",
        "TLS policy",
    )


def verify_auth(led: Ledger) -> None:
    """Release-gate leg for the `auth` infra row's SCRAM half: a least-privilege
    SCRAM login exports every document (harm probe denial degrades, never
    fails the run), and a WRONG password fails loud naming authentication with
    zero parquet written. x509 cert auth stays the named residual."""
    if not have("cargo"):
        _skipped(led, "infra", "mongo", "auth", "-", "mongo-auth: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    _drive_live_tests(
        led, "infra", "mongo", "auth",
        "Mongo SCRAM auth (least-privilege export + wrong-password loud refusal)",
        [
            "mongo_readonly_login_exports_despite_denied_harm_probe",
            "mongo_wrong_password_fails_loud_and_writes_nothing",
        ],
        "mongo_auth.log",
        "mongo SCRAM auth",
    )


def verify_cdc_standby(led: Ledger) -> None:
    """Release-gate leg for the `cdc_standby` infra row: bounded CDC against a
    PostgreSQL STANDBY must fail LOUD with the actionable escape. The live test
    self-skips (a plain `return`, which libtest counts as PASSED) when :5436 is
    down — so this leg probes the port ITSELF and reports SKIP rather than
    running the test and reading its self-skip as green (the vacuous-skip class
    the state-parity leg documents)."""
    if not have("cargo"):
        _skipped(led, "infra", "pg", "cdc-standby", "-", "cdc-standby: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    RAN_LIVE_TESTS.add(CDC_STANDBY_TEST)
    if not readiness.reach_tcp("127.0.0.1", 5436):
        _replica_down(led, "cdc-standby", ":5436 unreachable", "python3 -m dev.pytools.cdc_stand standby", 5436)
        return
    _drive_live_tests(
        led, "infra", "pg", "cdc-standby",
        "CDC on a PostgreSQL standby (bounded run must fail loud, actionable)",
        [CDC_STANDBY_TEST],
        "cdc_standby.log",
        "CDC standby loud-fail",
    )



#: The offline battery runs on the default state backend, and its planted verdicts are not the gate's.
OFFLINE_ENV = ("env", "-u", "RIVET_STATE_URL", "-u", "RIVET_GATE_STATE_URL", "-u", "RIVET_TEST_STATE_URL", "-u", "RIVET_ORACLE_LOG")


def verify_live_only_coverage(led: Ledger) -> None:
    """The live-only claim, MEASURED. mutants.toml's whole-function exclusions
    assert "no offline test reaches this body"; this leg runs the offline
    battery under cargo-llvm-cov and has dev/pytools/live_only_cov.py classify
    every exclusion: confirmed (zero coverage), adjudicated (executed offline
    with the reason pinned in the tool), or CONTRADICTED (executed, no reason
    — the exclusion hides gradable mutants). Fails on any contradiction.
    SKIP when cargo-llvm-cov is absent — never a vacuous pass."""
    if not have("cargo"):
        _skipped(led, "infra", "live-only", "coverage", "-", "live-only-cov: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    probe = run(["cargo", "llvm-cov", "--version"], timeout=60)
    if not probe.ok:
        # The coverage adjudication needs the tool; the offline battery it runs does not,
        # and must never leave the gate with the tool.
        _skipped(
            led, "infra", "live-only", "coverage", "-",
            "live-only-cov: cargo-llvm-cov not installed (cargo install cargo-llvm-cov)",
            "no llvm-cov",
            cause=SkipCause.ENV,
        )
        skip_log = work_dir() / "offline_battery.skips"
        skip_log.write_text("")
        plain = run(
            [*OFFLINE_ENV, "cargo", "nextest", "run", "--no-fail-fast", "--manifest-path", str(ROOT / "Cargo.toml")],
            env={"RIVET_SKIP_LOG": str(skip_log)},
            timeout=NO_TIMEOUT,
        )
        log = ROOT / "target" / "gate-failures" / f"offline_battery-{os.getpid()}.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text(plain.out)
        skipped = battery_skips(skip_log)
        if plain.ok and skipped:
            _failed(led, "infra", "offline", "battery", "-",
                    f"offline battery: {len(skipped)} test(s) SELF-SKIPPED and no gate stage grades them: "
                    f"{'; '.join(skipped[:3])}", "vacuous self-skip")
        elif plain.ok:
            _passed(led, "infra", "offline", "battery", "-",
                    "offline battery (lib + offline suites) passes without coverage")
        else:
            _failed(
                led, "infra", "offline", "battery", "-",
                f"offline battery FAILED: {_first_red(plain.out)} · "
                f"full output: {log}",
                _first_red(plain.out),
            )
        return
    led.phase("Live-only coverage (mutants.toml exclusions vs measured offline coverage)")
    lcov = work_dir() / "offline.lcov"
    # `env -u`: the gate's Postgres pass exports RIVET_STATE_URL globally, which
    # rewires the STATE BACKEND under the lib's unit tests — three
    # pipeline::cli state tests failed against the shared Postgres on the first
    # gated run (2026-08-29). The coverage question is about the DEFAULT
    # offline battery, so the state overrides are stripped for this leg only.
    skip_log = work_dir() / "offline_battery.skips"
    skip_log.write_text("")
    with led.split("live-only coverage llvm-cov battery"):
        build = run(
            [*OFFLINE_ENV, "cargo", "llvm-cov", "nextest", "--workspace", "--no-fail-fast", "--lcov", "--output-path", str(lcov)],
            env={"RIVET_SKIP_LOG": str(skip_log)},
            timeout=NO_TIMEOUT,
        )
    # Kept outside the run's work dir, which the gate deletes — the message must name a file that exists.
    log = ROOT / "target" / "gate-failures" / f"live_only_cov-{os.getpid()}.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text(build.out)
    if not build.ok:
        _failed(
            led, "infra", "live-only", "coverage", "-",
            f"live-only-cov: the instrumented offline battery FAILED: "
            f"{_first_red(build.out)} · full output: {log}",
            _first_red(build.out),
        )
        return
    skipped = battery_skips(skip_log)
    if skipped:
        _failed(
            led, "infra", "live-only", "coverage", "-",
            f"live-only-cov: {len(skipped)} offline test(s) SELF-SKIPPED and no gate stage grades them: "
            f"{'; '.join(skipped[:3])} · full output: {log}",
            "vacuous self-skip",
        )
        return
    with led.split("live-only coverage classify"):
        verdict = run(
            [sys.executable, str(ROOT / "dev/pytools/live_only_cov.py"), str(lcov)],
            timeout=600,
        )
    if verdict.ok:
        _passed(
            led, "infra", "live-only", "coverage", "-",
            "live-only exclusions hold: "
            + next((ln.strip() for ln in verdict.out.strip().splitlines()
                    if "confirmed" in ln), verdict.out.strip()[:120]),
        )
    else:
        _failed(
            led, "infra", "live-only", "coverage", "-",
            "live-only exclusion not held by measured offline coverage:\n" + verdict.out,
            _first_match(verdict.out, r"(UNRESOLVED|CONTRADICTED)[^:]*: [1-9]"),
        )


# ── coverage-ledger drift-guards PREFLIGHT (offline, runs ONCE) ──────────────
def verify_coverage_matrices(led: Ledger) -> None:
    """Run every docs/*-matrix.yaml drift-guard so the go/no-go gate itself blocks
    on a rotted ledger, not just CI. A drifted matrix means the coverage claims a
    release rests on are stale → NOT RELEASABLE. SKIP when cargo is absent."""
    if not have("cargo"):
        _skipped(led, "coverage", "matrices", "ledger", "-", "coverage matrices: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    led.phase("Coverage-ledger drift-guards (all docs/*-matrix.yaml)")
    log_path = work_dir() / "matrices.log"
    p = run(
        ["cargo", "test", "--manifest-path", str(ROOT / "Cargo.toml"),
         "--test", "offline_suite", "matrix_guard"],
        timeout=NO_TIMEOUT,
    )
    log_path.write_text(p.out)
    if p.ok:
        _passed(led, "coverage", "matrices", "ledger", "-", "coverage matrices: all ledgers drift-free")
    else:
        _failed(
            led, "coverage", "matrices", "ledger", "-",
            f"coverage matrices: a ledger drifted (see {log_path})",
            _first_match(p.out, r"FAILED|panicked|assertion"),
        )


# ── replica-read PREFLIGHT (prod topology: reading from a read-replica) ──────
def verify_replica_read(led: Ledger) -> None:
    """Prod often hands you a read REPLICA, not the master ("we have no master
    access"), while the rest of the gate reads every engine's primary. This drives
    the RED-proven replica test: rivet reads the mysql-replica's OWN re-logged
    binlog (log_replica_updates) after the primary's changes stream to it, proving
    the no-master-access topology end to end.

    Needs the `replica` compose profile (mysql-primary :3308 → mysql-replica
    :3309); FAIL when it is down unless given up by `--without-replica-topologies`.
    """
    if not have("cargo"):
        _skipped(led, "replica", "read", "-", "-", "replica read: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    # Registered up front, whatever the ports say: these rows are the verdict on their
    # tests, so the derived live-modules cell must not run them a second time.
    RAN_LIVE_TESTS.update([REPLICA_READ_TEST, *(test for _, _, test, _ in REPLICA_CELLS)])
    if not readiness.reach_tcp("127.0.0.1", 3309):
        _replica_down(led, "read", "no mysql-replica :3309",
                      "docker compose --profile replica up -d mysql-primary mysql-replica", 3309)
        return
    led.phase(
        "Replica read (rivet captures a read-replica's re-logged binlog — "
        "the no-master-access topology)"
    )
    log_path = work_dir() / "replica.log"
    p = run(
        # nextest (process-per-test): tests/live_suite.rs's own header says the
        # consolidated suite loses that isolation under the default libtest
        # harness, where `--test-threads=1` was the mitigation.
        ["cargo", "nextest", "run", "--manifest-path", str(ROOT / "Cargo.toml"),
         "--test", "live_suite", "--run-ignored", "all", "--no-fail-fast",
         "-E", f"test(/::{REPLICA_READ_TEST}$/)"],
        env=release_bin_env(),
        timeout=NO_TIMEOUT,
    )
    log_path.write_text(p.out)
    if p.ok:
        _passed(
            led, "replica", "read", "-", "-",
            "replica read: rivet captures changes from the replica's re-logged binlog",
        )
    else:
        _failed(
            led, "replica", "read", "-", "-",
            f"replica read FAILED — rivet could not read from the replica (see {log_path})",
            _first_match(p.out, r"FAILED|panic|assert|error"),
        )

    # The other replica topologies, one row each: a missing service FAILS its own row
    # (or SKIPs it by name under the escape) and never hides the rows after it.
    for label, ports, test, hint in REPLICA_CELLS:
        down = [port for port in ports if not readiness.reach_tcp("127.0.0.1", port)]
        if down:
            _replica_down(led, label, "port(s) " + ", ".join(f":{p}" for p in down) + " closed", hint, down[0])
            continue
        cell_log = work_dir() / f"replica_{label}.log"
        p = run(
            ["cargo", "nextest", "run", "--manifest-path", str(ROOT / "Cargo.toml"),
             "--test", "live_suite", "--run-ignored", "all", "--no-fail-fast", "-E", f"test(/::{test}$/)"],
            env=release_bin_env(),
            timeout=NO_TIMEOUT,
        )
        cell_log.write_text(p.out)
        if p.ok:
            _passed(led, "replica", label, "-", "-", f"replica {label}: {test.replace('_', ' ')}")
        else:
            _failed(
                led, "replica", label, "-", "-",
                f"replica {label} FAILED (see {cell_log})",
                _first_match(p.out, r"FAILED|panic|assert|error"),
            )


#: The MySQL re-logging replica test `verify_replica_read` drives first.
REPLICA_READ_TEST = "cdc_reads_changes_from_a_replica"
#: The PostgreSQL standby test `verify_cdc_standby` drives.
CDC_STANDBY_TEST = "roast_pg_cdc_bounded_on_a_standby_fails_loud"

# The named escape for a replica stand that is down, spelled like regression.py's: one
# flag, one env var, one reader; `__main__` publishes argv into the env after parsing.
_REPLICA_ESCAPE_FLAG = "--without-replica-topologies"
_REPLICA_ESCAPE_ENV = "RIVET_ORACLE_WITHOUT_REPLICA_TOPOLOGIES"


def without_replica_topologies() -> bool:
    """True when the operator DELIBERATELY gave up every replica/standby topology row."""
    return os.environ.get(_REPLICA_ESCAPE_ENV, "").strip().lower() not in ("", "0", "false", "no", "off")


def set_without_replica_topologies(on: bool) -> None:
    """Publish the escape into the environment (one writer, after argv is parsed)."""
    if on:
        os.environ[_REPLICA_ESCAPE_ENV] = "1"
    else:
        os.environ.pop(_REPLICA_ESCAPE_ENV, None)


def _replica_down(led: Ledger, label: str, what: str, hint: str, port: int = 0) -> None:
    """A replica topology that is down FAILS its row (INFRA when its port answered earlier in this run) — SKIP only under the named escape."""
    if port and led.incident("replica", label, "-", "-", f"replica {label}: {what}", "replica stand down", readiness.tcp_target("127.0.0.1", port)):
        return
    if without_replica_topologies():
        _skipped(led, "replica", label, "-", "-",
                 f"replica {label}: {what} — GIVEN UP on purpose by {_REPLICA_ESCAPE_FLAG} "
                 f"({hint}). This run does NOT grade the replica topologies and cannot support a tag.",
                 f"no replica (given up by {_REPLICA_ESCAPE_FLAG}: NOT release-graded)", cause=SkipCause.REDUCED)
        return
    _failed(led, "replica", label, "-", "-",
            f"replica {label}: {what} — the release gate is the ONLY runner of this topology "
            f"(CI skips it by name), so a down stand is an ungraded release, not a skip. "
            f"Start it: {hint}; or give every replica row up by name with {_REPLICA_ESCAPE_FLAG}.",
            "replica stand down")


# Replica topologies beyond the MySQL re-logging replica: (row, ports, test, how to start).
REPLICA_CELLS: list[tuple[str, tuple[int, ...], str, str]] = []


def _topology(hint: str, ports: tuple[int, ...], *cells: tuple[str, str]) -> None:
    """Enter the (row, test) cells of one replica stand: its ports and how to start it."""
    REPLICA_CELLS.extend((label, ports, test, hint) for label, test in cells)


_topology(
    "docker compose --profile replica up -d mysql-primary mysql-replica-nolog",
    (3308, 3310),
    ("mysql-no-relog", "cdc_from_a_replica_that_does_not_relog_refuses_instead_of_capturing_nothing"),
)
_topology(
    "python3 -m dev.pytools.cdc_stand standby",
    (5436, 5437),
    ("postgres-standby", "pg_cdc_streams_changes_from_a_standby_in_continuous_mode"),
    ("postgres-standby-snapshot", "an_initial_snapshot_stream_runs_continuously_from_a_standby"),
    # PostgreSQL: the slot lives on the server, so the standby has none. With a checkpoint
    # that is refused; without one the gap is lost (an oracle-graded known defect); following
    # the failover is a strict known defect.
    ("postgres-failover-refused", "a_pg_failover_to_the_standby_with_a_checkpoint_is_refused_not_resumed_on_a_new_slot"),
    ("postgres-failover-no-checkpoint-known-defect", "a_pg_failover_to_the_standby_without_a_checkpoint_loses_the_rows_written_during_the_switch"),
    ("postgres-failover-follow-known-defect", "pg_cdc_follows_a_failover_to_the_standby"),
)
_topology(
    "docker compose --profile replica up -d mssql-ag-primary mssql-ag-secondary && dev/mssql-ag/setup.py",
    (1440, 1441),
    ("mssql-secondary", "mssql_cdc_reads_changes_from_a_readable_secondary"),
    ("mssql-failover-checkpoint", "mssql_checkpoint_follows_a_failover_to_the_secondary"),
)
_topology(
    "docker compose --profile replica up -d mongo-rs2-a mongo-rs2-b",
    (27022, 27023),
    ("mongo-secondary", "mongo_cdc_streams_changes_from_a_secondary"),
    # MongoDB: the resume token lives in the shared oplog, so the stream follows.
    ("mongo-failover-follows", "mongo_cdc_follows_a_failover_to_another_replica_set_member"),
)
_topology(
    "docker compose --profile cdc --profile replica up -d mssql-cdc mssql-ag-primary && dev/mssql-ag/setup.py",
    (1434, 1440),
    # SQL Server's checkpoint carries the database identity: refused on another server's
    # database or after a restore, followed across an availability-group failover.
    ("mssql-foreign-checkpoint", "mssql_checkpoint_from_another_database_is_refused"),
)
_topology(
    "docker compose --profile cdc up -d mssql-cdc",
    (1434,),
    ("mssql-restored-checkpoint", "mssql_checkpoint_on_a_database_restored_from_backup_is_refused"),
)
_topology(
    "docker compose --profile replica up -d mysql-primary mysql-replica",
    (3308, 3309),
    # MySQL's checkpoint carries the server identity: a switch from the replica to another
    # cluster member is refused, never resumed at the old server's binlog coordinates.
    ("mysql-failover-refused", "a_failover_to_another_cluster_member_is_refused_not_resumed_at_foreign_coordinates"),
    # Strict known defect: following that failover by GTID is not implemented. The row passes
    # while the run is refused and fails ("did not panic") the day rivet follows it.
    ("mysql-failover-follow-known-defect", "cdc_follows_a_failover_to_another_cluster_member_by_gtid"),
)


def verify_pool_e2e(led: Ledger) -> None:
    """The pool scheduler's e2e flow AS A GATE STAGE (#166 GA): drives the
    dedicated toxiproxy scenario — `apply --pool 2` on a multi-export config
    (one heavy + three parallel_safe) through a BANDWIDTH-CAPPED source link,
    exact per-export rows via independent DuckDB readback, plus the
    predicted-vs-actual makespan contract on stderr, and the --resume
    defer-not-drop twin. The shared-link cap is the field pathology (60 workers
    splitting one ~0.25 MB/s tunnel), so this is the honest shape to gate the
    LPT model in — not an uncontended localhost.

    Needs toxiproxy (:8474) and the main postgres (:5432).
    """
    if not have("cargo"):
        _skipped(led, "pool", "e2e", "-", "-", "pool e2e: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    _run_pool_module(
        led,
        test_filter="live_pool_toxiproxy::pool_apply",
        scenario="e2e",
        phase="Pool scheduler e2e (apply --pool through a bandwidth-capped link — "
        "exact rows + the predicted-vs-actual makespan contract)",
        ok_detail="pool e2e: bandwidth-capped --pool run exact + self-grading; resume defers, drops nothing",
    )


def verify_batch_resume(led: Ledger) -> None:
    """`rivet run --resume` after a crash, per runner and engine: the live_chunked_recovery
    and live_resume modules, each case a ledger row. The blessed chain applies a sealed
    plan, where `--resume` is ignored, so this cell is the gate's only real resume."""
    _run_live_modules(led, "resume", "batch resume",
                      "`rivet run --resume` after a crash (live_chunked_recovery + live_resume)",
                      ["live_chunked_recovery", "live_resume"])


def verify_audit_suspects(led: Ledger) -> None:
    """The contract audit's silent-loss cells (cleanup race, keyset collation, MySQL
    STATEMENT/DROP, Mongo drop, compact ADD COLUMN, MSSQL DATETIME), one row per case;
    the BigQuery cells get the same warehouse environment the rig cells do."""
    _run_live_modules(led, "audit", "audit suspects",
                      "silent-loss cells from the 2026-09-26 contract audit (live_audit_suspects)",
                      ["live_audit_suspects"])


def verify_cdc_harm(led: Ledger) -> None:
    """A CDC drain reads the log, not the table, on every engine — proven against the
    server's own table-level counters (live_cdc_harm)."""
    _run_live_modules(led, "cdc_harm", "cdc harm",
                      "a CDC drain costs the source a fraction of one scan (live_cdc_harm)",
                      ["live_cdc_harm"], env={"RIVET_STATE_URL": "", "RIVET_GATE_STATE_URL": ""})


def verify_session_state(led: Ledger) -> None:
    """The same exports under a NON-default session, per engine: a Tokyo/German-DMY Postgres
    role, a British SQL Server login, a MySQL server at +09:00, an Oracle login in Asia/Tokyo
    with day-first NLS masks — the stand is UTC/ISO everywhere, so only this grades text
    renderings re-injected as literals; one row per case."""
    _run_live_modules(led, "session", "session state",
                      "exports under a non-default session zone/datestyle/language (live_session_state)",
                      ["live_session_state"])


def verify_partition_footer(led: Ledger) -> None:
    """Every part each batch runner ships — the last one included — carries the
    `rivet.partition_buckets` note, and its count equals DuckDB's own distinct-day count."""
    _run_live_modules(led, "partition", "partition footer",
                      "every shipped part notes its partitions, per runner (live_partition_footer)",
                      ["live_partition_footer"])


def nextest_live(log_path: Path, expr: str, env: dict[str, str] | None = None,
                 threads: int | None = None) -> tuple[dict[str, str], int | None, dict[str, str], dict[str, str]]:
    """One `cargo nextest` leg over live_suite: (verdicts, tests started, self-skips, first panic lines); the output goes to `log_path`."""
    skip_log = Path(str(log_path) + ".skips")
    skip_log.write_text("")
    p = run(
        ["cargo", "nextest", "run", "--manifest-path", str(ROOT / "Cargo.toml"),
         "--test", "live_suite", "--run-ignored", "all", "--no-fail-fast",
         *(["--test-threads", str(threads)] if threads else []), "-E", expr],
        env={**release_bin_env(), **(env or {}), "RIVET_SKIP_LOG": str(skip_log)},
        timeout=NO_TIMEOUT,
    )
    log_path.write_text(p.out)
    return nextest_outcomes(p.out), nextest_started(p.out), self_skipped(skip_log), nextest_panics(p.out)


def _module_red(led: Ledger, scenario: str, label: str, name: str, why: str, log_path: Path, since: float) -> None:
    """A live test that did not pass: FAIL with its panic, or INFRA when the stand was down or unreadable while it ran."""
    seen = stand_health.judge(why, since)
    if seen.alive:
        _failed(led, scenario, "batch", "-", "-", f"{label} FAILED · {name} — {why} (see {log_path})")
    else:
        led.ungraded(scenario, "batch", "-", "-", f"{label} · {name} ran while the stand was {seen.kind.value} ({seen.reason}) — {why} (see {log_path})")


def _run_live_modules(led: Ledger, scenario: str, label: str, phase: str,
                      modules: list[str], env: dict[str, str] | None = None,
                      expr: str | None = None, threads: int | None = None,
                      again: tuple[str, dict[str, str]] | None = None, keep: bool = False, register: bool = True) -> None:
    """Run live_suite `modules` (or the nextest filter `expr`) through the gate binary; one ledger row per test case.

    `again` is (an env var, the env that sets it): a test whose self-skip names the var runs a second time under that env, and that leg is its verdict.
    `keep` copies each nextest log into target/gate-failures; every nextest leg is timed as a split; `register` False leaves RAN_LIVE_MODULES alone."""
    led.phase(f"{label} · {phase}")
    if not have("cargo"):
        _skipped(led, scenario, "batch", "-", "-", f"{label}: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    if register:
        RAN_LIVE_MODULES.update(modules)
    log_path = work_dir() / f"{scenario}_{'_'.join(modules)[:120]}.log"
    if expr is None:
        from .live_modules import dedicated_expr
        expr = dedicated_expr(modules)

    def leg(path: Path, leg_expr: str, leg_env: dict[str, str] | None, split: str):
        """One nextest leg, timed as `split` and its log kept when `keep`."""
        try:
            with led.split(split):
                return nextest_live(path, leg_expr, leg_env, threads)
        finally:
            if keep and path.is_file():
                keep_failure_log(path, f"{os.getpid()}-{path.name}")

    since = stand_health.BOOK.mark()
    verdicts, started, skipped, panics = leg(
        log_path, expr, env, f"nextest {label}")
    if started is not None and len(verdicts) != started:
        _failed(led, scenario, "batch", "-", "-",
                f"{label}: graded {len(verdicts)} of the {started} tests nextest ran — the rest "
                f"were not read (see {log_path})", "unread verdicts")
    if not verdicts:
        _failed(led, scenario, "batch", "-", "-",
                f"{label}: no test ran (see {log_path})", _first_match(log_path.read_text(), r"error|FAILED"))
        return
    owed = sorted(n for n, v in verdicts.items() if again and v in ("PASS", "LEAK") and again[0] in skipped.get(n, "")
                  and n not in SKIP_ALLOWED)
    if owed:
        log_path = Path(f"{log_path}.{again[0].lower()}")
        v2, _, s2, p2 = leg(log_path, " | ".join(f"test(={n})" for n in owed), {**(env or {}), **again[1]},
                            f"nextest {label} again")
        for n in owed:
            verdicts[n] = v2.get(n, "NOT RUN")
            skipped.pop(n)
        skipped.update(s2)
        panics.update(p2)
    for name, verdict in sorted(verdicts.items()):
        if verdict in ("PASS", "LEAK") and name in skipped:
            why = SKIP_ALLOWED.get(name)
            if why:
                _skipped(led, scenario, "batch", "-", "-", f"{label} · {name} SKIPPED — {why}", "allowed skip", cause=SkipCause.DESIGN)
            else:
                _failed(led, scenario, "batch", "-", "-", f"{label} · {name} SELF-SKIPPED "
                        f"({skipped[name]}) — counted green by libtest; allow it in "
                        "core.SKIP_ALLOWED with a reason, or bring its infrastructure up", "vacuous skip")
        elif verdict in ("PASS", "LEAK"):
            led.cell_passed(name)
            GREEN_CELLS.add(name)
            _passed(led, scenario, "batch", "-", "-", f"{label} · {name}{f' (run again with {again[0]})' if name in owed else ''}")
        else:
            _module_red(led, scenario, label, name, panics.get(name, "no panic line read"), log_path, since)


def verify_pool_split(led: Ledger) -> None:
    """The `--pool --split` scenarios AS THEIR OWN GATE CELLS (#167): a dominating
    export is broken into N range sub-exports over its key span. Four scenarios,
    each an independent live oracle in tests/live/live_pool_toxiproxy.rs
    (`pool_split_*`):

      * realize — the split fires, the units share one prefix + fold to one
        family, and the DuckDB union reads back every row once (no seam gap/dup);
      * manifest coherence — validate does not flag a sibling unit's parts as
        untracked, yet a true foreign orphan still is;
      * per-unit resume — a crashed split re-runs ONLY the incomplete units on
        `--resume` (skip complete, resume crashed), no gap/no dup;
      * NULL-keyed rows — a split over a nullable chunk_column refuses before any
        unit writes (without the refusal it delivered 200000 of 200002 rows).

    Separate from `verify_pool_e2e` so the split coverage is a NAMED matrix cell,
    not bundled invisibly into the pool cell. Needs toxiproxy (:8474) + postgres
    (:5432).
    """
    if not have("cargo"):
        _skipped(led, "pool", "split", "-", "-", "pool split: cargo absent", "no cargo", cause=SkipCause.ENV)
        return
    _run_pool_module(
        led,
        test_filter="live_pool_toxiproxy::pool_split",
        scenario="split",
        phase="Pool --split range sub-exports (#167): realize + manifest coherence "
        "+ per-unit crash resume, each an independent DuckDB oracle",
        ok_detail="pool split: units share one prefix/family (union exact), validate "
        "coherent, per-unit resume recovers a crash with no gap/dup",
    )


def _run_pool_module(
    led: Ledger, *, test_filter: str, scenario: str, phase: str, ok_detail: str
) -> None:
    """Run one `live_pool_toxiproxy` filter as a gate cell + emit a per-TEST ledger
    row for each `pool_*` case the filter matched, so every scenario is visible in
    the report (not just an aggregate pass/fail)."""
    led.phase(phase)
    log_path = work_dir() / f"pool_{scenario}.log"
    p = run(
        # `--ignored` is REQUIRED: the pool e2e tests carry #[ignore] (they need
        # the live stand). The pass check is count-agnostic (0 failed AND at least
        # one passed) so adding a pool test never silently breaks the gate the way
        # pinning "N passed" did (roast 2026-08-10).
        # nextest (process-per-test); `--run-ignored all` replaces `-- --ignored`,
        # still REQUIRED because the pool e2e tests carry #[ignore]. The filter is
        # the SUBSTRING form: `test_filter` is a `<module>::<prefix>`, which the
        # `$`-anchored form would match NONE of (measured on `state_parity_`).
        ["cargo", "nextest", "run", "--manifest-path", str(ROOT / "Cargo.toml"),
         "--test", "live_suite", "--run-ignored", "all", "--no-fail-fast", "-E", f"test({test_filter})"],
        env=release_bin_env(),
        timeout=NO_TIMEOUT,
    )
    log_path.write_text(p.out)
    # Per-test visibility: one row per case, pass AND fail — dropping the failed
    # rows would quietly cut the report below what the libtest parser gave. LEAK is
    # a PASS that left a handle open past the test's end; nextest counts it green.
    # nextest prints a FAIL line TWICE (inline, then again in its failure summary),
    # so dedupe by name or one failure would emit two rows.
    seen = {
        name.removeprefix("live_pool_toxiproxy::"): status
        for name, status in nextest_outcomes(p.out).items()
        if name.startswith("live_pool_toxiproxy::")
    }
    for name, res in sorted(seen.items()):
        if res not in ("PASS", "LEAK"):
            led.failed("pool", scenario, name[:16], "-", f"pool {scenario}: {name} FAILED")
        else:
            led.add("pool", scenario, name[:16], "-", Status.PASS, name)
    rows = len(seen)
    # Exit code AND at least one green row: the old text check ("0 failed" present,
    # "0 passed" absent) read libtest's summary, which nextest never prints, and a
    # filter matching ZERO tests must not pass as green.
    if p.ok and rows:
        _passed(led, "pool", scenario, "-", "-", ok_detail)
    else:
        _failed(
            led, "pool", scenario, "-", "-",
            f"pool {scenario} FAILED (see {log_path})",
            _first_match(p.out, r"FAILED|panic|assert|error"),
        )


# NOTE: pooler safety (session-pin survival through pgbouncer/proxysql) is
# deliberately NOT a gate stage. It is a pure re-run of tests/live/
# live_pool_safety.rs, which CI already runs nightly (nightly-live.yml brings up
# `--profile pool` for it). Re-running a CI-owned correctness suite here adds no
# coverage AND is a noise source: it reddens on a missing pool backend
# (`needs::<Mysql>()` panics when the compose `mysql` :3306 is down), drowning
# the real go/no-go signal. This gate's job is the SHIPPING-ARTIFACT checks CI
# cannot do — the release build path, regression against the previous release,
# flat RSS at scale — plus the independent-oracle scenarios above.
