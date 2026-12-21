"""Old-versus-new behaviour of two rivet binaries over the whole test suite (the ADR-0044 final check).

    python3 -m dev.pytools.split_parity run --old BIN --new BIN --out DIR [-- NEXTEST_ARGS...]
    python3 -m dev.pytools.split_parity compare DIR
    python3 -m dev.pytools.split_parity --self-test

`run` builds the test binaries once and runs the same nextest selection three times with
`RIVET_BIN_OVERRIDE` naming a recording shim: over the old binary, over the new one, and over
the new one again. Every `rivet` a test starts through `rivet_bin()` goes through the shim,
which runs the real binary as its child (signals forwarded, the child killed when the shim is),
tees its stdout and stderr, and after its exit records the argv, the config text, the exit
code or signal, both streams and every file under the directories the argv and the config name:
a text file as its lines, a Parquet file as its schema, footer metadata and a digest of each
column's sorted values, a SQLite state file as each table's columns and sorted values, read by
the independent reader (`dev/release_oracle/duck.py`); any other file as its sha256.

`compare` pairs the three records by test and invocation. What differs between the two runs of
the new binary is volatile (time, pid, run id, minted names, metrics) and is masked token by
token; a value that both new runs agree on and the old run does not is a difference. A test
whose junit verdict differs between the two new runs, or whose record shape does, is unstable
and graded by neither side. The report (report.md, report.json) lists every difference and a
per-source and per-destination table.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SIDES = ("old", "new", "again")
DEFAULT_NEXTEST = ("--workspace", "--run-ignored", "all")
STREAM_CAP = 1 << 20
TEXT_CAP = 1 << 18
TREE_CAP = 4000
SQL_VALUES_CAP = 200
SHOWN_DIFFS = 12
TOKEN = re.compile(r"[^\W_]+|\S")
DIGITS = re.compile(r"\d+")
HASH_SUFFIX = re.compile(r"-[0-9a-f]{16}$")
UNSAFE = re.compile(r"[^A-Za-z0-9_.-]")
PARQUET = b"PAR1"
SQLITE = b"SQLite format 3\x00"
UNATTRIBUTED = "unattributed"


def binary_key(name: str) -> str:
    """One spelling of a test binary for the shim's process name and nextest's junit classname."""
    return HASH_SUFFIX.sub("", name.rsplit("::", 1)[-1].rsplit("/", 1)[-1]).replace("-", "_")


def safe(name: str) -> str:
    """A file name for `name`."""
    return UNSAFE.sub("~", name)[:180]


def shim_script(side_dir: Path, binary: Path) -> Path:
    """Write the executable that `RIVET_BIN_OVERRIDE` names for one side, and return its path."""
    path = side_dir / "rivet"
    code = (
        f"import sys; sys.path.insert(0, {str(ROOT)!r}); "
        "from dev.pytools.split_parity import shim_main; "
        f"shim_main({str(side_dir)!r}, {str(binary)!r}, sys.argv[1:])"
    )
    path.write_text(f"#!/bin/sh\nexec {shlex.quote(sys.executable)} -c {shlex.quote(code)} \"$@\"\n")
    path.chmod(0o755)
    return path


def ancestors(pid: int) -> list[tuple[int, str]]:
    """`(pid, args)` of `pid` and each of its ancestors, nearest first."""
    out = []
    while pid > 1 and len(out) < 16:
        p = subprocess.run(["ps", "-ww", "-o", "ppid=", "-o", "args=", "-p", str(pid)], capture_output=True, text=True, check=False)
        line = p.stdout.strip()
        if p.returncode != 0 or not line:
            break
        ppid, _, args = line.partition(" ")
        out.append((pid, args.strip()))
        pid = int(ppid)
    return out


def test_id(chain: list[tuple[int, str]]) -> str:
    """`<test binary>::<test name>` of the nearest ancestor nextest started with `--exact`, else UNATTRIBUTED."""
    for _, args in chain:
        words = args.split()
        if "--exact" not in words[1:]:
            continue
        names = [w for w in words[1:] if not w.startswith("-")]
        if names:
            return f"{binary_key(Path(words[0]).name)}::{names[0]}"
    return UNATTRIBUTED


def claim(side_dir: Path, test: str, args: list[str]) -> Path:
    """Create this invocation's record file, keyed by the first argument and its occurrence in the test."""
    folder = side_dir / "records" / safe(test)
    folder.mkdir(parents=True, exist_ok=True)
    head = safe(args[0] if args else "-")
    for n in range(100000):
        path = folder / f"{head}.{n}.json"
        with contextlib.suppress(FileExistsError):
            os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
            return path
    raise RuntimeError(f"split_parity: no free record slot in {folder}")


def config_of(args: list[str], cwd: Path) -> Path | None:
    """The `--config` / `-c` file of `args`, resolved against `cwd`."""
    for i, a in enumerate(args):
        if a.startswith("--config="):
            return (cwd / a.split("=", 1)[1]).resolve()
        if a in ("--config", "-c") and i + 1 < len(args):
            return (cwd / args[i + 1]).resolve()
    return None


def path_strings(obj) -> list[str]:
    """Every string in a parsed YAML value that names an absolute path."""
    if isinstance(obj, dict):
        return [s for v in obj.values() for s in path_strings(v)]
    if isinstance(obj, list):
        return [s for v in obj for s in path_strings(v)]
    if isinstance(obj, str):
        s = obj.removeprefix("file://")
        return [s] if s.startswith("/") else []
    return []


def parse_yaml(text: str):
    """`text` as YAML, or None when it does not parse or PyYAML is absent."""
    try:
        import yaml

        return yaml.safe_load(text)
    except Exception:
        return None


def roots(args: list[str], cwd: Path, config_text: str | None) -> list[Path]:
    """The directories one invocation may write: the parents of the files its argv names and the paths its config names."""
    found: list[Path] = []
    candidates = [a.split("=", 1)[-1] for a in args] + path_strings(parse_yaml(config_text) if config_text else None)
    for c in candidates:
        if not c or c.startswith("-"):
            continue
        p = (cwd / c).resolve()
        if p.is_file() or (not p.exists() and p.parent.is_dir() and p.suffix):
            p = p.parent
        if not p.is_dir():
            continue
        if p in (Path("/"), Path.home(), Path(tempfile.gettempdir()).resolve()) or p == ROOT or ROOT.is_relative_to(p):
            continue
        found.append(p)
    outer = []
    for p in sorted(set(found), key=lambda q: len(q.parts)):
        if not any(p.is_relative_to(o) for o in outer):
            outer.append(p)
    return outer


def oracle_class():
    """The independent reader's session class, `dev/release_oracle/duck.py`: `Oracle`."""
    sys.path.insert(0, str(ROOT))
    from dev.release_oracle.duck import Oracle

    return Oracle


class Readers(contextlib.ExitStack):
    """The independent reader for Parquet and SQLite files; the Parquet session opens on first use and closes with this stack."""

    def __init__(self) -> None:
        super().__init__()
        self.oracle = None

    def session(self):
        """The shared `duck.Oracle` session for Parquet reads."""
        if self.oracle is None:
            self.oracle = self.enter_context(oracle_class()())
        return self.oracle

    def parquet(self, path: Path) -> dict:
        """Schema, footer metadata, row count and per-column sorted-value digests of one Parquet file."""
        q = "'" + str(path).replace("'", "''") + "'"
        o = self.session()
        cols = o.rows(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet({q}))")
        kv = o.rows(f"SELECT CAST(key AS VARCHAR), CAST(value AS VARCHAR) FROM parquet_kv_metadata({q}) ORDER BY 1")
        created = o.rows(f"SELECT DISTINCT created_by FROM parquet_metadata({q})")
        digests = {}
        for name, _ in cols:
            ident = '"' + name.replace('"', '""') + '"'
            v = f"coalesce(CAST({ident} AS VARCHAR), chr(0))"
            digests[name] = o.scalar(f"SELECT md5(coalesce(string_agg({v}, chr(31) ORDER BY {v}), '')) FROM read_parquet({q})")
        rows = o.scalar(f"SELECT count(*) FROM read_parquet({q})")
        return {"schema": [f"{n} {t}" for n, t in cols], "kv": [f"{k}={v}" for k, v in kv],
                "created_by": [c for (c,) in created], "rows": rows, "columns": digests}

    def sqlite(self, path: Path) -> dict:
        """Each table of one SQLite file: its columns, row count and sorted values per column."""
        with oracle_class()(state=str(path)) as o:
            tables = [t for (t,) in o.rows("SELECT table_name FROM information_schema.tables WHERE table_catalog = 'st' ORDER BY 1")]
            out = {}
            for t in tables:
                cols = [c for (c,) in o.rows(
                    f"SELECT column_name FROM information_schema.columns WHERE table_catalog = 'st' AND table_name = '{t}' ORDER BY ordinal_position")]
                n = o.scalar(f'SELECT count(*) FROM st."{t}"')
                values = {}
                for c in cols:
                    v = f'coalesce(CAST("{c}" AS VARCHAR), chr(0))'
                    if n <= SQL_VALUES_CAP:
                        values[c] = [r for (r,) in o.rows(f'SELECT {v} FROM st."{t}" ORDER BY 1')]
                    else:
                        values[c] = o.scalar(f"SELECT md5(string_agg({v}, chr(31) ORDER BY {v})) FROM st.\"{t}\"")
                out[t] = {"rows": n, "columns": cols, "values": values}
            return out


def entry(path: Path, readers: Readers) -> dict:
    """What one file holds, in the form `compare` grades."""
    data = path.read_bytes()
    try:
        if data[:4] == PARQUET and data[-4:] == PARQUET:
            return {"parquet": readers.parquet(path)}
        if data[:16] == SQLITE:
            return {"sqlite": readers.sqlite(path)}
    except Exception as e:
        return {"unreadable": f"{type(e).__name__}: {e}", "sha256": hashlib.sha256(data).hexdigest()}
    if b"\x00" not in data[:TEXT_CAP] and len(data) <= TEXT_CAP:
        with contextlib.suppress(UnicodeDecodeError):
            return {"text": data.decode()}
    return {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def snapshot(dirs: list[Path], readers: Readers) -> dict:
    """Every file under `dirs`, keyed `<ROOTk>/relative path`."""
    files = {}
    for k, d in enumerate(dirs):
        walked = 0
        for dirpath, dirnames, filenames in os.walk(d):
            dirnames.sort()
            for f in sorted(filenames):
                walked += 1
                if walked > TREE_CAP:
                    files[f"<ROOT{k}>/<more than {TREE_CAP} files>"] = {"truncated": True}
                    break
                p = Path(dirpath) / f
                if p.is_file() and not p.is_symlink():
                    files[f"<ROOT{k}>/{p.relative_to(d).as_posix()}"] = entry(p, readers)
            if walked > TREE_CAP:
                break
    return files


def tee(src: int, dst: int, keep: bytearray) -> None:
    """Copy `src` to `dst` as it arrives, keeping the first STREAM_CAP bytes."""
    while chunk := os.read(src, 65536):
        if len(keep) < STREAM_CAP:
            keep.extend(chunk[: STREAM_CAP - len(keep)])
        with contextlib.suppress(OSError):
            os.write(dst, chunk)
    os.close(src)


def watcher(shim: int, child: int) -> None:
    """In a forked process: SIGKILL `child` when `shim` dies first, exit when `child` is gone."""
    os.closerange(0, 1024)
    while True:
        if os.getppid() != shim:
            with contextlib.suppress(ProcessLookupError):
                os.kill(child, signal.SIGKILL)
            os._exit(0)
        try:
            os.kill(child, 0)
        except ProcessLookupError:
            os._exit(0)
        time.sleep(0.02)


def forwarded() -> list[signal.Signals]:
    """The signals the shim passes on to its child: every catchable one but SIGCHLD and SIGPIPE."""
    return [s for s in signal.Signals if s not in (signal.SIGKILL, signal.SIGSTOP, signal.SIGCHLD, signal.SIGPIPE)]


def shim_main(side_dir: str, binary: str, args: list[str]) -> None:
    """Run `binary args` as a child, record the invocation under `side_dir`, and exit as the child did."""
    side, cwd = Path(side_dir), Path.cwd()
    test = test_id(ancestors(os.getppid()))
    record = claim(side, test, args)
    cfg = config_of(args, cwd)
    config_text = cfg.read_text(errors="replace") if cfg and cfg.is_file() else None
    rec = {"test": test, "args": args, "cwd": str(cwd), "config": config_text, "exit": None}
    record.write_text(json.dumps(rec))
    child = subprocess.Popen([binary, *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    guard = os.fork()
    if guard == 0:
        watcher(os.getppid(), child.pid)
    for s in forwarded():
        with contextlib.suppress(OSError, ValueError, RuntimeError):
            signal.signal(s, lambda n, _f: child.send_signal(n))
    out, err = bytearray(), bytearray()
    threads = [threading.Thread(target=tee, args=(child.stdout.fileno(), 1, out)),
               threading.Thread(target=tee, args=(child.stderr.fileno(), 2, err))]
    for t in threads:
        t.start()
    code = child.wait()
    for t in threads:
        t.join()
    with contextlib.suppress(ProcessLookupError):
        os.kill(guard, signal.SIGKILL)
    with contextlib.suppress(ChildProcessError):
        os.waitpid(guard, 0)
    if config_text is None and cfg and cfg.is_file():
        rec["config"] = cfg.read_text(errors="replace")
    dirs = roots(args, cwd, rec["config"])
    rec.update(exit=code if code >= 0 else f"signal {-code}", stdout=out.decode(errors="replace"),
               stderr=err.decode(errors="replace"), roots=[str(d) for d in dirs])
    try:
        with Readers() as readers:
            rec["files"] = snapshot(dirs, readers)
    except Exception as e:
        rec["files"] = {"<snapshot failed>": {"unreadable": f"{type(e).__name__}: {e}"}}
    record.write_text(json.dumps(rec))
    if code < 0:
        signal.signal(-code, signal.SIG_DFL)
        os.kill(os.getpid(), -code)
    os._exit(code)


def version(binary: Path) -> str:
    """The first line of `binary --version`."""
    p = subprocess.run([str(binary), "--version"], capture_output=True, text=True, timeout=60, check=False)
    if p.returncode != 0 or not p.stdout.strip():
        sys.exit(f"split_parity: {binary} --version exited {p.returncode}: {p.stderr.strip()[:300]}")
    return p.stdout.strip().splitlines()[0]


def junit_path() -> Path:
    """Where nextest's default profile writes its junit file."""
    return Path(os.environ.get("CARGO_TARGET_DIR") or ROOT / "target") / "nextest" / "default" / "junit.xml"


def verdicts(junit: Path) -> dict[str, str]:
    """`<binary>::<test>` -> pass, fail or skip, from a nextest junit file."""
    out = {}
    if not junit.is_file():
        return out
    for case in ET.parse(junit).getroot().iter("testcase"):
        name = f"{binary_key(case.get('classname') or '')}::{case.get('name')}"
        tags = {c.tag for c in case}
        out[name] = "fail" if tags & {"failure", "error"} else "skip" if "skipped" in tags else "pass"
    return out


def run_side(side: str, binary: Path, out: Path, nextest: list[str]) -> dict:
    """One nextest run with the shim over `binary`; its junit verdicts and wall time."""
    side_dir = out / side
    if side_dir.exists():
        shutil.rmtree(side_dir)
    side_dir.mkdir(parents=True)
    shim = shim_script(side_dir, binary)
    junit = junit_path()
    junit.unlink(missing_ok=True)
    argv = ["cargo", "nextest", "run", "--no-fail-fast", *nextest]
    print(f"split_parity: {side}: RIVET_BIN_OVERRIDE={shim} ({version(binary)}) {shlex.join(argv)}", flush=True)
    t0 = time.monotonic()
    p = subprocess.run(argv, cwd=ROOT, env={**os.environ, "RIVET_BIN_OVERRIDE": str(shim)}, check=False)
    took = time.monotonic() - t0
    if junit.is_file():
        shutil.copy(junit, side_dir / "junit.xml")
    meta = {"side": side, "binary": str(binary), "version": version(binary),
            "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(), "argv": argv,
            "nextest_exit": p.returncode, "seconds": round(took)}
    (side_dir / "meta.json").write_text(json.dumps(meta, indent=2))
    print(f"split_parity: {side}: nextest exited {p.returncode} after {took:.0f}s", flush=True)
    return meta


def cmd_run(args: argparse.Namespace) -> int:
    """Build once, run the three sides, then compare."""
    old, new = Path(args.old).resolve(), Path(args.new).resolve()
    for b in (old, new):
        if not (b.is_file() and os.access(b, os.X_OK)):
            sys.exit(f"split_parity: {b} is not an executable file")
    if shutil.which("cargo-nextest") is None:
        sys.exit("split_parity: cargo-nextest is not on PATH")
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    nextest = args.nextest or list(DEFAULT_NEXTEST)
    build = subprocess.run(["cargo", "nextest", "run", "--no-run", *nextest], cwd=ROOT, check=False)
    if build.returncode != 0:
        sys.exit(f"split_parity: the test build exited {build.returncode}")
    for side, binary in zip(SIDES, (old, new, new)):
        run_side(side, binary, out, nextest)
    return compare(out)


def load_side(out: Path, side: str) -> tuple[dict, dict[str, dict[str, dict]], dict[str, str]]:
    """Meta, `test -> invocation key -> record`, and junit verdicts of one side."""
    d = out / side
    meta = json.loads((d / "meta.json").read_text()) if (d / "meta.json").is_file() else {"side": side}
    recs: dict[str, dict[str, dict]] = defaultdict(dict)
    for f in sorted((d / "records").glob("*/*.json")) if (d / "records").is_dir() else []:
        with contextlib.suppress(json.JSONDecodeError):
            text = f.read_text()
            r = json.loads(text) if text else {"test": f.parent.name, "exit": None}
            recs[r.get("test", f.parent.name)][f.stem] = r
    return meta, recs, verdicts(d / "junit.xml")


def substitutions(rec: dict, metas: list[dict]) -> list[tuple[str, str]]:
    """The literal strings one record's values are normalised by: its roots, its cwd, the repo, the binaries and their versions."""
    subs = []
    for k, r in enumerate(rec.get("roots") or []):
        for spelling in {r, os.path.realpath(r), r.removeprefix("/private")}:
            subs.append((spelling, f"<ROOT{k}>"))
    if rec.get("cwd"):
        subs.append((rec["cwd"], "<CWD>"))
    subs.append((str(ROOT), "<REPO>"))
    for m in metas:
        if m.get("binary"):
            subs.append((m["binary"], "<RIVET>"))
        if m.get("version"):
            subs.append((m["version"], "<VERSION>"))
            subs.append((m["version"].split()[-1].strip("()"), "<BUILD>"))
            subs.extend((w, "<SEMVER>") for w in m["version"].split()[1:2])
    return sorted({s for s in subs if s[0] and len(s[0]) > 3}, key=lambda s: -len(s[0]))


def normalise(obj, subs: list[tuple[str, str]]):
    """`obj` with every substitution applied to every string in it."""
    if isinstance(obj, dict):
        return {k: normalise(v, subs) for k, v in obj.items()}
    if isinstance(obj, list):
        return [normalise(v, subs) for v in obj]
    if isinstance(obj, str):
        for a, b in subs:
            obj = obj.replace(a, b)
    return obj


def leaves(obj, path: str = "") -> dict[str, object]:
    """Flatten a record into `path -> scalar`; a multi-line string is one leaf per line."""
    if isinstance(obj, dict):
        return {k2: v2 for k, v in obj.items() for k2, v2 in leaves(v, f"{path}.{k}" if path else str(k)).items()}
    if isinstance(obj, list):
        return {k2: v2 for i, v in enumerate(obj) for k2, v2 in leaves(v, f"{path}[{i}]").items()}
    if isinstance(obj, str) and "\n" in obj:
        lines = obj.split("\n")
        return {f"{path}#lines": len(lines), **{f"{path}:{i + 1}": line for i, line in enumerate(lines)}}
    return {path: obj}


def grade_leaf(old, new, again) -> str:
    """same, differs or unstable for one leaf, masking the tokens the two new runs disagree on."""
    if new == again:
        return "same" if old == new else "differs"
    if not all(isinstance(v, str) for v in (old, new, again)):
        return "unstable"
    tn, ta, to = TOKEN.findall(new), TOKEN.findall(again), TOKEN.findall(old)
    if len(tn) == len(ta):
        if len(to) != len(tn):
            return "differs"
        return "differs" if any(a == b and o != a for o, a, b in zip(to, tn, ta)) else "same"
    loose = [DIGITS.sub("#", v) for v in (old, new, again)]
    if loose[1] == loose[2]:
        return "same" if loose[0] == loose[1] else "differs"
    return "unstable"


def grade_record(old: dict | None, new: dict | None, again: dict | None, metas: list[dict]) -> dict:
    """Grade one invocation: its leaf verdicts and the differing leaves."""
    if new is None or again is None:
        return {"verdict": "unstable", "why": "the two new runs did not both make this invocation"}
    if old is None:
        return {"verdict": "differs", "why": "only the new binary was run here", "diffs": []}
    flat = [leaves(normalise({k: v for k, v in r.items() if k not in ("roots", "cwd", "test")}, substitutions(r, metas)))
            for r in (old, new, again)]
    lo, ln, la = flat
    diffs, unstable = [], 0
    for key in sorted(set(lo) | set(ln) | set(la)):
        if (key in ln) != (key in la):
            unstable += 1
            continue
        if key not in ln:
            diffs.append({"leaf": key, "old": lo[key], "new": "<absent>"})
            continue
        g = grade_leaf(lo.get(key, "<absent>"), ln[key], la[key])
        if g == "differs":
            diffs.append({"leaf": key, "old": lo.get(key, "<absent>"), "new": ln[key]})
        elif g == "unstable":
            unstable += 1
    return {"verdict": "differs" if diffs else "same", "diffs": diffs, "unstable_leaves": unstable, "leaves": len(ln)}


def labels(recs: dict[str, dict]) -> tuple[set[str], set[str]]:
    """The source types and destination or load targets the configs of one test name."""
    sources, targets = set(), set()
    for r in recs.values():
        cfg = parse_yaml(r.get("config") or "")
        if not isinstance(cfg, dict):
            continue
        src = cfg.get("source")
        if isinstance(src, dict) and isinstance(src.get("type"), str):
            sources.add(src["type"])
        for e in cfg.get("exports") or []:
            dest = e.get("destination") if isinstance(e, dict) else None
            if isinstance(dest, dict) and isinstance(dest.get("type"), str):
                targets.add(dest["type"])
        load = cfg.get("load")
        if isinstance(load, dict) and isinstance(load.get("target"), str):
            targets.add(f"load:{load['target']}")
    return sources, targets


def grade_test(name: str, sides: list[dict[str, dict]], junits: list[dict[str, str]], metas: list[dict]) -> dict:
    """Grade one test over the three sides."""
    vo, vn, va = (j.get(name) for j in junits)
    o, n, a = sides
    keys = sorted(set(o) | set(n) | set(a))
    graded = {k: grade_record(o.get(k), n.get(k), a.get(k), metas) for k in keys}
    differs = {k: g for k, g in graded.items() if g["verdict"] == "differs"}
    if vn != va:
        verdict = "unstable"
    elif vo != vn or differs:
        verdict = "differs"
    elif any(g["verdict"] == "unstable" for g in graded.values()):
        verdict = "unstable"
    else:
        verdict = "same"
    return {"test": name, "verdict": verdict, "junit": [vo, vn, va], "invocations": [len(o), len(n), len(a)],
            "graded": graded}


def compare(out: Path) -> int:
    """Write report.md and report.json for a run directory; exit 1 when anything differs."""
    loaded = [load_side(out, s) for s in SIDES]
    metas = [m for m, _, _ in loaded]
    recs = [r for _, r, _ in loaded]
    junits = [j for _, _, j in loaded]
    if not any(recs):
        sys.exit(f"split_parity: no side under {out} recorded a single rivet invocation; nothing was compared")
    names = sorted(set().union(*recs) | set().union(*junits))
    results = [grade_test(t, [r.get(t, {}) for r in recs], junits, metas) for t in names]
    calling = [r for r in results if any(r["invocations"])]
    counts = Counter(r["verdict"] for r in calling)
    quiet = Counter(r["verdict"] for r in results if not any(r["invocations"]))
    by_source, by_target = defaultdict(Counter), defaultdict(Counter)
    for r in calling:
        src, tgt = labels(recs[1].get(r["test"], {}))
        for s in src or {"(no source)"}:
            by_source[s][r["verdict"]] += 1
        for t in tgt or {"(no destination)"}:
            by_target[t][r["verdict"]] += 1
    report = {"sides": metas, "tests": len(results), "tests_calling_rivet": len(calling),
              "verdicts": dict(counts), "verdicts_without_rivet": dict(quiet),
              "invocations": [sum(len(v) for v in r.values()) for r in recs],
              "by_source": {k: dict(v) for k, v in by_source.items()},
              "by_target": {k: dict(v) for k, v in by_target.items()},
              "results": [r for r in results if r["verdict"] != "same"]}
    (out / "report.json").write_text(json.dumps(report, indent=1, default=str))
    (out / "report.md").write_text(markdown(report))
    print((out / "report.md").read_text())
    return 1 if counts["differs"] or quiet["differs"] else 0


def table(title: str, rows: dict[str, dict]) -> list[str]:
    """A markdown table of verdict counts per label."""
    lines = [f"| {title} | same | differs | unstable |", "|---|---|---|---|"]
    for k in sorted(rows):
        c = rows[k]
        lines.append(f"| {k} | {c.get('same', 0)} | {c.get('differs', 0)} | {c.get('unstable', 0)} |")
    return lines


def shown(v) -> str:
    """One value as a short inline code span."""
    s = json.dumps(v) if not isinstance(v, str) else v
    s = s if len(s) <= 160 else s[:157] + "..."
    return "`" + s.replace("`", "'") + "`"


def markdown(rep: dict) -> str:
    """The human report."""
    lines = ["# Old-versus-new behaviour report (dev/pytools/split_parity.py)", "", "| side | binary | version | sha256 | nextest exit | seconds |", "|---|---|---|---|---|---|"]
    for m in rep["sides"]:
        lines.append(f"| {m.get('side')} | `{m.get('binary')}` | {m.get('version')} | `{str(m.get('sha256'))[:12]}` | {m.get('nextest_exit')} | {m.get('seconds')} |")
    argv = rep["sides"][0].get("argv")
    lines += ["", f"Command per side: `RIVET_BIN_OVERRIDE=<shim> {shlex.join(argv) if argv else '?'}`", "",
              f"Tests: {rep['tests']}, of which {rep['tests_calling_rivet']} start rivet. Invocations recorded (old, new, again): {rep['invocations']}.",
              f"Verdicts of the tests that start rivet: {rep['verdicts']}. Junit-only verdicts of the rest: {rep['verdicts_without_rivet']}.", ""]
    lines += table("source", rep["by_source"]) + [""] + table("destination / load target", rep["by_target"]) + [""]
    for verdict in ("differs", "unstable"):
        rows = [r for r in rep["results"] if r["verdict"] == verdict]
        lines += [f"## {verdict} ({len(rows)})", ""]
        for r in rows:
            lines.append(f"### `{r['test']}`  junit old/new/again {r['junit']}  invocations {r['invocations']}")
            for key, g in r["graded"].items():
                if g["verdict"] == "same":
                    continue
                lines.append(f"- `{key}`: {g['verdict']}" + (f" ({g['why']})" if g.get("why") else ""))
                for d in g.get("diffs", [])[:SHOWN_DIFFS]:
                    lines.append(f"  - `{d['leaf']}` old {shown(d['old'])} new {shown(d['new'])}")
                if len(g.get("diffs", [])) > SHOWN_DIFFS:
                    lines.append(f"  - and {len(g['diffs']) - SHOWN_DIFFS} more leaves (report.json)")
            lines.append("")
    return "\n".join(lines) + "\n"


def self_test() -> int:
    """Grade the masking, the shim and the report on fakes; no stand, no DuckDB."""
    assert test_id([(9, "/bin/sh -c x"), (8, "/t/target/debug/deps/live_suite-0123456789abcdef --exact live_x::a_cell --nocapture")]) == "live_suite::live_x::a_cell"
    assert test_id([(9, "cargo nextest run")]) == UNATTRIBUTED
    assert binary_key("rivet-core") == binary_key("rivet_core-0123456789abcdef") == "rivet_core"
    assert binary_key("rivet::bin/rivet") == "rivet"
    assert grade_leaf("took 3s at 10:01", "took 5s at 10:02", "took 7s at 10:03") == "same"
    assert grade_leaf("exported 9 rows", "exported 10 rows", "exported 10 rows") == "differs"
    assert grade_leaf("run abc_1 ok", "run abc_2 fine", "run abc_3 fine") == "differs"
    assert grade_leaf("a b", "x y z", "x y") == "unstable"
    assert grade_leaf(1, 2, 3) == "unstable"
    with tempfile.TemporaryDirectory() as tmp:
        t = Path(tmp)
        side, work = t / "side", t / "work"
        side.mkdir()
        work.mkdir()
        fake = t / "fake-rivet"
        fake.write_text("#!/bin/sh\n"
                        "case \"$1\" in\n"
                        "  sleep) exec sleep 30 ;;\n"
                        "  term) kill -TERM $$ ;;\n"
                        "esac\n"
                        f"echo \"rows 3 at $(date +%s%N)\" > {work}/out.txt\n"
                        "echo hello; echo warn >&2; exit 3\n")
        fake.chmod(0o755)
        (work / "c.yaml").write_text(f"source: {{type: postgres}}\nexports:\n  - destination: {{type: local, path: {work}}}\n")
        shim = shim_script(side, fake)
        p = subprocess.run([str(shim), "run", "-c", str(work / "c.yaml")], capture_output=True, text=True, timeout=60, check=False)
        assert (p.returncode, p.stdout, p.stderr) == (3, "hello\n", "warn\n"), (p.returncode, p.stdout, p.stderr)
        rec = json.loads((side / "records" / UNATTRIBUTED / "run.0.json").read_text())
        assert rec["exit"] == 3 and rec["stdout"] == "hello\n" and rec["roots"] == [str(work.resolve())], rec
        assert rec["files"]["<ROOT0>/out.txt"]["text"].startswith("rows 3 at"), rec["files"]
        assert "source" in rec["files"]["<ROOT0>/c.yaml"]["text"]
        p = subprocess.run([str(shim), "term"], capture_output=True, timeout=60, check=False)
        assert p.returncode == -signal.SIGTERM, p.returncode
        assert json.loads((side / "records" / UNATTRIBUTED / "term.0.json").read_text())["exit"] == "signal 15"
        s = subprocess.Popen([str(shim), "sleep"])
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and not any("sleep 30" in a for _, a in ancestors_of_children(s.pid)):
            time.sleep(0.05)
        kids = [pid for pid, a in ancestors_of_children(s.pid) if "sleep 30" in a]
        assert kids, "the shim never started its child"
        s.kill()
        s.wait()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and alive(kids[0]):
            time.sleep(0.05)
        assert not alive(kids[0]), "the child outlived a SIGKILLed shim"

        out = t / "out"
        for name, (rows, verdict) in {"old": ("rows 9", "pass"), "new": ("rows 10", "pass"), "again": ("rows 10", "pass")}.items():
            d = out / name / "records" / "live_suite~~a"
            d.mkdir(parents=True)
            r = {"test": "live_suite::a", "args": ["run"], "exit": 0, "stdout": f"{rows} at {time.time_ns()}\nok\n",
                 "config": "source: {type: mysql}\nexports:\n  - destination: {type: s3}\n", "files": {}}
            (d / "run.0.json").write_text(json.dumps(r))
            q = out / name / "records" / "live_suite~~b"
            q.mkdir(parents=True)
            (q / "run.0.json").write_text(json.dumps({**r, "test": "live_suite::b", "stdout": f"same at {time.time_ns()}\n"}))
            (out / name / "meta.json").write_text(json.dumps({"side": name, "binary": f"/x/{name}", "version": f"rivet 0.{len(name)}.0 (abc{name})", "argv": ["cargo"]}))
            (out / name / "junit.xml").write_text(
                f'<testsuites><testsuite><testcase classname="rivet::live_suite" name="a"/><testcase classname="rivet::live_suite" name="b"/>'
                f'<testcase classname="rivet::offline_suite" name="c">{"<failure/>" if name == "old" else ""}</testcase></testsuite></testsuites>')
        with contextlib.redirect_stdout(open(os.devnull, "w")):
            code = compare(out)
        rep = json.loads((out / "report.json").read_text())
        assert code == 1, code
        assert rep["verdicts"] == {"differs": 1, "same": 1}, rep["verdicts"]
        assert rep["verdicts_without_rivet"] == {"differs": 1}, rep["verdicts_without_rivet"]
        assert rep["by_source"] == {"mysql": {"differs": 1, "same": 1}} and rep["by_target"] == {"s3": {"differs": 1, "same": 1}}, rep
        diff = rep["results"][0]["graded"]["run.0"]["diffs"]
        assert [d["leaf"] for d in diff] == ["stdout:1"], diff
        assert "| mysql | 1 | 1 | 0 |" in (out / "report.md").read_text()
    print("split_parity self-test ok")
    return 0


def ancestors_of_children(pid: int) -> list[tuple[int, str]]:
    """`(pid, args)` of every live process whose parent is `pid`."""
    p = subprocess.run(["ps", "-ww", "-A", "-o", "pid=", "-o", "ppid=", "-o", "args="], capture_output=True, text=True, check=False)
    out = []
    for line in p.stdout.splitlines():
        parts = line.split(None, 2)
        if len(parts) == 3 and parts[1] == str(pid):
            out.append((int(parts[0]), parts[2]))
    return out


def alive(pid: int) -> bool:
    """Whether `pid` is a live process that is not a zombie."""
    p = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False)
    return p.returncode == 0 and bool(p.stdout.strip()) and not p.stdout.strip().startswith("Z")


def main(argv: list[str]) -> int:
    """Dispatch the subcommands."""
    if argv == ["--self-test"]:
        return self_test()
    parser = argparse.ArgumentParser(prog="split_parity", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run the suite over old, new and new again, then compare")
    r.add_argument("--old", required=True, help="the before binary, a downloaded release asset")
    r.add_argument("--new", required=True, help="the after binary, a release build of the tree under test")
    r.add_argument("--out", required=True, help="the run directory the records and the report go to")
    r.add_argument("nextest", nargs=argparse.REMAINDER, help=f"nextest arguments after --, default {' '.join(DEFAULT_NEXTEST)}")
    c = sub.add_parser("compare", help="grade the records of an existing run directory")
    c.add_argument("out")
    args = parser.parse_args(argv)
    if args.cmd == "run":
        args.nextest = [a for a in args.nextest if a != "--"]
        return cmd_run(args)
    return compare(Path(args.out).resolve())


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
