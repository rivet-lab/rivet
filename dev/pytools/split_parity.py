"""Old-versus-new behaviour of two rivet binaries over the whole test suite (the ADR-0044 final check).

    python3 -m dev.pytools.split_parity run --old BIN --new BIN --out DIR [-- NEXTEST_ARGS...]
    python3 -m dev.pytools.split_parity compare DIR
    python3 -m dev.pytools.split_parity --self-test

`run` builds the test binaries once and runs the same nextest selection three times with
`RIVET_BIN_OVERRIDE` naming a recording shim: over the old binary, over the new one, and over
the new one again. Every `rivet` a test starts through `rivet_bin()` goes through the shim,
which execs the real binary in its own pid (so signals, process trees and exit statuses are the
binary's own) after forking a recorder outside the binary's process tree. The recorder tees the
piped streams, reads the exit status while the test has not reaped it yet, and records the argv, the config text, the exit
code or signal, both streams and every file under the directories the argv and the config name:
a text file as its lines, a Parquet file as its schema, footer metadata, created_by, row count,
a digest of its sorted rows and of each column's sorted values, a SQLite state file as each
table's columns and rows (per-column digests past SQL_VALUES_CAP), read by the independent
reader (`dev/release_oracle/duck.py`); any other file as its sha256.

`compare` pairs invocations by test, first argument, masked argv and config, and order. A leaf
the two runs of the new binary disagree on is masked word by word for itself only; same-shape
files, repeated line forms and state rows are compared as multisets. A value both new runs agree
on and the old run does not is `differs`, unless it differs only where the two new runs
disagreed on a leaf of the same class elsewhere in the suite, or only in digit or hex runs,
spacing, rule characters or a word cut short by `…` (counts and values are the rig oracle's to
grade, in each test's junit verdict), which is `suspect`. A non-text
leaf the new runs disagree on, an unobserved exit or an unreadable file makes the test
`unstable`; so does a junit verdict that differs between the two new runs. Exit 1 on any
`differs`, 3 when only `suspect` or `unstable` remain, 0 when every test is `same`. Not
compared at all: a rivet a test starts without `rivet_bin()` (its junit verdict still is). Not
recorded, compared only through each test's junit verdict: cloud destinations, warehouses, a
Postgres state DB and source statements. The report (report.md, report.json) lists every row
and a per-source and per-destination table.
"""

from __future__ import annotations

import argparse
import contextlib
import difflib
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
VERDICTS = ("differs", "unstable", "suspect", "same")
DEFAULT_NEXTEST = ("--workspace", "--run-ignored", "all")
STREAM_CAP = 1 << 20
TEXT_CAP = 1 << 18
TREE_CAP = 4000
SQL_VALUES_CAP = 200
SHOWN_DIFFS = 12
LINE_LEAF = re.compile(r":\d+$")
TOKEN = re.compile(r"[A-Za-z0-9+/]{22}==|[^\W_]+|\S")
DIGITS = re.compile(r"\d+")
VOLATILE = re.compile(r"(?<!<ROOT)(?:(?<![0-9A-Za-z])-?(?=[0-9a-f-]*\d)(?=[0-9a-f-]{6})[0-9a-f]+(?:-[0-9a-f]+)*(?![0-9A-Za-z])|\d+)")
RULE = re.compile(r"([^\w\s])\1+")
CUT_WORD = re.compile(r"\S*…")
SPACES = re.compile(r"\s+")
QUANTITY = re.compile(r"#(?:\.#)?\s?(?:ns|µs|us|ms|s|m|h|min|B|KB|MB|GB|TB|KiB|MiB|GiB)(?![A-Za-z])")
QUANTITIES = re.compile(r"<qty>(?:\s*<qty>)+")
MASK_RUN = re.compile(r"#(?:[^/\s#]{0,2}#)+")
DIGEST_LETTERS = str.maketrans("0123456789", "ghijklmnop")
HASH_SUFFIX = re.compile(r"-[0-9a-f]{16}$")
UNSAFE = re.compile(r"[^A-Za-z0-9_.-]")
PARQUET = b"PAR1"
SQLITE = b"SQLite format 3\x00"
UNATTRIBUTED = "unattributed"
UNFINISHED = "unobserved (the recorder did not finish)"
EXIT_WAIT_S = 1800
NOTE_EXITSTATUS = 0x04000000
STATE_FIXTURE = ROOT / "dev/cloud_legs/recordings/bigquery/state_run.sqlite"


def binary_key(name: str) -> str:
    """One spelling of a test binary for the shim's process name and nextest's junit classname."""
    return HASH_SUFFIX.sub("", name.rsplit("::", 1)[-1].rsplit("/", 1)[-1]).replace("-", "_")


def safe(name: str) -> str:
    """A file name for `name`."""
    return UNSAFE.sub("~", name)[:180]


def shim_script(side_dir: Path, binary: Path, reader: str) -> Path:
    """Write the executable that `RIVET_BIN_OVERRIDE` names for one side, and return its path."""
    path = side_dir / "rivet"
    code = (
        f"import sys; sys.path.insert(0, {str(ROOT)!r}); "
        "from dev.pytools.split_parity import shim_main; "
        f"shim_main({str(side_dir)!r}, {str(binary)!r}, {reader!r}, sys.argv[1:])"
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
    """The directories one invocation may write, in order of first mention: the parents of the files its argv names and the paths its config names."""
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
    unique = list(dict.fromkeys(found))
    return [p for p in unique if not any(p != o and p.is_relative_to(o) for o in unique)]


def quoted(name: str) -> str:
    """`name` as a DuckDB identifier."""
    return '"' + name.replace('"', '""') + '"'


def literal(text: str) -> str:
    """`text` as a DuckDB string literal."""
    return "'" + text.replace("'", "''") + "'"


def lettered(digest: str | None) -> str | None:
    """A hex digest spelled without digits, so that the digit and hex masks never take a content digest for a volatile number."""
    return digest and digest.translate(DIGEST_LETTERS)


class Readers(contextlib.ExitStack):
    """The independent reader (`dev/release_oracle/duck.py`) for Parquet and SQLite files; the Parquet session opens on first use and closes with this stack."""

    def __init__(self) -> None:
        """An empty stack; no session is open yet."""
        super().__init__()
        self.oracle = None

    def session(self):
        """The shared `duck.Oracle` session for Parquet reads."""
        if self.oracle is None:
            sys.path.insert(0, str(ROOT))
            from dev.release_oracle.duck import Oracle

            self.oracle = self.enter_context(Oracle())
        return self.oracle

    def parquet(self, path: Path) -> dict:
        """Schema, footer metadata, row count, a digest of the sorted rows and of each column's sorted values of one Parquet file."""
        q = literal(str(path))
        o = self.session()
        cols = o.rows(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet({q}))")
        kv = o.rows(f"SELECT CAST(key AS VARCHAR), CAST(value AS VARCHAR) FROM parquet_kv_metadata({q}) ORDER BY 1")
        created = o.rows(f"SELECT DISTINCT created_by FROM parquet_file_metadata({q})")
        digests = {}
        for name, _ in cols:
            v = f"coalesce(CAST({quoted(name)} AS VARCHAR), chr(0))"
            digests[name] = lettered(o.scalar(f"SELECT md5(coalesce(string_agg({v}, chr(31) ORDER BY {v}), '')) FROM read_parquet({q})"))
        row = "CAST(t AS VARCHAR)"
        whole = lettered(o.scalar(f"SELECT md5(coalesce(string_agg({row}, chr(30) ORDER BY {row}), '')) FROM read_parquet({q}) t"))
        rows = o.scalar(f"SELECT count(*) FROM read_parquet({q})")
        return {"schema": [f"{n} {t}" for n, t in cols], "kv": [f"{k}={v}" for k, v in kv],
                "created_by": [c for (c,) in created], "rows": rows, "row_digest": whole, "columns": digests}

    def sqlite(self, path: Path) -> dict:
        """Each table of one SQLite file: its columns, row count and its rows (a digest of each column's sorted values past SQL_VALUES_CAP)."""
        sys.path.insert(0, str(ROOT))
        from dev.release_oracle.duck import Oracle

        with Oracle(state=str(path)) as o:
            tables = [t for (t,) in o.rows("SELECT table_name FROM information_schema.tables WHERE table_catalog = 'st' ORDER BY 1")]
            out = {}
            for t in tables:
                cols = [c for (c,) in o.rows(
                    f"SELECT column_name FROM information_schema.columns WHERE table_catalog = 'st' AND table_name = {literal(t)} ORDER BY ordinal_position")]
                rel = f"st.{quoted(t)}"
                n = o.scalar(f"SELECT count(*) FROM {rel}")
                cells = ", ".join(f"coalesce(CAST({quoted(c)} AS VARCHAR), chr(0))" for c in cols) or "''"
                if n <= SQL_VALUES_CAP:
                    rows = [list(r) for r in o.rows(f"SELECT {cells} FROM {rel}")]
                else:
                    rows = {c: lettered(o.scalar(f"SELECT md5(string_agg(v, chr(31) ORDER BY v)) FROM (SELECT coalesce(CAST({quoted(c)} AS VARCHAR), chr(0)) AS v FROM {rel})")) for c in cols}
                out[t] = {"rows": n, "columns": cols, "values": rows}
            return out


def entry(path: Path, readers: Readers) -> dict:
    """What one file holds, in the form `compare` grades; a Parquet or SQLite file is read from a private copy, so a test that removes its directory meanwhile does not make it unreadable."""
    data = path.read_bytes()
    kind = "parquet" if data[:4] == PARQUET and data[-4:] == PARQUET else "sqlite" if data[:16] == SQLITE else None
    if kind:
        with tempfile.TemporaryDirectory(prefix="split-parity-") as d:
            copy = Path(d) / path.name
            copy.write_bytes(data)
            with contextlib.suppress(OSError):
                Path(f"{copy}-wal").write_bytes(Path(f"{path}-wal").read_bytes())
            try:
                return {kind: readers.parquet(copy) if kind == "parquet" else readers.sqlite(copy)}
            except Exception as e:
                return {"unreadable": f"{type(e).__name__}: {e}"}
    if b"\x00" not in data[:TEXT_CAP] and len(data) <= TEXT_CAP:
        with contextlib.suppress(UnicodeDecodeError):
            return {"text": data.decode()}
    return {"bytes": len(data), "sha256": lettered(hashlib.sha256(data).hexdigest())}


def window_start_ns() -> int:
    """The earliest time a file written from now on can carry: Linux may stamp file times from its coarse clock, which lags the precise one by up to a tick."""
    return time.clock_gettime_ns(5) if sys.platform == "linux" else time.time_ns()


def snapshot(dirs: list[Path], readers: Readers, window: tuple[int, int] | None = None) -> dict:
    """Every file under those of `dirs` that still exist, keyed `<ROOTk>/relative path` by each one's place in `dirs`; with a `window` of ns times, a file made after it (by the test, once rivet had exited) is left out and one last written outside it is recorded as present only (where the file system keeps no birth time, made means last written)."""
    files = {}
    for k, d in enumerate(dirs):
        if not d.is_dir():
            continue
        walked = 0
        for dirpath, dirnames, filenames in os.walk(d):
            dirnames.sort()
            for f in sorted(filenames):
                walked += 1
                if walked > TREE_CAP:
                    files[f"<ROOT{k}>/<more than {TREE_CAP} files>"] = {"truncated": True}
                    break
                p = Path(dirpath) / f
                if not p.is_file() or p.is_symlink():
                    continue
                st = p.stat()
                written = st.st_mtime_ns
                born = int(getattr(st, "st_birthtime", written / 1e9) * 1e9)
                if window and born > window[1]:
                    continue
                key = f"<ROOT{k}>/{p.relative_to(d).as_posix()}"
                if window and not window[0] <= written <= window[1]:
                    files[key] = {"unchanged": True}
                else:
                    files[key] = entry(p, readers)
            if walked > TREE_CAP:
                break
    return files


def tee(src: int, dst: int, keep: bytearray) -> None:
    """Copy `src` to `dst` as it arrives, keeping the first STREAM_CAP bytes; a reader that went away closes `src`, so the binary meets the broken pipe itself."""
    while chunk := os.read(src, 65536):
        if len(keep) < STREAM_CAP:
            keep.extend(chunk[: STREAM_CAP - len(keep)])
        try:
            os.write(dst, chunk)
        except BrokenPipeError:
            break
    os.close(src)


def zombie_status_linux(pid: int) -> tuple[str, int | None]:
    """`(state, wait status)` of `pid` from /proc: state Z carries the status of a process its parent has not reaped."""
    try:
        text = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return "gone", None
    fields = text.rsplit(")", 1)[1].split()
    return fields[0], int(fields[49]) if fields[0] == "Z" and len(fields) > 49 else None


def kinfo(pid: int) -> bytes | None:
    """The raw `kinfo_proc` of `pid` from macOS's sysctl KERN_PROC_PID, None when there is no such process."""
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    mib = (ctypes.c_int * 4)(1, 14, 1, pid)
    buf = ctypes.create_string_buffer(1024)
    size = ctypes.c_size_t(len(buf))
    if libc.sysctl(mib, 4, buf, ctypes.byref(size), None, 0) != 0 or size.value == 0:
        return None
    return buf.raw[: size.value]


def ps_state(pid: int) -> str:
    """The `ps` state letter of `pid`, or gone."""
    p = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False)
    s = p.stdout.strip()
    return s[:1] if p.returncode == 0 and s else "gone"


def calibrate() -> str:
    """How this OS reads an unreaped child's wait status: `linux`, or `darwin:<offset>` of the status in kinfo_proc; refuses when neither works."""
    if Path("/proc/self/stat").is_file():
        return "linux" if probe_status("linux", 42) == (42 << 8) else refuse_reader()
    hits = None
    for code in (42, 23):
        pid = os.fork()
        if pid == 0:
            os._exit(code)
        deadline = time.monotonic() + 10
        while ps_state(pid) != "Z" and time.monotonic() < deadline:
            time.sleep(0.01)
        raw = kinfo(pid) or b""
        os.waitpid(pid, 0)
        want = (code << 8).to_bytes(2, sys.byteorder)
        found = {i for i in range(0, len(raw) - 1, 2) if raw[i:i + 2] == want}
        hits = found if hits is None else hits & found
    return f"darwin:{min(hits)}" if hits else refuse_reader()


def refuse_reader() -> str:
    """Stop: this OS gives no way to read a wait status without reaping."""
    sys.exit("split_parity: this OS shows no wait status of an unreaped process; the exit code could not be recorded")


def probe_status(reader: str, code: int) -> int | None:
    """Fork a child that exits `code` and read its status through `reader` before reaping it."""
    pid = os.fork()
    if pid == 0:
        os._exit(code)
    status = None
    deadline = time.monotonic() + 10
    while status is None and time.monotonic() < deadline:
        _, status = zombie(reader, pid)
        time.sleep(0.01)
    os.waitpid(pid, 0)
    return status


def zombie(reader: str, pid: int) -> tuple[str, int | None]:
    """`(state, wait status)` of `pid` through the calibrated reader; the status only once it is a zombie."""
    if reader == "linux":
        return zombie_status_linux(pid)
    state = ps_state(pid)
    if state != "Z":
        return state, None
    raw = kinfo(pid)
    offset = int(reader.split(":")[1])
    return state, int.from_bytes(raw[offset:offset + 2], sys.byteorder) if raw else None


def decoded(status: int | None) -> int | str | None:
    """A wait status as the exit code, `signal N`, or None when it was not observed."""
    if status is None:
        return None
    return (status >> 8) & 0xFF if status & 0x7F == 0 else f"signal {status & 0x7F}"


def is_file(fd: int) -> bool:
    """Whether `fd` is a regular file, which the test reads only after reaping."""
    import stat

    try:
        return stat.S_ISREG(os.fstat(fd).st_mode)
    except OSError:
        return False


def read_handle(fd: int) -> int | None:
    """A read-only descriptor on the regular file `fd` writes to, by its path; None when the path cannot be found."""
    import fcntl

    try:
        if sys.platform == "darwin":
            path = fcntl.fcntl(fd, 50, b"\0" * 1024).split(b"\0", 1)[0].decode()
        else:
            path = os.readlink(f"/proc/self/fd/{fd}")
        return os.open(path, os.O_RDONLY)
    except OSError:
        return None


def reaped_status(pidfd: int) -> int | None:
    """The wait status of a process its parent has already reaped, from PIDFD_GET_INFO (Linux 6.15 and later); None before the reap or on an older kernel."""
    import fcntl
    import struct

    info = bytearray(struct.pack("Q", 1 << 3).ljust(64, b"\0"))
    try:
        fcntl.ioctl(pidfd, 0xC040FF0B, info)
    except OSError:
        return None
    return struct.unpack_from("i", info, 60)[0] if struct.unpack_from("Q", info)[0] & 1 << 3 else None


def exit_waiter(pid: int):
    """A function that blocks up to its timeout until `pid` exits: a pidfd on Linux, a kqueue on macOS (which returns the wait status, reaped or not), else a sleep."""
    import select

    if hasattr(os, "pidfd_open"):
        with contextlib.suppress(OSError):
            fd = os.pidfd_open(pid)
            poller = select.poll()
            poller.register(fd, select.POLLIN)
            return lambda timeout: reaped_status(fd) if poller.poll(timeout * 1000) else None
    if hasattr(select, "kqueue"):
        with contextlib.suppress(OSError):
            kq = select.kqueue()
            ev = select.kevent(pid, filter=select.KQ_FILTER_PROC, flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT, fflags=select.KQ_NOTE_EXIT | NOTE_EXITSTATUS)
            kq.control([ev], 0, 0)
            return lambda timeout: next((e.data for e in kq.control(None, 1, timeout) if e.fflags & NOTE_EXITSTATUS), None)
    return time.sleep


def recorder(reader: str, rivet: int, pipes: dict[int, int], files: dict[int, tuple[int, int]], rec: dict, record: Path, keep: dict[int, bytearray]) -> None:
    """In a process outside rivet's tree: tee the piped streams, read the exit status while rivet is unreaped, snapshot, record, then release the test's streams."""
    os.setsid()
    threads = [threading.Thread(target=tee, args=(src, dst, keep[dst])) for dst, src in pipes.items()]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    status, state = None, ""
    exited = exit_waiter(rivet)
    deadline = time.monotonic() + EXIT_WAIT_S
    while time.monotonic() < deadline:
        state, status = zombie(reader, rivet)
        if status is None:
            status = exited(0 if state == "gone" else 0.05)
        if status is not None or state == "gone":
            break
    ended = time.time_ns()
    for dst, (handle, start) in files.items():
        keep[dst].extend(os.pread(handle, STREAM_CAP, start) if handle is not None else b"<the file this stream wrote to could not be reopened>")
    cwd = Path(rec["cwd"])
    cfg = config_of(rec["args"], cwd)
    if rec["config"] is None and cfg and cfg.is_file():
        rec["config"] = cfg.read_text(errors="replace")
    found = list(dict.fromkeys([Path(d) for d in rec["roots"]] + roots(rec["args"], cwd, rec["config"])))
    dirs = [p for p in found if not any(p != o and p.is_relative_to(o) for o in found)]
    rec.update(exit=decoded(status) if status is not None else f"unobserved ({'reaped by the test first' if state == 'gone' else state})",
               stdout=keep[1].decode(errors="replace"),
               stderr="<the same file as stdout>" if rec.get("shared_stream_file") else keep[2].decode(errors="replace"),
               roots=[str(d) for d in dirs], streams={str(k): "file" if k in files else "pipe" for k in (1, 2)})
    try:
        with Readers() as readers:
            rec["files"] = snapshot(dirs, readers, (rec["started_ns"], ended))
    except Exception as e:
        rec["files"] = {"<snapshot failed>": {"unreadable": f"{type(e).__name__}: {e}"}}
    record.write_text(json.dumps(rec))
    os._exit(0)


def shim_main(side_dir: str, binary: str, reader: str, args: list[str]) -> None:
    """Become `binary args` in this process (same pid, parent and signals) and leave a recorder outside its tree to record the invocation."""
    side, cwd = Path(side_dir), Path.cwd()
    test = test_id(ancestors(os.getppid()))
    record = claim(side, test, args)
    cfg = config_of(args, cwd)
    config_text = cfg.read_text(errors="replace") if cfg and cfg.is_file() else None
    rec = {"test": test, "args": args, "cwd": str(cwd), "config": config_text, "exit": UNFINISHED, "tmp": tempfile.gettempdir(), "started_ns": window_start_ns(),
           "roots": [str(d) for d in roots(args, cwd, config_text)]}
    record.write_text(json.dumps(rec))
    pipes, writers, files = {}, {}, {}
    shared = is_file(1) and is_file(2) and os.path.samestat(os.fstat(1), os.fstat(2))
    rec["shared_stream_file"] = shared
    for fd in (1, 2):
        if shared and fd == 2:
            continue
        if is_file(fd):
            handle = read_handle(fd)
            files[fd] = (handle, os.lseek(fd, 0, os.SEEK_CUR))
        else:
            r, w = os.pipe()
            pipes[fd], writers[fd] = r, w
    rivet = os.getpid()
    middle = os.fork()
    if middle == 0:
        if os.fork() == 0:
            for w in writers.values():
                os.close(w)
            devnull = os.open(os.devnull, os.O_RDONLY)
            os.dup2(devnull, 0)
            recorder(reader, rivet, pipes, files, rec, record, {1: bytearray(), 2: bytearray()})
        os._exit(0)
    os.waitpid(middle, 0)
    for fd, w in writers.items():
        os.dup2(w, fd)
        os.close(w)
    for r in pipes.values():
        os.close(r)
    for handle, _ in files.values():
        if handle is not None:
            os.close(handle)
    os.execv(binary, [binary, *args])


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


def unfinished(side_dir: Path) -> list[Path]:
    """The records of one side whose recorder has not written its result yet."""
    out = []
    for f in sorted((side_dir / "records").glob("*/*.json")):
        try:
            done = "stdout" in json.loads(f.read_text())
        except json.JSONDecodeError:
            done = False
        if not done:
            out.append(f)
    return out


def settle_recorders(side_dir: Path, limit: float) -> list[Path]:
    """Wait up to `limit` seconds until every recorder of the side has written its result; the records still open after it."""
    deadline = time.monotonic() + limit
    while (left := unfinished(side_dir)) and time.monotonic() < deadline:
        time.sleep(0.2)
    return left


def run_side(side: str, binary: Path, out: Path, nextest: list[str], reader: str) -> dict:
    """One nextest run with the shim over `binary`; its junit verdicts and wall time."""
    side_dir = out / side
    if side_dir.exists():
        shutil.rmtree(side_dir)
    side_dir.mkdir(parents=True)
    shim = shim_script(side_dir, binary, reader)
    junit = junit_path()
    junit.unlink(missing_ok=True)
    argv = ["cargo", "nextest", "run", "--no-fail-fast", *nextest]
    print(f"split_parity: {side}: RIVET_BIN_OVERRIDE={shim} ({version(binary)}) {shlex.join(argv)}", flush=True)
    t0 = time.monotonic()
    p = subprocess.run(argv, cwd=ROOT, env={**os.environ, "RIVET_BIN_OVERRIDE": str(shim)}, check=False)
    took = time.monotonic() - t0
    for f in settle_recorders(side_dir, EXIT_WAIT_S):
        print(f"split_parity: {side}: the recorder of {f} did not finish", flush=True)
    if junit.is_file():
        shutil.copy(junit, side_dir / "junit.xml")
    meta = {"side": side, "binary": str(binary), "version": version(binary),
            "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(), "argv": argv,
            "nextest_exit": p.returncode, "seconds": round(took), "exit_reader": reader}
    (side_dir / "meta.json").write_text(json.dumps(meta, indent=2))
    print(f"split_parity: {side}: nextest exited {p.returncode} after {took:.0f}s", flush=True)
    return meta


def require_reader() -> None:
    """Stop unless the independent reader (dev/release_oracle/duck.py) opens under this interpreter, which the shim runs under too."""
    code = "import sys; sys.path.insert(0, sys.argv[1]); from dev.release_oracle.duck import Oracle\nwith Oracle() as o: o.scalar('SELECT 1')"
    probe = subprocess.run([sys.executable, "-c", code, str(ROOT)], capture_output=True, text=True, check=False)
    if probe.returncode != 0:
        sys.exit(f"split_parity: the independent reader does not open under {sys.executable}; Parquet and state files would go unread: {probe.stderr.strip()[-300:]}")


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
    require_reader()
    build = subprocess.run(["cargo", "nextest", "run", "--no-run", *nextest], cwd=ROOT, check=False)
    if build.returncode != 0:
        sys.exit(f"split_parity: the test build exited {build.returncode}")
    reader = calibrate()
    print(f"split_parity: exit statuses are read through {reader}", flush=True)
    for side, binary in zip(SIDES, (old, new, new)):
        run_side(side, binary, out, nextest, reader)
    return compare(out)


def load_side(out: Path, side: str) -> tuple[dict, dict[str, dict[str, dict]], dict[str, str]]:
    """Meta, `test -> invocation key -> record`, and junit verdicts of one side."""
    d = out / side
    meta = json.loads((d / "meta.json").read_text()) if (d / "meta.json").is_file() else {"side": side}
    recs: dict[str, dict[str, dict]] = defaultdict(dict)
    for f in sorted((d / "records").glob("*/*.json")) if (d / "records").is_dir() else []:
        with contextlib.suppress(json.JSONDecodeError):
            text = f.read_text()
            r = json.loads(text) if text else {"test": f.parent.name, "exit": UNFINISHED}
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
    tmp = rec.get("tmp") or tempfile.gettempdir()
    subs.extend((t, "<TMP>") for t in {tmp.rstrip("/"), os.path.realpath(tmp).rstrip("/"), tmp.rstrip("/").removeprefix("/private")})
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


def words(value) -> list[str]:
    """`value` split on whitespace: the unit a leaf's own disagreement masks."""
    return str(value).split()


def masked(value) -> str:
    """`value` with every digit run and long hex run masked."""
    return VOLATILE.sub("#", str(value))


def path_shape(path: str) -> str:
    """A file path masked, with masks joined by at most two other characters collapsed: a name cut to a fixed length cuts a wider number at another place."""
    return MASK_RUN.sub("#", masked(path))


def form(value) -> str:
    """`value` masked, with a quantity in any unit, spacing, runs of one rule character and a word cut short by `…` collapsed: what a wider or rescaled number shifts."""
    return SPACES.sub(" ", RULE.sub(r"\1", CUT_WORD.sub("…", QUANTITIES.sub("<qty>", QUANTITY.sub("<qty>", masked(value)))))).strip()


def text_leaves(text: str, path: str, groups: dict[str, list]) -> dict[str, object]:
    """The lines of one text: a line whose masked form is unique is a leaf by its number; lines sharing a masked form are one group, compared as a multiset."""
    lines = text.split("\n")
    forms = Counter(form(line) for line in lines)
    out: dict[str, object] = {f"{path}#lines": len(lines)}
    for i, line in enumerate(lines):
        if forms[form(line)] > 1:
            groups.setdefault(f"{path}@{form(line)}", []).append(line)
        else:
            out[f"{path}:{i + 1}"] = line
    return out


def leaves(obj, path: str = "", groups: dict[str, list] | None = None) -> dict[str, object]:
    """Flatten a record into `path -> scalar`; a multi-line string is one leaf per line, its repeated line forms go to `groups`."""
    groups = {} if groups is None else groups
    if isinstance(obj, dict):
        return {k2: v2 for k, v in obj.items() for k2, v2 in leaves(v, f"{path}.{k}" if path else str(k), groups).items()}
    if isinstance(obj, list):
        return {k2: v2 for i, v in enumerate(obj) for k2, v2 in leaves(v, f"{path}[{i}]", groups).items()}
    if isinstance(obj, str) and "\n" in obj:
        return text_leaves(obj, path, groups)
    return {path: obj}


def shape_of(key: str, value) -> tuple[str, str]:
    """The volatility class of a leaf: a text line by its value, any other leaf by its key, with digit and hex runs masked."""
    if LINE_LEAF.search(key):
        return "line", form(value)
    return "key", masked(key)


def common_prefix(a: str, b: str) -> str:
    """The longest common prefix of two masked lines, cut back to its last mask; empty when too little text stands before it."""
    n = len(os.path.commonprefix([a, b]))
    cut = a[:n].rfind("#") + 1
    head = a[:cut]
    return head if cut and sum(ch.isalpha() for ch in head) >= 4 else ""


def common_prefixes(a: str, b: str) -> list[str]:
    """Every prefix of masked line `a` that ends in a mask and `b` shares."""
    n = len(os.path.commonprefix([a, b]))
    return [a[: i + 1] for i in range(n) if a[i] == "#"]


def suite_masks(key: str, old, new, volatile: set[tuple]) -> bool:
    """Whether a difference between `old` and `new`, which both runs of the new binary agree on here, lies only where the two runs disagreed on a leaf of the same class elsewhere in the suite."""
    cls = shape_of(key, new)
    mo, mn = masked(old), masked(new)
    if cls[0] == "key":
        return cls in volatile and mo == mn
    for p in common_prefixes(mo, mn):
        if ("prefix", p) in volatile and not any(ch.isspace() for ch in mo[len(p):] + mn[len(p):]):
            return True
    if (*cls, None) in volatile:
        return mo == mn
    wo, wn = words(old), words(new)
    return len(wo) == len(wn) and all(o == n or (*cls, i) in volatile for i, (o, n) in enumerate(zip(wo, wn)))


def grade_leaf(key: str, old, new, again, volatile: set[tuple]) -> str:
    """same, suspect, differs or unstable for one leaf; an exit code is compared exactly, elsewhere a difference only in digit or hex runs, spacing or a cut word is suspect, which the rig oracle's own counts and values back."""
    if key == "exit":
        return "unstable" if new != again else "same" if old == new else "differs"
    g = grade_leaf_words(key, old, new, again, volatile)
    return "suspect" if g == "differs" and (form(old) == form(new) or cut_alike(form(old), form(new))) else g


def cut_alike(a: str, b: str) -> bool:
    """Whether two forms agree up to the last whole word of the shorter one, when either was cut short by `…`."""
    if not (a.endswith("…") or b.endswith("…")):
        return False
    a, b = sorted((a.rstrip("…").rstrip(), b.rstrip("…").rstrip()), key=len)
    head = a.rsplit(" ", 1)[0] if " " in a else ""
    return len(head) >= 16 and b.startswith(head)


def grade_leaf_words(key: str, old, new, again, volatile: set[tuple]) -> str:
    """same, suspect, differs or unstable for one leaf: only this leaf's own disagreement between the two new runs masks a word; a mask learned elsewhere in the suite makes a difference suspect, never same."""
    if new == again:
        if old == new:
            return "same"
        return "suspect" if suite_masks(key, old, new, volatile) else "differs"
    if old in (new, again):
        return "same"
    if not all(isinstance(v, str) for v in (old, new, again)):
        return "unstable"
    wo, wn, wa = words(old), words(new), words(again)
    if len(wo) == len(wn) == len(wa):
        worst = "same"
        for i, (o, n, a) in enumerate(zip(wo, wn, wa)):
            if n != a:
                g = loose_word(o, n, a)
                if g == "differs":
                    return g
                worst = "suspect" if g == "suspect" else worst
                continue
            if o == n:
                continue
            if (*shape_of(key, new), i) not in volatile:
                return "differs"
            worst = "suspect"
        return worst
    if masked(old) in (masked(new), masked(again)):
        return "same"
    return "suspect" if suite_masks(key, old, new, volatile) else "differs"


def loose_word(o: str, n: str, a: str) -> str:
    """Grade old's word where the two new runs disagree: same when it is one of theirs or has one's shape, else token by token (tokens both new runs agree on must match), else suspect."""
    if o in (n, a) or masked(o) in (masked(n), masked(a)):
        return "same"
    to, tn, ta = (TOKEN.findall(w) for w in (o, n, a))
    if len(to) == len(tn) == len(ta):
        hard = [i for i, (x, y, z) in enumerate(zip(to, tn, ta)) if y == z and x != y]
        return "differs" if any(masked(to[i]) != masked(tn[i]) for i in hard) else "suspect" if hard else "same"
    return "suspect"


def loose_places(new: list, again: list) -> set[int]:
    """The word places at which two equal-width multisets of lines differ."""
    wn, wa = [words(x) for x in new], [words(x) for x in again]
    widths = {len(w) for w in wn + wa}
    if len(widths) != 1:
        return set()
    return {i for i in range(widths.pop()) if sorted(w[i] for w in wn) != sorted(w[i] for w in wa)}


def group_masks(key: str, old: list, new: list, volatile: set[tuple]) -> bool:
    """Whether two equal-length line groups differ only at word places the suite learned for this group's line form."""
    form = key.rsplit("@", 1)[-1] if "@" in key else None
    if form is None or len(old) != len(new):
        return False
    cut = lambda side: Counter(tuple("#" if ("line", form, i) in volatile else w for i, w in enumerate(words(x))) for x in side)
    return cut(old) == cut(new)


def grade_group(old: list, new: list, again: list, key: str = "", volatile: set[tuple] = frozenset()) -> tuple[str, list[str], list[str]]:
    """Grade siblings whose pairing is not fixed (same-shape files, repeated line forms) as multisets: masked only at the word places where the two new runs' multisets differ; a difference only at word places learned elsewhere is suspect."""
    if len(new) != len(again):
        return "unstable", [], []
    co, cn = Counter(map(str, old)), Counter(map(str, new))
    if co == cn:
        return "same", [], []
    if len(old) != len(new) or cn == Counter(map(str, again)):
        g = "suspect" if group_masks(key, old, new, volatile) or Counter(map(form, old)) == Counter(map(form, new)) else "differs"
        return g, sorted((co - cn).elements()), sorted((cn - co).elements())
    stable = cn & Counter(map(str, again))
    if stable - co:
        g = "suspect" if Counter(map(form, old)) == Counter(map(form, new)) else "differs"
        return g, sorted((co - cn).elements()), sorted((stable - co).elements())
    if stable:
        rest = lambda side: list((Counter(map(str, side)) - stable).elements())
        return grade_group(rest(old), rest(new), rest(again), key, volatile)
    split = [[words(x) for x in side] for side in (old, new, again)]
    sizes = {len(w) for side in split for w in side}
    if len(sizes) != 1:
        mo, mn, ma = (Counter(masked(x) for x in side) for side in (old, new, again))
        return ("same", [], []) if mo == mn else ("unstable", [], []) if mn != ma else ("differs", sorted((mo - mn).elements()), sorted((mn - mo).elements()))
    width = sizes.pop()
    loose = loose_places(new, again)
    cut = [Counter(tuple("#" if i in loose else w[i] for i in range(width)) for w in side) for side in split]
    if cut[0] == cut[1]:
        return "same", [], []
    g = "suspect" if Counter(map(form, old)) == Counter(map(form, new)) else "differs"
    return g, [" ".join(t) for t in sorted((cut[0] - cut[1]).elements())], [" ".join(t) for t in sorted((cut[1] - cut[0]).elements())]


def loose_columns(new: dict, again: dict) -> set[str]:
    """The columns of one state table whose value multisets differ between the two new runs."""
    return {c for c in new["columns"] if Counter(str(r.get(c)) for r in new["values"]) != Counter(str(r.get(c)) for r in again["values"])}


def grade_table(old: dict | None, new: dict | None, again: dict | None, key: str = "", volatile: set[tuple] = frozenset()) -> tuple[str, list[str], list[str]]:
    """Grade one state table by its rows as a multiset, every column the two new runs disagree on masked whole; a difference only in columns learned elsewhere is suspect."""
    if new is None or again is None:
        return "unstable", [], []
    if old is None or old["columns"] != new["columns"]:
        return "differs", [json.dumps(old and old["columns"])], [json.dumps(new["columns"])]
    cols = new["columns"]
    if len(new["values"]) != len(again["values"]):
        return "unstable", [], []
    loose = loose_columns(new, again)
    cut = lambda side, mask: Counter(json.dumps({c: "#" if c in mask else r.get(c) for c in cols}) for r in side["values"])
    if cut(old, loose) == cut(new, loose):
        return "same", [], []
    learned = loose | {c for c in cols if ("column", masked(key), c) in volatile}
    shaped = lambda side: Counter(json.dumps({c: form(r.get(c)) for c in cols}) for r in side["values"])
    measured = bool(learned)
    g = "suspect" if cut(old, learned) == cut(new, learned) or measured and shaped(old) == shaped(new) else "differs"
    return g, sorted((cut(old, loose) - cut(new, loose)).elements()), sorted((cut(new, loose) - cut(old, loose)).elements())


def resorted(entry: dict) -> dict:
    """A file entry with each state table's rows keyed by column."""
    for table in (entry.get("sqlite") or {}).values():
        if isinstance(table.get("values"), list):
            table["values"] = [dict(zip(table.get("columns") or [], r)) for r in table["values"]]
    return entry


def flat(rec: dict, metas: list[dict]) -> tuple[dict[str, object], dict[str, list], dict[str, dict], int]:
    """One record after normalisation: its leaves, its multiset groups, its state tables, and how many of its files the reader could not open."""
    n = normalise({k: v for k, v in rec.items() if k not in ("roots", "cwd", "test", "streams", "tmp", "shared_stream_file", "started_ns")}, substitutions(rec, metas))
    files = {k: resorted(v) for k, v in (n.get("files") or {}).items()}
    readable = {k: v for k, v in files.items() if "unreadable" not in v}
    singles, groups, tables = aligned(readable)
    for fkey, e in singles.items():
        for t, table in (e.pop("sqlite", None) or {}).items():
            if isinstance(table.get("values"), list):
                tables[f"files.{fkey}.sqlite.{t}"] = table
            else:
                e.setdefault("sqlite_digests", {})[t] = table
    n["files"] = singles
    out = leaves(n, groups=groups)
    return out, groups, tables, len(files) - len(readable)


def aligned(files: dict) -> tuple[dict, dict[str, list], dict]:
    """Files keyed by their path shape; a shape several files share becomes one multiset group of their entries."""
    by_shape: dict[str, list[tuple[str, dict]]] = defaultdict(list)
    for path, e in files.items():
        by_shape[path_shape(path)].append((path, e))
    singles, groups = {}, {}
    for shape, members in by_shape.items():
        if len(members) == 1:
            singles[shape] = {"path": members[0][0], **members[0][1]}
        else:
            groups[f"files.{shape}"] = [json.dumps({"path": path_shape(p), **e}, sort_keys=True) for p, e in members]
    return singles, groups, {}


def learn(new: dict[str, dict[str, dict]], again: dict[str, dict[str, dict]], metas: list[dict]) -> set[tuple]:
    """The leaf classes, and the word places of text lines, the two runs of the new binary disagree on anywhere in the suite."""
    volatile: set[tuple] = set()
    for test, recs in new.items():
        for key, rec in keyed(recs, metas).items():
            other = keyed(again.get(test, {}), metas).get(key)
            if other is None:
                continue
            f_new, gn, tn, _ = flat(rec, metas)
            f_again, ga, ta, _ = flat(other, metas)
            ln, la = strip_counts(f_new), realign(f_new, f_again)
            for g in gn.keys() & ga.keys():
                if "@" in g and len(gn[g]) == len(ga[g]):
                    volatile.update(("line", g.rsplit("@", 1)[1], i) for i in loose_places(gn[g], ga[g]))
            for t in tn.keys() & ta.keys():
                if tn[t]["columns"] == ta[t]["columns"] and len(tn[t]["values"]) == len(ta[t]["values"]):
                    volatile.update(("column", masked(t), c) for c in loose_columns(tn[t], ta[t]))
            for leaf in ln.keys() & la.keys():
                if ln[leaf] == la[leaf]:
                    continue
                cls = shape_of(leaf, ln[leaf])
                if cls[0] == "key":
                    volatile.add(cls)
                    continue
                wn, wa = words(ln[leaf]), words(la[leaf])
                if len(wn) != len(wa):
                    volatile.add((*cls, None))
                    head = common_prefix(masked(ln[leaf]), masked(la[leaf]))
                    if head:
                        volatile.add(("prefix", head))
                    continue
                volatile.update((*cls, i) for i, (x, y) in enumerate(zip(wn, wa)) if x != y)
    return volatile


def lines_of(flat_leaves: dict[str, object]) -> dict[str, list]:
    """`text leaf path -> its unique-form lines in order` of one flattened record."""
    out = {}
    for k, v in flat_leaves.items():
        if k.endswith("#lines"):
            base = k[: -len("#lines")]
            out[base] = [flat_leaves[f"{base}:{i + 1}"] for i in range(int(v)) if f"{base}:{i + 1}" in flat_leaves]
    return out


def realign(base: dict[str, object], other: dict[str, object]) -> dict[str, object]:
    """`other` with each text's lines re-keyed onto the line of `base` they match (difflib over masked lines); a line only `other` has is keyed `path:+n`."""
    ours, theirs = lines_of(base), lines_of(other)
    out = {k: v for k, v in other.items() if not (k.endswith("#lines") or LINE_LEAF.search(k) and k.rsplit(":", 1)[0] in theirs)}
    for path, lines in theirs.items():
        mine = ours.get(path, [])
        keys = [k for k in base if k.startswith(f"{path}:") and LINE_LEAF.search(k)]
        sm = difflib.SequenceMatcher(None, [form(x) for x in mine], [form(x) for x in lines], autojunk=False)
        extra = 0
        for tag, i1, i2, j1, j2 in sm.get_opcodes():
            if tag in ("equal", "replace") and i2 - i1 == j2 - j1:
                out.update({keys[i]: lines[j] for i, j in zip(range(i1, i2), range(j1, j2))})
                continue
            for j in range(j1, j2):
                extra += 1
                out[f"{path}:+{extra}"] = lines[j]
    return out


def reorder(base: dict[str, object], other: dict[str, object]) -> tuple[dict[str, object], list[str]]:
    """`other` with each text that holds the same line forms as in `base`, in another order, put in `base`'s order, as lines of tables loaded at once interleave; and those texts."""
    ours, out, moved = lines_of(base), dict(other), []
    for path, lines in lines_of(other).items():
        mine = ours.get(path)
        if mine is None or [form(x) for x in mine] == [form(x) for x in lines] or Counter(map(form, mine)) != Counter(map(form, lines)):
            continue
        pool = defaultdict(list)
        for x in lines:
            pool[form(x)].append(x)
        keys = [k for k in other if k.startswith(f"{path}:") and LINE_LEAF.search(k)]
        out.update({k: pool[form(x)].pop(0) for k, x in zip(sorted(keys, key=lambda k: int(k.rsplit(":", 1)[1])), mine)})
        moved.append(path)
    return out, moved


def strip_counts(flat_leaves: dict[str, object]) -> dict[str, object]:
    """One flattened record without its line counts, which `realign` grades line by line."""
    return {k: v for k, v in flat_leaves.items() if not k.endswith("#lines")}


def signature(rec: dict, metas: list[dict]) -> str:
    """What pairs an invocation across sides: its first argument and its masked, normalised argv and config."""
    n = normalise({"args": rec.get("args"), "config": rec.get("config")}, substitutions(rec, metas))
    digest = hashlib.sha256(masked(json.dumps(n, sort_keys=True)).encode()).hexdigest()[:8]
    return f"{(rec.get('args') or ['-'])[0]}[{digest}]"


def keyed(recs: dict[str, dict], metas: list[dict]) -> dict[str, dict]:
    """One test's invocations keyed by signature and their place among invocations of that signature, ordered by their output's form so that a race between them does not pair them differently."""
    by_sig: dict[str, list[dict]] = defaultdict(list)
    for name in sorted(recs, key=lambda k: (k.rsplit(".", 1)[0], int(k.rsplit(".", 1)[1]) if k.rsplit(".", 1)[-1].isdigit() else 0)):
        by_sig[signature(recs[name], metas)].append(recs[name])
    out = {}
    for sig, members in by_sig.items():
        if len(members) > 1:
            members = sorted(members, key=lambda r: form(json.dumps([r.get("exit"), r.get("stdout"), r.get("stderr")])))
        out.update({f"{sig}.{i}": r for i, r in enumerate(members)})
    return out


def alike(a, b) -> bool:
    """Whether two values have one form, or agree up to where one was cut short."""
    return form(a) == form(b) or cut_alike(form(a), form(b))


def moved_lines(lo: dict, ln: dict, la: dict) -> list[tuple[str, str]]:
    """Pairs (old-only line key, new-only line key) of one text whose lines have the same form: a line that changed place, as lines of concurrent children do."""
    only_new = [k for k in ln if k in la and k not in lo and LINE_LEAF.search(k)]
    pairs = []
    for k in [k for k in lo if k not in ln and k not in la and ":" in k]:
        text = k.rsplit(":", 1)[0]
        hit = next((k2 for k2 in only_new if k2.rsplit(":", 1)[0] == text and alike(lo[k], ln[k2]) and alike(ln[k2], la[k2])), None)
        if hit:
            only_new.remove(hit)
            pairs.append((k, hit))
    return pairs


JOURNAL = re.compile(r"-(?:wal|shm|journal)$")


def without_journals(files: dict) -> dict:
    """The files minus SQLite's -wal, -shm and -journal beside a database, which the reader of that database already folds in and whose presence follows checkpoint timing."""
    return {k: e for k, e in files.items() if not (JOURNAL.search(k) and JOURNAL.sub("", k) in files)}


def settle_unchanged(recs: list[dict]) -> tuple[list[dict], list[str], list[str]]:
    """Where a file one side wrote during its run is one another side left as it was, or one no side wrote is absent on some, grade it as no difference; suspect when the two new runs agree on it, ungraded when they do not."""
    recs = [{**r, "files": without_journals(r.get("files") or {})} for r in recs]
    kinds = [defaultdict(set) for _ in recs]
    for side, r in zip(kinds, recs):
        for k, e in r["files"].items():
            side[path_shape(k)].add("unchanged" in e)
    shapes = set().union(*kinds)
    left = [Counter(path_shape(k) for k, e in r["files"].items() if "unchanged" in e) for r in recs]
    both = {sh for sh in shapes if all(side.get(sh) == {True, False} for side in kinds) and len({c[sh] for c in left}) == 1}
    recs = [{**r, "files": {k: e for k, e in r["files"].items() if not ("unchanged" in e and path_shape(k) in both)}} for r in recs]
    mixed = {sh for sh in shapes - both if len(set().union(*(side.get(sh, set()) for side in kinds))) > 1}
    edge = {sh for sh in shapes - mixed if any(sh not in side for side in kinds) and all(side.get(sh, {True}) == {True} for side in kinds)}
    if not mixed | edge:
        return recs, [], []
    out = [{**r, "files": {k: {"unchanged": True} if path_shape(k) in mixed else e for k, e in r["files"].items() if path_shape(k) not in edge}} for r in recs]
    loose = {sh for sh in mixed if kinds[1].get(sh) != kinds[2].get(sh)} | {sh for sh in edge if (sh in kinds[1]) != (sh in kinds[2])}
    why = lambda sh: "written during the run on some sides only" if sh in mixed else "left as it was on some sides, absent on others"
    return out, [f"files.{sh}: {why(sh)}" for sh in sorted(mixed | edge) if sh not in loose], [f"files.{sh}: the two new runs disagree on whether it was written during the run or there at all" for sh in sorted(loose)]


def grade_record(old: dict | None, new: dict | None, again: dict | None, metas: list[dict], volatile: set[tuple]) -> dict:
    """Grade one invocation: differs on any hard difference, else unstable on any ungraded leaf or group, else suspect on any suite-masked one, else same."""
    if new is None or again is None:
        return {"verdict": "unstable", "why": "the two new runs did not both make this invocation", "diffs": [], "suspect": [], "ungraded": []}
    if old is None:
        return {"verdict": "differs", "why": "only the new binary made this invocation", "diffs": [], "suspect": [], "ungraded": []}
    (old, new, again), settled, unsettled = settle_unchanged([old, new, again])
    (f_old, go, to, uo), (f_new, gn, tn, un), (f_again, ga, ta, ua) = (flat(r, metas) for r in (old, new, again))
    (f_old, reordered), (f_again, _) = reorder(f_new, f_old), reorder(f_new, f_again)
    lo, la, ln = realign(f_new, f_old), realign(f_new, f_again), strip_counts(f_new)
    killed = any(str(r.get("exit", "")).startswith(("signal", "unobserved")) for r in (old, new, again))
    racy = killed or "file" in (new.get("streams") or {}).values()
    diffs, suspect = [], [{"leaf": n, "old": "<as it was>", "new": "<written>", "moved": False} for n in settled]
    suspect += [{"leaf": path, "old": "<the same lines>", "new": "<in another order>", "moved": True} for path in reordered]
    ungraded = ([f"{uo + un + ua} file(s) the reader could not open"] if uo + un + ua else []) + unsettled
    if any("stdout" not in r for r in (old, new, again)):
        ungraded.append("a recorder did not finish this invocation")
    for r in (old, new, again):
        if any(len(str(r.get(st) or "").encode()) >= STREAM_CAP for st in ("stdout", "stderr")) or any(e.get("truncated") for e in (r.get("files") or {}).values()):
            ungraded.append(f"a stream past {STREAM_CAP} bytes or a tree past {TREE_CAP} files is only partly recorded")
            break
    moved = set()
    for k, k2 in moved_lines(lo, ln, la):
        suspect.append({"leaf": f"{k} -> {k2}", "old": lo[k], "new": ln[k2], "moved": True})
        moved.update((k, k2))
    for key in sorted((set(lo) | set(ln) | set(la)) - moved):
        if key == "exit" and any(str(d.get(key, "")).startswith("unobserved") for d in (lo, ln, la)):
            ungraded.append(f"exit: {lo.get(key)} / {ln.get(key)} / {la.get(key)}")
            continue
        if (key in ln) != (key in la) or ((killed or racy and key.startswith("files.")) and (key in lo) != (key in ln)):
            ungraded.append(f"{key}: present in {'/'.join(side for side, d in zip(SIDES, (lo, ln, la)) if key in d)} only")
            continue
        if key not in ln:
            diffs.append({"leaf": key, "old": lo[key], "new": "<absent>"})
            continue
        if key not in lo:
            if killed and key.startswith("files."):
                ungraded.append(f"{key}: present in new/again only, in a run ended by a signal")
            else:
                diffs.append({"leaf": key, "old": "<absent>", "new": ln[key]})
            continue
        g = grade_leaf(key, lo.get(key, "<absent>"), ln[key], la[key], volatile)
        item = {"leaf": key, "old": lo.get(key, "<absent>"), "new": ln[key]}
        if g == "differs" and killed and key.startswith("files."):
            ungraded.append(f"{key}: differs in a run ended by a signal, whose files depend on when it came")
        elif g == "differs":
            diffs.append(item)
        elif g == "suspect":
            suspect.append(item)
        elif g == "unstable":
            ungraded.append(f"{key}: the two new runs disagree")
    pairs = [(k, grade_group(go.get(k, []), gn.get(k, []), ga.get(k, []), k, volatile)) for k in sorted(set(go) | set(gn) | set(ga))]
    pairs += [(k, grade_table(to.get(k), tn.get(k), ta.get(k), k, volatile)) for k in sorted(set(to) | set(tn) | set(ta))]
    for k, (g, only_old, only_new) in pairs:
        if g == "differs" and killed and k.startswith("files."):
            ungraded.append(f"{k}: differs in a run ended by a signal, whose files depend on when it came")
        elif g in ("differs", "suspect"):
            (diffs if g == "differs" else suspect).append({"leaf": k, "old": only_old[:SHOWN_DIFFS], "new": only_new[:SHOWN_DIFFS]})
        elif g == "unstable":
            ungraded.append(f"{k}: the two new runs disagree on the group")
    for d in diffs + suspect:
        d["kind"] = "order" if d.pop("moved", False) else "numbers" if form(d["old"]) == form(d["new"]) else "text"
    verdict = "differs" if diffs else "unstable" if ungraded else "suspect" if suspect else "same"
    return {"verdict": verdict, "diffs": diffs, "suspect": suspect, "ungraded": ungraded, "leaves": len(ln)}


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


def grade_test(name: str, sides: list[dict[str, dict]], junits: list[dict[str, str]], metas: list[dict], volatile: set[tuple]) -> dict:
    """Grade one test over the three sides, by the worst of its junit verdict and its invocations."""
    vo, vn, va = (j.get(name) for j in junits)
    o, n, a = sides
    o, n, a = (keyed(side, metas) for side in (o, n, a))
    keys = sorted(set(o) | set(n) | set(a))
    graded = {k: grade_record(o.get(k), n.get(k), a.get(k), metas, volatile) for k in keys}
    found = {g["verdict"] for g in graded.values()}
    if vo != vn and vn == va:
        found.add("differs")
    if vn != va:
        found.add("unstable")
    verdict = next(v for v in VERDICTS if v in found | {"same"})
    kinds = sorted({d["kind"] for g in graded.values() for d in g["diffs"]} | ({"junit"} if vo != vn and vn == va else set()))
    return {"test": name, "verdict": verdict, "kinds": kinds, "junit": [vo, vn, va], "invocations": [len(o), len(n), len(a)],
            "graded": graded}


def compare(out: Path) -> int:
    """Write report.md and report.json for a run directory; exit 1 on any difference, 3 when nothing differs but a test is unstable or suspect, else 0."""
    loaded = [load_side(out, s) for s in SIDES]
    metas = [m for m, _, _ in loaded]
    recs = [r for _, r, _ in loaded]
    junits = [j for _, _, j in loaded]
    if not any(recs):
        sys.exit(f"split_parity: no side under {out} recorded a single rivet invocation; nothing was compared")
    names = sorted(set().union(*recs) | set().union(*junits))
    volatile = learn(recs[1], recs[2], metas)
    results = [grade_test(t, [r.get(t, {}) for r in recs], junits, metas, volatile) for t in names]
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
    numbers_only = sum(1 for r in calling if r["verdict"] == "differs" and r.get("kinds") == ["numbers"])
    unreadable = sum(1 for r in recs for t in r.values() for rec in t.values() for e in (rec.get("files") or {}).values() if "unreadable" in e)
    report = {"sides": metas, "volatile_classes": len(volatile), "differs_in_numbers_only": numbers_only, "unreadable_files": unreadable, "tests": len(results), "tests_calling_rivet": len(calling),
              "verdicts": dict(counts), "verdicts_without_rivet": dict(quiet),
              "invocations": [sum(len(v) for v in r.values()) for r in recs],
              "by_source": {k: dict(v) for k, v in by_source.items()},
              "by_target": {k: dict(v) for k, v in by_target.items()},
              "results": [r for r in results if r["verdict"] != "same"]}
    (out / "report.json").write_text(json.dumps(report, indent=1, default=str))
    (out / "report.md").write_text(markdown(report))
    print((out / "report.md").read_text())
    total = counts + quiet
    if total["differs"]:
        return 1
    return 3 if total["unstable"] or total["suspect"] else 0


def table(title: str, rows: dict[str, dict]) -> list[str]:
    """A markdown table of verdict counts per label."""
    lines = [f"| {title} | " + " | ".join(VERDICTS) + " |", "|---|" + "---|" * len(VERDICTS)]
    for k in sorted(rows):
        lines.append(f"| {k} | " + " | ".join(str(rows[k].get(v, 0)) for v in VERDICTS) + " |")
    return lines


def shown(v) -> str:
    """One value as a short inline code span."""
    s = json.dumps(v) if not isinstance(v, str) else v
    s = s if len(s) <= 160 else s[:157] + "..."
    return "`" + s.replace("`", "'") + "`"


def markdown(rep: dict) -> str:
    """The human report."""
    lines = ["# Old-versus-new behaviour report (dev/pytools/split_parity.py)", "", "| side | binary | version | sha256 | nextest exit | seconds | exit status reader |", "|---|---|---|---|---|---|---|"]
    for m in rep["sides"]:
        lines.append(f"| {m.get('side')} | `{m.get('binary')}` | {m.get('version')} | `{str(m.get('sha256'))[:12]}` | {m.get('nextest_exit')} | {m.get('seconds')} | {m.get('exit_reader')} |")
    argv = rep["sides"][0].get("argv")
    lines += ["", f"Command per side: `RIVET_BIN_OVERRIDE=<shim> {shlex.join(argv) if argv else '?'}`", "",
              "What is recorded: every rivet a test starts through `rivet_bin()` (tests/common/runner.rs); its argv, config, exit, stdout, stderr and the local files under the paths its argv and config name. A rivet a test starts without `rivet_bin()` is not compared at all; a cloud destination, a warehouse, a Postgres state DB and source statements are compared only through each test's own junit verdict.",
              "Verdicts: differs (a value both new runs agree on and old does not, or a word old has that neither new run has), unstable (a non-text leaf or a group the two new runs disagree on, an unobserved exit, an unreadable file), suspect (differs only where the two new runs disagreed on a leaf of the same class elsewhere, or only in digit or hex runs, spacing or a cut word; counts and values are graded by the rig oracle in junit: read it), same.",
              f"Of the differing tests, {rep['differs_in_numbers_only']} differ only in digit or hex runs (a count, a size, a time: read each). Files the reader could not open: {rep['unreadable_files']}.",
              f"Leaf classes masked because the two runs of the new binary disagreed on them: {rep['volatile_classes']}.",
              f"Tests: {rep['tests']}, of which {rep['tests_calling_rivet']} start rivet. Invocations recorded (old, new, again): {rep['invocations']}.",
              f"Verdicts of the tests that start rivet: {rep['verdicts']}. Junit-only verdicts of the rest: {rep['verdicts_without_rivet']}.", ""]
    lines += table("source", rep["by_source"]) + [""] + table("destination / load target", rep["by_target"]) + [""]
    for verdict in VERDICTS[:-1]:
        rows = [r for r in rep["results"] if r["verdict"] == verdict]
        lines += [f"## {verdict} ({len(rows)})", ""]
        for r in rows:
            lines.append(f"### `{r['test']}`  {'+'.join(r.get('kinds') or [])}  junit old/new/again {r['junit']}  invocations {r['invocations']}")
            for key, g in r["graded"].items():
                if g["verdict"] == "same":
                    continue
                lines.append(f"- `{key}`: {g['verdict']}" + (f" ({g['why']})" if g.get("why") else ""))
                for label, items in (("differs", g.get("diffs", [])), ("suspect", g.get("suspect", []))):
                    for d in items[:SHOWN_DIFFS]:
                        lines.append(f"  - {label} `{d['leaf']}` ({d['kind']}) old {shown(d['old'])} new {shown(d['new'])}")
                    if len(items) > SHOWN_DIFFS:
                        lines.append(f"  - and {len(items) - SHOWN_DIFFS} more {label} leaves (report.json)")
                for u in g.get("ungraded", [])[:SHOWN_DIFFS]:
                    lines.append(f"  - ungraded {shown(u)}")
            lines.append("")
    return "\n".join(lines) + "\n"


def self_test() -> int:
    """Grade the masking, the shim and the report on fakes; no stand, no DuckDB."""
    assert test_id([(9, "/bin/sh -c x"), (8, "/t/target/debug/deps/live_suite-0123456789abcdef --exact live_x::a_cell --nocapture")]) == "live_suite::live_x::a_cell"
    assert test_id([(9, "cargo nextest run")]) == UNATTRIBUTED
    assert binary_key("rivet-core") == binary_key("rivet_core-0123456789abcdef") == "rivet_core"
    assert binary_key("rivet::bin/rivet") == "rivet"
    none: set[tuple] = set()
    assert grade_leaf("x", "took 3s at 10:01", "took 5s at 10:02", "took 7s at 10:03", none) == "same"
    assert grade_leaf("x", "exported 9 rows", "exported 10 rows", "exported 10 rows", none) == "suspect"
    assert grade_leaf("x", "exported 9 rows", "exported 9 files", "exported 9 files", none) == "differs"
    assert grade_leaf("x", "── rivet_qa_tbl_4360r0 ─────", "── rivet_qa_tbl_10223r0 ────", "── rivet_qa_tbl_10223r0 ────", none) == "suspect"
    assert grade_leaf("x", "✓ t_6842r0  full  200 rows  7.4…", "✓ t_12567r0 full  200 rows  6.…", "✓ t_12567r0 full  200 rows  6.…", none) == "suspect"
    assert grade_leaf("x", "✓ t_6842r0  full  200 rows  7.4…", "✗ t_12567r0 full  200 rows  6.…", "✗ t_12567r0 full  200 rows  6.…", none) == "differs"
    assert masked("a.parquet.123-e8679b0.4.tmp") == masked("a.parquet.123-b3a1ff2.4.tmp") == "a.parquet.#.#.tmp"
    assert masked("facade") == "facade" and masked("tbl_4360r0") == "tbl_#r#"
    cut = ("    - rivet_missing_5553r1: export reads no table. Correct it, or remove the export if the …", "    - rivet_missing_11397r1: export reads no table. Correct it, or remove the export if th…")
    assert grade_leaf("stderr:21", cut[0], cut[1], cut[1], none) == "suspect"
    assert grade_leaf("stderr:21", cut[0], cut[1].replace("Correct", "Fix"), cut[1].replace("Correct", "Fix"), none) == "differs"
    assert grade_leaf("x", "run abc_1 ok", "run abc_2 fine", "run abc_3 fine", none) == "differs"
    assert grade_leaf("x", "run 1 ok", "run 2 fine", "run 3 fine and more", none) == "differs"
    assert grade_leaf("x", "a b", "x y z", "x y", none) == "differs"
    assert grade_leaf("x", 1, 2, 3, none) == "unstable"
    assert grade_leaf("x", 1, 2, 2, none) == "suspect"
    assert grade_leaf("x", True, False, False, none) == "differs"
    assert grade_leaf("x", "1,ALICE,2026-12-21T10:00:01Z", "1,alice,2026-12-21T10:00:02Z", "1,alice,2026-12-21T10:00:03Z", none) == "differs"
    assert grade_leaf("x", "1,alice,2026-12-21T10:00:01Z", "1,alice,2026-12-21T10:00:02Z", "1,alice,2026-12-21T10:00:03Z", none) == "same"
    assert grade_leaf("x", "elapsed=12ms", "took_ms=13", "took_ms=14", none) == "suspect"
    md5 = [f'"content_md5": "{d}==",' for d in ("uFiNoa/jmUSTXTf4qA2FQg", "qx1ApGY6t6KQQjs+szrUPg", "hTloD+9AgpbpCWfvbwW4yQ")]
    assert grade_leaf("x", *md5, none) == "same" and grade_leaf("x", md5[0], md5[1], md5[1], none) == "differs"
    stamp = ("[2026-12-21T16:10:26Z WARN x] 9 rows", "[2026-12-21T16:11:12Z WARN x] 9 rows", "[2026-12-21T16:12:12Z WARN x] 10 rows")
    learned = learn({"t": {"run.0": {"stderr": f"{stamp[0]}\nb 2\n"}}}, {"t": {"run.0": {"stderr": f"{stamp[1]}\nb 2\n"}}}, [])
    assert learned == {("line", shape_of("stderr:1", stamp[0])[1], 0)}, learned
    a = {"stderr#lines": 3, "stderr:1": "x 1", "stderr:2": "y", "stderr:3": ""}
    b = {"stderr#lines": 4, "stderr:1": "x 2", "stderr:2": "WARN new", "stderr:3": "y", "stderr:4": ""}
    assert realign(a, b) == {"stderr:1": "x 2", "stderr:+1": "WARN new", "stderr:2": "y", "stderr:3": ""}, realign(a, b)
    assert grade_leaf_words("stderr:1", stamp[0], stamp[1], stamp[1], none) == "differs"
    assert grade_leaf("stderr:1", stamp[0], stamp[1], stamp[1], none) == "suspect"
    assert grade_leaf_words("stderr:4", stamp[0], stamp[1], stamp[1], learned) == "suspect"
    assert grade_leaf("stderr:4", stamp[0], stamp[1], stamp[0].replace("16:10:26", "16:13:01"), learned) == "same"
    assert grade_leaf_words("stderr:4", stamp[2], stamp[1], stamp[1], learned) == "differs"
    assert grade_leaf("stderr:4", stamp[0].replace("WARN", "INFO"), stamp[1], stamp[1], learned) == "differs"
    minute = ("[2026-12-21T16:10:26Z INFO x] run 1", "[2026-12-21T16:11:02Z INFO x] run 2", "[2026-12-21T16:11:02Z INFO x] run 2")
    learned_min = learn({"t": {"r": {"stderr": "[2026-12-21T16:11:02Z INFO x] run 3\n"}}}, {"t": {"r": {"stderr": "[2026-12-21T16:12:40Z INFO x] run 4\n"}}}, [])
    assert grade_leaf("stderr:1", *minute, learned_min) == "suspect", learned_min
    panic = ("thread 'main' panicked at src/test_hook.rs:9:5:", "thread 'main' panicked at crates/rivet-core/src/test_hook.rs:9:5:", "thread 'main' panicked at crates/rivet-core/src/test_hook.rs:9:5: (again)")
    assert grade_leaf("stderr:2", *panic, none) == "differs"
    dur = ("  duration:       714ms", "  duration:       1.2s", "  duration:       880ms")
    learned_dur = learn({"t": {"r": {"stderr": f"{dur[1]}\n"}}}, {"t": {"r": {"stderr": f"{dur[2]}\n"}}}, [])
    assert grade_leaf("stderr:9", dur[0], dur[1], dur[1], learned_dur) == "suspect", learned_dur
    assert grade_leaf("stderr:9", "  duration:       3 parts, completed", "  duration:       3 parts, FAILED", "  duration:       3 parts, FAILED", learned_dur) == "differs"
    assert grade_leaf_words("stderr:9", "  rows:           9", "  rows:           10", "  rows:           10", learned_dur) == "differs"
    assert grade_leaf_words("t.started_at", "16:10", "16:11", "16:11", {("key", "t.started_at")}) == "suspect"
    assert grade_leaf_words("t.rows", "9", "10", "10", {("key", "t.started_at")}) == "differs"
    dup = lambda *ls: leaves({"stderr": "\n".join(ls)}, groups=(g := {})) and g
    go, gn, ga = dup("w 1", "w 2"), dup("w 5", "w 9"), dup("w 9", "w 5")
    assert grade_group(go["stderr@w #"], gn["stderr@w #"], ga["stderr@w #"]) == ("suspect", ["w 1", "w 2"], ["w 5", "w 9"])
    assert grade_group(["w a", "w b"], ["w a", "w c"], ["w c", "w a"])[0] == "differs"
    gn2, ga2 = dup("w 5", "w 6"), dup("w 7", "w 8")
    assert grade_group(go["stderr@w #"], gn2["stderr@w #"], ga2["stderr@w #"])[0] == "same"
    assert grade_group(["w 1", "w 1"], ["w 1", "w 2"], ["w 2", "w 1"])[0] == "suspect"
    files = lambda *ps: aligned({f"<ROOT0>/m_{i}.json": {"text": t} for i, t in ps})
    assert files((1, "a 5"), (2, "a 3"))[1] == {"files.<ROOT0>/m_#.json": [json.dumps({"path": "<ROOT0>/m_#.json", "text": "a 5"}, sort_keys=True), json.dumps({"path": "<ROOT0>/m_#.json", "text": "a 3"}, sort_keys=True)]}
    parts = lambda s, bob: aligned({f"<ROOT0>/o_{s}_0.csv": {"text": f"id,ts\n1,2026-12-21T10:00:0{s}\n"}, f"<ROOT0>/o_{s}_1.csv": {"text": f"id,name\n2,{bob}\n"}})[1]["files.<ROOT0>/o_#.csv"]
    assert grade_group(parts(1, "BOB"), parts(2, "bob"), parts(3, "bob"))[0] == "differs"
    assert grade_group(parts(1, "bob"), parts(2, "bob"), parts(3, "bob"))[0] == "same"
    assert lettered("0a9f") == "gapf" and masked(lettered("d41d8cd98f00b204e9800998ecf8427e")) == lettered("d41d8cd98f00b204e9800998ecf8427e")
    f_old, f_new, f_again = (files(*ps)[1]["files.<ROOT0>/m_#.json"] for ps in (((1, "a 5"), (2, "a 3")), ((3, "a 5"), (4, "a 4")), ((5, "a 4"), (6, "a 5"))))
    assert grade_group(f_old, f_new, f_again)[0] == "suspect"
    f_old, f_new, f_again = (files(*ps)[1]["files.<ROOT0>/m_#.json"] for ps in (((1, "a x"), (2, "a y")), ((3, "a x"), (4, "a z")), ((5, "a z"), (6, "a x"))))
    assert grade_group(f_old, f_new, f_again)[0] == "differs"
    tab = lambda *rows: {"columns": ["id", "k", "at"], "values": [dict(zip(["id", "k", "at"], r)) for r in rows]}
    to, tn, ta = tab(["1", "a", "t1"], ["2", "a", "t2"]), tab(["1", "a", "t3"], ["2", "b", "t4"]), tab(["2", "b", "t5"], ["1", "a", "t6"])
    assert grade_table(tab(["1", "a", "t1"]), tab(["2", "b", "t2"]), tab(["2", "b", "t3"]))[0] == "differs"
    assert grade_table(to, tn, ta)[0] == "differs"
    assert grade_table(tab(["1", "a", "t1"]), tab(["1", "a", "t2"]), tab(["1", "a", "t3"]))[0] == "same"
    assert grade_table(tab(["1", "a", "t1"]), tab(["2", "a", "t2"]), tab(["2", "a", "t3"]))[0] == "suspect"
    assert grade_table(tab(["x", "a", "t1"]), tab(["y", "a", "t2"]), tab(["y", "a", "t3"]))[0] == "differs"
    assert grade_table(tab(["x", "a", "t1"]), tab(["y", "a", "t2"]), tab(["y", "a", "t3"]), "s.t", {("column", "s.t", "id")})[0] == "suspect"
    assert grade_table({"columns": ["id"], "values": []}, tab(), tab())[0] == "differs"
    ver = lambda v: {"columns": ["version"], "values": [{"version": v}]}
    assert grade_table(ver("39"), ver("40"), ver("40"))[0] == "differs"
    assert grade_table(tab(["1", "a", "t1"]), tab(["2", "a", "t2"]), tab(["2", "a", "t3"]), "s.t")[0] == "suspect"
    cfg = lambda port: {"args": ["run", "-c", "/w/c.yaml"], "config": f"source: {{type: postgres, port: {port}}}\nexports: []\n"}
    k = keyed({"run.0": {**cfg(5432), "tag": "a"}, "run.1": {"args": ["run", "-c", "/w/d.yaml"], "config": "source: {type: mysql}\n", "tag": "b"}}, [])
    k2 = keyed({"run.0": {"args": ["run", "-c", "/w/d.yaml"], "config": "source: {type: mysql}\n", "tag": "b"}, "run.1": {**cfg(5433), "tag": "a"}}, [])
    assert {key: r["tag"] for key, r in k.items()} == {key: r["tag"] for key, r in k2.items()}, (k, k2)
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
                        "  pid) echo $$; exit 0 ;;\n"
                        "esac\n"
                        f"echo \"rows 3 at $(date +%s%N)\" > {work}/out.txt\n"
                        "echo hello; echo warn >&2; exit 3\n")
        fake.chmod(0o755)
        (work / "c.yaml").write_text(f"source: {{type: postgres}}\nexports:\n  - destination: {{type: local, path: {work}}}\n")
        reader = calibrate()
        assert decoded(probe_status(reader, 7)) == 7
        slow = subprocess.Popen(["/bin/sh", "-c", "sleep 0.3; exit 9"])
        waiter = exit_waiter(slow.pid)
        assert slow.wait() == 9, "the slow child did not exit 9"
        late_exit = decoded(waiter(5))
        assert late_exit == 9 or not reads_reaped_exits() and late_exit is None, f"the exit of a reaped process was lost: {late_exit}"
        (side / "records" / "t").mkdir(parents=True)
        (side / "records" / "t" / "run.0.json").write_text(json.dumps({"exit": UNFINISHED}))
        assert [f.name for f in settle_recorders(side, 0)] == ["run.0.json"]
        shutil.rmtree(side / "records")
        shim = shim_script(side, fake, reader)
        p = subprocess.run([str(shim), "run", "-c", str(work / "c.yaml")], capture_output=True, text=True, timeout=60, check=False)
        assert (p.returncode, p.stdout, p.stderr) == (3, "hello\n", "warn\n"), (p.returncode, p.stdout, p.stderr)
        rec = json.loads((side / "records" / UNATTRIBUTED / "run.0.json").read_text())
        assert rec["exit"] == 3 and rec["stdout"] == "hello\n" and rec["roots"] == [str(work.resolve())], rec
        assert rec["files"]["<ROOT0>/out.txt"]["text"].startswith("rows 3 at"), rec["files"]
        assert rec["files"]["<ROOT0>/c.yaml"] == {"unchanged": True}, rec["files"]
        (work / "before").write_text("before")
        (work / "touched").write_text("touched")
        time.sleep(0.02)
        t0 = window_start_ns()
        (work / "during").write_text("during")
        t1 = time.time_ns()
        time.sleep(0.02)
        (work / "after").write_text("after")
        (work / "touched").write_text("touched again")
        with Readers() as readers:
            snap = snapshot([work], readers, (t0, t1))
        assert snap["<ROOT0>/before"] == {"unchanged": True} and snap["<ROOT0>/during"] == {"text": "during"} and "<ROOT0>/after" not in snap, snap
        assert snap.get("<ROOT0>/touched") == {"unchanged": True} or not hasattr(os.stat(work / "touched"), "st_birthtime"), snap
        p = subprocess.run([str(shim), "term"], capture_output=True, timeout=60, check=False)
        assert p.returncode == -signal.SIGTERM, p.returncode
        assert json.loads((side / "records" / UNATTRIBUTED / "term.0.json").read_text())["exit"] == "signal 15"
        p = subprocess.run([str(shim), "pid"], capture_output=True, text=True, timeout=60, check=False)
        assert json.loads((side / "records" / UNATTRIBUTED / "pid.0.json").read_text())["stdout"] == p.stdout
        s = subprocess.Popen([str(shim), "sleep"], stdout=subprocess.DEVNULL)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and not ancestors(s.pid)[:1][0][1].startswith("sleep 30"):
            time.sleep(0.05)
        assert ancestors(s.pid)[0][1].startswith("sleep 30"), "the shim did not become the binary in its own pid"
        assert ancestors_of_children(s.pid) == [], "the recorder sits in the binary's process tree"
        s.kill()
        assert s.wait() == -signal.SIGKILL
        with open(t / "said", "w") as said:
            assert subprocess.run([str(shim), "run", "-c", str(work / "c.yaml")], stdout=said, stderr=subprocess.DEVNULL, timeout=60, check=False).returncode == 3
        deadline = time.monotonic() + 20
        late = side / "records" / UNATTRIBUTED / "run.1.json"
        while time.monotonic() < deadline and '"stdout"' not in (late.read_text() if late.is_file() else ""):
            time.sleep(0.05)
        rec = json.loads(late.read_text())
        assert settle_recorders(side, 20) == []
        assert rec["stdout"] == "hello\n" and rec["streams"]["1"] == "file" and (t / "said").read_text() == "hello\n", rec
        assert len(aligned({"<ROOT0>/m_1_20261221T1.json": {"text": "a 5"}, "<ROOT0>/m_2_20261221T2.json": {"text": "a 3"}})[1]["files.<ROOT0>/m_#.json"]) == 2

        out = t / "out"
        for name, (rows, verdict) in {"old": ("lost 10", "pass"), "new": ("rows 10", "pass"), "again": ("rows 10", "pass")}.items():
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
        diff = next(iter(rep["results"][0]["graded"].values()))["diffs"]
        assert [d["leaf"] for d in diff] == ["stdout:1"], diff
        assert "| mysql | 1 | 0 | 0 | 1 |" in (out / "report.md").read_text()
    base = {"test": "x", "args": ["run"], "exit": 0, "stdout": "", "files": {}}
    five = {**base, "exit": 5}
    assert [grade_record(*r, [], none)["verdict"] for r in ((base, five, five), (base, base, five), (five, five, five))] == ["differs", "unstable", "same"]
    assert grade_record(base, {**base, "exit": "unobserved (reaped by the test first)"}, base, [], none)["verdict"] == "unstable"
    unread = {**base, "files": {"<ROOT0>/p.parquet": {"unreadable": "ModuleNotFoundError: duckdb"}}}
    assert grade_record(unread, unread, unread, [], none)["verdict"] == "unstable"
    state = lambda rows: {**base, "files": {"<ROOT0>/s.db": {"sqlite": {"t": {"rows": 2, "columns": ["k", "v"], "values": rows}}}}}
    assert grade_record(state([["a", "x"], ["b", "y"]]), state([["b", "x"], ["a", "y"]]), state([["a", "y"], ["b", "x"]]), [], none)["verdict"] == "differs"
    assert grade_record(state([["a", "5"], ["b", "9"]]), state([["b", "9"], ["a", "5"]]), state([["a", "5"], ["b", "9"]]), [], none)["verdict"] == "same"
    big = lambda d: {**base, "files": {"<ROOT0>/s.db": {"sqlite": {"t": {"rows": 300, "columns": ["k", "v"], "values": {"k": "k1", "v": d}}}}}}
    assert grade_record(big("vx"), big("vy"), big("vy"), [], none)["verdict"] == "differs"
    assert grade_record(big("v1"), big("v1"), big("v1"), [], none)["verdict"] == "same"
    kids = lambda *ls: {**base, "stderr": "\n".join(ls) + "\n"}
    assert grade_record(kids("a", "b 1", "c", "✗ m_61968r1 failed"), kids("a", "b 2", "✗ m_66583r1 failed", "c"), kids("a", "b 3", "✗ m_66583r1 failed", "c"), [], none)["verdict"] == "suspect"
    swap = grade_record(kids("h", "✗ m_61968r1 failed: the table it reads …", "✓ t_61968r0 full 10 rows 0…"), kids("h", "✓ t_66583r0 full 10 rows 0…", "✗ m_66583r1 failed: the table it …"), kids("h", "✓ t_71050r0 full 10 rows 0…", "✗ m_71050r1 failed: the table it …"), [], none)
    assert swap["verdict"] == "suspect" and [d["kind"] for d in swap["suspect"]] == ["order"], swap
    assert grade_record(kids("a", "c", "✗ m_61968r1 failed"), kids("a", "✗ m_66583r1 lost", "c"), kids("a", "✗ m_66583r1 lost", "c"), [], none)["verdict"] == "differs"
    two = lambda first, second, n: kids("resolved 2", f"  load t_{first}{n}", f"  load t_{second}{n}", "  note: t_a", f"  ok {first} rows {n}", f"OK {first}", f"  ok {second} rows {n}", f"OK {second}")
    interleaved = grade_record(kids("resolved 2", "  load t_a1", "  note: t_a", "  ok a rows 1", "OK a", "  load t_b1", "  ok b rows 1", "OK b"), two("b", "a", 2), two("a", "b", 3), [], none)
    assert interleaved["verdict"] == "suspect" and [d["kind"] for d in interleaved["suspect"]] == ["order"], interleaved
    assert grade_record(kids("x", "  load t_a1", "OK a"), kids("x", "OK a", "  load t_a1", "OK a"), kids("x", "OK a", "  load t_a1", "OK a"), [], none)["verdict"] == "differs"
    assert form("  duration:       585ms") == form("  duration:       2.3s") == form("  duration:       2m 07.2s") == form("  duration:       1h 2m 3s") and form("10  585ms  20MB") == form("10  2.3s  21 MB")
    assert grade_leaf("stdout:3", "success  10  585ms  20MB", "success  10  2.3s  21MB", "success  10  2.3s  21MB", none) == "suspect"
    assert grade_group(["| duration: 875ms", "| duration: 922ms"], ["| duration: 2.1s", "| duration: 2.1s"], ["| duration: 2.1s", "| duration: 2.1s"])[0] == "suspect"
    assert path_shape("<ROOT0>/.rivet_state.db.lease-chunk-run-msuid_9529r0--44addf0a") == path_shape("<ROOT0>/.rivet_state.db.lease-chunk-run-msuid_48312r-9e0d0663")
    assert path_shape("<ROOT0>/a_1/b.json") != path_shape("<ROOT0>/a_1.json")
    ckpt = lambda e: {**base, "files": {"<ROOT0>/cdc.ckpt": e}}
    wrote, kept = {"text": '{"lsn":"1/B9C05C90"}'}, {"unchanged": True}
    assert grade_record(ckpt(kept), ckpt(wrote), ckpt(wrote), [], none)["verdict"] == "suspect"
    assert grade_record(ckpt(kept), ckpt(wrote), ckpt(kept), [], none)["verdict"] == "unstable"
    assert grade_record(ckpt({"text": "a"}), ckpt({"text": "b"}), ckpt({"text": "b"}), [], none)["verdict"] == "differs"
    assert grade_record(ckpt(kept), base, base, [], none)["verdict"] == "suspect" and grade_record(base, ckpt(kept), ckpt(kept), [], none)["verdict"] == "suspect"
    assert grade_record(ckpt(kept), base, ckpt(kept), [], none)["verdict"] == "unstable"
    assert grade_record(ckpt(wrote), base, base, [], none)["verdict"] == "differs" and grade_record(base, ckpt(wrote), ckpt(wrote), [], none)["verdict"] == "differs"
    second = lambda status, **more: {**base, "files": {"<ROOT0>/runs/t_1_T1.5/summary.json": kept, "<ROOT0>/runs/t_1_T2.6/summary.json": {"text": f'{{"status": "{status}"}}'}, **more}}
    assert grade_record(second("success"), second("failed"), second("failed"), [], none)["verdict"] == "differs"
    assert grade_record(second("success"), second("success"), second("success"), [], none)["verdict"] == "same"
    third = {"<ROOT0>/runs/t_1_T0.4/summary.json": kept}
    assert grade_record(second("success", **third), second("success"), second("success"), [], none)["verdict"] == "differs"
    db = {"<ROOT0>/.rivet_state.db": {"text": "d"}}
    assert grade_record({**base, "files": {**db, "<ROOT0>/.rivet_state.db-shm": {"bytes": 32768}, "<ROOT0>/.rivet_state.db-wal": {"text": ""}}}, {**base, "files": db}, {**base, "files": db}, [], none)["verdict"] == "same"
    assert grade_record({**base, "files": {"<ROOT0>/x.db-wal": {"text": ""}}}, base, base, [], none)["verdict"] == "differs"
    killed = {**base, "exit": "signal 9"}
    tmp_file = {**killed, "files": {"<ROOT0>/a.parquet.12-e8679b0.0.tmp": {"text": "x"}}}
    assert grade_record(tmp_file, killed, killed, [], none)["verdict"] == "unstable"
    assert grade_record(killed, {**killed, "stderr": "rivet test-hook: pausing 8000ms\n"}, {**killed, "stderr": "rivet test-hook: pausing 8000ms\n"}, [], none)["verdict"] == "unstable"
    assert masked(".rivet_state.db.lease-chunk-run-o-68-072f9a1b") == masked(".rivet_state.db.lease-chunk-run-o--2d37c0ffee")
    sig_state = lambda rows: {**killed, "files": {"<ROOT0>/s.db": {"sqlite": {"t": {"rows": len(rows), "columns": ["k"], "values": rows}}}}}
    assert grade_record(sig_state([]), sig_state([["a"]]), sig_state([["a"]]), [], none)["verdict"] == "unstable"
    assert grade_record({**sig_state([]), "stdout": "lost x\n"}, {**sig_state([]), "stdout": "kept y\n"}, {**sig_state([]), "stdout": "kept y\n"}, [], none)["verdict"] == "differs"
    assert grade_record({**base, "files": {"<ROOT0>/a.txt": {"text": "x"}}}, base, base, [], none)["verdict"] == "differs"
    assert grade_record(base, {**base, "stdout": "run-3f2db74c\n"}, {**base, "stdout": "run-8bd24e6e\n"}, [], none)["verdict"] == "differs"
    assert grade_record({**base, "stdout": "x" * STREAM_CAP}, {**base, "stdout": "x" * STREAM_CAP}, {**base, "stdout": "x" * STREAM_CAP}, [], none)["verdict"] == "unstable"
    twice = lambda *outs: {f"run.{i}": {**base, "stdout": o} for i, o in enumerate(outs)}
    ok, done = "exported 5 rows to parts\n", "exported 0 rows: parts already delivered\n"
    assert grade_test("t", [twice(ok, ok), twice(ok, done), twice(done, ok)], [{}, {}, {}], [], none)["verdict"] == "differs"
    assert grade_test("t", [twice(done, ok), twice(ok, done), twice(done, ok)], [{}, {}, {}], [], none)["verdict"] == "same"
    partial = {"test": "x", "args": ["run"], "exit": 0}
    assert grade_record(partial, partial, partial, [], none)["verdict"] == "unstable"
    with tempfile.TemporaryDirectory() as tmp, Readers() as readers:
        pq = Path(tmp) / "o.parquet"
        try:
            import duckdb
        except ModuleNotFoundError:
            pq = None
            print("split_parity self-test: the Parquet and SQLite readers are not checked here, duckdb is not installed")
        if pq is not None:
            import sqlite3

            state = Path(tmp) / "state_run.sqlite"
            shutil.copyfile(STATE_FIXTURE, state)
            with contextlib.closing(sqlite3.connect(state)) as c:
                want = [[str(v) for v in r] for r in c.execute("SELECT * FROM schema_version")]
            with contextlib.closing(duckdb.connect()) as c:
                c.execute(f"COPY (SELECT 1 AS a, 'x' AS b) TO {literal(str(pq))} (FORMAT parquet)")
            e = entry(pq, readers)
            assert "parquet" in e and e["parquet"]["rows"] == 1 and e["parquet"]["created_by"], e
            e = entry(state, readers)
            if "Failed to download extension" in e.get("unreadable", ""):
                print("split_parity self-test: the SQLite reader is not checked here, DuckDB cannot fetch its sqlite extension")
            else:
                assert e["sqlite"]["schema_version"]["values"] == want and "run_status" in e["sqlite"], e
    print("split_parity self-test ok")
    return 0


def reads_reaped_exits() -> bool:
    """Whether this OS still gives the exit of a process its parent has reaped: macOS, or Linux 6.15 and later."""
    if sys.platform != "linux":
        return sys.platform == "darwin"
    return tuple(int(n) for n in re.findall(r"\d+", os.uname().release)[:2]) >= (6, 15)


def ancestors_of_children(pid: int) -> list[tuple[int, str]]:
    """`(pid, args)` of every live process whose parent is `pid`."""
    p = subprocess.run(["ps", "-ww", "-A", "-o", "pid=", "-o", "ppid=", "-o", "args="], capture_output=True, text=True, check=False)
    out = []
    for line in p.stdout.splitlines():
        parts = line.split(None, 2)
        if len(parts) == 3 and parts[1] == str(pid):
            out.append((int(parts[0]), parts[2]))
    return out


def main(argv: list[str]) -> int:
    """Dispatch the subcommands."""
    if argv == ["--self-test"]:
        return self_test()
    parser = argparse.ArgumentParser(prog="split_parity", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run the suite over old, new and new again, then compare")
    r.add_argument("--old", required=True, help="the before binary: a downloaded release asset or a release build of main")
    r.add_argument("--new", required=True, help="the after binary, a release build of the tree under test")
    r.add_argument("--out", required=True, help="the run directory the records and the report go to")
    r.add_argument("nextest", nargs=argparse.REMAINDER, help=f"nextest arguments after --, default {' '.join(DEFAULT_NEXTEST)}")
    c = sub.add_parser("compare", help="grade the records of an existing run directory")
    c.add_argument("out")
    args = parser.parse_args(argv)
    if args.cmd == "run":
        args.nextest = args.nextest[1:] if args.nextest[:1] == ["--"] else args.nextest
        return cmd_run(args)
    return compare(Path(args.out).resolve())


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
