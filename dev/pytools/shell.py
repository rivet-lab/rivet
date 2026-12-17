"""Shared plumbing for rivet's dev tooling, replacing the bash idioms one by one.

Every helper here exists because the bash equivalent had a failure mode we hit
for real in this repo, not because Python is nicer:

* `run()` takes an **argv list**, so nothing is re-parsed by a shell. The bash
  scripts interpolated table names, URLs and file paths into command strings; a
  value containing a space, a quote or a `$` changed the command's shape.
* `Proc.ok` is the **exit status**. `$?` after a pipeline reads the LAST stage,
  so `cmd | head` reported head's success and a failing check read as a pass.
  Several gate cells decided on `grep -qiE "error|failed"` over the transcript
  instead — which fires on a data row containing the word "error" and misses a
  silent non-zero exit.
* names are **function-local by construction**. macOS bash 3.2 expands a
  same-line `${x}` inside `local x=$1 y="…${x}…"` against the ENCLOSING scope, so
  such a line silently took a caller's value where one existed and, under
  `set -u`, aborted the function where none did. That single line disabled the
  release gate's whole CDC layer; the same pattern appeared three more times.
* `require()` / `Fail` make "tool absent" an explicit outcome. `command -v x ||
  { echo …; exit 1; }` is easy to write and easy to forget, and a `case` with no
  default arm returns 0 — reporting a service UP without probing it.
* `atomic_write()` writes a temp file and renames. A generator that redirects
  straight into its output (`gen > file`) truncates that file before the
  generator can fail, so a crash leaves a half-written artifact that the next
  run's diff then reports as legitimate drift.

Standard library only: these scripts run on a fresh checkout, on CI runners and
inside minimal containers, so a pip install is not available to them.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Sequence, TypeVar

ROOT = Path(__file__).resolve().parents[2]

T = TypeVar("T")


class Fail(Exception):
    """A fatal, EXPECTED condition — a missing tool, an unreachable service, a
    failed check. `main()` turns it into a message and an exit code, so a script
    never has to choose between `exit 1` and an unhandled traceback."""

    def __init__(self, message: str, *, code: int = 1, hint: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.hint = hint


# ── output ─────────────────────────────────────────────────────────────────────
_COLOUR = sys.stderr.isatty() or os.environ.get("FORCE_COLOR") == "1"


def _c(code: str, text: str) -> str:
    return f"\033[{code}m{text}\033[0m" if _COLOUR else text


def log(msg: str, *, tag: str = "dev") -> None:
    """A phase line. Goes to stderr so a script's stdout stays its DATA — the
    bash scripts mixed progress into stdout, so piping one into a file captured
    the chatter along with the payload."""
    print(_c("1;34", f"[{tag}]") + f" {msg}", file=sys.stderr, flush=True)


def ok(msg: str) -> None:
    print(_c("1;32", f"  ✓ {msg}"), file=sys.stderr, flush=True)


def bad(msg: str) -> None:
    print(_c("1;31", f"  ✗ {msg}"), file=sys.stderr, flush=True)


def skip(msg: str) -> None:
    print(_c("1;33", f"  ⊘ {msg}"), file=sys.stderr, flush=True)


def warn(msg: str) -> None:
    print(_c("1;33", f"  ! {msg}"), file=sys.stderr, flush=True)


# ── processes ──────────────────────────────────────────────────────────────────
@dataclass
class Proc:
    argv: tuple[str, ...]
    returncode: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.returncode == 0

    @property
    def out(self) -> str:
        """stdout+stderr, for the cases that genuinely want the transcript.
        Deciding a check on this instead of `ok` is the mistake documented above —
        use it for MESSAGES, not for verdicts."""
        return self.stdout + self.stderr

    def check(self, what: str) -> "Proc":
        """Raise `Fail` unless this succeeded — the `set -e` behaviour, but with
        the command and its stderr in the message instead of a bare exit code."""
        if not self.ok:
            detail = (self.stderr or self.stdout).strip().splitlines()
            tail = detail[-1] if detail else f"exit {self.returncode}"
            raise Fail(f"{what} failed: {tail}")
        return self


URL_PASSWORD = re.compile(r"(://[^/\s:@]*:)[^@\s/]+@")
KEYED_SECRET = re.compile(r"(?i)\b(password|passwd|pwd|secret|token)(\s*[=:]\s*)[^\s;&,\"']+")


def mask_credentials(text: str) -> str:
    """`text` with the password of every URL and every `password=`-style pair replaced by `***`."""
    return KEYED_SECRET.sub(r"\1\2***", URL_PASSWORD.sub(r"\1***@", text))


def failure_report(what: str, proc: "Proc", tail: int = 15) -> str:
    """One report of a failed process: what ran, its exit code and the last `tail` lines of its stderr (stdout when stderr is empty), credentials masked."""
    lines = (proc.stderr or proc.stdout).strip().splitlines()[-tail:]
    return mask_credentials(f"{what} FAILED (exit {proc.returncode}):\n" + "\n".join(f"    {ln}" for ln in lines))


def run(
    argv: Sequence[str],
    *,
    stdin: str | None = None,
    timeout: float | None = 600,
    env: dict[str, str] | None = None,
    cwd: Path | str | None = None,
    quiet: bool = True,
) -> Proc:
    """Run `argv` with no shell involved.

    `timeout=None` for genuinely long work (a fat-LTO build, a soak run): a
    timeout kill surfaces as returncode 124, and a check that cannot tell "slow"
    from "broken" fails the wrong thing.
    """
    full_env = {**os.environ, **(env or {})}
    try:
        p = subprocess.run(
            [str(a) for a in argv],
            input=stdin,
            capture_output=quiet,
            text=True,
            errors="replace",
            timeout=timeout,
            env=full_env,
            cwd=str(cwd) if cwd else None,
        )
        return Proc(tuple(map(str, argv)), p.returncode, p.stdout or "", p.stderr or "")
    except subprocess.TimeoutExpired as e:
        def _s(v: object) -> str:
            if isinstance(v, bytes):
                return v.decode(errors="replace")
            return v if isinstance(v, str) else ""
        return Proc(tuple(map(str, argv)), 124, _s(e.stdout),
                    _s(e.stderr) + f"\n[timed out after {timeout}s]")
    except FileNotFoundError as e:
        return Proc(tuple(map(str, argv)), 127, "", str(e))


def stream(argv: Sequence[str], **kw) -> Proc:
    """Like `run`, but the child's output goes straight to the terminal — for the
    long interactive steps where watching progress IS the point."""
    return run(argv, quiet=False, **kw)


def docker(*args: str, **kw) -> Proc:
    return run(["docker", *args], **kw)


def loopback_publish(host_port: int, container_port: int) -> list[str]:
    """The `docker run` flag pair publishing a container port on the loopback interface only."""
    return ["-p", f"127.0.0.1:{host_port}:{container_port}"]


def compose(*args: str, file: Path | None = None, **kw) -> Proc:
    """`docker compose` (v2 plugin form). The bash scripts mixed `docker-compose`
    and `docker compose`; only one of them exists on a modern install."""
    pre = ["docker", "compose"]
    if file is not None:
        pre += ["-f", str(file)]
    return run([*pre, *args], **kw)


def docker_exec(container: str, *args: str, stdin: str | None = None, **kw) -> Proc:
    """`docker exec` on a container, passing every argument through.

    The `-i` flag is added only when there is stdin to send. A bash wrapper that
    dropped `"$@"` here once swallowed a `-c "INSERT …"`, so a crash-delta row was
    never written and the at-least-once check "passed" against data that had never
    been inserted.
    """
    flags = ["-i"] if stdin is not None else []
    return docker("exec", *flags, container, *args, stdin=stdin, **kw)


def mysql_client(*extra: str, user: str = "rivet", password: str = "rivet") -> list[str]:
    """The stand `mysql` client argv, utf8mb4 so a non-ASCII literal reaches the server as written; an empty password sends none."""
    return ["mysql", f"-u{user}", *([f"-p{password}"] if password else []), "--default-character-set=utf8mb4", *extra]


def capture(
    argv: Sequence[str], env: dict[str, str] | None = None, timeout: float | None = 900
) -> subprocess.CompletedProcess:
    """`subprocess.run` with text capture and `env` laid over the environment; a timeout raises."""
    return subprocess.run(
        argv, capture_output=True, text=True, errors="replace", env={**os.environ, **(env or {})}, timeout=timeout
    )


def psql_state(container: str, sql: str, *, timeout: float | None) -> str:
    """Trimmed `psql -tAc` output from the `rivet_state` database in `container`."""
    return capture(
        ["docker", "exec", container, "psql", "-U", "rivet", "-d", "rivet_state", "-tAc", sql],
        timeout=timeout,
    ).stdout.strip()


def duckdb_list(duckdb_argv: Sequence[str], sql: str, *, timeout: float | None) -> str:
    """Trimmed headerless `-list` output of `sql` run through the harness DuckDB."""
    return capture([*duckdb_argv, "-noheader", "-list", "-c", sql], timeout=timeout).stdout.strip()


def say(msg: str = "") -> None:
    """A progress line on stdout, flushed."""
    print(msg, flush=True)


# ── preconditions ──────────────────────────────────────────────────────────────
#: Keg-only Homebrew tools: the directory that holds the binary, off PATH after `brew install`.
KEG_TOOL_DIRS: dict[str, tuple[str, ...]] = {"psql": ("/opt/homebrew/opt/libpq/bin", "/usr/local/opt/libpq/bin")}


def find_keg_tools() -> list[str]:
    """Append the keg directory of every tool of KEG_TOOL_DIRS that is not on PATH to `os.environ["PATH"]`; the tools still missing."""
    missing = []
    for tool, dirs in KEG_TOOL_DIRS.items():
        if shutil.which(tool):
            continue
        found = next((d for d in dirs if (Path(d) / tool).is_file()), None)
        if found is None:
            missing.append(tool)
        else:
            os.environ["PATH"] = f"{os.environ['PATH']}{os.pathsep}{found}"
    return missing


def have(tool: str) -> bool:
    """Is `tool` usable — for `duckdb`, the uv-pinned package the harness runs (dev/pytools/duckcli.py), never a binary on PATH."""
    if tool == "duckdb":
        import importlib.util

        return importlib.util.find_spec("duckdb") is not None
    return shutil.which(tool) is not None


def require(tool: str, *, hint: str | None = None) -> str:
    """The tool's path, or `Fail` naming how to get it."""
    path = shutil.which(tool)
    if path is None:
        raise Fail(f"`{tool}` not found on PATH", hint=hint)
    return path

def wait_until(
    check: Callable[[], bool], *, tries: int = 45, delay: float = 2.0, what: str = "condition"
) -> bool:
    """Poll until true. Returns False on exhaustion rather than raising, so the
    caller decides whether a timeout is a SKIP or a FAIL — the distinction the
    gate's whole SKIP-is-never-a-pass rule rests on."""
    for _ in range(tries):
        if check():
            return True
        time.sleep(delay)
    return False


def tcp_open(host: str, port: int, *, timeout: float = 3.0) -> bool:
    """Is something listening? Replaces the `/dev/tcp/$h/$p` bashism, which is
    unavailable in POSIX sh and silently false there."""
    import socket

    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def http_up(url: str, *, timeout: float = 3.0) -> bool:
    """Reachability, mirroring `curl -s -o /dev/null`: any HTTP response — 4xx
    included — means the service is UP. An emulator answering `403` to an
    unauthenticated probe is running; only a transport error means down."""
    import urllib.error
    import urllib.request

    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            r.read(0)
        return True
    except urllib.error.HTTPError:
        return True
    except (urllib.error.URLError, OSError):
        return False


# ── files ──────────────────────────────────────────────────────────────────────
def atomic_write(path: Path, text: str) -> None:
    """Write via a temp file + rename, so a failure cannot leave a truncated
    artifact behind — the `generator > file` shape truncates before it writes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text)
    tmp.replace(path)


def rm_rf(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path, ignore_errors=True)
    else:
        path.unlink(missing_ok=True)


def popen(
    argv: Sequence[str],
    *,
    env: dict[str, str] | None = None,
    cwd: Path | str | None = None,
) -> subprocess.Popen:
    """Start a process and hand it back RUNNING — for the cases that need a
    live peer rather than a result: a daemon export a load must race, a stream
    that has to still be writing while something else reads.

    `run` cannot express that: it waits. The caller owns termination, so every
    use belongs in a `try/finally`.
    """
    full_env = {**os.environ, **(env or {})}
    return subprocess.Popen(
        [str(a) for a in argv],
        env=full_env,
        cwd=str(cwd) if cwd else None,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        text=True,
    )


# ── entry point ────────────────────────────────────────────────────────────────
def main(fn: Callable[[], int | None]) -> None:
    """Run `fn` as a script body: `Fail` becomes a message + exit code, Ctrl-C
    becomes 130, anything else keeps its traceback (a real bug should be loud)."""
    try:
        raise SystemExit(fn() or 0)
    except Fail as e:
        bad(e.message)
        if e.hint:
            print(f"      {e.hint}", file=sys.stderr)
        raise SystemExit(e.code)
    except KeyboardInterrupt:
        raise SystemExit(130)


def _self_test() -> int:
    """`capture` overlays env and raises on timeout; `psql_state` and `duckdb_list` build their argv."""
    import tempfile

    assert loopback_publish(5432, 5433) == ["-p", "127.0.0.1:5432:5433"]
    assert capture(["sh", "-c", "echo $SHELL_SELF_TEST"], env={"SHELL_SELF_TEST": "x"}).stdout == "x\n"
    latin1 = run(["printf", r"a\350b"])
    assert latin1.ok and latin1.stdout == "a\ufffdb", "a byte that is not UTF-8 must be read, not crash the caller"
    assert capture(["printf", r"a\350b"]).stdout == "a\ufffdb"
    try:
        capture(["sleep", "5"], timeout=0.2)
        raise AssertionError("a timeout must raise")
    except subprocess.TimeoutExpired:
        pass
    with tempfile.TemporaryDirectory() as d:
        fake = Path(d) / "docker"
        fake.write_text('#!/bin/sh\necho "  $*  "\n')
        fake.chmod(0o755)
        old = os.environ["PATH"]
        os.environ["PATH"] = f"{d}:{old}"
        try:
            assert psql_state("c1", "select 1", timeout=5) == "exec c1 psql -U rivet -d rivet_state -tAc select 1"
        finally:
            os.environ["PATH"] = old
    assert duckdb_list(["echo"], "q", timeout=5) == "-noheader -list -c q"
    with tempfile.TemporaryDirectory() as d:
        keg = Path(d, "libpq", "bin")
        keg.mkdir(parents=True)
        (keg / "psql").write_text("#!/bin/sh\n")
        (keg / "psql").chmod(0o755)
        old, dirs = os.environ["PATH"], KEG_TOOL_DIRS["psql"]
        try:
            os.environ["PATH"] = d
            KEG_TOOL_DIRS["psql"] = (str(Path(d, "absent")),)
            assert find_keg_tools() == ["psql"] and not have("psql"), "a tool in no keg stays missing"
            KEG_TOOL_DIRS["psql"] = (str(Path(d, "absent")), str(keg))
            assert find_keg_tools() == [] and have("psql"), "a keg-only tool becomes resolvable"
        finally:
            os.environ["PATH"] = old
            KEG_TOOL_DIRS["psql"] = dirs
    print("shell self-test ok")
    return 0


if __name__ == "__main__":
    sys.exit(_self_test() if sys.argv[1:] == ["--self-test"] else 2)
