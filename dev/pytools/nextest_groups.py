"""The nextest test groups of the live cells that queue for a stand server, generated from the cells' own declarations (ADR-0043 H5).

A cell that declares an entry `Alone` or `InTurn` (tests/common/need.rs) waits for the other such cells of that entry. Its group
runs one of them at a time, so a waiting cell takes no runner slot and none of its own timeout. Every ignored cell of live_suite is
run in list mode, where it prints its declaration and ends before it touches the stand; placeholder credentials let the warehouse
cells reach theirs. A cell that skips before it declares is in no group: its lock still holds.

    python3 -m dev.pytools.nextest_groups --write       rewrite the generated groups of .config/nextest.toml
    python3 -m dev.pytools.nextest_groups --check       fail when the file is not what the declarations generate
    python3 -m dev.pytools.nextest_groups --self-test
"""

from __future__ import annotations

import collections
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from dev.pytools import named_cells  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / ".config/nextest.toml"
BINARY = "live_suite"
BEGIN = "# @generated begin: python3 -m dev.pytools.nextest_groups --write\n"
END = "# @generated end\n"
QUEUES = re.compile(r"^RIVET-STAND-QUEUES (\S+) (\S+)$", re.M)
KEPT_ENV = ("HOME", "PATH", "USER", "TMPDIR")
LIST_ENV = {
    "NEXTEST": "1",
    "RIVET_STAND_NEEDS": "list",
    "RIVET_TEST_EXCLUSIVE": "1",
    "RIVET_TEST_STATE_URL": "postgresql://placeholder/placeholder",
    "RIVET_WAREHOUSE_LIVE": "bigquery",
    "BIGQUERY_TEST_PROJECT": "placeholder",
    "RIVET_TEST_GCS_BUCKET": "placeholder",
    "RIVET_TEST_BQ_DATASET": "placeholder",
    "RIVET_SF_CONNECTION": "placeholder",
    "RIVET_SNOWFLAKE_ACCOUNT": "placeholder",
    "RIVET_SNOWFLAKE_USER": "placeholder",
    "RIVET_SNOWFLAKE_KEY": "placeholder",
    "RIVET_SF_WAREHOUSE": "placeholder",
    "RIVET_SF_DATABASE": "placeholder",
    "RIVET_SF_SCHEMA": "placeholder",
    "RIVET_SF_STORAGE_INTEGRATION": "placeholder",
}
CELL_SECONDS = 60


class Refused(Exception):
    """The declarations or the config cannot be generated from."""


def live_binary(doc: dict) -> tuple[str, str, list[str]]:
    """The path of the live binary of a `cargo nextest list` JSON, the directory its cells run in, and its ignored cells."""
    for suite in doc["rust-suites"].values():
        if suite["kind"] == "test" and suite["binary-name"] == BINARY:
            return suite["binary-path"], suite["cwd"], sorted(name for name, cell in suite["testcases"].items() if cell["ignored"])
    raise Refused(f"the listing holds no test binary `{BINARY}`")


def outputs(binary: str, cwd: str, cells: Iterable[str]) -> dict[str, tuple[int, str]]:
    """The exit code and the stdout of each cell run alone in list mode, with a `gcloud` that hands out a placeholder token."""
    with tempfile.TemporaryDirectory() as fake:
        gcloud = Path(fake, "gcloud")
        gcloud.write_text("#!/bin/sh\necho placeholder\n")
        gcloud.chmod(0o755)
        env = {k: os.environ[k] for k in KEPT_ENV if k in os.environ} | LIST_ENV
        env["PATH"] = f"{fake}:{env.get('PATH', '')}"

        def one(cell: str) -> tuple[str, tuple[int, str]]:
            """The answer of `cell`; one that does not end in time is refused."""
            argv = [binary, "--ignored", "--exact", cell, "--nocapture"]
            try:
                done = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True, timeout=CELL_SECONDS)
            except subprocess.TimeoutExpired as e:
                raise Refused(f"`{cell}` did not end in {CELL_SECONDS} s in list mode") from e
            return cell, (done.returncode, done.stdout)

        with ThreadPoolExecutor(2 * (os.cpu_count() or 1)) as pool:
            return dict(pool.map(one, cells))


def queues(answers: Mapping[str, tuple[int, str]]) -> dict[str, list[str]]:
    """Each service with the cells that queue for it; a failed cell, one that queues for two services, or no queue at all is refused."""
    out: dict[str, list[str]] = collections.defaultdict(list)
    for cell, (code, text) in sorted(answers.items()):
        if code != 0:
            raise Refused(f"`{cell}` exited {code} in list mode: {text.strip()[-300:]}")
        for name, services in QUEUES.findall(text):
            if "," in services:
                raise Refused(f"`{name}` queues for {services}, and nextest puts a test in one group")
            out[services].append(name)
    if not out:
        raise Refused("no cell queues for a server: the listing was not read")
    return dict(sorted(out.items()))


def block(queued: Mapping[str, list[str]]) -> str:
    """The generated groups; a server one cell queues for needs none."""
    out = []
    for service, cells in queued.items():
        if len(cells) < 2:
            continue
        names = " or\n".join(f"test(={cell})" for cell in cells)
        out.append(
            f"[test-groups.{service}-queue]\nmax-threads = 1\n\n"
            f"[[profile.default.overrides]]\nfilter = '''\n{names}\n'''\ntest-group = '{service}-queue'\n"
        )
    return "\n".join(out)


def replaced(config: str, body: str) -> str:
    """`config` with its one generated region holding `body`."""
    if config.count(BEGIN) != 1 or config.count(END) != 1:
        raise Refused(f"{CONFIG.name} does not hold exactly one region between `{BEGIN.strip()}` and `{END.strip()}`")
    head, rest = config.split(BEGIN)
    _, tail = rest.split(END)
    return f"{head}{BEGIN}{body}{END}{tail}"


def generated() -> str:
    """The config text the declarations of the tree generate."""
    answers = outputs(*live_binary(named_cells.listing_doc(ROOT)))
    queued = queues(answers)
    print(f"nextest groups: {len(answers)} cells listed, {sum(map(len, queued.values()))} queue for {len(queued)} servers")
    return replaced(CONFIG.read_text(), block(queued))


def self_test() -> int:
    """The groups of a planted listing, and every refusal."""
    line = "RIVET-STAND-NEEDS {0} oracle,duckdb\nRIVET-STAND-QUEUES {0} {1}\n"
    answers = {"m::b": (0, line.format("m::b", "oracle")), "m::a": (0, line.format("m::a", "oracle")),
               "m::c": (0, line.format("m::c", "mongo")), "m::plain": (0, "RIVET-STAND-NEEDS m::plain oracle\n"), "m::mute": (0, "")}
    queued = queues(answers)
    failures = []
    if queued != {"mongo": ["m::c"], "oracle": ["m::a", "m::b"]}:
        failures.append(f"queues: {queued}")
    want = "[test-groups.oracle-queue]\nmax-threads = 1\n\n[[profile.default.overrides]]\nfilter = '''\ntest(=m::a) or\ntest(=m::b)\n'''\ntest-group = 'oracle-queue'\n"
    if block(queued) != want:
        failures.append(f"block: {block(queued)}")
    if replaced(f"a\n{BEGIN}old\n{END}z\n", "new\n") != f"a\n{BEGIN}new\n{END}z\n":
        failures.append("replaced: the region is not the body")
    refusals = {
        "a failed cell": lambda: queues({"m::a": (101, "boom")}),
        "two servers": lambda: queues({"m::a": (0, line.format("m::a", "mongo,oracle"))}),
        "no queue": lambda: queues({"m::a": (0, "")}),
        "no region": lambda: replaced("a\n", "new\n"),
        "no live binary": lambda: live_binary({"rust-suites": {}}),
    }
    for name, call in refusals.items():
        try:
            call()
            failures.append(f"{name}: not refused")
        except Refused:
            pass
    for failure in failures:
        print(f"nextest groups self-test: {failure}", file=sys.stderr)
    print(f"nextest groups self-test: {len(failures)} failure(s)")
    return 1 if failures else 0


def main(argv: list[str]) -> int:
    """Run one of the three commands."""
    if argv == ["--self-test"]:
        return self_test()
    if argv not in (["--write"], ["--check"]):
        print(__doc__, file=sys.stderr)
        return 2
    try:
        text = generated()
    except (Refused, RuntimeError) as e:
        print(f"nextest groups: {e}", file=sys.stderr)
        return 1
    if argv == ["--write"]:
        CONFIG.write_text(text)
    elif text != CONFIG.read_text():
        print("nextest groups: .config/nextest.toml is stale: run `python3 -m dev.pytools.nextest_groups --write`", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
