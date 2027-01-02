"""Publish every publishable workspace package to crates.io, in dependency order, and continue where an earlier run stopped.

    python3 -m dev.pytools.publish_crates --check       build every packaged crate as crates.io would hand it out; uploads nothing
    python3 -m dev.pytools.publish_crates               publish what crates.io does not hold yet
    python3 -m dev.pytools.publish_crates --self-test

crates.io lets an account create 5 new crates at once and then one every 10 minutes, and cargo stops at the first refused upload
and refuses a set that holds an uploaded version. So each attempt asks the index which versions are missing and publishes only
those, and a failed attempt is repeated after `PAUSE_S` until `STALLS` attempts in a row uploaded nothing.
"""

from __future__ import annotations

import contextlib
import io
import json
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INDEX = "https://index.crates.io"
PAUSE_S = 610
STALLS = 2
CARGO = ["cargo", "publish", "--workspace", "--locked"]

Crates = dict[str, str]


def publishable(metadata: dict) -> Crates:
    """Name to version of every workspace member that `publish = false` does not hold back."""
    members = set(metadata["workspace_members"])
    return {p["name"]: p["version"] for p in metadata["packages"] if p["id"] in members and p["publish"] != []}


def index_path(name: str) -> str:
    """Where a sparse index keeps the crate `name` (four characters or longer)."""
    return f"{name[:2]}/{name[2:4]}/{name}"


def uploaded(name: str, version: str, index: str = INDEX) -> bool:
    """Whether the index lists `version` of `name`; a crate it does not know is not uploaded, any other failure raises."""
    request = urllib.request.Request(f"{index}/{index_path(name)}", headers={"Cache-Control": "no-cache"})
    try:
        with urllib.request.urlopen(request, timeout=30) as answer:
            return any(json.loads(line)["vers"] == version for line in answer.read().splitlines())
    except urllib.error.HTTPError as e:
        if e.code in (404, 410, 451):
            return False
        raise


def excluding(names: list[str]) -> list[str]:
    """The cargo arguments that leave `names` out of the workspace."""
    return [arg for name in names for arg in ("--exclude", name)]


def publish(crates: Crates, held: Callable[[str, str], bool], cargo: Callable[[list[str]], int], pause: Callable[[float], None]) -> int:
    """Publish the versions `held` does not list, attempt after attempt; 0 when none is left, 1 when `STALLS` attempts in a row uploaded nothing."""
    stalls, before = 0, None
    while True:
        done = [name for name, version in crates.items() if held(name, version)]
        left = [name for name in crates if name not in done]
        print(f"publish_crates: {len(done)}/{len(crates)} on the registry; left: {', '.join(left) or 'none'}", flush=True)
        if not left:
            return 0
        if before is not None:
            stalls = 0 if len(left) < before else stalls + 1
            if stalls == STALLS:
                print(f"::error::publish_crates: {STALLS} attempts in a row uploaded nothing; run the job again to continue", file=sys.stderr)
                return 1
            pause(PAUSE_S)
        before = len(left)
        if cargo(["--no-verify", *excluding(done)]) == 0:
            return 0


def run_cargo(args: list[str]) -> int:
    """Run `cargo publish` over the workspace with `args` in a new target dir, since cargo builds against the packages an earlier run in the same dir unpacked; its exit code."""
    (ROOT / "target").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="publish-crates-", dir=ROOT / "target") as target:
        return subprocess.run([*CARGO, "--target-dir", target, *args], cwd=ROOT).returncode


def self_test() -> int:
    """A run goes on past the new-crate limit, a rerun uploads only the rest, a refusing registry ends it, and `publish = false` is left out."""
    meta = {"workspace_members": ["a", "b", "c"], "packages": [
        {"id": "a", "name": "a", "version": "1.0.0", "publish": None},
        {"id": "b", "name": "b", "version": "2.0.0", "publish": ["crates-io"]},
        {"id": "c", "name": "c", "version": "1.0.0", "publish": []},
        {"id": "d", "name": "d", "version": "1.0.0", "publish": None}]}
    assert publishable(meta) == {"a": "1.0.0", "b": "2.0.0"}
    assert index_path("rivet-cli-core") == "ri/ve/rivet-cli-core"
    crates = {f"crate{n}": "1.0.0" for n in range(8)}

    def drive(have: set[str], tokens: int, refill: int) -> tuple[int, set[str], list[list[str]], list[float]]:
        """Publish `crates` against a registry holding `have` that takes `tokens` uploads, and `refill` more after each pause."""
        bucket, calls, pauses = [tokens], [], []

        def cargo(args: list[str]) -> int:
            """Upload the crates `args` does not exclude until the bucket is empty."""
            calls.append(args)
            for name in crates:
                if name in args:
                    continue
                assert name not in have, f"{name} is uploaded twice"
                if not bucket[0]:
                    return 101
                bucket[0] -= 1
                have.add(name)
            return 0

        def pause(seconds: float) -> None:
            """Refill the bucket."""
            pauses.append(seconds)
            bucket[0] += refill

        return publish(crates, lambda name, _: name in have, cargo, pause), have, calls, pauses

    code, have, calls, pauses = drive(set(), 5, 1)
    assert (code, have, len(calls), pauses) == (0, set(crates), 4, [PAUSE_S] * 3), (code, calls, pauses)
    code, have, calls, pauses = drive({"crate0", "crate1"}, 30, 0)
    assert (code, have, calls) == (0, set(crates), [["--no-verify", "--exclude", "crate0", "--exclude", "crate1"]]), calls
    assert drive(set(crates), 0, 0)[::2] == (0, []), "nothing left is no cargo run"
    said = io.StringIO()
    with contextlib.redirect_stderr(said):
        code, have, calls, _ = drive(set(), 2, 0)
    assert (code, len(have), len(calls)) == (1, 2, 1 + STALLS), (code, have, calls)
    assert "uploaded nothing" in said.getvalue(), said.getvalue()
    print("publish_crates self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    """Run the one mode `argv` names."""
    if argv == ["--self-test"]:
        return self_test()
    if argv not in ([], ["--check"]):
        print(__doc__, file=sys.stderr)
        return 2
    if argv:
        return run_cargo(["--dry-run", "--allow-dirty"])
    read = subprocess.run(["cargo", "metadata", "--no-deps", "--format-version", "1"], cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True)
    crates = publishable(json.loads(read.stdout))
    return publish(crates, uploaded, run_cargo, time.sleep)


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
