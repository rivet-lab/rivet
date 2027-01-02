"""One release build for every job of a workflow: built from nothing in one job, taken by the hash of `rivet` in the others, with `rivet-mcp` beside it.

    python3 -m dev.release_oracle.prebuilt build OUT          build it in a clean tree, copy it to OUT, print `sha256=HEX`
    python3 -m dev.release_oracle.prebuilt adopt FILE HEX     put FILE at target/release/rivet when it is the binary HEX of this commit, and the server beside it
    python3 -m dev.release_oracle.prebuilt --self-test
"""

from __future__ import annotations

import shutil
import sys
import tempfile
from pathlib import Path

from ..pytools.release import binary_is_tree
from .core import Ledger, file_sha256, rivet_bin, tree_identity, version_stamp


SERVER = "rivet-mcp"


def adopt(src: Path, want: str, dest: Path | None = None, sha: str | None = None) -> str | None:
    """Replace the release directory of `dest` by `src` and the MCP server beside it and return None, or why `src` is not the binary `want` of commit `sha` (default HEAD); a refused binary is not left behind."""
    dest = dest or rivet_bin()
    sha = sha or tree_identity()[0]
    shutil.rmtree(dest.parent, ignore_errors=True)
    got = file_sha256(src)
    if not want or got != want:
        return f"{src} has SHA-256 {got or 'none (no such file)'}, the build job reported {want or 'none'}"
    if not src.with_name(SERVER).is_file():
        return f"{src} has no {SERVER} beside it"
    dest.parent.mkdir(parents=True)
    for file, at in ((src, dest), (src.with_name(SERVER), dest.with_name(SERVER))):
        shutil.copyfile(file, at)
        at.chmod(0o755)
    stamp = version_stamp(dest)
    if not binary_is_tree(stamp, sha):
        shutil.rmtree(dest.parent)
        return f"{src} is stamped {stamp!r}, not this tree's commit {sha[:9]}"
    return None


def build(out: Path) -> int:
    """Build the release binary the way the gate's clean-tree stage does, in a tree with no change before or after, and hand it over in `out`."""
    from .__main__ import clean_tree_and_build

    sha, dirty = tree_identity()
    if dirty or not clean_tree_and_build(Ledger()):
        print(f"no binary: {'the tree has uncommitted changes' if dirty else 'the clean build failed'}", file=sys.stderr)
        return 1
    stamp = version_stamp(rivet_bin())
    if tree_identity() != (sha, False) or not binary_is_tree(stamp, sha):
        print(f"no binary: the build changed the tree or stamped {stamp!r}, not {sha[:9]}", file=sys.stderr)
        return 1
    out.mkdir(parents=True, exist_ok=True)
    for name in ("rivet", SERVER):
        shutil.copy2(rivet_bin().with_name(name), out / name)
    print(f"sha256={file_sha256(out / 'rivet')}")
    return 0


def self_test() -> int:
    """The right binary replaces what the release directory held; another hash, no hash, no file, another commit's binary and one without its server are refused and leave nothing."""
    sha = "a" * 40
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        for name, commit in (("right", sha[:9]), ("other", "b" * 9)):
            (root / name).write_text(f"#!/bin/sh\necho 'rivet 0.0.0 ({commit})'\n")
        (root / SERVER).write_text("server")
        (root / "alone").mkdir()
        shutil.copy2(root / "right", root / "alone" / "right")
        right, other = file_sha256(root / "right"), file_sha256(root / "other")
        for src, want, refusal in (("right", right, None), ("right", other, "reported"), ("right", "", "reported"), ("alone/right", right, "no rivet-mcp beside"),
                                   ("absent", right, "no such file"), ("absent", "", "no such file"), ("other", other, "not this tree's commit")):
            dest = root / "target" / "release" / "rivet"
            dest.parent.mkdir(parents=True, exist_ok=True)
            (dest.parent / "stale").write_text("left by an earlier build")
            got = adopt(root / src, want, dest, sha)
            assert (got is None) if refusal is None else (got and refusal in got), f"{src} as {want[:8]!r}: {got}"
            assert dest.is_file() is dest.with_name(SERVER).is_file() is (refusal is None) and not (dest.parent / "stale").exists(), f"{src}: what was there before is still graded"
    print("self-test ok: a prebuilt binary is taken only by its hash and its commit stamp")
    return 0


def main(argv: list[str]) -> int:
    """Dispatch `build`, `adopt` or `--self-test`."""
    if argv == ["--self-test"]:
        return self_test()
    if len(argv) == 2 and argv[0] == "build":
        return build(Path(argv[1]))
    if len(argv) == 3 and argv[0] == "adopt":
        why = adopt(Path(argv[1]), argv[2])
        print(why or f"{rivet_bin()} is the build job's binary {argv[2]}")
        return 1 if why else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
