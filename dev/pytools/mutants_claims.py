"""The whole-function claims of `.cargo/mutants.toml` `exclude_re`: the one reader the purity gate and live_only_cov.py share.

`--stdin` reads the patterns from stdin instead.
"""
from __future__ import annotations

import re
import sys

if sys.version_info < (3, 11):
    sys.exit(f"mutants_claims.py needs Python 3.11+ for tomllib; {sys.executable} is {sys.version.split()[0]}")

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
UNIT = r"with \(\)"
ANCHOR = r":\d+:\d+: "
SHAPE = r"`replace <fn> with \(\)$`, optionally anchored as `^<path>:\d+:\d+: replace <fn> with \(\)$`"


def exclude_patterns(text: str) -> list[str]:
    """The `exclude_re` entries of a mutants.toml text."""
    return list(tomllib.loads(text)["exclude_re"])


def unescape(re_text: str) -> str:
    """Regex text with its backslash escapes dropped (`Result<\\(\\)>` -> `Result<()>`)."""
    return re.sub(r"\\(.)", r"\1", re_text)


def split_path(rest: str) -> tuple[str, str]:
    """The item path of a stub entry (`f`, `Type::f`, `<impl Tr for T>::f`) and what follows it."""
    depth = 0
    for i, c in enumerate(rest):
        if c == "<":
            depth += 1
        elif c == ">":
            depth -= 1
        elif c == " " and depth == 0:
            return rest[:i], rest[i:]
    return rest, ""


def self_type(path: str) -> str | None:
    """The type a qualified path names (`<impl Tr for T<'_>>::f` -> `T`, `T<'_>::f` -> `T`), or None."""
    if "::" not in path:
        return None
    head = path.rsplit("::", 1)[0]
    if head.startswith("<") and head.endswith(">"):
        head = head[1:-1]
    ty = head.rsplit(" for ", 1)[-1]
    while ty.startswith("impl "):
        ty = ty[len("impl "):]
    m = re.match(r"[A-Za-z0-9_]*", ty)
    return m.group(0) if m and m.group(0) else None


def split_anchor(anchored: str) -> tuple[str, str] | None:
    """The file an anchored entry names (`src/main\\.rs:\\d+:\\d+: ` -> `src/main.rs`) and the entry after it."""
    if ANCHOR not in anchored:
        return None
    path, body = anchored.split(ANCHOR, 1)
    path = unescape(path)
    ok = path.startswith(("src/", "crates/")) and path.endswith(".rs") and re.fullmatch(r"[A-Za-z0-9/_.\-]+", path)
    return (path, body) if ok else None


def parse_stub(pat: str) -> tuple[str, str | None, str | None, str] | None:
    """A `replace <fn> [-> <ret>] [with <val>]` entry as (name, ret, owner, tail)."""
    if not pat.startswith("replace "):
        return None
    path, tail = split_path(pat[len("replace "):])
    name = path.rsplit("::", 1)[-1]
    if not re.fullmatch(r"[A-Za-z0-9_]+", name):
        return None
    if tail.startswith(" -> "):
        ret = unescape(tail[len(" -> "):].split(" with ", 1)[0].strip()) or None
    elif tail == "" and re.fullmatch(r"[A-Za-z0-9_]+", path):
        ret = None
    elif tail == " with" or tail.startswith((" with ", " ->")):
        ret = None
    else:
        return None
    return name, ret, self_type(path), tail


def parse_exclusion(pat: str) -> tuple[str, tuple | str | None]:
    """One entry as ("claim", (file, name, ret, owner)), ("ungraded", pat) for an anchored stub the gate cannot grade, ("skip", None), or ("malformed", why)."""
    unit = UNIT in pat
    refuse = ("malformed", f"`{pat}`: expected {SHAPE}") if unit else ("skip", None)
    file = None
    body = pat
    if pat.startswith("^"):
        anchored = split_anchor(pat[1:])
        if anchored is None:
            return refuse
        file, body = anchored
    stub = parse_stub(body)
    if stub is None:
        return refuse
    name, ret, owner, tail = stub
    if file is not None and tail != r" with \(\)$":
        return refuse if unit else ("ungraded", pat)
    if unit and not (ret is None and tail in (r" with \(\)", r" with \(\)$")):
        return refuse
    return "claim", (file, name, ret, owner)


def read(patterns: list[str]) -> dict[str, list]:
    """Every entry sorted into claims (deduplicated, sorted), ungraded anchored stubs and malformed entries."""
    out: dict[str, list] = {"claim": [], "ungraded": [], "malformed": []}
    for pat in patterns:
        kind, value = parse_exclusion(pat)
        if kind != "skip":
            out[kind].append(value)
    out["claim"] = sorted(set(out["claim"]), key=lambda c: tuple("" if x is None else x for x in c))
    return out


def claims(root: Path = ROOT) -> dict[str, list]:
    """The sorted entries of the repository's `.cargo/mutants.toml`."""
    return read(exclude_patterns((root / ".cargo/mutants.toml").read_text()))


def main(argv: list[str]) -> int:
    """Print the entries as tab-separated `claim file name ret owner`, `ungraded pat`, `malformed why` rows; `--stdin` reads one pattern per line."""
    got = read(sys.stdin.read().splitlines()) if argv[1:] == ["--stdin"] else claims()
    for c in got["claim"]:
        print("\t".join(["claim", *("" if x is None else x for x in c)]))
    for kind in ("ungraded", "malformed"):
        for v in got[kind]:
            print(f"{kind}\t{v}")
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv))
