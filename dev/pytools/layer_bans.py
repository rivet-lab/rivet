"""The `[bans] deny` rows of deny.toml that hold the crate layers, generated from `[workspace.metadata.layers]` and `[workspace.metadata.drivers]` of the root Cargo.toml (ADR-0044).

A layer is a crate name, or a glob for a family of crates that never depend on each other, with the layers its crates may depend
on (`*` for every other one). Each workspace member belongs to exactly one layer. A member's row names the members allowed to
depend on it, and cargo-deny refuses every other direct dependency on it, a dev-dependency too.

A driver is a third-party crate that speaks to one database. Its entry names the members, and the other drivers, allowed to depend
on it.

    python3 -m dev.pytools.layer_bans --write       rewrite the generated rows of deny.toml
    python3 -m dev.pytools.layer_bans --check       fail when deny.toml is not what the table generates
    python3 -m dev.pytools.layer_bans --self-test
"""

from __future__ import annotations

import json
import subprocess
import sys
import tomllib
from collections.abc import Callable, Iterable
from fnmatch import fnmatchcase
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BEGIN = "    # @generated begin: python3 -m dev.pytools.layer_bans --write\n"
END = "    # @generated end\n"
ANY = "*"

Layers = dict[str, list[str]]
Drivers = dict[str, list[str]]


class Refused(Exception):
    """The layer table, the workspace members or deny.toml cannot be generated from."""


def layers_of(manifest: str) -> Layers:
    """The layer table of the root manifest text; a missing table or a dependency on an undeclared layer is refused."""
    layers = tomllib.loads(manifest).get("workspace", {}).get("metadata", {}).get("layers", {})
    if not layers:
        raise Refused("Cargo.toml has no [workspace.metadata.layers] table")
    for name, uses in layers.items():
        for used in uses:
            if used != ANY and (used not in layers or used == name):
                raise Refused(f"layer `{name}` names `{used}`, which is not another layer of [workspace.metadata.layers]")
    return layers


def layer_of(crate: str, layers: Layers) -> str:
    """The one layer that holds `crate`; none or several is refused."""
    held = [name for name in layers if fnmatchcase(crate, name)]
    if len(held) != 1:
        raise Refused(f"crate `{crate}` is in {len(held)} layers {held}, not one: declare it in [workspace.metadata.layers] of Cargo.toml")
    return held[0]


def rows(layers: Layers, members: Iterable[str]) -> dict[str, list[str]]:
    """Each member, in layer order, with the members that may depend on it."""
    home = {m: layer_of(m, layers) for m in sorted(members)}
    may_use = lambda user, used: user != used and (used in layers[user] or ANY in layers[user])
    order = list(layers)
    return {m: [w for w in home if may_use(home[w], home[m])] for m in sorted(home, key=lambda m: order.index(home[m]))}


def drivers_of(manifest: str, members: Iterable[str]) -> Drivers:
    """The driver table of the root manifest text; a missing table, a member as a driver, and a user that is neither a member nor a driver are refused."""
    drivers = tomllib.loads(manifest).get("workspace", {}).get("metadata", {}).get("drivers", {})
    if not drivers:
        raise Refused("Cargo.toml has no [workspace.metadata.drivers] table")
    known = set(members)
    for name, users in drivers.items():
        if name in known:
            raise Refused(f"driver `{name}` is a workspace member: its row comes from [workspace.metadata.layers]")
        for user in users:
            if user == name or user not in known | set(drivers):
                raise Refused(f"driver `{name}` names `{user}`, which is neither a workspace member nor another driver")
    return drivers


def render(bans: dict[str, list[str]]) -> str:
    """The rows as lines of the `deny` array."""
    return "".join(f"    {{ crate = {json.dumps(crate)}, wrappers = {json.dumps(wrappers)} }},\n" for crate, wrappers in bans.items())


def generated(deny: str, bans: dict[str, list[str]]) -> str:
    """`deny` with its generated region holding `bans`; a missing region and a row for a generated crate outside it are refused."""
    if deny.count(BEGIN) != 1 or deny.count(END) != 1 or deny.index(BEGIN) > deny.index(END):
        raise Refused(f"deny.toml must hold one region from `{BEGIN.strip()}` to `{END.strip()}`")
    head, rest = deny.split(BEGIN)
    tail = rest.split(END)[1]
    by_hand = [r["crate"] for r in tomllib.loads(head + tail)["bans"]["deny"] if r.get("crate", "").split("@")[0] in bans]
    if by_hand:
        raise Refused(f"deny.toml holds a row outside the generated region for {by_hand}")
    return head + BEGIN + render(bans) + END + tail


def workspace_members(root: Path = ROOT) -> list[str]:
    """The package names cargo itself counts as members of the workspace at `root`."""
    argv = ["cargo", "metadata", "--no-deps", "--format-version", "1"]
    meta = json.loads(subprocess.run(argv, cwd=root, check=True, stdout=subprocess.PIPE, text=True).stdout)
    return [p["name"] for p in meta["packages"] if p["id"] in set(meta["workspace_members"])]


def run(mode: str, root: Path = ROOT) -> int:
    """Rewrite deny.toml, or report whether it already is what the table generates."""
    path = root / "deny.toml"
    have = path.read_text()
    manifest, members = (root / "Cargo.toml").read_text(), workspace_members(root)
    want = generated(have, rows(layers_of(manifest), members) | drivers_of(manifest, members))
    if mode == "--write":
        path.write_text(want)
    elif have != want:
        print("::error::deny.toml is not what [workspace.metadata.layers] and [workspace.metadata.drivers] generate: run `python3 -m dev.pytools.layer_bans --write` and commit", file=sys.stderr)
        return 1
    print(f"layer_bans: deny.toml {'written' if mode == '--write' else 'is up to date'}")
    return 0


def refusal(call: Callable[[], object]) -> str:
    """The text `call` is refused with; an accepted call fails the self-test."""
    try:
        call()
    except Refused as e:
        return str(e)
    raise AssertionError("accepted, expected a refusal")


def self_test() -> int:
    """The rows of a small workspace, a family's new crates, its drivers, and every refusal."""
    manifest = '[workspace.metadata.layers]\ncore = []\nsource = ["core"]\n"source-*" = ["core", "source"]\nbin = ["*"]\n'
    layers = layers_of(manifest)
    bans = rows(layers, ["bin", "core", "source", "source-yy", "source-zz"])
    assert bans == {
        "core": ["bin", "source", "source-yy", "source-zz"],
        "source": ["bin", "source-yy", "source-zz"],
        "source-yy": ["bin"],
        "source-zz": ["bin"],
        "bin": [],
    }, bans
    assert list(bans) == ["core", "source", "source-yy", "source-zz", "bin"], "layer order"
    assert "not one" in refusal(lambda: rows(layers, ["core", "stray"]))
    assert "2 layers" in refusal(lambda: rows({"a-*": [], "*-b": []}, ["a-b"]))
    assert "no [workspace.metadata.layers]" in refusal(lambda: layers_of("[workspace]\n"))
    assert "`cor`" in refusal(lambda: layers_of('[workspace.metadata.layers]\ncore = []\nbin = ["cor"]\n'))
    assert "`core`" in refusal(lambda: layers_of('[workspace.metadata.layers]\ncore = ["core"]\n'))
    table = "[workspace.metadata.drivers]\n"
    driven = drivers_of(f'{table}db = ["source-yy"]\ndb-wire = ["db"]\n', ["core", "source-yy"])
    assert driven == {"db": ["source-yy"], "db-wire": ["db"]}, driven
    assert "no [workspace.metadata.drivers]" in refusal(lambda: drivers_of(manifest, ["core"]))
    assert "is a workspace member" in refusal(lambda: drivers_of(f"{table}core = []\n", ["core"]))
    for user in ("cor", "db"):
        assert f"`{user}`" in refusal(lambda: drivers_of(f'{table}db = ["{user}"]\n', ["core"]))
    bans |= driven
    stale = f'[bans]\ndeny = [\n{BEGIN}{END}    {{ crate = "sqlparser" }},\n]\n'
    fresh = generated(stale, bans)
    assert generated(fresh, bans) == fresh != stale
    assert [r["crate"] for r in tomllib.loads(fresh)["bans"]["deny"]] == [*bans, "sqlparser"]
    assert "one region" in refusal(lambda: generated("[bans]\ndeny = []\n", bans))
    for hand in ("core", "core@1.0.0", "db", "db-wire@2.0.0"):
        assert "outside the generated region" in refusal(lambda: generated(stale.replace("sqlparser", hand), bans))
    print("layer_bans self-test: ok")
    return 0


def main(argv: list[str]) -> int:
    """Run the one mode `argv` names."""
    if argv == ["--self-test"]:
        return self_test()
    if argv not in (["--write"], ["--check"]):
        print(__doc__, file=sys.stderr)
        return 2
    try:
        return run(argv[0])
    except Refused as e:
        print(f"::error::{e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from dev.pytools import shell

    shell.usage(__doc__)
    sys.exit(main(sys.argv[1:]))
