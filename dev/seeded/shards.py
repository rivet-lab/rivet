"""Where each seed's recall runs and how the hosted share is dealt into shards: all derived from the ledger, the live-test table and the measured costs."""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Collection, Mapping, Sequence
from pathlib import Path

from dev.release_oracle.core import DEVBOX, HOSTED, REPLICAS, read_yaml
from dev.seeded.patch_seeds import PATCH_SEEDS
from dev.seeded import recall_seconds, touched
from dev.seeded.recall_seconds import Seconds
from dev.seeded.recall import LIB, MANIFEST, Row, parse_manifest, patch_form_problems, switch_problems

#: Measured on devbox (timings.jsonl a9d9209a): switch waves 13.18 min / 67 seeds, CONTROL 34 min / 260 cells.
SEED_MIN, CELL_MIN = 0.2, 0.085
#: Cells the CONTROL run grades at once: summed cell seconds over the run's wall seconds on a 4-core hosted runner (run 51123748428).
CONTROL_WIDTH = 3.9
#: Minutes a shard spends on its checkout, build download and docker stack before its first cell (hosted run 43615816196: 12-15).
STATE_ENGINE = "postgres-state"
SETUP_MIN = {"lean": 14.0, "replica-seeds": 14.0, "none": 3.0}
#: Minutes one build of the test binaries takes in a shard that grades patches: the unpatched tree and each patch (an estimate until a hosted run measures it).
PATCH_BUILD_MIN = 15.0
#: Work minutes one shard is dealt (setup is on top).
SHARD_TARGET_MIN = 35.0
#: The same when the work is priced by measured seconds, which count no cell twice.
MEASURED_TARGET_MIN = 25.0


def homes(rows: Sequence[Row], devbox_tests: Collection[str]) -> dict[str, tuple[str, str]]:
    """Seed -> (half, why): a macOS row or a cell only the devbox stand holds puts the seed on the devbox; every other seed is hosted."""
    out: dict[str, tuple[str, str]] = {}
    for seed in sorted({r.seed for r in rows}):
        live = [r for r in rows if r.seed == seed and not r.na]
        why = ""
        if any(r.platform == "macos" for r in live):
            why = "a macOS-only row"
        else:
            held = sorted({c for r in live for c in r.cells if c.removeprefix(LIB) in devbox_tests})
            if held:
                why = f"cell {held[0]} runs on the devbox stand only"
        out[seed] = (DEVBOX, why) if why else (HOSTED, "")
    return out


def cells_of(rows: Sequence[Row], seed: str) -> set[str]:
    """The distinct cells the seed's graded rows name."""
    return {c for r in rows if r.seed == seed and not r.na for c in r.cells}


def stack_of(rows: Sequence[Row], seed: str, live_names: Collection[str], replica_tests: Collection[str] = ()) -> str:
    """The docker stack a seed's cells need: `replica-seeds` when one names a replica topology, `lean` when one is a live test or a row grades the state store, else `none`."""
    graded = [r for r in rows if r.seed == seed and not r.na]
    if any(c.removeprefix(LIB) in replica_tests for r in graded for c in r.cells):
        return "replica-seeds"
    live = any(c.removeprefix(LIB) in live_names for r in graded for c in r.cells)
    return "lean" if live or any(r.engine == STATE_ENGINE for r in graded) else "none"


def cost(rows: Sequence[Row], seed: str) -> float:
    """Estimated work minutes of one seed: its own control and switched run over its cells."""
    return SEED_MIN + CELL_MIN * len(cells_of(rows, seed))


def deal_evenly(weights: Mapping[str, int], n: int) -> list[list[str]]:
    """The seeds dealt into `n` shards, heaviest first into the lightest one; deterministic, each seed in exactly one shard."""
    from dev.release_oracle.halves import slice_modules
    return slice_modules(weights, n)


def deal(rows: Sequence[Row], seeds: Sequence[str], secs: Seconds | None, n: int = 0) -> list[tuple[list[str], float]]:
    """The seeds dealt into `n` shards (default: as many as the target minutes ask for) as `(seeds, work minutes)`, each seed in exactly one; without measured seconds by the cell counts, else costliest first into the shard that adds the least work, since a cell two seeds share is controlled once per shard, and none past an even share."""
    if secs is None:
        weights = {s: round(cost(rows, s) * 100) for s in seeds}
        n = n or max(1, math.ceil(sum(weights.values()) / 100 / SHARD_TARGET_MIN))
        return [(names, sum(weights[s] for s in names) / 100) for names in deal_evenly(weights, n)]
    cells = {s: sorted(cells_of(rows, s)) for s in seeds}
    control = {c: secs.cell(c) / 60 / CONTROL_WIDTH for own in cells.values() for c in own}
    switched = {s: sum(secs.switch(w) for w in {r.switch for r in rows if r.seed == s and r.switch and not r.na}) / 60 for s in seeds}
    total = sum(switched.values()) + sum(control.values())
    n = n or max(1, math.ceil(total / MEASURED_TARGET_MIN))
    names: list[list[str]] = [[] for _ in range(n)]
    held: list[set[str]] = [set() for _ in range(n)]
    work = [0.0] * n
    for s in sorted(seeds, key=lambda s: (-switched[s] - sum(control[c] for c in cells[s]), s)):
        added = [switched[s] + sum(control[c] for c in cells[s] if c not in held[i]) for i in range(n)]
        cap = max(total / n, min(w + a for w, a in zip(work, added)))
        i = min((i for i in range(n) if work[i] + added[i] <= cap), key=lambda i: (added[i], work[i], i))
        names[i].append(s)
        held[i].update(cells[s])
        work[i] += added[i]
    return list(zip(names, work))


def plan(rows: Sequence[Row], devbox_tests: Collection[str], live_names: Collection[str], only: Sequence[str] = (), secs: Seconds | None = None,
         replica_tests: Collection[str] = ()) -> list[dict]:
    """The hosted shards `[{index, seeds, stack, minutes}]`: the seeds of each stack are a pool of their own, cut by the target minutes of work, priced by `secs` when there are any, and a patch-form seed is a shard of its own because it builds the tests itself; `only` narrows to named hosted seeds and a name that is not one is an error."""
    placed = homes(rows, devbox_tests)
    mine = sorted(s for s, (half, _) in placed.items() if half == HOSTED)
    if only:
        bad = [s for s in only if s not in placed or placed[s][0] != HOSTED]
        if bad:
            raise SystemExit("not hosted seeds: " + "; ".join(f"{s} ({placed[s][1] if s in placed else 'not in the ledger'})" for s in bad))
        mine = sorted(set(only))
    patches = {s: len({r.patch for r in rows if r.seed == s and r.patch and not r.na}) for s in mine}
    stacks = {s: stack_of(rows, s, live_names, replica_tests) for s in mine}
    pools = {st: [s for s in mine if stacks[s] == st and not patches[s]] for st in SETUP_MIN}
    out: list[dict] = []
    for stack, seeds in pools.items():
        if not seeds:
            continue
        for names, work in deal(rows, seeds, secs):
            if names:
                out.append({"index": len(out), "stack": stack, "seeds": ",".join(names), "minutes": round(work + SETUP_MIN[stack])})
    for s in (s for s in mine if patches[s]):
        out.append({"index": len(out), "stack": stacks[s], "seeds": s, "minutes": round(cost(rows, s) + PATCH_BUILD_MIN * (patches[s] + 1) + SETUP_MIN[stacks[s]])})
    return out


def coverage_problems(shards: Sequence[dict], expected: Sequence[str]) -> list[str]:
    """The expected seeds no shard holds, the ones in two shards and the ones no ledger placement expects."""
    held = [s for sh in shards for s in sh["seeds"].split(",") if s]
    return ([f"seed {s} is in no shard" for s in sorted(set(expected) - set(held))]
            + [f"seed {s} is in {held.count(s)} shards" for s in sorted({s for s in held if held.count(s) > 1})]
            + [f"seed {s} is in a shard but the ledger does not place it here" for s in sorted(set(held) - set(expected))])


def owed_by_diff(rows: Sequence[Row], devbox_tests: Collection[str], live_names: Collection[str], replica_tests: Collection[str], touched: Collection[str], library: bool) -> list[str]:
    """The hosted seeds a pull request owes: those its diff touches and, when the `library` changed, every switch seed that needs no stack."""
    hosted = expected(rows, devbox_tests)
    patched = {r.seed for r in rows if r.patch and not r.na}
    return [s for s in hosted if s in touched or library and s not in patched and stack_of(rows, s, live_names, replica_tests) == "none"]


def load() -> tuple[list[Row], set[str], set[str]]:
    """The ledger's rows, the live test names that run on the devbox only, and every live test name (a generated cell also as module::cell and a `state_cells!` test also by its body, as the ledger names them)."""
    from dev.release_oracle import live_modules
    table = live_modules.live_test_table()
    live = {name for _, name, _ in table} | {f"{m}::{name}" for m, name, _ in table if "::" in name} | live_modules.state_bodies() | live_modules.lib_live_tests()
    return parse_manifest(read_yaml(MANIFEST)), live_modules.part_tests(DEVBOX, table), live


def replica_live_tests() -> set[str]:
    """The live test names that name a replica topology."""
    from dev.release_oracle import live_modules
    return live_modules.part_tests(REPLICAS, live_modules.live_test_table())


def expected(rows: Sequence[Row], devbox_tests: Collection[str], only: Sequence[str] = ()) -> list[str]:
    """The hosted seeds this run owes: every hosted-homed seed, or the named ones."""
    placed = homes(rows, devbox_tests)
    return sorted(only) if only else sorted(s for s, (half, _) in placed.items() if half == HOSTED)


def self_test() -> int:
    """The placement, the dealer and the coverage guard on a synthetic ledger and on the real one; each guard is shown to refuse its mutant."""
    rows = [
        Row("a", "postgres", switch="sa", cells=("t_live",)), Row("a", "mysql", na="x" * 40),
        Row("b", "postgres", switch="sb", cells=(f"{LIB}t_lib",)),
        Row("c", "postgres", patch="c/x.patch", cells=("t_live",)),
        Row("d", "postgres", switch="sd", cells=("t_snow",)),
        Row("e", "postgres", switch="se", cells=("t_live",), platform="macos"),
        Row("f", "postgres", switch="sf", cells=("t_live", f"{LIB}t_lib")),
        Row("g", "postgres", na="y" * 40),
        Row("h", "postgres-state", switch="sh", cells=(f"{LIB}t_lib",)),
        Row("i", "postgres", switch="si", cells=("t_live", "t_standby")),
        Row("j", "postgres", patch="j/x.patch", cells=("t_snow",)),
    ]
    devbox_tests, live_names, standby = {"t_snow"}, {"t_live", "t_snow", "t_standby"}, {"t_standby"}
    placed = homes(rows, devbox_tests)
    assert {s: h for s, (h, _) in placed.items()} == {"a": HOSTED, "b": HOSTED, "c": HOSTED, "d": DEVBOX, "e": DEVBOX, "f": HOSTED, "g": HOSTED, "h": HOSTED, "i": HOSTED, "j": DEVBOX}, placed
    assert all(placed[s][1] for s in "dej"), "a devbox seed names why"
    shards = plan(rows, devbox_tests, live_names, replica_tests=standby)
    assert not coverage_problems(shards, expected(rows, devbox_tests)), coverage_problems(shards, expected(rows, devbox_tests))
    assert {sh["stack"] for sh in shards} == {"lean", "none", "replica-seeds"} and [sh["index"] for sh in shards] == list(range(len(shards)))
    assert [sh["seeds"] for sh in shards if sh["stack"] == "none"] == ["b,g"], "lib-only and all-N/A seeds share the stackless shard"
    def owed(touched: set[str], library: bool) -> list[str]:
        """What a pull request owes on the synthetic ledger."""
        return owed_by_diff(rows, devbox_tests, live_names, standby, touched, library)

    assert (owed(set(), False), owed({"a", "c", "d"}, False), owed({"a"}, True)) == ([], ["a", "c"], ["a", "b", "g"]), "a pull request owes the seeds it touches, and the stackless ones when the library changed"
    assert [sh["seeds"] for sh in shards if sh["stack"] == "replica-seeds"] == ["i"], "a seed that names a standby needs the replica servers"
    assert [sh["seeds"] for sh in shards if "c" in sh["seeds"].split(",")] == ["c"], "a patch-form seed shares its shard"
    assert any("h" in sh["seeds"].split(",") for sh in shards if sh["stack"] == "lean"), "a seed that grades the state store needs the stack's Postgres"
    assert plan(rows, devbox_tests, live_names, ["a"])[0]["seeds"] == "a"
    for bad in ("d", "nope"):
        try:
            plan(rows, devbox_tests, live_names, [bad])
        except SystemExit:
            continue
        raise AssertionError(f"a non-hosted seed {bad!r} was planned")
    assert any("no shard" in p for p in coverage_problems(shards[:-1], expected(rows, devbox_tests))), "a lost shard goes unnoticed"
    assert any("2 shards" in p for p in coverage_problems([*shards, shards[0]], expected(rows, devbox_tests))), "a doubled shard goes unnoticed"
    assert any("does not place" in p for p in coverage_problems(shards, ["a"])), "a seed the ledger does not place here goes unnoticed"
    many = [Row(f"s{i:03}", "postgres", switch=f"w{i}", cells=tuple(f"t{j}" for j in range(30))) for i in range(40)]
    big = plan(many, set(), {f"t{j}" for j in range(30)})
    assert len(big) > 1 and not coverage_problems(big, expected(many, set())), "a heavy ledger is cut into several shards"
    assert plan(many, set(), {f"t{j}" for j in range(30)}) == big, "the deal is deterministic"
    twins = [Row(f"p{i}", "postgres", switch=f"w{i}", cells=tuple(f"g{i // 2}_{j}" for j in range(40))) for i in range(8)]
    priced = Seconds({"m::g0_0": 60.0}, {"w0": 60.0})
    pairs = [names for names, _ in deal(twins, [r.seed for r in twins], priced, 4)]
    assert sorted(map(sorted, pairs)) == [[f"p{i}", f"p{i + 1}"] for i in range(0, 8, 2)], f"two seeds with the same cells are controlled in two shards: {pairs}"
    real, devbox, live = load()
    placed = homes(real, devbox)
    hosted = [s for s, (h, _) in placed.items() if h == HOSTED]
    assert hosted and set(placed) == {r.seed for r in real}, "every ledger seed has a home"
    replicas = replica_live_tests()
    real_plan = plan(real, devbox, live, replica_tests=replicas)
    for made in (real_plan, plan(real, devbox, live, secs=priced, replica_tests=replicas)):
        assert not coverage_problems(made, expected(real, devbox)), "the real plan drops or doubles a seed"
    from dev.release_oracle import live_modules
    lib_live = live_modules.lib_live_tests()
    needing = {s for s in hosted if any(c.startswith(LIB) and c.removeprefix(LIB) in lib_live for c in cells_of(real, s))}
    lean = {s for sh in real_plan if sh["stack"] != "none" for s in sh["seeds"].split(",")}
    per_backend = {s for s in hosted if cells_of(real, s) & live_modules.state_bodies()}
    assert needing, "no hosted seed grades a live test under src/: the lib live names are not read"
    assert per_backend and per_backend <= lean, f"a seed whose cell is a state_cells! body runs without the stack: {sorted(per_backend - lean)}"
    assert needing <= lean, f"a seed whose cell is a live test under src/ runs without the stack: {sorted(needing - lean)}"
    generated = {s for s in hosted if any(c.removeprefix(LIB).count("::") == 2 for c in cells_of(real, s))}
    assert generated, "no hosted seed grades a generated cell: the module::cell form is not read"
    assert generated <= lean, f"a seed whose cell is a generated live cell runs without the stack: {sorted(generated - lean)}"
    print(f"self-test ok: shards — {len(hosted)} hosted seed(s) in {len(real_plan)} shard(s), {len(placed) - len(hosted)} on the devbox")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """CLI: print the workflow's `shards=` matrix and `expected=` seed list, or run the self-test."""
    ap = argparse.ArgumentParser(prog="shards")
    ap.add_argument("--seeds", default="", help="comma-separated hosted seeds to run instead of all")
    ap.add_argument("--since", default="", metavar="COMMIT", help="run the seeds the diff from COMMIT to HEAD touches, and the stackless ones when it changes the library; none is an empty plan")
    ap.add_argument("--seconds", type=Path, help="the measured seconds `dev.seeded.recall_seconds fetch` wrote; without a readable file the deal is by cell counts")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--table", action="store_true", help="print the placement of every seed")
    ns = ap.parse_args(argv)
    if ns.self_test:
        return self_test()
    only = [s for s in ns.seeds.split(",") if s]
    rows, devbox, live = load()
    if ns.table:
        for s, (half, why) in homes(rows, devbox).items():
            print(f"{s}\t{half}\t{why}")
        return 0
    problems = switch_problems(rows, complete=True) + patch_form_problems(rows, PATCH_SEEDS)
    if problems:
        print("\n".join(problems), file=sys.stderr)
        return 1
    replicas = replica_live_tests()
    if ns.since:
        reached, library = touched.since(rows, ns.since)
        only = owed_by_diff(rows, devbox, live, replicas, reached, library)
        print(f"touched: {', '.join(sorted(reached)) or 'none'}; library changed: {'yes' if library else 'no'}; {len(only)} hosted seed(s) owed", file=sys.stderr)
        if not only:
            print("shards=[]\nexpected=")
            return 0
    secs = recall_seconds.load(ns.seconds) if ns.seconds else None
    print(f"dealt by {'measured seconds' if secs else 'cell counts'}", file=sys.stderr)
    shards = plan(rows, devbox, live, only, secs, replicas)
    print("shards=" + json.dumps(shards, separators=(",", ":")))
    print("expected=" + ",".join(expected(rows, devbox, only)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
